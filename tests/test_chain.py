"""链上访问与核对：只读白名单、节点失败不等于链上不存在、现金余额核对的定位与归类、补回接口空洞。
SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from pm_data.collectors.chain import NodeFailure, RpcError, fill_side, role_from_fill, wallet_net
from pm_data.verify_chain import ChainVerifier
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V1, EXCHANGE_V2, NOW, OTHER, T0, FakeExchange


def simple(ex: FakeExchange) -> str:
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 2000, c, 0, "SELL", 4, "0.7")
    ex.redeem(T0 + 9000, c, 0, 6, 6)
    return c


def test_only_read_methods_are_allowed(cfg, ex):
    e = make_env(cfg, ex)
    with pytest.raises(RpcError, match="白名单"):
        e.chain.rpc("eth_sendRawTransaction", ["0x00"])
    assert e.chain.chain_id() == 137
    e.storage.close()


def test_node_error_falls_back_and_total_failure_is_not_missing(cfg, ex):
    """403 换另一个节点重试；全部失败记为“节点失败”，不算链上不存在；全部明确返回空才是不存在。"""
    simple(ex)
    e = make_env(cfg, ex)
    tx = next(iter(ex.chain))
    ex.rpc_fail_hosts = {"polygon.drpc.org"}
    assert e.chain.receipt(tx, use_cache=False)["transactionHash"] == tx          # 第二个节点给出了回执
    ex.rpc_fail_hosts = {"polygon.drpc.org", "polygon-bor-rpc.publicnode.com"}
    with pytest.raises(NodeFailure):
        e.chain.receipt("0x" + "9" * 64, use_cache=False)
    ex.rpc_fail_hosts = set()
    assert e.chain.receipt("0x" + "9" * 64) is None
    assert e.storage.count("raw_rpc_receipts") == 1 and e.storage.count("chain_erc20_transfers") == 1
    e.storage.close()


def test_wallet_net_and_fill_decoding(cfg, ex):
    c = simple(ex)
    e = make_env(cfg, ex)
    buy_tx = [t for t, r in ex.chain.items() if r["fills"]][0]
    net = wallet_net(e.chain.receipt(buy_tx), ex.wallet, cfg)
    assert net["cash"] == D(-5) and net["shares"] == {ex.tokens(c)[0]: D(10)} and len(net["order_fills"]) == 1
    f = net["order_fills"][0]
    assert fill_side(f) == ("BUY", ex.tokens(c)[0], D(10), D(5))
    assert role_from_fill(f, ex.wallet, {EXCHANGE_V2}) == "taker"
    assert role_from_fill({**f, "taker": OTHER}, ex.wallet, {EXCHANGE_V2}) == "maker"
    assert e.chain.cash_balance_at(ex.wallet, ex.block(T0 + 5)) == D(100)
    assert e.chain.cash_balance_at(ex.wallet, ex.block(T0) - 10) == D(0)
    e.storage.close()


def test_cash_check_finds_unlisted_transfer_and_classifies_it(cfg, ex):
    """接口没有列出的直接转入：现金余额核对定位到那笔交易，归为 ERC20_TRANSFER（不算盈亏），入账后再核对无差额。"""
    from pm_data.build.ledger import build_ledger
    simple(ex)
    hidden = ex.hidden_transfer(T0 + 5000, 250)
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    pnl_before = s["total_pnl_fifo"]
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    cash = v.cash_check()
    assert cash["status"] == "explained" and len(cash["findings"]) == 1
    f = cash["findings"][0]
    assert f["category"] == "erc20_transfer" and f["tx_hash"] == hidden and D(f["amount"]) == D(250)
    assert f["counterparty"] == OTHER and cash["recovered_rows"] == 1
    s2 = build_ledger(e.storage, e.cfg, ex.wallet, "t1")
    assert s2["total_pnl_fifo"] == pnl_before and D(s2["transfers_in"]) == D(250)
    again = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()
    assert again["status"] == "passed"
    e.storage.close()


def test_cash_check_recovers_a_fill_missing_from_the_api(cfg, ex):
    """接口漏掉的成交（回执里有本钱包的份额变动和 OrderFilled）：从回执补回并重新构建。"""
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades
    c = simple(ex)
    missing = ex.trade(T0 + 3000, c, 0, "BUY", 2, "0.5", in_api=False)
    ex.trade(T0 + 9500, c, 0, "SELL", 2, "0.9")
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["negative_positions"] == 1                       # 少了这 2 份，后面的卖出就超过了账上的份额
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    cash = v.cash_check()
    assert cash["status"] == "explained" and cash["findings"][0]["category"] == "missed_fill"
    assert cash["findings"][0]["tx_hash"] == missing
    build_fact_trades(e.storage, e.cfg, ex.wallet, "t1")
    s2 = build_ledger(e.storage, e.cfg, ex.wallet, "t1")
    assert s2["fills"] == 4 and s2["chain_fills"] == 1 and s2["negative_positions"] == 0
    row = e.storage.dicts("SELECT * FROM fact_trades WHERE source = 'chain'")[0]
    assert row["fee_basis"] == "chain" and row["recon_status"] == "verified_chain" and row["source_timestamp"] is None
    assert row["token_amount"] == D(2) and row["usdc_amount"] == D(1) and row["role"] == "taker"
    assert row["block_number"] == ex.block(T0 + 3000) and row["maker"] == ex.wallet
    assert ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()["status"] == "passed"
    e.storage.close()


def test_deposit_amount_mismatch_is_classified_as_category_three(cfg, ex):
    """充值行的金额与回执净变动不符（例如钱包内换币也被记成充值）：按接口金额入账，差额单独归类。"""
    simple(ex)
    ex.deposit(T0 + 6000, 0, api_amount=988.16)               # 接口记了 988.16 的充值，链上净变动是 0
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    cash = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()
    assert cash["status"] == "explained"
    assert [f["category"] for f in cash["findings"]] == ["deposit_withdrawal_mismatch"]
    assert D(cash["findings"][0]["amount"]) == D("-988.16")
    e.storage.close()


def test_known_api_gap_is_filled_from_chain_logs(cfg, ex):
    """官方成交接口的空洞：用 maker 字段等于本钱包的 OrderFilled 日志找出缺的成交，逐笔取回执补回。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5", exchange=EXCHANGE_V1)
    gap_ts = T0 + 500
    ex.trade(gap_ts, c, 0, "BUY", 4, "0.5", in_api=False, exchange=EXCHANGE_V1)
    ex.trade(gap_ts + 2, c, 0, "SELL", 6, "0.6", in_api=False, exchange=EXCHANGE_V1, role="maker")
    ex.trade(T0 + 900, c, 0, "SELL", 8, "0.7", exchange=EXCHANGE_V1)
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["fills"] == 2
    gaps = [{"name": "t", "start": gap_ts - 10, "end": gap_ts + 10, "from_block": ex.block(gap_ts - 10),
             "to_block": ex.block(gap_ts + 10), "exchange": "ctf_exchange_v1", "topic": "order_filled_v1"}]
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    res = v.fill_known_gaps(gaps)
    assert res["recovered"] == 2 and res["checked"] == [{"gap": "t", "recovered": 2}]
    assert v.fill_known_gaps(gaps)["recovered"] == 0                     # 再执行一次不会重复补
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["fills"] == 4 and s["chain_fills"] == 2 and s["negative_positions"] == 0
    roles = dict(e.storage.rows("SELECT side, role FROM fact_trades WHERE source = 'chain'"))
    assert roles == {"BUY": "taker", "SELL": "maker"}
    # 只按 maker 字段过滤：日志查询的第三个 topic 是本钱包，第二个是空
    logs = [p for m, p in ex.rpc_calls if m == "eth_getLogs"]
    assert logs and all(p[0]["topics"][1] is None and p[0]["topics"][2].endswith(ex.wallet[2:]) for p in logs)
    assert all(int(p[0]["toBlock"], 16) - int(p[0]["fromBlock"], 16) < 100 for p in logs)
    e.storage.close()


def test_history_node_unavailable_is_reported_not_passed(cfg, ex):
    simple(ex)
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    ex.rpc_fail_hosts = {"polygon.drpc.org", "polygon-bor-rpc.publicnode.com"}
    cash = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()
    assert cash["status"] == "unavailable"
    e.storage.close()

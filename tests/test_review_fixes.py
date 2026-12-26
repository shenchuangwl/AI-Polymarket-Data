"""几处改正过的行为，各有一个修复前会失败的测试。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import json
from decimal import Decimal as D

import duckdb
import httpx
import pytest

from pm_data import cli, dq
from pm_data.build.ledger import build_ledger
from pm_data.build.trades import build_fact_trades
from pm_data.collectors.chain import NodeFailure, decode_order_filled, fill_side, wallet_net
from pm_data.metrics import closing_metrics, sort_closings
from pm_data.reconcile import reconcile_wallet
from pm_data.verify_chain import ChainVerifier
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V1, EXCHANGE_V2, NOW, OTHER, T0, FakeExchange, cid, tok


def basic(ex: FakeExchange) -> str:
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 2000, c, 0, "SELL", 4, "0.7")
    return c


def test_still_trading_wallet_is_not_incomplete_because_of_the_last_ten_minutes(cfg, ex):
    """官方统计和持仓是实时的，三个数据流只取到“现在减 10 分钟”：这之后的成交不能算作我方缺数据。"""
    c = basic(ex)
    c2 = ex.market(2, "eth-updown-15m-1780000200", closed=False)
    ex.trade(NOW - 300, c, 0, "BUY", 3, "0.5")          # 已有的代币又买了一笔（在数据流的截止时刻之后）
    ex.trade(NOW - 200, c2, 0, "BUY", 2, "0.5")         # 全新的代币
    e = make_env(cfg, ex)
    e.data.fetch_wallet(ex.wallet, "all", end=NOW - 600, parallel=1)
    e.gamma.markets_by_conditions(list(ex.markets))
    pairing = build_fact_trades(e.storage, e.cfg, ex.wallet, "t1")
    build_ledger(e.storage, e.cfg, ex.wallet, "t1")
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)
    assert rep["counts"]["result"] != "less", rep["counts"]
    assert rep["shares"]["ours_smaller"] == [] and rep["shares"]["only_official"] == []
    assert rep["shares"]["stale"] == 2
    # 不算缺数据，但笔数也就没有比过：现金余额核对通过之后才算完整
    assert rep["status"] == "pending_cash_check" and not rep["complete"] and len(rep["problems"]) == 1, rep["problems"]
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, {"status": "passed"})
    assert rep["status"] == "complete" and rep["complete"] and rep["problems"] == [], rep["problems"]
    e.storage.close()


def test_cash_groups_keep_cash_from_rows_without_a_transaction_hash(cfg, ex):
    """现金累计不能漏掉没有交易哈希的行（推断出来的拆分）：推断正确时核对通过。"""
    c = ex.market(1, "btc-updown-15m-1780000200", prices=("0", "1"))
    ex.deposit(T0 + 1, 100)
    ex.split(T0 + 40, c, 5, in_api=False)               # 链上真实发生、接口没有列出的拆分
    ex.trade(T0 + 50, c, 0, "SELL", 5, "0.6", role="maker")
    ex.redeem(T0 + 900, c, 1, 5, 5)
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["inferred_splits"] == 1 and s["negative_positions"] == 0
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    groups = v._groups(ex.wallet)
    assert [g["cum"] for g in groups] == [D(100), D(98), D(103)]       # 100 −5（推断的拆分）+3 +5
    assert v.cash_check(recover=False)["status"] == "passed"
    e.storage.close()


def test_wrong_split_inference_is_caught_by_the_cash_check(cfg, ex):
    """份额其实是转入的（不是拆分）：推断出来的拆分多扣了现金，现金余额核对要能发现。"""
    c = ex.market(1, "btc-updown-15m-1780000200", prices=("0", "1"))
    ex.deposit(T0 + 1, 100)
    ex.token_transfer_in(T0 + 30, c, 0, 5)
    ex.token_transfer_in(T0 + 31, c, 1, 5)
    ex.trade(T0 + 50, c, 0, "SELL", 5, "0.6", role="maker")
    ex.redeem(T0 + 900, c, 1, 5, 5)
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["inferred_splits"] == 1
    cash = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check(recover=False)
    assert cash["status"] != "passed"
    e.storage.close()


def test_window_runs_do_not_infer_splits(cfg, ex):
    c = ex.market(1, "btc-updown-15m-1780000200", prices=("0", "1"))
    ex.trade(T0 + 10, c, 0, "BUY", 5, "0.5")
    ex.trade(T0 + 20, c, 1, "BUY", 5, "0.4")
    ex.merge(T0 + 5000, c, 5)                             # 窗口之前买的两侧，在窗口内合并
    e = make_env(cfg, ex)
    e.data.fetch_wallet(ex.wallet, T0 + 1000, end=NOW, parallel=1)
    e.gamma.markets_by_conditions(list(ex.markets))
    build_fact_trades(e.storage, e.cfg, ex.wallet, "t1")
    s = build_ledger(e.storage, e.cfg, ex.wallet, "t1", window_only=True)
    assert s["inferred_splits"] == 0 and s["negative_positions"] == 2
    e.storage.close()


def test_closings_have_a_total_order_so_ties_do_not_change_the_drawdown():
    """同一秒、同一交易、同一市场的多次平仓盈亏不同：输入顺序不能影响回撤。"""
    def c(pnl, kind="SELL"):
        return {"ts": 5, "tx_hash": "0xa", "condition_id": "m", "kind": kind, "pnl_fifo": D(pnl), "qty": D(1)}
    a = [{"ts": 1, "tx_hash": "0x1", "condition_id": "m", "kind": "SELL", "pnl_fifo": D(1600), "qty": D(1)},
         c(-300), c(400), c(-100)]
    b = [a[0], a[3], a[2], a[1]]
    assert [r["pnl_fifo"] for r in sort_closings(a)] == [r["pnl_fifo"] for r in sort_closings(b)]
    assert closing_metrics(a, D(1000)) == closing_metrics(b, D(1000))


def test_official_error_needs_a_flat_position_or_a_confirmed_settlement(cfg, ex):
    """我方现金和份额与链上一致，但剩余份额的估值与官方不同：不能直接判官方有误。"""
    c = ex.market(1, "btc-updown-15m-1780000200", prices=("0", "1"))     # 我方元数据：Up 输了
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5")                            # 一直没有赎回
    ex.official_overrides[ex.tokens(c)[0]] = D("5")                      # 官方说这个持仓 +5
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    assert v.explain_market(c, [c], False, D(-5))["verdict"] == "unexplained"
    v.tokens_fn = lambda condition: [{"token_id": t, "resolved": True, "final_price": p}
                                     for t, p in zip(ex.tokens(c), (0, 1))]
    assert v.explain_market(c, [c], False, D(-5))["verdict"] == "official_error"     # 结算价经另一个接口确认
    v.tokens_fn = lambda condition: [{"token_id": t, "resolved": True, "final_price": p}
                                     for t, p in zip(ex.tokens(c), (1, 0))]
    assert v.explain_market(c, [c], False, D(-5))["verdict"] == "unexplained"        # 另一个接口说的不一样
    e.storage.close()


def test_storage_query_errors_are_raised_not_turned_into_empty_results(cfg, ex):
    e = make_env(cfg, ex)
    with pytest.raises(duckdb.Error):
        e.storage.rows("SELECT * FROM table_that_does_not_exist")
    with pytest.raises(duckdb.Error):
        e.storage.execute("SELECT CAST('x' AS INTEGER) FROM range(3)")
    assert e.storage.execute("CREATE TEMP TABLE _t AS SELECT 1 AS a") is not None
    e.storage.close()


def test_many_unlisted_transfers_are_all_located_not_waved_through(cfg, ex):
    """差额很多处，但不是佣金：不能记为 not_applicable 了事，要继续逐处定位。"""
    basic(ex)
    hidden = [ex.hidden_transfer(T0 + 3000 + i * 500, 7 + i) for i in range(14)]
    for i in range(30):
        ex.reward(T0 + 2900 + i * 250, "0.01")            # 让时间轴上有足够多的活动组
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    cash = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()
    assert cash["status"] == "explained", (cash["status"], cash.get("note"))
    assert sorted(f["tx_hash"] for f in cash["findings"]) == sorted(hidden)
    assert e.storage.count("chain_extra_events", "kind = 'ERC20_TRANSFER'") == 14
    e.storage.close()


def test_recovered_rows_are_not_duplicated_when_recovery_runs_twice(cfg, ex):
    basic(ex)
    ex.hidden_transfer(T0 + 5000, 250)
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    for _ in range(2):                                    # 第一次写入后还没来得及重建就又核对了一次
        ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()
    assert e.storage.count("chain_extra_events") == 1
    e.storage.close()


def test_recovered_fill_with_unknown_market_still_reaches_the_ledger(cfg, ex):
    c = basic(ex)
    c2 = ex.market(2, "eth-updown-15m-1780000200")
    ex.trade(T0 + 3000, c2, 0, "BUY", 2, "0.5", in_api=False)      # 这个市场接口里完全没有
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["chain_fills"] == 1 and s["fills"] == 3
    assert e.storage.count("ledger_full", "token_id = ?", [ex.tokens(c2)[0]]) == 1
    assert ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()["status"] == "passed"
    e.storage.close()


def test_empty_logs_from_a_fallback_node_after_an_error_are_a_node_failure(cfg, ex):
    """第一个节点报错、第二个节点返回空日志（它可能只支持近期区块）：不能当成“没有日志”。"""
    basic(ex)
    e = make_env(cfg, ex)
    ex.rpc_fail_hosts = {"polygon.drpc.org"}
    with pytest.raises(NodeFailure):
        e.chain.get_logs("0x" + "1" * 40, ["0x" + "2" * 64], 1, 50)
    ex.rpc_fail_hosts = set()
    assert e.chain.get_logs("0x" + "1" * 40, ["0x" + "2" * 64], 1, 50) == []
    e.storage.close()


def test_v2_order_filled_layout_is_decoded_for_buys_and_sells(cfg, ex):
    """V2 合约的 OrderFilled 字段是 side, tokenId, makerAmountFilled, takerAmountFilled, …，与 V1 不同。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    buy = ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5")
    sell = ex.trade(T0 + 20, c, 0, "SELL", 4, "0.7")
    old = ex.trade(T0 + 30, c, 1, "SELL", 2, "0.3", exchange=EXCHANGE_V1)
    e = make_env(cfg, ex)
    token0, token1 = ex.tokens(c)
    got = {}
    for name, tx in (("buy", buy), ("sell", sell), ("old", old)):
        net = wallet_net(e.chain.receipt(tx), ex.wallet, cfg)
        got[name] = fill_side(net["order_fills"][0])
    assert got["buy"] == ("BUY", token0, D(10), D(5))
    assert got["sell"] == ("SELL", token0, D(4), D("2.8"))
    assert got["old"] == ("SELL", token1, D(2), D("0.6"))
    e.storage.close()


def test_lowercase_proxy_variables_are_redacted_and_truncation_happens_after_redaction(monkeypatch):
    from pm_data.log import redact
    secret = "http://user:" + "p4ssw0rdp4ssw0rd" + "@proxy.example.invalid:8080"
    monkeypatch.setenv("https_proxy", secret)
    assert "p4ssw0rd" not in redact(f"ProxyError via {secret}")


def test_export_and_verify_refuse_incomplete_data(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 20, c, 0, "BUY", 5, "0.5")
    ex.trades.pop()
    real = cli.ApiClient
    monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(cfg, transport=httpx.MockTransport(ex.handler),
                                                                 sleep=lambda s: None, **kw))
    monkeypatch.setattr("pm_data.incremental.now_unix", lambda: NOW)
    monkeypatch.setattr("pm_data.collectors.data_api.now_unix", lambda: NOW)
    data = str(tmp_path / "d")
    assert cli.main(["--data-dir", data, "-q", "fetch", ex.wallet]) == 0
    assert cli.main(["--data-dir", data, "-q", "markets", ex.wallet]) == 0
    assert cli.main(["--data-dir", data, "-q", "build", ex.wallet, "--offline"]) == 4
    capsys.readouterr()
    assert cli.main(["--data-dir", data, "-q", "export", ex.wallet]) == 4
    assert "数据不完整" in capsys.readouterr().out
    qc = (tmp_path / "d" / "reports" / ex.wallet / "stage_c_qc_report.md").read_text(encoding="utf-8")
    assert "数据不完整" in qc and "成交盈亏合计" not in qc
    assert cli.main(["--data-dir", data, "-q", "verify-chain", ex.wallet, "--sample", "0"]) == 4


def test_official_undercount_needs_a_passed_or_explained_cash_check(cfg, ex):
    basic(ex)
    ex.stats_trade_count = 1                              # 官方比我方少
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, None)["status"] == "pending_cash_check"
    assert dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, {"status": "not_applicable"})["status"] == \
        "pending_cash_check"
    assert dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, {"status": "passed"})["status"] == \
        "official_undercount"
    e.storage.close()


def test_positions_page_staged_twice_is_deduplicated_at_the_swap(cfg, ex):
    c = ex.market(1, "btc-updown-15m-1780000200")
    c2 = ex.market(2, "eth-updown-15m-1780000200")
    for i, m in enumerate((c, c2)):
        ex.trade(T0 + 10 + i, m, 0, "BUY", 5, "0.5")
        ex.trade(T0 + 20 + i, m, 1, "BUY", 5, "0.4")
    e = make_env(cfg, ex)
    e.data.page_size = 2
    it = e.data.iter_pages("/v2/positions", {"user": ex.wallet, "status": "OPEN"}, "data_positions", resume=True,
                           checkpoint={"_snapshot": "s1"})
    page = next(it)                                        # 第一页取到并进了暂存，但还没记断点就中断了
    from pm_data.collectors.data_api import normalize_position
    e.storage.insert_rows("api_positions", [{**normalize_position(p, "OPEN"), "wallet": ex.wallet,
                                             "status_query": "_staging_OPEN", "ingest_run_id": "s1"}
                                            for p in page.items])
    it.close()
    rows = e.data.positions(ex.wallet, "OPEN", snapshot="s1")
    assert len(rows) == 4 == e.storage.count("api_positions", "status_query = 'OPEN'")
    e.storage.close()


def test_unknown_fee_fills_are_resolved_from_receipts_and_survive_a_rebuild(cfg, ex):
    """旧合约上其他类别的吃单卖出：手续费两个接口都不显示。取回执，用实收现金倒推，重新构建后仍然保留。"""
    from pm_data.config import iso_unix
    legacy = iso_unix("2026-04-01T00:00:00Z")
    c = ex.market(1, "will-team-a-win", feeType="sports_fees_v2")
    ex.deposit(legacy - 100, 100)
    ex.trade(legacy - 50, c, 0, "BUY", 10, "0.4", role="maker", exchange=EXCHANGE_V1)
    ex.trade(legacy, c, 0, "SELL", 10, "0.5", chain_cash="4.925", exchange=EXCHANGE_V1)     # 实收少了 0.075
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert pairing["fee_unknown"] == 1 and D(s["total_pnl_fifo"]) == D("1.0")               # 还没扣手续费：偏高
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)
    assert rep["status"] == "incomplete" and "手续费" in "".join(rep["problems"])
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    assert v.resolve_unknown_fees()["resolved"] == 1
    for _ in range(2):                                                                      # 重建两次结果不变
        out, pairing, s = run_pipeline(e, ex.wallet)
        row = e.storage.dicts("SELECT * FROM fact_trades WHERE side = 'SELL'")[0]
        assert row["fee_basis"] == "chain" and row["fee_usdc"] == D("0.075") and row["usdc_amount"] == D("4.925")
        assert pairing["fee_unknown"] == 0 and D(s["total_pnl_fifo"]) == D("0.925")
    assert ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()["status"] == "passed"
    assert dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)["status"] == "complete"
    e.storage.close()


def test_conversion_is_booked_from_the_receipt(cfg, ex):
    """多结果市场的转换：按回执的净转账记现金和份额；换出份额的成本（先减去返还的现金）平均分给得到的代币；
    得到的代币可以属于钱包从没交易过的市场。"""
    ev = [{"id": "77", "slug": "who-wins"}]
    a = ex.market(1, "who-wins-a", prices=("0", "1"), negRisk=True, events=ev)
    b = ex.market(2, "who-wins-b", prices=("0", "1"), negRisk=True, events=ev)
    c = ex.market(3, "who-wins-c", prices=("1", "0"), negRisk=True, events=ev)     # 钱包从没在 c 上成交
    no_a, no_b, yes_c = ex.tokens(a)[1], ex.tokens(b)[1], ex.tokens(c)[0]
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, a, 1, "BUY", 10, "0.7")                # 7
    ex.trade(T0 + 20, b, 1, "BUY", 10, "0.6")                # 6
    ex.conversion(T0 + 30, cid(900), "who-wins", {no_a: -10, no_b: -10, yes_c: 10}, cash=10)
    ex.redeem(T0 + 900, c, 0, 10, 10)                         # c 的“是”赢了
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["unknown_events"] == 1                           # 还没取回执：转换没有入账
    assert e.storage.count("anomalies_full", "kind = 'conversion_unresolved'") == 1
    assert dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)["status"] == "incomplete"
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    res = v.resolve_conversions(lambda slug: e.gamma._store([m for m in ex.markets.values()
                                                             if m["events"][0]["slug"] == slug]))
    assert res["resolved"] == 1 and res["events"] == 1
    assert e.storage.count("chain_extra_events", "kind = 'CONVERSION_LEG'") == 3
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert s["conversions"] == 1 and s["unknown_events"] == 0 and s["negative_positions"] == 0
    assert s["self_check_passed"], s["self_checks"]
    # 花 13，转换返还 10（成本剩 3，全部记在得到的 10 份“是”上），赎回得 10 -> 盈亏 7
    assert D(s["total_pnl_fifo"]) == D(7) == D(s["total_pnl_avg"])
    assert e.storage.one("SELECT net_position FROM pnl_decomposition WHERE token_id = ?", [yes_c]) == D(0)
    assert e.storage.one("SELECT condition_id FROM pnl_decomposition WHERE token_id = ?", [yes_c]) == c
    assert ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()["status"] == "passed"
    e.storage.close()


def test_api_gap_status_keeps_results_usable_but_listed(cfg, ex):
    """缺的部分已经全部定位、但补不回来：照常计算，状态写明 api_gap，对账时涉及的市场单独列出。"""
    from pm_data.storage import utcnow_naive
    c = basic(ex)
    ex.stats_trade_count = 3                                  # 官方多 1 笔（落在补不回来的缺口里）
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, {"status": "api_gap"})["status"] == "incomplete"
    e.storage.insert_rows("api_gaps", [{"wallet": ex.wallet, "condition_id": c, "token_id": ex.tokens(c)[0],
                                        "missing_shares": D(2), "detail": "取不到回执", "found_at_utc": utcnow_naive()}])
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, {"status": "api_gap"})
    assert rep["status"] == "api_gap" and cli.usable(rep) and rep["shares"]["in_api_gap"] == 1
    ex.official_overrides[ex.tokens(c)[0]] = D(50)
    e.data.positions(ex.wallet, "OPEN")
    rec = reconcile_wallet(e.storage, e.cfg, ex.wallet)
    assert rec["api_gap_markets"] == 1 and rec["in_scope"]["markets"] == 0
    e.storage.close()


class _ScreenApp:
    """筛选函数需要的最小上下文。"""
    def __init__(self, e):
        self.cfg, self.storage, self.client, self.data, self.gamma, self.chain = \
            e.cfg, e.storage, e.client, e.data, e.gamma, e.chain


def test_quick_screen_reads_positions_only_when_they_can_change_the_outcome(cfg, ex):
    """快速筛：v2 用官方统计和每日曲线就够了，不读持仓；短周期预设要读持仓，但成交超过规模上限的钱包
    （反正不会拉全量）不去翻它的上百页持仓：改走近期口径，只发一次官方每日曲线的请求。"""
    from pm_data.screening import quick_screen
    c = ex.market(1, "btc-updown-5m-1780000200")
    ex.deposit(T0 + 1, 100)
    for i in range(12):
        ex.trade(T0 + 10 + i, c, 0, "BUY", 1, "0.5")
    e = make_env(cfg, ex)
    app = _ScreenApp(e)
    presets = e.cfg.get("screen.presets")
    ex.calls.clear()
    r = quick_screen(app, ex.wallet, "v2", presets["v2"], None, None)
    assert not [p for p, q in ex.calls if p == "/v2/positions"]
    assert r["status"] == "rejected" and "too_few_trades" in r["reason_codes"]
    ex.calls.clear()
    r = quick_screen(app, ex.wallet, "crypto5m", presets["crypto5m"], None, None)
    assert [p for p, q in ex.calls if p == "/v2/positions"]              # 短周期预设要按市场算窗口内盈利
    assert r["status"] == "rejected" and "profit_below_min" in r["reason_codes"] and r["tf_markets"] == 1
    small = e.cfg.with_overrides({"screen.max_fills_full": 5})           # 把规模上限调到比它的 12 笔还小
    app.cfg = small
    ex.calls.clear()
    r = quick_screen(app, ex.wallet, "crypto5m", small.get("screen.presets")["crypto5m"], None, None)
    assert not [p for p, q in ex.calls if p == "/v2/positions"]
    # 原来在这里直接标 needs_review / too_large_for_full_history；现在改走近期口径：
    # 这个钱包最近 30 天没有成交，所以是 rejected / no_trades_in_recent_window
    assert r["status"] == "rejected" and r["reason_codes"] == ["no_trades_in_recent_window"]
    assert r["basis"] == "recent_30d" and [q["interval"] for p, q in ex.calls if p == "/v2/user-pnl"] == ["1m"]
    e.storage.close()


def test_last_trade_window_marks_only_idle_wallets_as_stopped(cfg, ex, monkeypatch):
    """--as-of last-trade：最后一次成交在几天以前才算“已停止交易”；今天还在成交的钱包不能这样标。"""
    from types import SimpleNamespace

    import pm_data.screening as screening
    c = ex.market(1, "btc-updown-5m-1780000200")
    ex.trade(T0 + 10, c, 0, "BUY", 5, "0.5")
    e = make_env(cfg, ex)
    app = SimpleNamespace(cfg=cfg, data=e.data, client=e.client, storage=e.storage)
    last = T0 + 10
    day_end = (last // 86400 + 1) * 86400 - 1
    monkeypatch.setattr(screening, "now_unix", lambda: last + 3600)            # 一小时前还在成交
    assert screening.resolve_as_of(app, ex.wallet, "last-trade") == (day_end, False, last)
    monkeypatch.setattr(screening, "now_unix", lambda: last + 30 * 86400)      # 一个月没有成交
    assert screening.resolve_as_of(app, ex.wallet, "last-trade") == (day_end, True, last)
    assert int(cfg.get("screen.stopped_after_days")) == 7
    e.storage.close()


def test_screen_purges_each_wallet_before_fetching_the_next(monkeypatch, tmp_path, cfg, ex):
    """筛选第二步：每算完一个钱包就删掉它的原始响应和明细表，再拉下一个（核心方案 D-7）；
    查“疑似同一人”要用的充值、提现交易哈希在删除之前先取出来。原来是整轮结束后才一起删，磁盘会被占满。"""
    import pm_data.cli as cli
    import pm_data.screening as screening
    from tests.test_cli_misc import patched_cli
    a, b = "0x" + "a1" * 20, "0x" + "b2" * 20
    cand = tmp_path / "c.txt"
    cand.write_text(f"{a}\n{b}\n", encoding="utf-8")
    calls: list[tuple] = []
    seen_by_entity_check: list = []

    def quick(app, w, *rest):
        return {"wallet": w, "status": "passed_quick", "stage": "quick", "reason_codes": [], "trade_count": 10,
                "window_profit": D(2 if w == a else 1)}

    def full(app, w, preset_name, preset, q):
        calls.append(("full", w))
        return {**q, "stage": "full", "status": "rejected", "reason_codes": ["win_rate_below_min"]}

    monkeypatch.setattr(screening, "quick_screen", quick)
    monkeypatch.setattr(screening, "full_metrics", full)
    monkeypatch.setattr(screening, "entity_txs",
                        lambda app, w, max_txs=8: calls.append(("txs", w)) or [f"0xtx{w[-2:]}"], raising=False)
    monkeypatch.setattr(screening, "purge_wallet", lambda app, w, keep_raw: calls.append(("purge", w)))
    monkeypatch.setattr(screening, "entity_groups",
                        lambda app, results: seen_by_entity_check.extend(
                            (r["wallet"], r.get("_entity_txs")) for r in results) or {})
    patched_cli(monkeypatch, ex)
    data = tmp_path / "d"
    assert cli.main(["--data-dir", str(data), "-q", "screen", "--candidates", str(cand)]) == 0
    assert calls == [("full", a), ("txs", a), ("purge", a), ("full", b), ("txs", b), ("purge", b)]
    assert seen_by_entity_check == [(a, ["0xtxa1"]), (b, ["0xtxb2"])]            # 删除之后仍然查得了
    saved = json.loads(next((data / "screening").glob("*/screening.json")).read_text(encoding="utf-8"))
    assert "_entity_txs" not in json.dumps(saved)                                  # 内部字段不写进输出

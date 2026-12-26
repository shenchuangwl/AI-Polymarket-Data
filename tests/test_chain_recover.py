"""链上重建（chain-recover）：事件解码、按交易重建、分类、盈亏、四步校验、输出文件和退出码。
SYNTHETIC TEST FIXTURE（节点地址、钱包和金额都是编造的）。"""
from __future__ import annotations

import csv
import hashlib
import json
from decimal import Decimal as D

import httpx
import pytest

from pm_data import chain_recover as cr
from pm_data import cli
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import (BLOCK0, EXCHANGE_V2, MAKERS, NOW, OTHER, REDEEMER, REWARDER, T0, T_REDEEMED, ZERO,
                                    FakeExchange)

NODE_A, NODE_B = "https://node-a.invalid", "https://node-b.invalid"
LO = BLOCK0 - 100


def rc_cfg(cfg, **over):
    """两个编造的扫描节点；起点放在假交易所的第一个区块之前；返佣的付款地址写进配置。"""
    return cfg.with_overrides({"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 2000000},
                                                         {"url": NODE_B, "max_span": 100}],
                               "chain.logs_scan.start_block": LO, "chain.logs_scan.confirmations": 0,
                               "chain.recover.reward_senders": {REWARDER: "TAKER_REBATE"}, **over})


def effects(ex: FakeExchange, cfg, logs: list[dict] | None = None) -> dict[str, dict]:
    ctx = cr.make_ctx(cfg, ex.wallet)
    norm = [cr.normalize_log(lg) for lg in (ex.wallet_logs() if logs is None else logs)]
    return {e["tx_hash"]: e for e in cr.tx_effects(norm, ctx)}


def rows_of(ex: FakeExchange, cfg, meta: dict | None = None) -> list[dict]:
    ctx = cr.make_ctx(cfg, ex.wallet)
    effs = cr.tx_effects([cr.normalize_log(lg) for lg in ex.wallet_logs()], ctx)
    return cr.build_rows(effs, ctx, meta or {})


# ============================================================================ STEP 2：解码
def test_decode_log_recognises_each_event_kind(cfg, ex):
    c = ex.market(1, "btc-updown-5m-1780000200")
    ex.approval(T0)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.redeem(T0 + 900, c, 0, 10, 10)
    ctx = cr.make_ctx(rc_cfg(cfg), ex.wallet)
    kinds = [cr.decode_log(cr.normalize_log(lg), ctx) for lg in ex.all_logs()]
    assert [k["kind"] for k in kinds] == ["approval", "approval_for_all", "erc20_transfer", "erc1155_single",
                                          "order_filled", "erc1155_batch", "erc20_transfer", "other:" + T_REDEEMED]
    cash, single, fill, batch, mint = kinds[2:7]
    assert cash["cash"] and cash["from"] == ex.wallet and cash["to"] == EXCHANGE_V2 and cash["amount"] == D("5.05")
    assert single["share"] and single["to"] == ex.wallet and single["items"] == [(ex.tokens(c)[0], D(10))]
    f = fill["fill"]
    assert f["maker"] == ex.wallet and f["side"] == "BUY" and f["shares"] == D(10) and f["cash"] == D(5)
    assert f["fee"] == D("0.05")                               # V2 的日志带手续费
    assert batch["from"] == ex.wallet and batch["to"] == REDEEMER
    assert batch["items"] == [(ex.tokens(c)[0], D(10)), (ex.tokens(c)[1], D(0))]      # 输的一侧也列出，数量是 0
    assert mint["from"] == ZERO and mint["amount"] == D(10)
    unknown = cr.decode_log({"tx_hash": "0x1", "block_number": 1, "tx_index": 0, "log_index": 0, "block_ts": 1,
                             "address": "0x" + "9" * 40, "topics": ["0x" + "7" * 64], "data": "0x"}, ctx)
    assert unknown["kind"] == "other:0x" + "7" * 64             # 不认识的事件保留原文，类型标 other:<topic0>


# ============================================================================ STEP 3：分类与重建
def test_every_activity_kind_is_classified_from_the_wallets_net_changes(cfg, ex):
    c = ex.market(1, "btc-updown-5m-1780000200")
    c2 = ex.market(2, "eth-updown-5m-1780000200", prices=("1", "0"))
    tx = {
        "approval": ex.approval(T0),
        "deposit": ex.deposit(T0 + 1, 100),
        "buy": ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5", usdc="5.05"),
        "sell": ex.trade(T0 + 900, c, 0, "SELL", 4, "0.7", usdc="2.75"),
        "split": ex.split(T0 + 1500, c, 5),
        "merge": ex.merge(T0 + 2100, c, 2),
        "buy_loser": ex.trade(T0 + 2500, c2, 1, "BUY", 3, "0.2"),
        "redeem": ex.redeem(T0 + 9000, c, 0, 9, 9),             # 赢的一侧 9 份；输的一侧在日志里数量是 0
        "redeem_other_side": ex.redeem(T0 + 9020, c, 0, 0, 0, burn_other=3),     # 只烧掉输的一侧：份额转出，现金 0
        "redeem_loser": ex.redeem(T0 + 9050, c2, 1, 3, 0),
        "redeem_nothing": ex.redeem_nothing(T0 + 9100, c),       # 数量为 0 的赎回调用
        "reward": ex.reward(T0 + 9500, 1.5),
        "withdraw": ex.withdraw(T0 + 9900, 50),
        "transfer_in": ex.token_transfer_in(T0 + 9950, c2, 0, 2),
    }
    eff = effects(ex, rc_cfg(cfg))
    got = {name: eff[h]["type"] for name, h in tx.items()}
    assert got == {"approval": "NOOP", "deposit": "DEPOSIT", "buy": "BUY", "sell": "SELL", "split": "SPLIT",
                   "merge": "MERGE", "buy_loser": "BUY", "redeem": "REDEEM", "redeem_other_side": "REDEEM",
                   "redeem_loser": "REDEEM", "redeem_nothing": "NOOP", "reward": "REWARD",
                   "withdraw": "WITHDRAWAL", "transfer_in": "TRANSFER_IN"}
    t0, t1 = ex.tokens(c)
    assert eff[tx["buy"]]["cash"] == D("-5.05") and eff[tx["buy"]]["shares"] == {t0: D(10)}
    assert eff[tx["sell"]]["cash"] == D("2.75") and eff[tx["sell"]]["shares"] == {t0: D(-4)}
    assert eff[tx["split"]]["cash"] == D(-5) and eff[tx["split"]]["shares"] == {t0: D(5), t1: D(5)}
    assert eff[tx["merge"]]["cash"] == D(2) and eff[tx["merge"]]["shares"] == {t0: D(-2), t1: D(-2)}
    assert eff[tx["redeem"]]["cash"] == D(9) and eff[tx["redeem"]]["shares"] == {t0: D(-9)}
    assert eff[tx["redeem_loser"]]["cash"] == 0 and eff[tx["redeem_loser"]]["shares"] == {ex.tokens(c2)[1]: D(-3)}
    assert eff[tx["redeem_nothing"]]["cash"] == 0 and eff[tx["redeem_nothing"]]["shares"] == {}
    # 返佣只能靠付款地址认出来：地址不在配置里时，链上只能把它记成充值
    plain = effects(ex, rc_cfg(cfg, **{"chain.recover.reward_senders": []}))
    assert plain[tx["reward"]]["type"] == "DEPOSIT"
    # 成交表：NOOP 不进表；一笔交易涉及多个代币时每个代币一行
    rows = rows_of(ex, rc_cfg(cfg))
    assert {r["tx_hash"] for r in rows} == {h for n, h in tx.items() if n not in ("approval", "redeem_nothing")}
    by = {(r["tx_hash"], r["token_id"]): r for r in rows}
    buy = by[(tx["buy"], t0)]
    assert (buy["type"], buy["shares"], buy["usdc"], buy["price"], buy["fee_usdc"], buy["role"]) == \
        ("BUY", D(10), D("-5.05"), D("0.505"), D("0.05"), "taker")
    assert buy["source"] == "chain" and buy["block_number"] == ex.block(T0 + 10) and buy["wallet"] == ex.wallet
    assert buy["timestamp_utc"] == "2026-05-28 20:26:50"
    sell = by[(tx["sell"], t0)]
    assert (sell["type"], sell["shares"], sell["usdc"], sell["fee_usdc"]) == ("SELL", D(-4), D("2.75"), D("0.05"))
    assert [(r["type"], r["shares"], r["usdc"]) for r in rows if r["tx_hash"] == tx["split"]] == \
        [("SPLIT", D(5), D("-2.5")), ("SPLIT", D(5), D("-2.5"))]
    assert [(r["type"], r["shares"], r["usdc"]) for r in rows if r["tx_hash"] == tx["merge"]] == \
        [("MERGE", D(-2), D(1)), ("MERGE", D(-2), D(1))]
    dep = by[(tx["deposit"], None)]
    assert (dep["type"], dep["shares"], dep["usdc"], dep["counterparty"]) == ("DEPOSIT", D(0), D(100), OTHER)
    assert by[(tx["withdraw"], None)]["usdc"] == D(-50) and by[(tx["reward"], None)]["type"] == "REWARD"
    assert by[(tx["transfer_in"], ex.tokens(c2)[0])]["usdc"] == 0
    # 成交表自己就能验算：现金列合计 = 全部交易的现金净额，份额列按代币合计 = 净持仓
    assert sum(r["usdc"] for r in rows) == sum(e["cash"] for e in eff.values()) == D("100") - D("5.05") + D("2.75") \
        - 5 + 2 - D("0.6") + 9 + D("1.5") - 50
    assert sum(r["shares"] for r in rows if r["token_id"] == t0) == D(10) - 4 + 5 - 2 - 9 == 0


def test_redeem_with_equal_amounts_on_both_sides_is_a_redeem_not_a_merge(cfg, ex):
    """两侧数量相同的赎回与合并，净变化一模一样：份额转给赎回合约的才是赎回。"""
    c = ex.market(1, "btc-updown-5m-1780000200")
    ex.split(T0 + 10, c, 5)
    red = ex.redeem(T0 + 900, c, 0, 5, 5, burn_other=5)
    eff = effects(ex, rc_cfg(cfg))
    assert eff[red]["type"] == "REDEEM" and eff[red]["shares"] == {t: D(-5) for t in ex.tokens(c)}
    # 现金按结算价分给各个代币：赢的一侧拿全部，输的一侧是 0
    t0, t1 = ex.tokens(c)
    meta = {t0: {"final_price": D(1)}, t1: {"final_price": D(0)}}
    rows = [r for r in rows_of(ex, rc_cfg(cfg), meta) if r["tx_hash"] == red]
    assert {r["token_id"]: (r["shares"], r["usdc"]) for r in rows} == {t0: (D(-5), D(5)), t1: (D(-5), D(0))}


def test_one_taker_order_filling_several_resting_orders_is_one_trade_at_the_average_price(cfg, ex):
    c = ex.market(1, "btc-updown-5m-1780000200")
    tx = ex.sweep(T0 + 10, c, 0, "BUY", [(5, "0.31"), (2, "0.30"), (3, "0.32")])
    eff = effects(ex, rc_cfg(cfg))[tx]
    assert eff["type"] == "BUY" and len(eff["own_fills"]) == 1 and len(eff["other_fills"]) == 3
    rows = rows_of(ex, rc_cfg(cfg))
    assert len(rows) == 1
    r = rows[0]
    assert (r["type"], r["shares"], r["usdc"], r["price"], r["role"]) == ("BUY", D(10), D("-3.11"), D("0.311"), "taker")
    assert r["counterparty"] is None                          # 对手方不止一个：留空
    # 一个对手方时写出它
    ex2 = FakeExchange()
    c2 = ex2.market(1, "btc-updown-5m-1780000200")
    ex2.sweep(T0 + 10, c2, 0, "SELL", [(4, "0.6")], fee="0.02")
    r2 = rows_of(ex2, rc_cfg(cfg))[0]
    assert (r2["type"], r2["shares"], r2["usdc"], r2["price"], r2["fee_usdc"]) == \
        ("SELL", D(-4), D("2.38"), D("0.595"), D("0.02"))
    assert r2["counterparty"] == MAKERS[0]


def test_two_of_the_wallets_resting_orders_filled_in_one_transaction_are_one_logical_trade(cfg, ex):
    """挂单方：同一笔交易里本钱包的两个挂单都成交了。链上是两条 OrderFilled，逻辑交易算一笔。"""
    c = ex.market(1, "btc-updown-5m-1780000200")
    tx = ex.trade(T0 + 10, c, 0, "BUY", 4, "0.40", role="maker")
    ex.trade(T0 + 10, c, 0, "BUY", 6, "0.45", role="maker", tx=tx)
    eff = effects(ex, rc_cfg(cfg))[tx]
    assert len(eff["own_fills"]) == 2
    rows = rows_of(ex, rc_cfg(cfg))
    assert len(rows) == 1
    r = rows[0]
    assert (r["type"], r["shares"], r["usdc"], r["price"], r["role"], r["counterparty"]) == \
        ("BUY", D(10), D("-4.3"), D("0.43"), "maker", OTHER)


def test_fifo_pnl_follows_chain_order_and_values_unredeemed_holdings(cfg, ex):
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    c2 = ex.market(2, "eth-updown-5m-1780000200", closed=False, prices=("0.5", "0.5"))
    t0, t1 = ex.tokens(c)
    u0 = ex.tokens(c2)[0]
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.trade(T0 + 20, c, 1, "BUY", 8, "0.25")                 # 输的一侧，从不赎回
    sell = ex.trade(T0 + 30, c, 0, "SELL", 4, "0.7", usdc="2.75")
    red = ex.redeem(T0 + 900, c, 0, 5, 5)                     # 还剩 1 份赢的没有赎回
    ex.trade(T0 + 950, c2, 0, "BUY", 2, "0.4")                # 还没结算的持仓
    ctx = cr.make_ctx(rc_cfg(cfg), ex.wallet)
    meta = {t0: {"final_price": D(1), "resolved": True, "condition_id": c},
            t1: {"final_price": D(0), "resolved": True, "condition_id": c},
            u0: {"final_price": None, "resolved": False, "condition_id": c2}}
    rows = cr.build_rows(cr.tx_effects([cr.normalize_log(lg) for lg in ex.wallet_logs()], ctx), ctx, meta)
    pnl = cr.compute_pnl(rows, meta, marks={u0: (D("0.55"), "test", None)})
    by = {(r["tx_hash"], r["token_id"]): r for r in rows}
    assert by[(sell, t0)]["realized_pnl_fifo"] == D("0.73") and by[(sell, t0)]["position_after"] == D(6)
    assert by[(red, t0)]["realized_pnl_fifo"] == D("2.475") and by[(red, t0)]["position_after"] == D(1)
    assert pnl["realized"] == D("3.205")
    # 已结算未赎回：赢的 1 份值 1（成本 0.505），输的 8 份值 0（成本 2）
    assert pnl["settled_unredeemed"] == D("0.495") - D(2)
    assert pnl["unrealized"] == D("0.3") and pnl["total"] == D("3.205") + D("0.495") - 2 + D("0.3")
    assert pnl["holdings_value"] == D(1) + D("1.1") and pnl["negative_positions"] == 0
    assert pnl["by_token"][t1]["status"] == "resolved_unredeemed" and pnl["by_token"][u0]["status"] == "open"
    # 没有价格的未结算持仓：标出来，不用 0.5 之类的默认值
    blind = cr.compute_pnl(cr.build_rows(cr.tx_effects([cr.normalize_log(lg) for lg in ex.wallet_logs()], ctx), ctx,
                                         meta), meta, marks={})
    assert blind["price_missing"] == 1 and blind["unrealized"] == 0


# ============================================================================ 四步串起来（免密钥来源）
def small_wallet(ex: FakeExchange) -> dict:
    """接口和链上都看得到的一段经历，外加两笔只在链上有、不动资金和份额的交易（授权、数量为 0 的赎回调用）。"""
    m1 = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    m2 = ex.market(2, "eth-updown-5m-1780000200", prices=("0", "1"))
    tx = {"approval": ex.approval(T0), "deposit": ex.deposit(T0 + 1, 200)}
    tx["buy"] = ex.trade(T0 + 10, m1, 0, "BUY", 10, "0.5", usdc="5.05")
    tx["buy_maker"] = ex.trade(T0 + 20, m1, 1, "BUY", 10, "0.4", role="maker")
    tx["sell"] = ex.trade(T0 + 30, m1, 0, "SELL", 4, "0.7", usdc="2.75")
    tx["split"] = ex.split(T0 + 40, m2, 5)
    tx["sell2"] = ex.trade(T0 + 50, m2, 0, "SELL", 5, "0.6", role="maker")
    tx["merge"] = ex.merge(T0 + 60, m1, 2)
    tx["redeem"] = ex.redeem(T0 + 900, m1, 0, 4, 4, with_token=False, burn_other=8)
    tx["redeem_nothing"] = ex.redeem_nothing(T0 + 920, m1)
    tx["reward"] = ex.reward(T0 + 1000, 1.5)
    tx["withdraw"] = ex.withdraw(T0 + 2000, 50)
    return {"m1": m1, "m2": m2, "tx": tx}


def recover(e, wallet: str, **kw) -> dict:
    rec = cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client, run_id="t1",
                           version="test")
    kw.setdefault("source", "rpc-logs")
    return rec.run(wallet, **kw)


def check(res: dict, name: str) -> dict:
    return next(c for c in res["checks"] if c["id"] == name)


def sha(path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_recovery_reproduces_the_wallet_and_every_check_passes(cfg, ex):
    s = small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    out, pairing, summ = run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    assert res["status"] == "passed" and res["exit_code"] == 0, [c for c in res["checks"] if c["status"] != "passed"]
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    for name in ("all_transactions.jsonl", "raw_chain_events.jsonl", "polymarket_trades_full.csv",
                 "polymarket_trades_full.parquet", "reconstruction_notes.md", "chain_vs_api.csv",
                 "pnl_reconciliation.md", "pnl_reconciliation.csv", "chain_recovery.json"):
        assert (d / name).exists(), name
    # STEP 1/2：原始日志一条不少，不过滤，按（区块、日志序号）排序
    raw = [json.loads(x) for x in (d / "raw_chain_events.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(raw) == len(ex.wallet_logs()) == res["step2"]["logs"]
    assert [(r["block_number"], r["log_index"]) for r in raw] == sorted((r["block_number"], r["log_index"]) for r in raw)
    assert {"tx_hash", "address", "topics", "data", "block_timestamp"} <= set(raw[0])
    txs = [json.loads(x) for x in (d / "all_transactions.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(txs) == len(ex.chain) == res["step1"]["txs"]
    types = {t["tx_hash"]: t["type"] for t in txs}
    assert types[s["tx"]["approval"]] == types[s["tx"]["redeem_nothing"]] == "NOOP"      # 进交易清单，不进成交表
    assert types[s["tx"]["redeem"]] == "REDEEM" and types[s["tx"]["merge"]] == "MERGE"
    assert res["step3"]["by_type"] == {"NOOP": 2, "DEPOSIT": 1, "BUY": 2, "SELL": 2, "SPLIT": 1, "MERGE": 1,
                                       "REDEEM": 1, "REWARD": 1, "WITHDRAWAL": 1}
    # STEP 3：成交表（CSV 和 Parquet 行数相同，代币编号按字符串保存）
    with open(d / "polymarket_trades_full.csv", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert list(rows[0]) == list(cr.ROW_FIELDS) and len(rows) == res["step3"]["rows"] == 13
    assert s["tx"]["approval"] not in {r["tx_hash"] for r in rows}
    buy = next(r for r in rows if r["tx_hash"] == s["tx"]["buy"])
    assert (buy["type"], buy["shares"], buy["usdc"], buy["price"], buy["fee_usdc"], buy["role"], buy["source"]) == \
        ("BUY", "10.000000", "-5.050000", "0.505", "0.050000", "taker", "chain")
    assert buy["slug"] == "btc-updown-5m-1780000200" and buy["outcome"] == "Up" and buy["outcome_index"] == "0"
    assert buy["condition_id"] == s["m1"] and len(buy["token_id"]) == 71
    pq = e.storage.rows(f"SELECT COUNT(*), SUM(usdc), MIN(typeof(token_id)), MIN(typeof(usdc)) FROM read_parquet("
                        f"'{d / 'polymarket_trades_full.parquet'}')")[0]
    assert pq[0] == 13 and pq[1] == sum(D(r["usdc"]) for r in rows) and pq[2] == "VARCHAR" and "DECIMAL" in pq[3]
    # 盈亏与接口账本相同（同一个引擎，输入一个来自链上、一个来自接口）
    assert D(res["pnl"]["total"]) == D(summ["total_pnl_fifo"]) and D(res["pnl"]["realized"]) == D(summ["realized_fifo"])
    assert D(res["pnl"]["settled_unredeemed"]) == D(summ["settled_unredeemed_fifo"])
    # STEP 4：逐项结论
    assert [c["id"] for c in res["checks"]] == ["self_check", "balance_identity", "trade_count", "pnl_vs_official",
                                                "chain_vs_api", "cross_check", "fingerprint", "pnl_reconciliation"]
    bal = check(res, "balance_identity")
    assert bal["status"] == "passed" and bal["tokens_checked"] == 4 and D(bal["cash_net"]) == D(bal["cash_balance"])
    cnt = check(res, "trade_count")
    assert (cnt["own_order_fills"], cnt["logical_trades"], cnt["official"]) == (4, 4, 4) and cnt["status"] == "passed"
    api = check(res, "chain_vs_api")
    assert api["status"] == "passed" and (api["both"], api["api_only"], api["chain_only_nonzero"]) == (10, 0, 0)
    assert api["chain_only_noop"] == 2 and api["mismatch"] == 0
    with open(d / "chain_vs_api.csv", encoding="utf-8", newline="") as fh:
        cmp_rows = list(csv.DictReader(fh))
    assert len(cmp_rows) == 12 and {r["presence"] for r in cmp_rows} == {"both", "chain_only"}
    assert all(r["cash_equal"] == "true" and r["shares_equal"] == "true" for r in cmp_rows if r["presence"] == "both")
    assert check(res, "cross_check")["status"] == "passed"
    fp = check(res, "fingerprint")
    assert fp["raw_chain_events.jsonl"] == sha(d / "raw_chain_events.jsonl")
    assert fp["polymarket_trades_full.csv"] == sha(d / "polymarket_trades_full.csv")
    notes = (d / "reconstruction_notes.md").read_text(encoding="utf-8")
    assert "链上余额恒等式" in notes and "只用来给代币贴标签" in notes and "通过" in notes and "旧" not in notes.split("## 合约地址和事件签名")[1]
    # 对照通过的成交：recon_status 标为 verified_chain，补上区块号和日志序号，重新构建后仍然保留
    ft = e.storage.dicts("SELECT tx_hash, recon_status, block_number, event_index, maker FROM fact_trades ORDER BY ts")
    assert all(r["recon_status"] == "verified_chain" and r["block_number"] >= BLOCK0 for r in ft) and len(ft) == 4
    assert all(r["event_index"] is not None and r["maker"] == ex.wallet for r in ft)
    run_pipeline(e, ex.wallet)
    again = e.storage.dicts("SELECT tx_hash, recon_status, block_number, event_index, maker FROM fact_trades ORDER BY ts")
    assert again == ft
    assert e.storage.count("fact_activity", "recon_status = 'verified_chain'") == 6
    e.storage.close()


def test_transfer_the_api_does_not_list_is_seen_on_chain_and_fails_the_comparison(cfg, ex):
    """余额恒等式只依赖链：接口不列的转账，链上重建看得到；与接口账本对照时报“链上有、接口没有、金额不为 0”。"""
    small_wallet(ex)
    hidden = ex.hidden_transfer(T0 + 1500, 250)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    assert check(res, "balance_identity")["status"] == "passed"          # 链上自己是平的
    api = check(res, "chain_vs_api")
    assert api["status"] == "failed" and api["chain_only_nonzero"] == 1 and res["exit_code"] == 4
    assert res["status"] == "failed"
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    with open(d / "chain_vs_api.csv", encoding="utf-8", newline="") as fh:
        row = next(r for r in csv.DictReader(fh) if r["tx_hash"] == hidden)
    assert (row["presence"], row["chain_type"], row["chain_cash"]) == ("chain_only", "DEPOSIT", "250.000000")
    notes = (d / "reconstruction_notes.md").read_text(encoding="utf-8")
    assert hidden in notes and "接口漏掉" in notes
    e.storage.close()


def test_fill_the_api_made_up_is_not_on_chain_and_fails(cfg, ex):
    s = small_wallet(ex)
    fake = ex.trade(T0 + 70, s["m2"], 1, "BUY", 1, "0.3")
    del ex.chain[fake]                                        # 接口里有这笔成交，链上没有
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    api = check(res, "chain_vs_api")
    assert api["status"] == "failed" and api["api_only"] == 1 and res["exit_code"] == 4
    assert e.storage.one("SELECT recon_status FROM fact_trades WHERE tx_hash = ?", [fake]) == "missing_onchain"
    notes = (e.cfg.data_dir / "chain_recovery" / ex.wallet / "reconstruction_notes.md").read_text(encoding="utf-8")
    assert fake in notes and "接口有、链上没有" in notes
    e.storage.close()


def test_balance_identity_fails_when_the_scan_missed_a_transfer(cfg, ex):
    s = small_wallet(ex)
    lost = next(lg for lg in ex.wallet_logs() if lg["transactionHash"] == s["tx"]["withdraw"])
    key = (lost["transactionHash"], int(lost["logIndex"], 16))
    ex.drop_logs = {"node-a.invalid": {key}, "node-b.invalid": {key}}     # 两个节点都不给这条日志
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    bal = check(res, "balance_identity")
    assert bal["status"] == "failed" and res["exit_code"] == 4
    assert D(bal["cash_net"]) - D(bal["cash_balance"]) == D(50) and bal["diffs"][0]["what"] == "pusd"
    e.storage.close()


def test_cross_check_difference_fails_the_run(cfg, ex):
    small_wallet(ex)
    ex.drop_logs = {"node-b.invalid": {(lg["transactionHash"], int(lg["logIndex"], 16))
                                       for lg in ex.wallet_logs()[3:4]}}
    e = make_env(rc_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 1000}), ex)
    res = recover(e, ex.wallet)
    cc = check(res, "cross_check")
    assert cc["status"] == "failed" and res["exit_code"] == 4 and len(cc["diffs"]) == 1
    e.storage.close()


def test_same_input_twice_gives_identical_fingerprints(cfg, ex):
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    first = recover(e, ex.wallet)
    a = (sha(d / "raw_chain_events.jsonl"), sha(d / "polymarket_trades_full.csv"), sha(d / "all_transactions.jsonl"))
    second = recover(e, ex.wallet)
    b = (sha(d / "raw_chain_events.jsonl"), sha(d / "polymarket_trades_full.csv"), sha(d / "all_transactions.jsonl"))
    assert a == b and check(second, "fingerprint")["status"] == "passed"
    assert check(first, "fingerprint")["compared_with_previous"] is False
    assert check(second, "fingerprint")["compared_with_previous"] is True
    third = recover(e, ex.wallet, force=True)                 # 从头重扫，结果也一样
    assert check(third, "fingerprint")["raw_chain_events.jsonl"] == a[0]
    # 运行时间只写在 notes 的页眉和摘要里，不进这两个文件
    assert "generated" not in (d / "raw_chain_events.jsonl").read_text(encoding="utf-8")
    e.storage.close()


def test_without_api_data_labels_come_from_gamma_and_the_comparison_is_reported_as_not_done(cfg, ex):
    s = small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)                               # 没有先执行 fetch / build
    api = check(res, "chain_vs_api")
    assert api["status"] == "not_checked" and "没有" in api["detail"] and res["exit_code"] == 0
    assert e.storage.count("dim_tokens") == 4                 # 按代币从 Gamma 补了市场元数据
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    with open(d / "polymarket_trades_full.csv", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert {r["slug"] for r in rows if r["token_id"]} == {"btc-updown-5m-1780000200", "eth-updown-5m-1780000200"}
    assert check(res, "trade_count")["status"] == "passed" and check(res, "pnl_vs_official")["status"] == "passed"
    e.storage.close()


def test_official_trade_count_that_differs_is_reported(cfg, ex):
    small_wallet(ex)
    ex.stats_trade_count = 9
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    cnt = check(res, "trade_count")
    assert cnt["status"] == "failed" and cnt["official"] == 9 and cnt["own_order_fills"] == 4 and res["exit_code"] == 4
    e.storage.close()


def test_gamma_fills_in_market_metadata_by_token_id(cfg, ex):
    from tests.fixtures.fakeapi import tok
    m1 = ex.market(1, "btc-updown-5m-1780000200")
    m2 = ex.market(2, "eth-updown-5m-1780000200", closed=False, prices=("0.5", "0.5"))
    e = make_env(cfg, ex)
    res = e.gamma.markets_by_tokens([ex.tokens(m1)[0], ex.tokens(m2)[1], tok(999)])
    assert res["requested"] == 3 and res["missing"] == [tok(999)] and e.storage.count("dim_tokens") == 4
    asked = [q for path, q in ex.calls if path == "/markets"]
    assert all(isinstance(q["clob_token_ids"], list) and q.get("limit") for q in asked)      # 每个代币写一次参数
    assert {str(q.get("closed", "")).lower() for q in asked} == {"true", ""}                 # 已结束和未结束各查一次
    n = len(ex.calls)
    again = e.gamma.markets_by_tokens([ex.tokens(m1)[1]])     # 同一个市场的另一个代币已经入库，不再请求
    assert again["cached"] == 1 and len(ex.calls) == n
    e.storage.close()


# ============================================================================ 命令行
def cli_env(monkeypatch, tmp_path, ex: FakeExchange, **over) -> list[str]:
    """把命令行接到假交易所上，返回全局参数（配置文件里是编造的扫描节点，限速放开）。"""
    import yaml
    real = cli.ApiClient
    monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(cfg, transport=httpx.MockTransport(ex.handler),
                                                                 sleep=lambda s: None, **kw))
    monkeypatch.setattr("pm_data.incremental.now_unix", lambda: NOW)
    monkeypatch.setattr("pm_data.collectors.data_api.now_unix", lambda: NOW)
    fast = {"capacity": 10000, "refill_per_second": 10000}
    doc = {"rate_limits": {g: fast for g in ("default", "rpc", "rpc_logs", "etherscan", "gamma", "clob", "data_trades",
                                             "data_activity", "data_positions", "data_other")},
           "http": {"max_retries": 1, "backoff_base_seconds": 0}, "storage": {"min_free_gb": 0},
           "chain": {"logs_scan": {"nodes": [{"url": NODE_A, "max_span": 2000000}, {"url": NODE_B, "max_span": 100}],
                                   "start_block": LO, "confirmations": 0},
                     "recover": {"reward_senders": {REWARDER: "TAKER_REBATE"}}, **over}}
    path = tmp_path / "test.yaml"
    path.write_text(yaml.safe_dump(doc), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    return ["--config", str(path), "--data-dir", str(tmp_path / "d"), "-q"]


def test_cli_chain_recover_prints_each_step_and_exits_0(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    assert cli.main([*base, "chain-recover", ex.wallet]) == 0          # 没有密钥：默认用免密钥的日志扫描
    out = capsys.readouterr().out
    for text in ("来源 rpc-logs", "STEP 1 交易索引", "STEP 2 事件提取", "STEP 3 交易重建", "STEP 4 校验", "[通过] 1 链上余额恒等式",
                 "结论：全部通过", "通过（网页数字待人工复核）"):
        assert text in out, text
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    assert (d / "reconstruction_notes.md").exists() and str(tmp_path) not in out       # 输出里是相对路径
    # --page-values：把官方网页的数字写进 official_page.json，再生成报告
    assert cli.main([*base, "chain-recover", ex.wallet, "--page-values", "profit_loss=2.70,predictions=4"]) == 0
    out = capsys.readouterr().out
    assert "official_page.json" in out and "真实盈亏核对：通过" in out and "待人工复核" not in out
    assert json.loads((d / "official_page.json").read_text(encoding="utf-8"))["profit_loss"] == "2.70"
    assert cli.main([*base, "chain-recover", ex.wallet, "--page-values", "nonsense=1"]) == 2
    assert "不认识" in capsys.readouterr().err


def test_cli_chain_recover_argument_errors_exit_2(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    assert cli.main([*base, "chain-recover", ex.wallet, "--source", "etherscan"]) == 2
    err = capsys.readouterr().err
    assert "ETHERSCAN_API_KEY" in err and ".env" in err and "--source rpc-logs" in err
    assert cli.main([*base, "chain-recover", "0x123"]) == 2
    assert cli.main([*base, "chain-recover", ex.wallet, "--from-block", "100", "--to-block", "50"]) == 2
    capsys.readouterr()
    # 终点不能超过已确认的最新区块：否则还没出的区块会被记成“已经扫过”，以后就漏了
    head = ex.block(NOW)
    assert cli.main([*base, "chain-recover", ex.wallet, "--to-block", str(head + 500)]) == 2
    assert "最新区块" in capsys.readouterr().err and ex.getlogs_calls == []
    with pytest.raises(SystemExit) as e:
        cli.main([*base, "chain-recover", ex.wallet, "--source", "nowhere"])
    assert e.value.code == 2


def test_cli_all_nodes_failing_exits_3_keeps_progress_and_the_rerun_continues(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    ex.getlogs_fail_after = 2
    assert cli.main([*base, "chain-recover", ex.wallet]) == 3
    err = capsys.readouterr().err
    assert "节点不可用" in err and "重新执行会接着扫" in err
    ex.getlogs_fail_after = None
    ex.getlogs_calls.clear()
    assert cli.main([*base, "chain-recover", ex.wallet]) == 0
    first = min(lo for h, lo, _, t in ex.getlogs_calls if len(t) == 2 and h == "node-a.invalid")   # 不算交叉核对的查询
    assert first == LO + 2 * 2000000 and "接着上次的断点" in capsys.readouterr().out


def test_cli_validation_failure_exits_4(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    s = small_wallet(ex)
    lost = next(lg for lg in ex.wallet_logs() if lg["transactionHash"] == s["tx"]["withdraw"])
    key = (lost["transactionHash"], int(lost["logIndex"], 16))
    ex.drop_logs = {"node-a.invalid": {key}, "node-b.invalid": {key}}
    base = cli_env(monkeypatch, tmp_path, ex)
    assert cli.main([*base, "chain-recover", ex.wallet]) == 4
    out = capsys.readouterr().out
    assert "[未通过] 1 链上余额恒等式" in out and "结论：有未通过的项目" in out


def test_run_with_chain_flag_does_the_api_flow_then_the_chain_recovery(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"]) == 0       # 不抽样：核对结果只来自链上重建
    out = capsys.readouterr().out
    assert "对账" in out and "链上重建" in out and "[通过] 4 与官方接口账本的逐交易对照" in out
    d = tmp_path / "d"
    assert (d / "chain_recovery" / ex.wallet / "chain_vs_api.csv").exists()
    manifest = json.loads(next((d / "manifests").glob("*.json")).read_text(encoding="utf-8"))
    assert manifest["chain_recovery"] == "passed"
    assert e_count(d, "fact_trades", "recon_status = 'verified_chain'") == 4
    with open(d / "export" / ex.wallet / "trades.csv", encoding="utf-8", newline="") as fh:
        exported = list(csv.DictReader(fh))                    # 导出在链上重建之后：带着对照的结果
    assert len(exported) == 4 and all(r["recon_status"] == "verified_chain" and r["event_index"] for r in exported)
    # 链上重建的某一项没通过（这里让第二个节点少给一条日志）：run --chain 的退出码是 4
    ex.drop_logs = {"node-b.invalid": {(lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex.wallet_logs()}}
    assert cli.main([*base, "run", ex.wallet, "--seed", "1", "--chain"]) == 4
    assert "[未通过] 5 交叉核对" in capsys.readouterr().out
    assert cli.main([*base, "run", ex.wallet, "--seed", "1"]) == 0          # 不带 --chain 时不做链上重建


def e_count(data_dir, table: str, where: str) -> int:
    import duckdb
    con = duckdb.connect(str(data_dir / "pm_data.duckdb"), read_only=True)
    try:
        return int(con.execute(f"SELECT COUNT(*) FROM {table} WHERE {where}").fetchone()[0])
    finally:
        con.close()


def test_wallet_without_any_chain_activity_still_produces_the_files(cfg, ex):
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    assert res["exit_code"] == 0 and res["step3"]["rows"] == 0 and res["step1"]["txs"] == 0
    assert (d / "polymarket_trades_full.csv").read_text(encoding="utf-8").strip() == ",".join(cr.ROW_FIELDS)
    assert (d / "raw_chain_events.jsonl").read_text(encoding="utf-8") == ""
    assert e.storage.one(f"SELECT COUNT(*) FROM read_parquet('{d / 'polymarket_trades_full.parquet'}')") == 0
    assert check(res, "balance_identity")["status"] == "passed"
    e.storage.close()


def test_with_receipts_adds_gas_and_checks_the_logs_against_the_receipts(cfg, ex):
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet, with_receipts=True)
    r = res["step2"]["receipts"]
    assert (r["fetched"], r["missing"], r["failed_status"], r["log_set_differences"]) == (len(ex.chain), 0, 0, 0)
    assert res["exit_code"] == 0 and e.storage.one("SELECT MIN(gas_used) FROM fact_trades") == 210000
    n = len([1 for m, _ in ex.rpc_calls if m == "eth_getTransactionReceipt"])
    recover(e, ex.wallet, with_receipts=True)                 # 回执有缓存，不重复取
    assert len([1 for m, _ in ex.rpc_calls if m == "eth_getTransactionReceipt"]) == n
    # 默认不取回执
    ex2 = FakeExchange()
    small_wallet(ex2)
    e2 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "plain")), ex2)
    res2 = recover(e2, ex2.wallet)
    assert "receipts" not in res2["step2"] and not [1 for m, _ in ex2.rpc_calls if m == "eth_getTransactionReceipt"]
    e2.storage.close()
    # 回执里提到钱包的日志比扫描结果多（两个节点都漏了同一条）：自检不通过
    ex3 = FakeExchange()
    s3 = small_wallet(ex3)
    lost = next(lg for lg in ex3.wallet_logs() if lg["transactionHash"] == s3["tx"]["sell"])
    key = (lost["transactionHash"], int(lost["logIndex"], 16))
    ex3.drop_logs = {"node-a.invalid": {key}, "node-b.invalid": {key}}
    e3 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "gap")), ex3)
    res3 = recover(e3, ex3.wallet, with_receipts=True)
    assert check(res3, "self_check")["status"] == "failed" and res3["step2"]["receipts"]["log_set_differences"] == 1
    e3.storage.close()
    e.storage.close()


# ============================================================================ 复现验证脚本里的检查项
def _verify_script():
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[1] / "scripts" / "verify_wallet.py"
    spec = importlib.util.spec_from_file_location("verify_wallet", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_verify_wallet_adds_chain_checks_only_when_the_recovery_ran(cfg, ex):
    mod = _verify_script()
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    assert mod.chain_checks(d) == []                          # 没有做过链上重建：不加检查项
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet)
    got = mod.chain_checks(d)
    assert [name for name, _, _ in got] == ["链上重建四步通过", "接口交易全部在链上", "逐交易现金和份额全部相等",
                                            "链上余额恒等式成立", "指纹已写出", "真实盈亏核对"]
    assert all(ok for _, ok, _ in got), got
    assert "10 笔" in got[2][2] and "待人工复核" in got[5][2]
    e.storage.close()
    # 链上有接口不列的转账：对应的检查项不通过；文件被改过：指纹对不上
    ex2 = FakeExchange()
    small_wallet(ex2)
    ex2.hidden_transfer(T0 + 1500, 250)
    e2 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "bad")), ex2)
    run_pipeline(e2, ex2.wallet)
    recover(e2, ex2.wallet)
    d2 = e2.cfg.data_dir / "chain_recovery" / ex2.wallet
    (d2 / "polymarket_trades_full.csv").write_text("改过", encoding="utf-8")
    bad = {name: ok for name, ok, _ in mod.chain_checks(d2)}
    assert bad == {"链上重建四步通过": False, "接口交易全部在链上": True, "逐交易现金和份额全部相等": False,
                   "链上余额恒等式成立": True, "指纹已写出": False, "真实盈亏核对": False}
    e2.storage.close()


def test_later_run_checks_that_the_earlier_range_did_not_change(cfg, ex):
    """平时每次运行的终点都在往后走。范围变大时，上一次范围里的内容应当原样留在两个文件的开头：比较这一段的指纹。"""
    s = small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    first_end = ex.block(T0 + 5000)
    first = recover(e, ex.wallet, to_block=first_end)
    assert check(first, "fingerprint")["compared_with_previous"] is False
    ex.trade(T0 + 9000, s["m2"], 1, "SELL", 1, "0.9")         # 之后链上又多了一笔
    second = recover(e, ex.wallet, to_block=ex.block(T0 + 12000))
    fp = check(second, "fingerprint")
    assert fp["status"] == "passed" and fp["compared_with_previous"] is True and "新增" in fp["detail"]
    assert second["step2"]["logs"] == first["step2"]["logs"] + 3
    # 历史被改了（更早的区块里多出一笔交易）：前一段的指纹对不上
    ex.hidden_transfer(T0 + 100, 7)
    third = recover(e, ex.wallet, to_block=ex.block(T0 + 20000), force=True)
    bad = check(third, "fingerprint")
    assert bad["status"] == "failed" and third["exit_code"] == 4 and "上一次" in bad["detail"]
    e.storage.close()


def test_start_block_of_the_first_run_is_reused_when_none_is_given(cfg, ex):
    """第一次用 --from-block 指定了起点，之后不写起点再执行：沿用上一次的起点，只扫新增的区块，
    不会因为配置里的默认起点更早而从头重扫。明确写出更早的起点时才重扫。"""
    small_wallet(ex)
    e = make_env(rc_cfg(cfg, **{"chain.logs_scan.start_block": LO - 5000}), ex)
    first = recover(e, ex.wallet, from_block=LO)
    assert first["from_block"] == LO
    ex.getlogs_calls.clear()
    second = recover(e, ex.wallet)
    assert second["from_block"] == LO and check(second, "fingerprint")["compared_with_previous"] is True
    assert [c for c in ex.getlogs_calls if c[0] == "node-a.invalid"] == []       # 没有新增的区块：不用再扫
    third = recover(e, ex.wallet, from_block=LO - 5000)
    assert third["from_block"] == LO - 5000
    assert min(lo for h, lo, _, _ in ex.getlogs_calls if h == "node-a.invalid") == LO - 5000
    e.storage.close()


def test_run_passes_the_chain_source_and_start_block_through(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    monkeypatch.setenv("ETHERSCAN_API_KEY", "FAKE-" + "explorer-key-0001")
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain", "--chain-source", "rpc-logs",
                     "--chain-from-block", str(LO + 50)]) == 0
    out = capsys.readouterr().out
    assert "来源 rpc-logs" in out and f"区块 {LO + 50:,} 至" in out and ex.etherscan_calls == []
    with pytest.raises(SystemExit) as e:
        cli.main([*base, "run", ex.wallet, "--chain", "--chain-source", "nowhere"])
    assert e.value.code == 2


# ============================================================================ 节点只给空列表、数据缺一段时，重建不能算成功
def test_node_that_returns_nothing_for_early_blocks_fails_the_cross_check_and_the_scan_is_rolled_back(cfg, ex):
    """节点对早期区块只返回空列表，钱包在缺失段的末尾恰好清仓。真实 7 笔只重建出 3 笔，
    余额恒等式照样成立（起点处钱包是空的）；修复前交叉核对也“通过”。"""
    from tests.test_logscan import drop_before
    a = ex.market(1, "btc-updown-5m-1780000200")
    b = ex.market(2, "btc-updown-5m-1780030200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, a, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.redeem(T0 + 900, a, 0, 10, 10)
    ex.withdraw(T0 + 1500, "104.95")                         # 到这里现金 0、没有持仓
    ex.deposit(T0 + 20000, 50)
    ex.trade(T0 + 20100, b, 0, "BUY", 20, "0.5", usdc="10.1")
    ex.redeem(T0 + 21000, b, 0, 20, 20)
    said = []
    e = make_env(rc_cfg(cfg, **{"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 4000},
                                                          {"url": NODE_B, "max_span": 100}]}),
                 drop_before(ex, "node-a.invalid", ex.block(T0 + 10000)))
    rec = cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client, say=said.append)
    res = rec.run(ex.wallet, source="rpc-logs", to_block=ex.block(T0 + 30000))
    assert res["step3"]["txs"] == 3 and len(ex.chain) == 7
    assert check(res, "balance_identity")["status"] == "passed"          # 只凭恒等式发现不了
    cc = check(res, "cross_check")
    assert cc["status"] == "failed" and res["exit_code"] == 4 and "cross_check" in res["failed_checks"]
    assert cc["first_log"]["other"] == ex.block(T0 + 1) and cc["rolled_back_to"] == ex.block(T0 + 1) - 1
    assert "回退" in cc["detail"] and any("回退" in line for line in said)
    notes = (e.cfg.data_dir / "chain_recovery" / ex.wallet / "reconstruction_notes.md").read_text(encoding="utf-8")
    assert "回退" in notes and "最早一条日志" in notes
    e.storage.close()


def test_balance_identity_failure_suggests_a_forced_rescan_or_another_node(cfg, ex):
    s = small_wallet(ex)
    lost = next(lg for lg in ex.wallet_logs() if lg["transactionHash"] == s["tx"]["withdraw"])
    key = (lost["transactionHash"], int(lost["logIndex"], 16))
    ex.drop_logs = {"node-a.invalid": {key}, "node-b.invalid": {key}}
    e = make_env(rc_cfg(cfg), ex)
    bal = check(recover(e, ex.wallet), "balance_identity")
    assert bal["status"] == "failed"
    assert "这一段可能被节点漏掉了" in bal["detail"] and "--force" in bal["detail"] and "换一个节点" in bal["detail"]
    e.storage.close()


def two_phase_wallet(ex: FakeExchange) -> dict:
    """先做完一个市场并把钱全部提走（现金 0、没有持仓），很久以后再充值做第二个市场。"""
    a = ex.market(1, "btc-updown-5m-1780000200")
    b = ex.market(2, "btc-updown-5m-1780030200")
    early = [ex.deposit(T0 + 1, 100), ex.trade(T0 + 10, a, 0, "BUY", 10, "0.5", usdc="5.05"),
             ex.redeem(T0 + 900, a, 0, 10, 10), ex.withdraw(T0 + 1500, "104.95")]
    late = [ex.deposit(T0 + 20000, 50), ex.trade(T0 + 20100, b, 0, "BUY", 20, "0.5", usdc="10.1"),
            ex.redeem(T0 + 21000, b, 0, 20, 20)]
    return {"early": early, "late": late, "start": ex.block(T0 + 10000)}


def test_api_transactions_before_the_scan_start_are_not_reported_as_missing_on_chain(cfg, ex):
    """--from-block 晚于钱包的第一笔交易：更早的接口交易不在扫描范围里，不能写成“接口有、链上没有”。
    修复前它们在 fact_trades、fact_activity 里被标成 missing_onchain，还会进导出文件。"""
    s = two_phase_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    # 上一个版本留下的错误标记：这次要清掉
    e.storage.insert_rows("chain_tx_checks", [{"query_wallet": ex.wallet, "tx_hash": s["early"][1],
                                               "status": "missing_onchain",
                                               "detail": "chain-recover: 链上的记录里没有这笔交易"}])
    e.storage.execute("UPDATE fact_trades SET recon_status = 'missing_onchain', recon_detail = "
                      "'chain-recover: 链上的记录里没有这笔交易' WHERE tx_hash = ?", [s["early"][1]])
    res = recover(e, ex.wallet, from_block=s["start"])
    assert check(res, "balance_identity")["status"] == "passed"          # 起点处钱包是清仓状态
    api = check(res, "chain_vs_api")
    assert (api["before_scan_start"], api["api_only"], api["both"], api["mismatch"]) == (4, 0, 3, 0)
    assert api["status"] == "not_checked" and api["partial"] is True
    assert api["detail"].startswith("没有核对（部分）") and "起点晚于钱包的第一笔交易，更早的部分没有对照" in api["detail"]
    assert e.storage.rows("SELECT recon_status, COUNT(*) FROM fact_trades WHERE query_wallet = ? GROUP BY 1 "
                          "ORDER BY 1", [ex.wallet]) == [("api_only", 1), ("verified_chain", 1)]
    assert e.storage.count("fact_activity", "recon_status = 'missing_onchain'") == 0
    assert e.storage.count("chain_tx_checks", "status = 'missing_onchain'") == 0
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    with open(d / "chain_vs_api.csv", encoding="utf-8", newline="") as fh:
        rows = {r["tx_hash"]: r for r in csv.DictReader(fh)}
    assert all(rows[tx]["presence"] == "api_only" and "早于扫描起点" in rows[tx]["note"] for tx in s["early"])
    notes = (d / "reconstruction_notes.md").read_text(encoding="utf-8")
    assert "接口有、链上没有的交易（必须为 0）" not in notes and "早于扫描起点" in notes
    e.storage.close()


def test_order_filled_from_a_contract_that_is_not_a_configured_exchange_is_not_a_fill(cfg, ex):
    """OrderFilled 必须由配置里的交易所合约发出才算成交。别的合约发出同样签名的事件，不能把一笔份额转入变成买入。"""
    c = ex.market(1, "btc-updown-5m-1780000200")
    cfg2 = rc_cfg(cfg)
    ctx = cr.make_ctx(cfg2, ex.wallet)
    t = cfg2.get("chain.topics")
    pad = lambda a: "0x" + "0" * 24 + a[2:]                   # noqa: E731
    word = lambda n: f"{n:064x}"                              # noqa: E731
    tok = int(ex.tokens(c)[0])
    stranger, other = "0x" + "9" * 40, "0x" + "8" * 40

    def logs(emitter: str) -> list[dict]:
        base = {"tx_hash": "0x" + "ab" * 32, "block_number": 100, "tx_index": 0, "block_ts": T0 + 50}
        return [{**base, "log_index": 4, "address": cfg2.contract("ctf"),
                 "topics": [t["erc1155_single"], pad(other), pad(other), pad(ex.wallet)],
                 "data": "0x" + word(tok) + word(50_000_000)},
                {**base, "log_index": 5, "address": emitter,
                 "topics": [t["order_filled_v2"], "0x" + "1" * 64, pad(ex.wallet), pad(other)],
                 "data": "0x" + word(0) + word(tok) + word(1_000_000) + word(50_000_000) + word(0)}]
    fake = cr.tx_effects(logs(stranger), ctx)[0]
    assert (fake["type"], len(fake["own_fills"]), len(fake["other_fills"])) == ("TRANSFER_IN", 0, 0)
    assert fake["kinds"] == {"erc1155_single": 1, "other:" + t["order_filled_v2"]: 1}        # 原文照旧保留，只是不算成交
    real = cr.tx_effects(logs(EXCHANGE_V2), ctx)[0]
    assert (real["type"], len(real["own_fills"])) == ("BUY", 1)
    assert EXCHANGE_V2 in ctx.exchanges and stranger not in ctx.exchanges


def test_fills_with_zero_net_shares_put_their_cash_into_realized_pnl(cfg, ex):
    """同一笔交易里对同一个代币一买一卖（自成交）：净份额是 0，净现金是这笔交易的盈亏。
    修复前它被记成只有现金的 OTHER，这笔现金不进盈亏，现金恒等式那一行还因为“有 OTHER 类”自动标成已解释。"""
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    up = ex.tokens(c)[0]
    ex.deposit(T0 + 1, 100)
    win = ex.trade(T0 + 10, c, 0, "BUY", 100, "0.50", role="maker")
    ex.trade(T0 + 10, c, 0, "SELL", 100, "0.52", role="maker", tx=win)
    lose = ex.trade(T0 + 20, c, 0, "BUY", 10, "0.60", role="maker")
    ex.trade(T0 + 20, c, 0, "SELL", 10, "0.55", role="maker", tx=lose)
    eff = effects(ex, rc_cfg(cfg))
    assert (eff[win]["type"], eff[win]["cash"], eff[win]["shares"], len(eff[win]["own_fills"])) == ("SELL", D(2), {}, 2)
    assert (eff[lose]["type"], eff[lose]["cash"]) == ("BUY", D("-0.5"))
    rows = rows_of(ex, rc_cfg(cfg))
    by = {r["tx_hash"]: r for r in rows}
    assert (by[win]["type"], by[win]["token_id"], by[win]["shares"], by[win]["usdc"], by[win]["price"]) == \
        ("SELL", up, D(0), D(2), None)
    assert (by[lose]["type"], by[lose]["token_id"], by[lose]["shares"], by[lose]["usdc"]) == ("BUY", up, D(0), D("-0.5"))
    pnl = cr.compute_pnl(rows, {})
    assert pnl["total"] == pnl["realized"] == D("1.5") and pnl["negative_positions"] == 0
    assert by[win]["realized_pnl_fifo"] == D(2) and by[lose]["realized_pnl_fifo"] == D("-0.5")
    assert by[win]["position_after"] == 0
    # 四步跑一遍：没有 OTHER，现金恒等式是真的成立，不是“已解释”
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    assert "OTHER" not in res["step3"]["by_type"] and res["pnl"]["total"] == "1.500000"
    assert res["exit_code"] == 0, res["failed_checks"]
    with open(e.cfg.data_dir / "chain_recovery" / ex.wallet / "pnl_reconciliation.csv", encoding="utf-8",
              newline="") as fh:
        it = {r["item"]: r for r in csv.DictReader(fh) if r["section"] == "item"}
    assert it["现金恒等式：提现 − 充值 + 余额"]["status"] == "一致" and it["成交盈亏合计"]["status"] == "一致"
    assert check(res, "chain_vs_api")["status"] == "passed" and check(res, "trade_count")["own_order_fills"] == 4
    e.storage.close()


# ---------------------------------------------------------------------------- 内容指纹
def test_labels_and_settlement_prices_that_arrive_later_do_not_fail_the_fingerprint(cfg, ex):
    """第一次运行时市场标签和结算价还取不到，第二次补上了：成交表的标签列、按结算价分摊的现金变了，但链上的内容
    没变。修复前这样一次正常的运行以退出码 4 结束。"""
    s = small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    bare = cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=None, data=e.data, client=e.client)
    first = bare.run(ex.wallet, source="rpc-logs")
    before = (d / "polymarket_trades_full.csv").read_text(encoding="utf-8")
    assert "btc-updown-5m" not in before
    second = recover(e, ex.wallet)                            # 这一次有 Gamma：标签和结算价都补上了
    after = (d / "polymarket_trades_full.csv").read_text(encoding="utf-8")
    assert "btc-updown-5m-1780000200" in after and after != before
    red = [ln.split(",") for ln in after.splitlines() if s["tx"]["redeem"] in ln]
    old = [ln.split(",") for ln in before.splitlines() if s["tx"]["redeem"] in ln]
    usdc = cr.ROW_FIELDS.index("usdc")
    assert [r[usdc] for r in red] != [r[usdc] for r in old]                   # 一笔赎回烧掉两个代币：现金按结算价重新分了
    assert sum(D(r[usdc]) for r in red) == sum(D(r[usdc]) for r in old) == D(4)
    fp = check(second, "fingerprint")
    assert fp["status"] == "passed" and fp["compared_with_previous"] is True and second["exit_code"] == 0
    assert "标签" in fp["detail"] and fp["polymarket_trades_full.csv"] != check(first, "fingerprint")["polymarket_trades_full.csv"]
    assert first["content_fingerprint"]["rows"] == 13
    assert second["content_fingerprint"]["trades_core"] == first["content_fingerprint"]["trades_core"]
    assert fp["trades_core"] == second["content_fingerprint"]["trades_core"] and len(fp["trades_core"]) == 64
    e.storage.close()


def test_failed_fingerprint_keeps_the_previous_summary_so_the_problem_does_not_vanish_on_the_next_run(cfg, ex):
    """内容指纹失败的那一次不覆盖 chain_recovery.json：保留上一份，这一次的另存为 chain_recovery.failed.json。
    修复前失败的那次也会覆盖摘要，下一次运行就“通过”了。"""
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    said: list[str] = []
    rec = cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client, say=said.append)
    first = rec.run(ex.wallet, source="rpc-logs")
    good = (d / "chain_recovery.json").read_text(encoding="utf-8")
    assert first["exit_code"] == 0 and not (d / "chain_recovery.failed.json").exists()
    ex.hidden_transfer(T0 + 100, 7)                           # 历史被改了：更早的区块里多出一笔交易
    second = rec.run(ex.wallet, source="rpc-logs", force=True)
    assert check(second, "fingerprint")["status"] == "failed" and second["exit_code"] == 4
    assert (d / "chain_recovery.json").read_text(encoding="utf-8") == good                     # 上一份原样保留
    failed = json.loads((d / "chain_recovery.failed.json").read_text(encoding="utf-8"))
    assert failed["status"] == "failed" and failed["failed_checks"] == ["fingerprint"]
    assert failed["fingerprints"] == second["fingerprints"] != first["fingerprints"]
    assert any("chain_recovery.failed.json" in line for line in said)
    said.clear()
    third = rec.run(ex.wallet, source="rpc-logs")             # 什么都没变再执行一次：仍然对不上，问题还在
    assert check(third, "fingerprint")["status"] == "failed" and third["exit_code"] == 4
    assert (d / "chain_recovery.json").read_text(encoding="utf-8") == good
    assert "删掉" in check(third, "fingerprint")["detail"] and "chain_recovery.json" in check(third, "fingerprint")["detail"]
    # 确认新的结果是对的：删掉旧的摘要再执行，以这次为准
    (d / "chain_recovery.json").unlink()
    fourth = rec.run(ex.wallet, source="rpc-logs")
    assert fourth["exit_code"] == 0 and not (d / "chain_recovery.failed.json").exists()
    assert json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))["fingerprints"] == fourth["fingerprints"]
    e.storage.close()


def test_a_previous_run_that_failed_other_checks_is_not_a_fingerprint_baseline(cfg, ex):
    """上一次运行本身有未通过的项目（例如扫描漏了日志、交叉核对失败）：它的内容不是可信的基准。修好之后内容
    理应不同，不能因此再报一次指纹失败。"""
    from tests.test_logscan import drop_before
    two_phase_wallet(ex)
    conf = rc_cfg(cfg, **{"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 4000}, {"url": NODE_B, "max_span": 100}]})
    hi = ex.block(T0 + 30000)
    e = make_env(conf, drop_before(ex, "node-a.invalid", ex.block(T0 + 10000)))
    first = recover(e, ex.wallet, to_block=hi)
    assert "cross_check" in first["failed_checks"] and first["step3"]["txs"] == 3
    e.client.close()
    e2 = make_env(conf, ex, storage=e.storage)                # 节点恢复正常：断点已经回退，不带 --force 也会重扫
    second = recover(e2, ex.wallet, to_block=hi)
    assert second["step3"]["txs"] == 7 and second["step1"]["rpc_logs"]["resumed"] is True
    fp = check(second, "fingerprint")
    assert fp["status"] == "passed" and fp["compared_with_previous"] is False and "不作为基准" in fp["detail"]
    assert second["exit_code"] == 0, second["failed_checks"]
    e.storage.close()


# ---------------------------------------------------------------------------- 余额、标签
def test_balance_of_that_returns_nothing_is_not_treated_as_zero(cfg):
    """balanceOf 返回 0x（合约在那个区块还不存在，或节点答不出来）：这是“查不到”，不是余额为 0。
    修复前净额恰好为 0 的现金代币会因此“通过”。"""
    class Blank(FakeExchange):
        def _eth_call(self, params):
            from tests.fixtures.fakeapi import PUSD, SEL_BALANCE_OF_BATCH
            call = params[0]
            if not str(call.get("data") or "").startswith(SEL_BALANCE_OF_BATCH) and call["to"].lower() != PUSD:
                return "0x"                                   # USDC.e 的 balanceOf 什么都没返回
            return super()._eth_call(params)
    ex = Blank()
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    bal = check(res, "balance_identity")
    assert bal["status"] == "not_checked" and bal["unavailable"] is True and "usdc_e" in bal["detail"]
    assert "查不到" in bal["detail"] and res["exit_code"] == 3 and "balance_identity" in res["unavailable_checks"]
    from pm_data.collectors.chain import BalanceUnavailable
    with pytest.raises(BalanceUnavailable):
        e.chain.token_balance_at(e.cfg.contract("usdc_e"), ex.wallet, res["to_block"], strict=True)
    assert e.chain.token_balance_at(e.cfg.contract("usdc_e"), ex.wallet, res["to_block"]) == 0      # 旧的调用方式不变
    e.storage.close()


def test_labels_read_only_the_wallets_tokens_and_only_its_own_official_positions(cfg, ex):
    """dim_tokens 不整表读进内存；api_positions 按钱包过滤（别的钱包的持仓记录不能给这个钱包的代币定结算价）。"""
    from pm_data.storage import utcnow_naive
    m = ex.market(1, "btc-updown-5m-1780000200", closed=False, prices=("0.5", "0.5"))
    up = ex.tokens(m)[0]
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", 10, "0.5")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    e.storage.insert_rows("dim_tokens", [{"token_id": str(5 * 10 ** 70 + i), "condition_id": "0x" + f"{i:064x}",
                                          "outcome_index": 0, "resolved": False} for i in range(3000)])
    other = "0x" + "77" * 20
    e.storage.insert_rows("api_positions", [{                 # 别的钱包、同一个代币：标了可赎回，价格 1
        "wallet": other, "status_query": "OPEN", "proxy_wallet": other, "token_id": up, "status": "REDEEMABLE",
        "redeemable": True, "current_price": D(1), "current_size": D(3), "snapshot_at_utc": utcnow_naive()}])
    seen = []
    real = e.storage.dicts

    def spy(sql, params=None):
        rows = real(sql, params)
        if "dim_tokens" in sql:
            seen.append(len(rows))
        return rows
    e.storage.dicts = spy
    res = recover(e, ex.wallet)
    assert seen and max(seen) <= 2                            # 只读这个钱包的代币（一个市场两个代币），不是 3,000 多行
    assert res["pnl"]["settled_unredeemed"] == "0.000000" and res["pnl"]["unrealized"] == "0.000000"
    assert res["pnl"]["holdings_value"] == "5.000000"         # 按未结算的市价 0.5 估值，没有被别人的记录改成 1
    e.storage.close()


# ---------------------------------------------------------------------------- run --chain 的退出码
def test_run_chain_checks_the_source_and_the_key_before_doing_anything(monkeypatch, capsys, tmp_path):
    """来源和密钥在命令开头校验。修复前要等 fetch、build、verify 全做完才报出来。"""
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain", "--chain-source", "etherscan"]) == 2
    err = capsys.readouterr().err
    assert "ETHERSCAN_API_KEY" in err and ex.calls == [] and ex.rpc_calls == []         # 一个请求都没发
    monkeypatch.setenv("ETHERSCAN_API_KEY", "wrong-" + "key-000000")                     # 有密钥，但对方不接受
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"]) == 2
    err = capsys.readouterr().err
    assert "不接受这个密钥" in err and "wrong-key" not in err
    assert [p for p, _ in ex.calls] == ["/v2/api"] and ex.rpc_calls == []                # 只发了一次校验密钥的请求
    assert not (tmp_path / "d" / "export").exists()


def test_run_chain_step_failure_does_not_block_the_export_and_the_manifest(monkeypatch, capsys, tmp_path):
    """链上步骤失败（这里是扫描日志的节点全部不可用）：导出和运行清单照做，最后以链上步骤的退出码结束。
    修复前异常直接抛出，导出、运行清单和后面的钱包都被跳过。"""
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    ex.getlogs_fail_hosts = {"node-a.invalid", "node-b.invalid"}
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"]) == 3
    cap = capsys.readouterr()
    assert "链上重建没有完成" in cap.out and "节点" in cap.out
    d = tmp_path / "d"
    assert (d / "export" / ex.wallet / "trades.csv").exists()
    manifest = json.loads(next((d / "manifests").glob("*.json")).read_text(encoding="utf-8"))
    assert manifest["chain_recovery"] == "error" and "节点" in manifest["chain_recovery_error"]
    assert manifest["reconcile_verdict"] and manifest["exports"]["trades.csv"]["rows"] == 4

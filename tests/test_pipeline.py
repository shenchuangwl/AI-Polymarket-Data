"""端到端（离线）：拉取 -> 元数据 -> 账本 -> 完整性 -> 链上核对 -> 对账 -> 导出。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import csv
import json
from decimal import Decimal as D

import pytest

from pm_data import dq
from pm_data.export import export_wallet
from pm_data.reconcile import reconcile_wallet
from pm_data.verify_chain import ChainVerifier
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import BLOCK0, EXCHANGE_V1, NOW, OTHER, T0, FakeExchange


def story(ex: FakeExchange) -> dict:
    """一个小钱包的完整经历：买卖、拆分合并、两种赎回、未赎回的输仓和赢仓、返佣。"""
    m1 = ex.market(1, "btc-updown-15m-1780000200", prices=("1", "0"))
    m2 = ex.market(2, "eth-updown-15m-1780000200", prices=("0", "1"))
    m3 = ex.market(3, "sol-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 200)
    ex.trade(T0 + 10, m1, 0, "BUY", 10, "0.5", usdc="5.05")            # 吃单买入，手续费 0.05
    ex.trade(T0 + 20, m1, 1, "BUY", 10, "0.4", role="maker")
    ex.trade(T0 + 30, m1, 0, "SELL", 4, "0.7", usdc="2.75")            # 手续费 0.05
    ex.redeem(T0 + 900, m1, 0, 6, 6, with_token=False, burn_other=10)   # token_id 为空的赎回，另一侧同时烧掉
    ex.split(T0 + 40, m2, 5)
    ex.trade(T0 + 50, m2, 0, "SELL", 5, "0.6", role="maker")
    ex.trade(T0 + 60, m2, 1, "BUY", 5, "0.3")
    ex.merge(T0 + 70, m2, 0)                                            # 0 份的合并：不改变持仓
    tx = ex._tx()
    ex.redeem(T0 + 950, m2, 1, 10, 10, tx=tx)                            # 赢的一侧（带 token_id）
    ex.trade(T0 + 80, m3, 1, "BUY", 8, "0.25")                          # 输的一侧，从不赎回
    ex.trade(T0 + 90, m3, 0, "BUY", 3, "0.6")                           # 赢的一侧，没有赎回
    ex.reward(T0 + 1000, 1.5)
    ex.withdraw(T0 + 2000, 50)
    return {"m1": m1, "m2": m2, "m3": m3}


@pytest.mark.parametrize("prices, left", [(("0.5", "0.5"), 0), (("1", "0"), 100)], ids=["voided", "partial"])
def test_a_redemption_without_token_is_booked_by_the_settlement_price(cfg, ex, prices, left):
    """赎回行没有代币编号、outcome_index 是 999，现金正好是持仓的一半：按 50/50 作废的市场是全部赎回；结算价是 1 和 0 的只赎回了一半，不能把份额清掉。"""
    c = ex.market(1, "btc-updown-15m-1780000200", prices=prices)
    ex.deposit(T0, 200)
    ex.trade(T0 + 10, c, 0, "BUY", 100, "0.6")
    ex.redeem(T0 + 900, c, 0, 50, 50, with_token=False)
    ex.activity[-1]["outcome_index"] = 999
    real = ex._official_rows                    # 假接口的官方数字按 outcome_index 找代币，这里换回来
    ex._official_rows = lambda: [{**r, "outcome_index": 0} if r["type"] == "REDEEM" else r for r in real()]
    e = make_env(cfg, ex)
    s = run_pipeline(e, ex.wallet)[2]
    assert e.storage.one("SELECT SUM(share_delta) FROM ledger_full") == left
    assert s["self_check_passed"] is (left == 0) and s["unknown_events"] == (1 if left else 0)


def test_a_market_gamma_does_not_know_keeps_the_name_the_feeds_give(cfg, ex):
    """真实的例子：黄金和白银的 15 分钟市场，Gamma 查不到，成交接口自己带着名字。筛选按那个名字算进了盈利，导出的逐市场表里
    名字却是空的：按名字挑出来相加，与筛选的数对不上。"""
    known, lost, untraded = (ex.market(n, f"{c}-updown-15m-1780000200") for n, c in ((1, "btc"), (2, "xag"), (3, "xau")))
    ex.deposit(T0, 200)
    for c in (known, lost):
        ex.trade(T0 + 10, c, 0, "BUY", 10, "0.4")
        ex.trade(T0 + 20, c, 0, "SELL", 5, "0.6")
    ex.split(T0 + 30, untraded, 8)                                          # 只拆分、赎回过，没有成交：名字只有活动接口里有
    ex.redeem(T0 + 900, untraded, 0, 8, 8)
    real, held = ex._markets, ex.official_positions

    def without_it(q):
        keep, ex.markets = ex.markets, {known: ex.markets[known]}
        try:
            return real(q)
        finally:
            ex.markets = keep
    ex._markets = without_it
    ex.official_positions = lambda: [p for p in held() if p["condition_id"] == known]
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    assert e.storage.one("SELECT COUNT(*) FROM dim_markets") == 1
    for table in ("pnl_decomposition", "closings"):
        assert set(e.storage.rows(f"SELECT condition_id, slug FROM {table}")) == {
            (known, "btc-updown-15m-1780000200"), (lost, "xag-updown-15m-1780000200"), (untraded, "xau-updown-15m-1780000200")}
    assert e.storage.rows("SELECT event_slug, outcome FROM pnl_decomposition WHERE condition_id = ?", [lost]) == [
        ("xag-updown-15m-1780000200", "Up")]


def test_offline_end_to_end_matches_official_and_chain(cfg, ex):
    ms = story(ex)
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    assert pairing["paired"] == 7 and pairing["unpaired_activity"] == 0
    assert s["fills"] == 7 and s["markets"] == 3 and s["taker_fills"] == 5 and s["maker_fills"] == 2
    assert s["self_check_passed"], s["self_checks"]
    assert s["negative_positions"] == 0 and s["unknown_events"] == 0 and s["price_missing_positions"] == 0
    # m1：买 10@0.505 + 买 10@0.4，卖 4 收 2.75，赎回 6 得 6，另一侧 10 份作废 -> 2.75 + 6 − 5.05 − 4 = −0.30
    # m2：拆分 5（成本各 2.5），卖 Up 5 收 3，买 Down 5 付 1.5，赎回 Down 10 得 10 -> 3 + 10 − 5 − 1.5 = 6.50
    # m3：Down 8 份输掉（−2），Up 3 份赢了没赎回（3 − 1.8 = 1.2） -> −0.80
    assert D(s["total_pnl_fifo"]) == D("5.40") and D(s["income"]) == D("1.5") and D(s["fees_usdc"]) == D("0.10")
    assert D(s["settled_unredeemed_fifo"]) == D("-0.80") and D(s["holdings_value"]) == D(3)
    per = dict(e.storage.rows("SELECT slug, SUM(total_pnl_fifo) FROM pnl_decomposition GROUP BY 1"))
    assert per == {"btc-updown-15m-1780000200": D("-0.30"), "eth-updown-15m-1780000200": D("6.50"),
                   "sol-updown-5m-1780000200": D("-0.80")}
    # 平仓：卖出 2 次；m1 的赎回（含清掉的另一侧）合成 1 次；m2 的赎回 1 次；m3 未赎回的在结算时记 1 次
    kinds = dict(e.storage.rows("SELECT kind, COUNT(*) FROM closings GROUP BY 1"))
    assert kinds == {"SELL": 2, "REDEEM": 2, "SETTLE": 1}
    assert e.storage.one("SELECT pnl_fifo FROM closings WHERE kind = 'SETTLE'") == D("-0.80")
    # 完整性：笔数等于官方，份额核对全部一致
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)
    assert rep["status"] == "complete" and rep["counts"]["result"] == "equal"
    assert rep["shares"]["compared"] == 6 and rep["shares"]["ok"] == 6 and rep["shares"]["passed"]
    assert "数据完整性报告" in dq.integrity_markdown({**rep, "anomaly_counts": []})
    # 链上：现金余额核对没有差额，抽样全部一致，角色一致
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    cash = v.cash_check()
    assert cash["status"] == "passed" and cash["max_abs_diff"] == "0.000000" and cash["points"] >= 2
    smp = v.sample_check(60, seed=1)
    assert smp["checked"] == smp["ok"] == smp["sampled"] and smp["role_checked"] == smp["role_ok"] > 0
    row = e.storage.dicts("SELECT * FROM fact_trades WHERE recon_status = 'verified_chain' LIMIT 1")[0]
    assert row["block_number"] >= BLOCK0 and row["gas_used"] == 210000 and row["maker"] == ex.wallet
    # 对账：逐市场与官方一致
    rec = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market, cash_status=cash["status"])
    assert rec["passed"] and rec["verdict"] == "达标" and rec["all"]["markets"] == 3
    assert rec["all"]["share_le_1"] == 1.0 and abs(rec["all"]["diff_total"]) < D("0.0001")
    assert rec["totals"]["ours_fills"] == rec["totals"]["official_trade_count"] == 7
    e.storage.close()


def test_export_formats_row_counts_and_token_id_precision(cfg, ex, tmp_path):
    story(ex)
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    out = export_wallet(e.storage, ex.wallet, tmp_path / "exp", ["csv", "json", "jsonl", "parquet"])
    files = out["files"]
    assert {n.split(".")[0] for n in files} == {"trades", "transfers", "positions", "prices", "pnl_summary"}
    assert len(files) == 20 and all(len(v["sha256"]) == 64 for v in files.values())
    with open(tmp_path / "exp" / "trades.csv", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == files["trades.csv"]["rows"] == 7
    assert {r["token_id"] for r in rows} <= {t for m in ex.markets for t in ex.tokens(m)}     # 71 位数字原样保留
    assert all(len(r["token_id"]) == 71 for r in rows)
    raw = (tmp_path / "exp" / "trades.csv").read_text(encoding="utf-8").splitlines()[1]
    assert f'"{rows[0]["token_id"]}"' in raw                                             # 按字符串保存（带引号）
    js = json.loads((tmp_path / "exp" / "trades.json").read_text(encoding="utf-8"))
    jl = [json.loads(x) for x in (tmp_path / "exp" / "trades.jsonl").read_text(encoding="utf-8").splitlines()]
    pq = e.storage.rows(f"SELECT COUNT(*), SUM(usdc_amount) FROM read_parquet('{tmp_path / 'exp' / 'trades.parquet'}')")
    assert len(js) == len(jl) == pq[0][0] == 7 and isinstance(js[0]["token_id"], str)
    total = sum(D(r["usdc_amount"]) for r in rows)
    assert total == pq[0][1] == sum(D(str(r["usdc_amount"])) for r in jl)                  # 重新读入后合计不变
    assert "slippage_bps" in rows[0] and "ref_price" in rows[0]
    with pytest.raises(ValueError, match="不支持的导出格式"):
        export_wallet(e.storage, ex.wallet, tmp_path / "x", ["xlsx"])
    e.storage.close()


def test_fewer_fills_than_official_is_incomplete_and_located_by_date(cfg, ex):
    story(ex)
    ex.stats_trade_count = 9                       # 官方说有 9 笔，接口只给了 7 笔
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)
    assert rep["status"] == "incomplete" and not rep["complete"]
    assert rep["counts"]["result"] == "less" and rep["counts"]["diff_vs_official"] == -2
    assert "locate" in rep
    ex.stats_trade_count = 6                       # 官方比我方少：没有哪个代币是官方比我方大 -> 官方少计
    e.data.user_stats(ex.wallet)
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, {"status": "passed"})
    assert rep["status"] == "official_undercount" and rep["complete"]
    e.storage.close()


def test_missing_buy_shows_up_in_share_check(cfg, ex):
    ms = story(ex)
    e = make_env(cfg, ex)
    # 官方记录里这个代币多 3 份（等于我方漏了 3 份的买入）
    real = ex.official_positions

    def tampered():
        rows = real()
        for r in rows:
            if r["token_id"] == ex.tokens(ms["m3"])[0]:
                r["total_size"] += 3
        return rows
    ex.official_positions = tampered
    out, pairing, s = run_pipeline(e, ex.wallet)
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)
    assert rep["status"] == "incomplete" and len(rep["shares"]["ours_smaller"]) == 1
    assert rep["shares"]["ours_smaller"][0]["slug"] == "sol-updown-5m-1780000200"
    e.storage.close()


def test_window_only_run_compares_inside_the_window(cfg, ex):
    story(ex)
    end = NOW - 600                                          # 与真实的拉取一样，留出最近 10 分钟
    e = make_env(cfg, ex)
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades
    e.data.fetch_wallet(ex.wallet, T0 + 45, end=end, parallel=1)
    e.gamma.markets_by_conditions(list(ex.markets))
    pairing = build_fact_trades(e.storage, e.cfg, ex.wallet, "t1")
    s = build_ledger(e.storage, e.cfg, ex.wallet, "t1", window_only=True)
    assert s["fills"] == 4 and s["window_only"]
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, (T0 + 45, end), pairing)
    assert rep["status"] in ("window", "incomplete") and rep["counts"]["result"] == "window"
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    cash = v.cash_check(window=(T0 + 45, end))
    assert cash["status"] == "passed" and cash["first_diff"] == cash["last_diff"] != "0.000000"   # 首尾差额相同
    e.storage.close()


def test_chain_verified_fields_survive_a_rebuild(cfg, ex):
    """抽样核对写回的状态、区块号、gas、对手方不能被之后的重新构建冲掉（run 在核对之后还会再 build 一次）。"""
    story(ex)
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").sample_check(60, seed=1)
    before = e.storage.rows("SELECT tx_hash, recon_status, block_number, gas_used, maker FROM fact_trades ORDER BY 1")
    assert all(r[1] == "verified_chain" and r[2] and r[3] == 210000 for r in before)
    run_pipeline(e, ex.wallet)
    after = e.storage.rows("SELECT tx_hash, recon_status, block_number, gas_used, maker FROM fact_trades ORDER BY 1")
    assert after == before
    assert e.storage.count("fact_activity", "recon_status = 'verified_chain'") > 0
    e.storage.close()

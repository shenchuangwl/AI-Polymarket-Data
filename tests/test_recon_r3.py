"""链上重建与真实盈亏核对的回归测试：“已解释”要有上限、官方数据缺失不算通过、正常的活跃钱包不误判、
链上持仓清单、“通过”由什么组成。SYNTHETIC TEST FIXTURE（节点地址、钱包和金额都是编造的）。"""
from __future__ import annotations

import csv
import json
from datetime import datetime, timezone
from decimal import Decimal as D

import pytest

from pm_data import chain_recover as cr
from pm_data import cli, pnl_recon
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import ETHERSCAN_KEY, EXCHANGE_V1, T0, FakeExchange
from tests.test_chain_recover import _verify_script, check, cli_env, rc_cfg, recover, small_wallet, two_phase_wallet
from tests.test_pnl_recon import ROUND_OK, active_wallet, items, markets, official_as_of, out_dir, simple_wallet

EXPLAINED, UNEXPLAINED, NOT_CHECKED = "差异（已解释）", "差异（未解释）", "没有核对"
PASS, PENDING, REVIEW, FAIL = "通过", "通过（网页数字待人工复核）", "待人工复核", "未通过"


def env_of(cfg, name: str, ex: FakeExchange, **conf):
    """同一个测试里要几个互不相干的钱包时，各用一个数据目录。"""
    return make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / name), **conf), ex)


def stats_over(ex: FakeExchange, **over) -> None:
    """改掉官方统计 all_time_pnl 里的某几个数；值是 None 就去掉这个字段。"""
    real = ex.user_stats

    def stats():
        st = real()
        for k, v in over.items():
            if v is None:
                st["all_time_pnl"].pop(k, None)
            else:
                st["all_time_pnl"][k] = v
        return st
    ex.user_stats = stats


def holder(ex: FakeExchange, shares: int = 10, slug: str = "long-market-x", n: int = 1, ts: int = T0 + 10) -> str:
    """买入一个还没结算的市场，一直拿着（市价 0.5，成本 0.5）。返回代币编号。"""
    m = ex.market(n, slug, closed=False, prices=("0.5", "0.5"))
    ex.deposit(T0 + 1, 1000)
    ex.trade(ts, m, 0, "BUY", shares, "0.5")
    return ex.tokens(m)[0]


def iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def verdicts(d, said: list[str]) -> set[str]:
    """同一次运行在四个地方写出的核对结论：终端最后一行、chain_recovery.json、pnl_reconciliation.md、
    reconstruction_notes.md。必须是同一个。"""
    doc = json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    notes = (d / "reconstruction_notes.md").read_text(encoding="utf-8")
    term = next(ln for ln in reversed(said) if ln.startswith("结论："))
    return {term.split("真实盈亏核对：")[1], doc["reconciliation"]["verdict"],
            next(ln for ln in md.splitlines() if ln.startswith("- 结论：")).split("**")[1],
            next(ln for ln in notes.splitlines() if ln.startswith("- 结论：")).split("真实盈亏核对：**")[1].split("**")[0]}


# ============================================================================ 1. “已解释”要有上限
@pytest.mark.parametrize("field,name,wrong", [("trade_pnl", "扣手续费前的盈亏", 12.0),
                                              ("realized_pnl", "扣手续费后的盈亏", 11.95),
                                              ("economic_pnl", "含返佣的盈亏", 11.95)])
def test_a_derived_figure_must_differ_by_exactly_the_sum_of_the_figures_it_comes_from(cfg, ex, field, name, wrong):
    """仍在交易的钱包：成交盈亏、手续费在截止区块都与官方相等，只有一个派生口径多 7。修复前被引用的行“算到截止区块
    与官方相等”也标成已解释，派生行跟着算已解释，退出码 0。"""
    s = active_wallet(ex)
    official_as_of(ex, s["cut"], **{field: wrong})
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert it[name]["status"] == UNEXPLAINED and D(it[name]["diff"]) == D(-7) and "没有找到原因" in it[name]["reason"]
    others = {"扣手续费前的盈亏", "扣手续费后的盈亏", "含返佣的盈亏", "成交盈亏合计", "手续费"} - {name}
    assert all(it[k]["status"] == EXPLAINED for k in others), {k: it[k]["status"] for k in others}
    assert check(res, "trade_count")["status"] == check(res, "pnl_vs_official")["status"] == "passed"
    assert res["reconciliation"]["verdict"] == FAIL and res["exit_code"] == 4
    e.storage.close()


def test_economic_pnl_that_is_off_on_an_idle_wallet_is_not_explained_by_two_rows_that_agree(cfg, ex):
    """不再交易的钱包：position_pnl、wallet_income 都相等，只有 economic_pnl 多 300。修复前写“原因见这两项”，而那两项
    都是“一致”，结论“通过”。"""
    simple_wallet(ex)
    stats_over(ex, economic_pnl=308.2)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=8.30"))
    res = recover(e, ex.wallet)
    row = items(d)["含返佣的盈亏"]
    assert row["status"] == UNEXPLAINED and D(row["diff"]) == D(-300)
    assert res["reconciliation"]["verdict"] == FAIL and res["exit_code"] == 4
    e.storage.close()


def test_combo_and_pool_pnl_are_taken_out_of_every_official_figure_before_comparing(cfg, ex):
    """官方的几个口径都含组合投注和做市池，“成交盈亏合计”一行把它们减掉了：派生行也要先减成同一个口径再比。"""
    simple_wallet(ex)                                         # 链上：成交盈亏 8.2，扣手续费前 8.3
    stats_over(ex, position_pnl=12.2, realized_combo_pnl=3.0, realized_lp_pnl=1.0, trade_pnl=12.3, realized_pnl=12.2,
               economic_pnl=12.2)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert it["成交盈亏合计"]["status"] == "一致"
    for name in ("扣手续费前的盈亏", "扣手续费后的盈亏", "含返佣的盈亏", "排行榜盈亏"):
        assert it[name]["status"] == EXPLAINED and "组合投注" in it[name]["reason"], (name, it[name])
    assert res["exit_code"] == 0 and res["reconciliation"]["verdict"] == PENDING
    e.storage.close()
    ex2 = FakeExchange()
    simple_wallet(ex2)
    stats_over(ex2, position_pnl=12.2, realized_combo_pnl=3.0, realized_lp_pnl=1.0, trade_pnl=14.3, realized_pnl=12.2,
               economic_pnl=12.2)
    e2 = env_of(cfg, "off", ex2)
    res2 = recover(e2, ex2.wallet)
    assert items(out_dir(e2, ex2))["扣手续费前的盈亏"]["status"] == UNEXPLAINED and res2["exit_code"] == 4
    e2.storage.close()


@pytest.mark.parametrize("official,status,verdict,code", [
    ("5000", UNEXPLAINED, FAIL, 4),               # 只有 10 份，官方却记成 +5000
    ("10.02", UNEXPLAINED, FAIL, 4),              # 刚超出“持有份额 10 + 逐市场阈值 0.01”
    ("10.005", EXPLAINED, REVIEW, 3)])            # 在上限之内：取价时刻不同；总额超出标准，那一项没有核对
def test_open_holdings_explain_a_market_difference_only_up_to_the_shares_held(cfg, ex, official, status, verdict, code):
    ex.official_overrides[holder(ex)] = D(official)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    ms = markets(out_dir(e, ex))
    assert len(ms) == 1 and ms[0]["status"] == status, ms
    assert "10.000000" in ms[0]["reason"]                     # 写明上限：持有多少份
    # 取价时刻不同只能解释判定标准（1 USDC）之内的总额差：再大，总额这一行是没有核对，不是已解释
    assert items(out_dir(e, ex))["成交盈亏合计"]["status"] == (NOT_CHECKED if status == EXPLAINED else UNEXPLAINED)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    e.storage.close()


def test_two_open_markets_with_offsetting_errors_are_both_unexplained(cfg, ex):
    """两个未结算市场官方各错 +5000 和 −5000，总额抵消：修复前两行都写“取价时刻不同”，结论“通过”、退出码 0。"""
    x, y = holder(ex), holder(ex, slug="long-market-y", n=2, ts=T0 + 20)
    ex.official_overrides.update({x: D(5000), y: D(-5000)})
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=0.00"))
    res = recover(e, ex.wallet)
    assert check(res, "pnl_vs_official")["status"] == "passed"
    assert [m["status"] for m in markets(d)] == [UNEXPLAINED] * 2
    assert res["reconciliation"]["verdict"] == FAIL and res["exit_code"] == 4
    e.storage.close()


def test_the_share_limit_also_applies_to_unrealized_leaderboard_and_holdings(cfg, ex):
    """修复前只要还有未结算的持仓，“未实现盈亏”“排行榜盈亏”“当前持仓市值”三行相差多少都是已解释。"""
    tok = holder(ex)
    value = {"v": 5.0}
    real = ex.official_positions
    ex.official_positions = lambda: [{**p, "current_value": value["v"]} if p["token_id"] == tok else p for p in real()]
    off = {"unrealized_pnl": 5000.0}
    real_stats = ex.user_stats

    def stats():
        st = real_stats()
        st["all_time_pnl"].update(off)
        return st
    ex.user_stats = stats
    e = make_env(rc_cfg(cfg), ex)
    value["v"] = 60.0                                         # 链上 10 份 × 0.5 = 5，官方 60：10 份最多值 10
    run_pipeline(e, ex.wallet)
    board = {"pnl": 7000.0, "volume": 1.0}
    e.data.leaderboard_user = lambda w: board
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    for name in ("未实现盈亏", "排行榜盈亏", "当前持仓市值"):
        assert it[name]["status"] == UNEXPLAINED and "10.000000" in it[name]["reason"], (name, it[name])
    assert res["reconciliation"]["verdict"] == FAIL and res["exit_code"] == 4
    # 在持有份额之内：排行榜和持仓市值是取价时刻不同；未实现盈亏没法算到同一时刻，记“没有核对”
    off["unrealized_pnl"], board["pnl"], value["v"] = 3.0, 3.0, 8.0
    e.data.positions(ex.wallet, "OPEN")
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert (it["未实现盈亏"]["status"], it["排行榜盈亏"]["status"], it["当前持仓市值"]["status"]) == \
        (NOT_CHECKED, EXPLAINED, EXPLAINED)
    assert res["reconciliation"]["verdict"] == REVIEW and res["exit_code"] == 3
    e.storage.close()


def test_an_out_of_step_leaderboard_is_only_unchecked_as_far_as_later_activity_can_reach(cfg, ex):
    """排行榜没有给出截止区块：官方截止之后钱包又动过时，它与 user-stats 不同步是“没有核对”。但截止之后的那几笔交易能让
    盈亏变多少是有限的（现金和份额的变化之和），差得比这还多就是未解释。"""
    s = active_wallet(ex)                                     # 截止之后买入 20 份（10.1 USDC）、赎回 20 份（20 USDC）
    official_as_of(ex, s["cut"])
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    for pnl, status, verdict, code in ((14.85, NOT_CHECKED, REVIEW, 4), (7000.0, UNEXPLAINED, FAIL, 4)):
        e.data.leaderboard_user = lambda w, pnl=pnl: {"pnl": pnl, "volume": 1.0}
        res = recover(e, ex.wallet)
        assert items(out_dir(e, ex))["排行榜盈亏"]["status"] == status, pnl
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), pnl
    e.storage.close()
    ex2 = FakeExchange()                                      # 截止之后只有一笔充值：盈亏不会变，差 7,000 没有理由
    holder(ex2)
    ex2.deposit(T0 + 6000, 1)
    official_as_of(ex2, T0 + 5000)
    e2 = env_of(cfg, "deposit", ex2)
    run_pipeline(e2, ex2.wallet)
    e2.data.leaderboard_user = lambda w: {"pnl": 7000.0, "volume": 1.0}
    res2 = recover(e2, ex2.wallet)
    assert items(out_dir(e2, ex2))["排行榜盈亏"]["status"] == UNEXPLAINED and res2["exit_code"] == 4
    e2.storage.close()


def test_a_page_positions_value_far_beyond_the_open_shares_is_not_a_matter_of_timing(cfg, ex):
    """主页上的持仓市值：未结算的 10 份现在值 5，页面写 8 是取价时刻不同，写 55 就不是了（10 份最多值 10）。"""
    holder(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    emb = pnl_recon.fetch_page(e.client, e.cfg, ex.wallet)
    assert emb["positionsValue"] == "5"
    for value, status in (("8", "一致"), ("55", UNEXPLAINED)):
        pnl_recon.save_embedded(d, {**emb, "positionsValue": value})
        res = recover(e, ex.wallet)
        assert items(d)["当前持仓市值"]["status"] == status, value
        assert res["exit_code"] == (0 if status == "一致" else 4)
    (d / pnl_recon.PAGE_FILE).unlink()
    for value, status in (("8", "一致"), ("55", UNEXPLAINED)):    # 人工填写的同样处理
        pnl_recon.save_page(d, pnl_recon.parse_page_values(f"profit_loss=0.00,positions_value={value}"))
        res = recover(e, ex.wallet)
        assert items(d)["当前持仓市值"]["status"] == status, value
        assert res["exit_code"] == (0 if status == "一致" else 4)
    e.storage.close()


def test_manual_positions_value_may_leave_out_settled_shares_like_the_page_does(cfg, ex):
    """主页的持仓市值只算未结算的持仓。人工照抄这个数时，不能因为它不含已结算未赎回的份额就判未通过。"""
    small_wallet(ex)                                          # 5 份赢的没有赎回（值 5），没有未结算的持仓
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=2.80,predictions=2,volume=29,positions_value=0"))
    res = recover(e, ex.wallet)
    row = items(d)["当前持仓市值"]
    assert (row["official_page"], row["status"]) == ("0", "一致") and "已结算未赎回" in row["reason"]
    assert res["reconciliation"]["verdict"] == PASS and res["exit_code"] == 0
    e.storage.close()


def test_a_taker_rebate_larger_than_the_whole_wallet_income_is_impossible(cfg, ex):
    simple_wallet(ex)
    ex.reward(T0 + 1000, 1.5)
    stats_over(ex, taker_rebate=5000.0)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["其中吃单返佣"]
    assert row["status"] == UNEXPLAINED and "wallet_income" in row["reason"] and res["exit_code"] == 4
    e.storage.close()
    ex2 = FakeExchange()                                      # 比合计少是正常的：别的收入也在合计里
    simple_wallet(ex2)
    ex2.reward(T0 + 1000, 1.5)
    stats_over(ex2, taker_rebate=1.0)
    e2 = env_of(cfg, "less", ex2)
    res2 = recover(e2, ex2.wallet)
    assert items(out_dir(e2, ex2))["其中吃单返佣"]["status"] == EXPLAINED and res2["exit_code"] == 0
    e2.storage.close()


def test_legacy_contract_fees_explain_a_difference_only_up_to_the_fee_written_in_the_logs(cfg, ex):
    """旧合约日志里的 fee 是退还之前的数：实付的不会比它多。修复前只要有一笔旧合约成交，手续费相差多少都算已解释。"""
    def legacy(x: FakeExchange) -> None:
        m = x.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
        x.deposit(T0 + 1, 100)
        x.trade(T0 + 10, m, 0, "BUY", 10, "0.5", exchange=EXCHANGE_V1)
        x.trade(T0 + 20, m, 0, "SELL", 10, "0.6", usdc="5.925", exchange=EXCHANGE_V1, v1_log_fee="0.1")
    legacy(ex)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert (it["手续费"]["chain"], it["手续费"]["official_api"], it["手续费"]["status"]) == ("0.000000", "0.075000", EXPLAINED)
    assert "0.100000" in it["手续费"]["reason"] and it["扣手续费前的盈亏"]["status"] == EXPLAINED
    assert res["exit_code"] == 0
    e.storage.close()
    ex2 = FakeExchange()
    legacy(ex2)
    stats_over(ex2, fees_paid=-3.0)
    e2 = env_of(cfg, "over", ex2)
    res2 = recover(e2, ex2.wallet)
    assert items(out_dir(e2, ex2))["手续费"]["status"] == UNEXPLAINED and res2["exit_code"] == 4
    e2.storage.close()


def test_the_cash_identity_can_only_be_off_by_the_cost_of_holdings_without_a_price(cfg, ex, monkeypatch):
    """现金恒等式两边不相等，只有一种说得出的原因：取不到价格的持仓，它的成本不在盈亏里——差额恰好等于这笔成本。
    份额转入转出、转换、负持仓都不会让它不成立（修复前有这些就一律算已解释）。"""
    holder(ex)
    e = make_env(rc_cfg(cfg), ex)                             # 没有先取官方持仓：未结算的 10 份没有市价
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["现金恒等式：提现 − 充值 + 余额"]
    assert res["pnl"]["price_missing"] == 1 and res["pnl"]["price_missing_cost"] == "5.000000"
    assert row["status"] == EXPLAINED and D(row["diff"]) == D(-5) and "5.000000" in row["reason"]
    e.storage.close()
    ex2 = FakeExchange()
    m = ex2.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex2.deposit(T0 + 1, 100)
    ex2.token_transfer_in(T0 + 5, m, 0, 3)
    ex2.trade(T0 + 10, m, 0, "BUY", 10, "0.5")
    ex2.redeem(T0 + 900, m, 0, 12, 12)
    e2 = env_of(cfg, "transfer", ex2)
    recover(e2, ex2.wallet)
    assert items(out_dir(e2, ex2))["现金恒等式：提现 − 充值 + 余额"]["status"] == "一致"
    # 盈亏算错 100：有份额转入也不是理由
    real = cr.compute_pnl

    def off_by_100(*a, **kw):
        out = real(*a, **kw)
        return {**out, "total": out["total"] + 100, "realized": out["realized"] + 100}
    monkeypatch.setattr(cr, "compute_pnl", off_by_100)
    recover(e2, ex2.wallet)
    assert items(out_dir(e2, ex2))["现金恒等式：提现 − 充值 + 余额"]["status"] == UNEXPLAINED
    e2.storage.close()


def two_open(ex: FakeExchange, official_x: str) -> None:
    """官方截止（T0 + 5000）时持有 X、Y 各 10 份，之后把 Y 卖掉。official_x：官方把 X 市场记成多少。"""
    x = holder(ex)
    my = ex.market(2, "long-market-y", closed=False, prices=("0.5", "0.5"))
    ex.trade(T0 + 20, my, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 6000, my, 0, "SELL", 10, "0.5")
    ex.official_overrides[x] = D(official_x)
    official_as_of(ex, T0 + 5000)


def test_a_bigger_difference_never_gives_a_milder_exit_code(cfg, ex):
    """截止时持有、现在已经卖掉的未结算代币没有市价。修复前差额在“容差 + 不确定份额”之内时退出码 3，远超出时反而
    落到“取不到价格”那一支，不带标记、退出码 0。"""
    two_open(ex, "8")                                         # 在 X 的 10 份之内
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    pv = check(res, "pnl_vs_official")
    assert pv["status"] == "not_checked" and pv["unavailable"] is True and res["exit_code"] == 3
    assert res["reconciliation"]["verdict"] == REVIEW
    e.storage.close()
    ex2 = FakeExchange()
    two_open(ex2, "5000")
    e2 = env_of(cfg, "far", ex2)
    run_pipeline(e2, ex2.wallet)
    res2 = recover(e2, ex2.wallet)
    assert check(res2, "pnl_vs_official")["status"] == "failed" and res2["exit_code"] == 4
    assert res2["reconciliation"]["verdict"] == FAIL
    e2.storage.close()


def test_a_holding_without_any_price_makes_the_total_unavailable_not_silently_unchecked(cfg, ex):
    """现在就持有、却取不到市价的未结算代币：没有核对，而且要带 unavailable（退出码 3）；差额比持有份额还大就是未通过。"""
    ex.official_overrides[holder(ex)] = D(4)                  # 官方按 0.9 估值：+4；链上没有给这 10 份估值
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    pv = check(res, "pnl_vs_official")
    assert res["pnl"]["price_missing"] == 1 and pv["status"] == "not_checked" and pv["unavailable"] is True
    assert "pnl_vs_official" in res["unavailable_checks"] and res["exit_code"] == 3
    assert markets(out_dir(e, ex))[0]["status"] == NOT_CHECKED and res["reconciliation"]["verdict"] == REVIEW
    e.storage.close()
    ex2 = FakeExchange()
    ex2.official_overrides[holder(ex2)] = D(400)
    e2 = env_of(cfg, "far", ex2)
    res2 = recover(e2, ex2.wallet)
    assert check(res2, "pnl_vs_official")["status"] == "failed" and res2["exit_code"] == 4
    assert markets(out_dir(e2, ex2))[0]["status"] == UNEXPLAINED
    e2.storage.close()


def test_an_official_figure_equal_to_the_scan_end_value_but_not_to_the_cutoff_value_is_a_difference(cfg, ex):
    """官方说自己只统计到截止区块，数字却等于链上算到扫描终点的数。修复前逐项对比先拿扫描终点的数去比，记“一致”，
    结论“通过（网页数字待人工复核）”，而成交笔数、累计盈亏两项是未通过。"""
    s = active_wallet(ex)
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"].update(source_block=ex.block(s["cut"]), timestamp=s["cut"])
        return st
    ex.user_stats = stats
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert (it["成交笔数"]["chain"], it["成交笔数"]["official_api"], it["成交笔数"]["diff"]) == ("2", "2", "-1")
    assert it["成交笔数"]["status"] == it["成交盈亏合计"]["status"] == UNEXPLAINED
    assert check(res, "trade_count")["status"] == check(res, "pnl_vs_official")["status"] == "failed"
    assert res["reconciliation"]["verdict"] == FAIL and res["exit_code"] == 4
    e.storage.close()


BIG = 5000.0


@pytest.mark.parametrize("kind", ["idle", "active", "holder", "unlisted_reward"])
def test_no_single_official_figure_can_be_wrong_by_5000_without_being_reported(cfg, ex, kind):
    """逐个把官方的一个数字改错 5,000：无论哪种钱包，都不能以退出码 0 结束，这一行也不能标成已解释。"""
    conf = {}
    if kind == "idle":
        small_wallet(ex)
    elif kind == "active":
        official_as_of(ex, active_wallet(ex)["cut"])
    elif kind == "holder":
        holder(ex)
        ex.deposit(T0 + 6000, 1)
        official_as_of(ex, T0 + 5000)
    else:
        conf = {"chain.recover.reward_senders": []}
        small_wallet(ex)
    e = make_env(rc_cfg(cfg, **conf), ex)
    run_pipeline(e, ex.wallet)
    base = recover(e, ex.wallet)
    assert base["exit_code"] == 0, (kind, base["reconciliation"]["summary"])
    real, board = ex.user_stats, e.data.leaderboard_user
    names = {"trade_count": "成交笔数", "volume": "成交份额", "volume_usdc": "成交额（不含手续费）", "fees_paid": "手续费",
             "wallet_income": "返佣和奖励", "taker_rebate": "其中吃单返佣", "unrealized_pnl": "未实现盈亏",
             "position_pnl": "成交盈亏合计", "trade_pnl": "扣手续费前的盈亏", "realized_pnl": "扣手续费后的盈亏",
             "economic_pnl": "含返佣的盈亏", "leaderboard": "排行榜盈亏"}
    for field, name in names.items():
        def stats(field=field):
            st = real()
            if field != "leaderboard":
                st["all_time_pnl"][field] += -BIG if field == "fees_paid" else (int(BIG) if field == "trade_count" else BIG)
            return st
        ex.user_stats = stats
        # 排行榜照旧等于官方没有改错的 position_pnl，只有轮到它自己时才错
        e.data.leaderboard_user = lambda w, field=field: {"pnl": real()["all_time_pnl"]["position_pnl"]
                                                          + (BIG if field == "leaderboard" else 0)}
        res = recover(e, ex.wallet)
        row = items(out_dir(e, ex))[name]
        assert row["status"] in (UNEXPLAINED, NOT_CHECKED), (kind, field, row)
        assert res["exit_code"] != 0 and not res["reconciliation"]["verdict"].startswith(PASS), (kind, field)
    ex.user_stats, e.data.leaderboard_user = real, board
    e.storage.close()


# ---------------------------------------------------------------------------- 总闸：结论、status、退出码的对应关系
def _pass(ex, d, e):
    simple_wallet(ex)
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=8.30"))


def _stats_error(ex, d, e):
    simple_wallet(ex)

    def boom(*a, **k):
        raise RuntimeError("HTTP 503")
    e.data.user_stats = boom


def _balance_error(ex, d, e):
    from pm_data.collectors.chain import NodeFailure
    simple_wallet(ex)

    def boom(*a, **k):
        raise NodeFailure("no archive")
    e.chain.token_balance_at = boom


def _positions_error(ex, d, e):
    simple_wallet(ex)

    def boom(*a, **k):
        raise RuntimeError("HTTP 503")
    e.data.positions = boom


def _closed_over_limit(ex, d, e):
    ex.official_overrides[simple_wallet(ex)["up"]] = D("8.7")          # 差 0.5：总额在标准之内，逐市场超过上限 0.4


def _closed_far_over(ex, d, e):
    ex.official_overrides[simple_wallet(ex)["up"]] = D(5000)


def _count_differs(ex, d, e):
    simple_wallet(ex)
    ex.stats_trade_count = 9


SCENARIOS = {
    "网页也对上了": (_pass, PASS, "passed", 0),
    "没有网页数字": (lambda ex, d, e: simple_wallet(ex), PENDING, "passed", 0),
    "已清仓市场超过上限": (_closed_over_limit, REVIEW, "needs_review", 4),
    "官方没有给截止点": (lambda ex, d, e: official_as_of(ex, active_wallet(ex)["cut"], drop=("source_block", "timestamp")),
                 REVIEW, "unavailable", 3),
    "截止时持有没结算的份额": (lambda ex, d, e: (holder(ex), stats_over(ex, position_pnl=-3.0, unrealized_pnl=-3.0,
                                                               trade_pnl=-3.0, economic_pnl=-3.0)),
                    REVIEW, "unavailable", 3),
    "官方持仓取不到": (_positions_error, REVIEW, "unavailable", 3),
    "官方统计为空": (lambda ex, d, e: (simple_wallet(ex), setattr(ex, "user_stats", lambda: {})), FAIL, "unavailable", 3),
    "官方统计报错": (_stats_error, FAIL, "unavailable", 3),
    "余额取不到": (_balance_error, FAIL, "unavailable", 3),
    "有未解释的差异": (lambda ex, d, e: (simple_wallet(ex), stats_over(ex, fees_paid=-9.0)), FAIL, "failed", 4),
    "成交笔数未通过": (_count_differs, FAIL, "failed", 4),
    "累计盈亏未通过、差额都在已清仓市场": (_closed_far_over, REVIEW, "failed", 4),
}


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_verdict_status_and_exit_code_go_together_and_all_four_outputs_agree(cfg, ex, name):
    """（结论、status、退出码）的几种组合固定下来；终端、chain_recovery.json、pnl_reconciliation.md、
    reconstruction_notes.md 写的是同一个结论；成交笔数或累计盈亏未通过时，结论不能是任何一种“通过”。"""
    setup, verdict, status, code = SCENARIOS[name]
    e = make_env(rc_cfg(cfg, **{"reconcile.closed_market_diff_max_usdc": 0.4}), ex)
    d = out_dir(e, ex)
    setup(ex, d, e)
    if name == "截止时持有没结算的份额":
        run_pipeline(e, ex.wallet)                            # 先有官方持仓的市价，未结算的份额才估得了值
    said: list[str] = []
    rec = cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client, say=said.append)
    res = rec.run(ex.wallet, source="rpc-logs")
    assert (res["reconciliation"]["verdict"], res["status"], res["exit_code"]) == (verdict, status, code), \
        (res["failed_checks"], res["unavailable_checks"], res["review_checks"], res["reconciliation"]["summary"])
    assert verdicts(d, said) == {verdict}
    if "failed" in (check(res, "trade_count")["status"], check(res, "pnl_vs_official")["status"]):
        assert not verdict.startswith(PASS)
        assert verdict == FAIL or "没有通过" in res["reconciliation"]["summary"]      # 复核的结论里也写明那一项未通过
    e.storage.close()


@pytest.mark.parametrize("check_name", ["_trade_count", "_pnl_vs_official"])
def test_a_failed_or_unchecked_step_4_total_always_keeps_the_verdict_from_passing(cfg, ex, monkeypatch, check_name):
    """总闸本身：逐项对比里看不出问题、网页也对上了，而成交笔数或累计盈亏一项是未通过或没有核对，结论仍然不能是“通过”。"""
    simple_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=8.30"))
    assert recover(e, ex.wallet)["reconciliation"]["verdict"] == PASS
    real = getattr(cr.ChainRecovery, check_name)
    for forced, verdict, status, code in (({"status": "failed"}, FAIL, "failed", 4),
                                          ({"status": "not_checked", "unavailable": True}, REVIEW, "unavailable", 3)):
        monkeypatch.setattr(cr.ChainRecovery, check_name, lambda self, *a, forced=forced, **kw: {**real(self, *a, **kw), **forced})
        res = recover(e, ex.wallet)
        assert (res["reconciliation"]["verdict"], res["status"], res["exit_code"]) == (verdict, status, code), forced
    e.storage.close()


# ============================================================================ 2. 官方数据缺失不算通过
def test_an_unexplained_difference_is_not_softened_by_data_that_is_also_missing(cfg, ex):
    """官方统计缺一个字段（退出码 3），同时手续费又对不上：有未解释的差异就是未通过，退出码 4。"""
    simple_wallet(ex)
    stats_over(ex, trade_count=None, fees_paid=-9.0)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert items(out_dir(e, ex))["手续费"]["status"] == UNEXPLAINED
    assert res["reconciliation"]["verdict"] == FAIL and "pnl_reconciliation" in res["failed_checks"] and res["exit_code"] == 4
    e.storage.close()


@pytest.mark.parametrize("over,missing", [
    ({"trade_count": None}, "trade_count"), ({"position_pnl": None}, "position_pnl")])
def test_a_missing_official_figure_is_unavailable_even_when_the_page_agrees(cfg, ex, over, missing):
    """官方统计有应答，只缺一个字段：缺的那一项带 unavailable，另一项照常核对；结论写明官方统计为空，退出码 3。"""
    simple_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    d.mkdir(parents=True, exist_ok=True)
    pnl_recon.save_embedded(d, pnl_recon.fetch_page(e.client, e.cfg, ex.wallet))
    stats_over(ex, **over)
    res = recover(e, ex.wallet)
    lost, kept = ("trade_count", "pnl_vs_official") if missing == "trade_count" else ("pnl_vs_official", "trade_count")
    assert check(res, lost)["status"] == "not_checked" and check(res, lost)["unavailable"] is True
    assert "官方统计为空" in check(res, lost)["detail"] and check(res, kept)["status"] == "passed"
    rec = res["reconciliation"]
    assert not rec["verdict"].startswith(PASS) and "官方统计为空" in rec["summary"] and missing in rec["summary"]
    assert res["exit_code"] == 3 and {lost, "pnl_reconciliation"} <= set(res["unavailable_checks"])
    e.storage.close()


def test_an_empty_answer_marks_both_checks_unavailable(cfg, ex):
    simple_wallet(ex)
    ex.user_stats = lambda: {"proxy_wallet": ex.wallet, "trades": 1}         # 有应答，没有 all_time_pnl
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert res["unavailable_checks"] == ["trade_count", "pnl_vs_official", "pnl_reconciliation"] and res["exit_code"] == 3
    assert "官方统计为空" in res["reconciliation"]["summary"]
    e.storage.close()


def test_a_wallet_that_never_traded_does_not_need_official_statistics(cfg, ex):
    """链上没有任何成交：官方没有统计是正常的，维持退出码 0。"""
    ex.deposit(T0 + 1, 100)
    ex.user_stats = lambda: {}
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert res["exit_code"] == 0 and res["unavailable_checks"] == [], res["unavailable_checks"]
    assert check(res, "trade_count")["status"] == check(res, "pnl_vs_official")["status"] == "not_checked"
    assert "没有任何成交" in check(res, "trade_count")["detail"]
    e.storage.close()


def closed_and_lost(ex: FakeExchange) -> dict:
    """一个已经清仓的市场（官方在 CLOSED 里），一个输了、没有赎回的市场（官方在 OPEN 里）。"""
    s = simple_wallet(ex)
    m2 = ex.market(2, "btc-updown-5m-1780006000", prices=("0", "1"))
    ex.trade(T0 + 2000, m2, 0, "BUY", 20, "0.5", usdc="10.1")
    return {**s, "m2": m2}


def failing_positions(e, *broken: str):
    real = e.data.positions

    def positions(wallet, status="OPEN", **kw):
        if status in broken:
            raise RuntimeError("HTTP 503")
        return real(wallet, status, **kw)
    e.data.positions = positions
    return real


def test_markets_are_not_compared_when_no_official_positions_could_be_read(cfg, ex):
    """OPEN、CLOSED 都取不到。修复前每个已清仓的市场都被标成“链上已清仓、官方不符”，结论“待人工复核：官方的记录
    不符”、退出码 4，同一份报告的逐市场一节又写“这一节没有做”。"""
    closed_and_lost(ex)
    e = make_env(rc_cfg(cfg), ex)
    failing_positions(e, "OPEN", "CLOSED")
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    rec = res["reconciliation"]
    assert markets(d) == [] and rec["closed_market_diffs"]["count"] == 0
    assert rec["verdict"] == REVIEW and "官方逐市场记录" in rec["summary"] and "取不到" in rec["summary"]
    assert "官方的记录不符" not in rec["summary"] and "HTTP 503" in rec["summary"]
    assert res["exit_code"] == 3 and "pnl_reconciliation" in res["unavailable_checks"]
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8").split("## 逐市场对比")[1]
    assert "没有核对" in md and "HTTP 503" in md
    e.storage.close()


def test_only_the_open_half_of_the_official_positions_does_not_mean_the_official_record_is_missing(cfg, ex):
    """OPEN 取到、CLOSED 取不到：已清仓的市场记“没有核对”，不能写成“官方没有这个市场的记录”。库里从此只有 OPEN 的
    行，下一次执行要把 CLOSED 补取回来。"""
    closed_and_lost(ex)
    e = make_env(rc_cfg(cfg), ex)
    real = failing_positions(e, "CLOSED")
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    ms = markets(d)
    assert [(m["item"], m["status"]) for m in ms] == [("btc-updown-5m-1780000200", NOT_CHECKED)]
    assert "CLOSED" in ms[0]["reason"] and "没有这个市场的记录" not in (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert res["reconciliation"]["verdict"] == REVIEW and res["exit_code"] == 3
    assert res["reconciliation"]["closed_market_diffs"]["count"] == 0
    e.data.positions = real
    res = recover(e, ex.wallet)
    assert markets(d) == [] and res["exit_code"] == 0 and res["reconciliation"]["verdict"] == PENDING
    e.storage.close()


def test_only_the_closed_half_of_the_official_positions_leaves_the_held_markets_unchecked(cfg, ex):
    closed_and_lost(ex)
    e = make_env(rc_cfg(cfg), ex)
    failing_positions(e, "OPEN")
    res = recover(e, ex.wallet)
    ms = markets(out_dir(e, ex))
    assert [(m["item"], m["status"]) for m in ms] == [("btc-updown-5m-1780006000", NOT_CHECKED)] and "OPEN" in ms[0]["reason"]
    assert res["reconciliation"]["verdict"] == REVIEW and res["exit_code"] == 3
    e.storage.close()


def test_an_old_positions_snapshot_is_named_and_does_not_explain_a_later_trade(cfg, ex):
    """库里只有旧快照、这次没有刷新成功：写明快照的读取时间；快照之后又有交易的市场没有核对，不是“已解释”。"""
    s = closed_and_lost(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    old = datetime.fromtimestamp(T0 + 1000, tz=timezone.utc).replace(tzinfo=None)      # 早于第二个市场的买入
    e.storage.execute("UPDATE api_positions SET snapshot_at_utc = ?", [old])
    e.storage.execute("DELETE FROM api_positions WHERE condition_id = ?", [s["m2"]])
    failing_positions(e, "OPEN", "CLOSED")
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    ms = markets(d)
    assert [(m["item"], m["status"]) for m in ms] == [("btc-updown-5m-1780006000", NOT_CHECKED)]
    stamp = old.strftime("%Y-%m-%d %H:%M:%S")
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert stamp in ms[0]["reason"] and stamp in md.split("## 口径")[1]
    assert res["reconciliation"]["verdict"] == REVIEW and res["exit_code"] == 3
    e.storage.close()


def test_an_old_snapshot_cannot_dispute_shares_that_may_have_settled_since(cfg, ex):
    """旧快照里还持有的市场，读取时可能还没有结算：官方的数不同是没有核对，不是“哪一边的结算价对”的问题。"""
    s = closed_and_lost(ex)
    ex.deposit(T0 + 6000, 1)                                  # 之后只有一笔充值：快照因此算旧的，那个市场却没有新的交易
    ex.official_overrides[ex.tokens(s["m2"])[0]] = D("-5.1")  # 读取时按 0.25 估值，现在知道是输了
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    old = datetime.fromtimestamp(T0 + 3000, tz=timezone.utc).replace(tzinfo=None)
    e.storage.execute("UPDATE api_positions SET snapshot_at_utc = ?", [old])
    failing_positions(e, "OPEN", "CLOSED")
    recover(e, ex.wallet)
    ms = markets(out_dir(e, ex))
    assert [(m["item"], m["status"]) for m in ms] == [("btc-updown-5m-1780006000", NOT_CHECKED)]
    assert "可能还没有结算" in ms[0]["reason"]
    e.storage.close()


def test_a_snapshot_is_as_old_as_its_first_page(cfg, ex):
    """持仓很多时一页一页要翻几分钟：最后一笔交易落在翻页中间时，先取到的那几页已经旧了，要重新取。"""
    s = closed_and_lost(ex)
    m3 = ex.market(3, "btc-updown-5m-1780000500", prices=("1", "0"))
    ex.trade(T0 + 40, m3, 0, "BUY", 5, "0.5")
    ex.trade(T0 + 50, m3, 0, "SELL", 5, "0.6")                # CLOSED 这一半有两行，只有一行是在最后一笔交易之前取的
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    early = datetime.fromtimestamp(T0 + 1000, tz=timezone.utc).replace(tzinfo=None)
    e.storage.execute("UPDATE api_positions SET snapshot_at_utc = ? WHERE condition_id = ?", [early, s["m"]])
    asked = []
    real = e.data.positions
    e.data.positions = lambda wallet, status="OPEN", **kw: asked.append(status) or real(wallet, status, **kw)
    recover(e, ex.wallet)
    assert asked == ["CLOSED"]                                # 只重取旧了的那一半
    e.storage.close()


def test_a_closed_market_difference_is_unchecked_when_the_balances_could_not_be_read(cfg, ex):
    """余额查不到时不能断定“链上已清仓、官方不符”，但这是没有核对（退出码 3），不是未解释的差异。"""
    from pm_data.collectors.chain import NodeFailure
    ex.official_overrides[simple_wallet(ex)["up"]] = D("8.7")
    e = make_env(rc_cfg(cfg), ex)

    def boom(*a, **k):
        raise NodeFailure("no archive")
    e.chain.token_balance_at = boom
    res = recover(e, ex.wallet)
    assert [m["status"] for m in markets(out_dir(e, ex))] == [NOT_CHECKED]
    assert res["reconciliation"]["verdict"] == FAIL and res["exit_code"] == 3 and res["failed_checks"] == []
    e.storage.close()


# ============================================================================ 3. 正常的活跃钱包不要误判
def test_a_scan_that_stops_early_asks_for_a_rerun_even_when_shares_are_still_open(cfg, ex):
    """扫描终点早于官方统计：未实现盈亏对不上也是因为少扫了一段，提示重新执行（退出码 4），不说成接口不可用。接口账本里
    扫描终点之后的交易同样不是差异。"""
    holder(ex)
    ex.trade(T0 + 6000, ex.market(2, "btc-updown-5m-1780006000", prices=("1", "0")), 0, "BUY", 4, "0.5")
    stats_over(ex, unrealized_pnl=1.0)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet, to_block=ex.block(T0 + 5000))
    it = items(out_dir(e, ex))
    assert check(res, "trade_count")["scan_short"] is True and res["failed_checks"] == []
    assert it["未实现盈亏"]["status"] == it["成交笔数"]["status"] == it["已结算未赎回"]["status"] == NOT_CHECKED
    assert "重新执行" in it["未实现盈亏"]["reason"] and "晚于扫描终点" in it["已结算未赎回"]["reason"]
    assert it["买入金额"]["status"] == EXPLAINED and "晚于扫描终点" in it["买入金额"]["reason"]
    assert (res["reconciliation"]["verdict"], res["status"], res["exit_code"]) == (REVIEW, "needs_review", 4)
    e.storage.close()


def test_unrealized_pnl_at_the_cutoff_of_a_position_that_settled_since_is_not_checked(cfg, ex):
    """官方截止时持有 10 份没结算的仓位，官方记了 0.95 的未实现盈亏；之后市场结算、赎回，现在没有未结算持仓。
    修复前“未实现盈亏”一行是未解释，结论“未通过”、退出码 4。"""
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.redeem(T0 + 7000, m, 0, 10, 10)
    official = dict(position_pnl=0.95, realized_pnl=0.0, economic_pnl=0.95, trade_pnl=1.0, unrealized_pnl=0.95)
    official_as_of(ex, T0 + 5000, **official)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["未实现盈亏"]
    assert row["status"] == NOT_CHECKED and "10.000000" in row["reason"]
    assert res["reconciliation"]["verdict"] == REVIEW and res["exit_code"] == 3 and res["failed_checks"] == []
    official["unrealized_pnl"] = 60.0                         # 10 份最多值 10：不是估值时刻的问题
    official_as_of(ex, T0 + 5000, **official)
    res = recover(e, ex.wallet)
    assert items(out_dir(e, ex))["未实现盈亏"]["status"] == UNEXPLAINED and res["exit_code"] == 4
    e.storage.close()


@pytest.mark.parametrize("later", [False, True])
def test_a_holder_is_treated_the_same_with_and_without_a_later_deposit(cfg, ex, later):
    """拿着 100 份没结算的仓位，官方按早一点的市价算出 −10。修复前截止后没有任何交易的是未通过、退出码 4，多一笔 1 USDC
    的充值就变成没有核对、退出码 3。"""
    holder(ex, 100)
    if later:
        ex.deposit(T0 + 6000, 1)
    low = dict(position_pnl=-10.0, unrealized_pnl=-10.0, economic_pnl=-10.0, trade_pnl=-10.0)
    official_as_of(ex, T0 + 5000, **low)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    pv, it = check(res, "pnl_vs_official"), items(out_dir(e, ex))
    assert pv["status"] == "not_checked" and pv["unavailable"] is True and "100.000000" in pv["detail"]
    assert it["成交盈亏合计"]["status"] == it["未实现盈亏"]["status"] == NOT_CHECKED
    assert res["reconciliation"]["verdict"] == REVIEW and res["exit_code"] == 3
    low.update(position_pnl=-210.0, unrealized_pnl=-210.0)    # 100 份最多差 100：再多就不是估值的问题
    official_as_of(ex, T0 + 5000, **low)
    res = recover(e, ex.wallet)
    assert check(res, "pnl_vs_official")["status"] == "failed" and res["exit_code"] == 4
    e.storage.close()


def test_the_cutoff_time_is_taken_from_the_block_when_the_official_answer_only_gives_the_block(cfg, ex):
    """官方只给了截止区块、没有给时刻：输掉、没赎回的 500 份早就结算了，不能因为“不知道截止时刻”就都算成
    “当时可能还没结算”，把 300 的差额放过去。"""
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("0", "1"), closedTime="2026-05-28 20:40:00+00")
    ex.deposit(T0 + 1, 1000)
    ex.trade(T0 + 10, m, 0, "BUY", 500, "0.5")
    official_as_of(ex, T0 + 5000, drop=("timestamp",), position_pnl=50.0, realized_pnl=50.0, economic_pnl=50.0,
                   trade_pnl=50.0)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert D(check(res, "pnl_vs_official")["diff"]) == D(-300)
    assert check(res, "pnl_vs_official")["status"] == "failed" and res["exit_code"] == 4
    e.storage.close()


def page_from_before(ex: FakeExchange, e, d, read_at: str, **over) -> None:
    """official_page.json 里留着一份更早读到的主页内嵌数据：那时只做完第一个市场（扣手续费前 5.0、成交份额 10）。"""
    d.mkdir(parents=True, exist_ok=True)
    emb = pnl_recon.fetch_page(e.client, e.cfg, ex.wallet)
    pnl_recon.save_embedded(d, {**emb, "headlinePnl": "5", "volume": "10", "trades": "1", "largestWin": "4.95",
                                "read_at_utc": read_at, **over})


def test_page_numbers_read_before_the_last_trade_are_stale_not_unexplained(cfg, ex):
    """读过一次主页之后钱包又做了一个市场，再执行时没有重新读。修复前旧数字与两边都不相等，算未解释、退出码 4。"""
    active_wallet(ex)                                         # 最后一笔动资金的交易在 T0 + 7000
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    page_from_before(ex, e, d, iso(T0 + 5000))
    res = recover(e, ex.wallet)
    it = items(d)
    for name in ("扣手续费前的盈亏", "成交份额"):
        assert "网页数字已过期，待重新读取" in it[name]["reason"] and it[name]["status"] == "网页数字已过期，待重新读取", it[name]
    assert res["reconciliation"]["verdict"] == PENDING and res["exit_code"] == 0
    assert "已过期" in res["reconciliation"]["summary"] and "--page-fetch" in res["reconciliation"]["summary"]
    pnl_recon.save_embedded(d, pnl_recon.fetch_page(e.client, e.cfg, ex.wallet))        # 重新读一次就通过了
    assert recover(e, ex.wallet)["reconciliation"]["verdict"] == PASS
    e.storage.close()


def test_the_age_of_a_page_number_has_a_margin_and_an_unreadable_time_changes_nothing(cfg, ex):
    """官方统计每小时更新一次：刚成交完就读到的页面也可能是旧的，所以留一小时余量。读取时间晚得多、或者看不懂写的是
    什么时间的，与两边都不相等仍然是未解释。人工填写的数字同样处理。"""
    active_wallet(ex)
    official_as_of(ex, T0 + 7200)
    e = make_env(rc_cfg(cfg), ex)
    assert e.cfg.get("reconcile.page_stale_grace_seconds") == 3600
    d = out_dir(e, ex)
    for read_at, verdict, code in ((iso(T0 + 7200 + 1800), PENDING, 0), (iso(T0 + 7200 + 7200), FAIL, 4),
                                   ("昨天晚上", FAIL, 4)):
        page_from_before(ex, e, d, read_at)
        res = recover(e, ex.wallet)
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), read_at
    (d / pnl_recon.PAGE_FILE).unlink()
    for read_at, verdict, code in ((iso(T0 + 5000), PENDING, 0), (iso(T0 + 7200 + 7200), FAIL, 4), ("昨天晚上", FAIL, 4)):
        pnl_recon.save_page(d, {"profit_loss": "5.00", "volume": "10", "read_at_utc": read_at})
        res = recover(e, ex.wallet)
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), read_at
    # 旧的人工数字留在文件里，不妨碍刚读到的主页内嵌数据对上
    pnl_recon.save_page(d, {"profit_loss": "5.00", "volume": "10", "read_at_utc": iso(T0 + 5000)})
    pnl_recon.save_embedded(d, pnl_recon.fetch_page(e.client, e.cfg, ex.wallet))
    assert recover(e, ex.wallet)["reconciliation"]["verdict"] == PASS
    e.storage.close()


@pytest.mark.parametrize("mode", ["起点报错", "终点报错", "都返回空"])
def test_an_unknown_scan_boundary_never_marks_api_transactions_as_missing_on_chain(cfg, ex, mode):
    """--from-block 在历史中间，起点或终点的区块时间取不到：分不清接口的交易是不在扫描范围里、还是链上真的没有。
    修复前四笔更早的交易都被写成 missing_onchain；终点取不到时起点根本没有去取，结果一样。"""
    from pm_data.collectors.chain import NodeFailure
    s = two_phase_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    real, head = e.chain.block_timestamp, e.chain.block_number()

    def block_timestamp(n):
        n = int(n)
        if mode == "都返回空" and n in (s["start"], head):
            return None
        if (mode == "起点报错" and n == s["start"]) or (mode == "终点报错" and n == head):
            raise NodeFailure("down")
        return real(n)
    e.chain.block_timestamp = block_timestamp
    res = recover(e, ex.wallet, from_block=s["start"])
    api = check(res, "chain_vs_api")
    assert e.storage.count("chain_tx_checks", "status = 'missing_onchain'") == 0
    assert e.storage.count("fact_trades", "recon_status = 'missing_onchain'") == 0 and api["api_only"] == 0
    if mode == "终点报错":                                    # 起点照样取得到：更早的四笔认得出来
        assert (api["before_scan_start"], api["range_unknown"], api["status"]) == (4, 0, "not_checked")
    else:
        assert (api["before_scan_start"], api["range_unknown"], api["status"]) == (0, 4, "not_checked")
        assert api["unavailable"] is True and "chain_vs_api" in res["unavailable_checks"]
        assert "区块时间" in api["detail"]
    e.storage.close()


def test_a_page_pnl_typed_by_hand_gets_the_rounding_tolerance_plus_the_cent_the_page_rounds_to(cfg, ex):
    """网页只显示到分，官方的数本身又带取整偏差：两者相加才是人工填写的盈亏该有的容差。成交量、持仓市值不放宽。"""
    s = simple_wallet(ex)                                     # 3 笔成交；每笔容差 0.0055 -> 取整容差 0.0165
    ex.official_overrides[s["up"]] = D("8.216")               # 官方扣手续费前 8.316，网页显示 8.32；链上 8.3
    e = make_env(rc_cfg(cfg, **{"reconcile.official_rounding_per_fill": "0.0055"}), ex)
    d = out_dir(e, ex)
    for text, verdict, code in (("profit_loss=8.32", PASS, 0), ("profit_loss=8.33", FAIL, 4),
                                ("profit_loss=8.30,volume=20.02", FAIL, 4)):
        d.mkdir(parents=True, exist_ok=True)
        (d / pnl_recon.PAGE_FILE).unlink(missing_ok=True)
        pnl_recon.save_page(d, pnl_recon.parse_page_values(text))
        res = recover(e, ex.wallet)
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), text
    e.storage.close()


@pytest.mark.parametrize("later", [False, True])
def test_rewards_from_an_unlisted_sender_are_compared_at_the_same_moment(cfg, ex, later):
    """返佣的付款地址不在配置里：拿接口账本里算到官方截止时刻的返佣与官方比。修复前拿的是全部历史的返佣，截止之后
    又收到一笔的钱包被判未通过。"""
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.redeem(T0 + 900, m, 0, 10, 10)
    ex.reward(T0 + 1000, 1.5)
    if later:
        ex.reward(T0 + 6000, 2)
    official_as_of(ex, T0 + 5000)
    e = make_env(rc_cfg(cfg, **{"chain.recover.reward_senders": []}), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert it["返佣和奖励"]["status"] == it["含返佣的盈亏"]["status"] == EXPLAINED
    assert D(it["返佣和奖励"]["diff"]) == D(it["含返佣的盈亏"]["diff"]) == D("-1.5")
    assert res["reconciliation"]["verdict"] == PENDING and res["exit_code"] == 0
    official_as_of(ex, T0 + 5000, wallet_income=7.0)          # 官方与接口账本也对不上：照旧未解释
    res = recover(e, ex.wallet)
    assert items(out_dir(e, ex))["返佣和奖励"]["status"] == UNEXPLAINED and res["exit_code"] == 4
    e.storage.close()


def test_unexplained_rewards_without_a_ledger_point_at_the_sender_list(cfg, ex):
    """没有接口账本时认不出不在配置里的返佣，只能是未解释；说明里要告诉人先查哪一处。"""
    simple_wallet(ex)
    ex.reward(T0 + 1000, 1.5)
    e = make_env(rc_cfg(cfg, **{"chain.recover.reward_senders": []}), ex)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["返佣和奖励"]
    assert row["status"] == UNEXPLAINED and res["exit_code"] == 4
    assert "chain.recover.reward_senders" in row["reason"] and "pm-data run --chain" in row["reason"]
    e.storage.close()


def test_a_derived_figure_that_waits_for_an_unchecked_one_still_shows_what_does_not_add_up(cfg, ex):
    """被引用的行没有核对时，派生行跟着是“没有核对”；它自己与官方的差额对不上代数和的部分，仍然要写出来。"""
    holder(ex, 100)
    official_as_of(ex, T0 + 5000, position_pnl=-10.0, unrealized_pnl=-10.0, economic_pnl=-10.0, trade_pnl=40.0)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert it["扣手续费前的盈亏"]["status"] == it["含返佣的盈亏"]["status"] == NOT_CHECKED
    assert "多出来的 -50.000000" in it["扣手续费前的盈亏"]["reason"] and "多出来" not in it["含返佣的盈亏"]["reason"]
    assert res["reconciliation"]["verdict"] == REVIEW and res["exit_code"] == 3
    e.storage.close()


def test_a_run_with_missing_receipts_is_not_the_baseline_for_the_next_one(cfg, ex, monkeypatch):
    """区块浏览器来源：第一次有一笔授权交易取不到回执（自检未通过），之后取得到了。修复前内容指纹一直失败，要手工
    删掉 chain_recovery.json 才会好。"""
    monkeypatch.setenv("ETHERSCAN_API_KEY", ETHERSCAN_KEY)
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    noop = ex.approval(T0)
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.redeem(T0 + 900, m, 0, 10, 10)
    e = make_env(rc_cfg(cfg), ex)
    real = e.chain.receipt
    e.chain.receipt = lambda tx, **kw: None if tx == noop else real(tx, **kw)
    first = recover(e, ex.wallet, source="etherscan")
    assert first["failed_checks"] == ["self_check"] and first["step2"]["receipts"]["missing"] == 1
    e.chain.receipt = real
    second = recover(e, ex.wallet, source="etherscan")
    fp = check(second, "fingerprint")
    assert second["exit_code"] == 0 and fp["compared_with_previous"] is False and "回执" in fp["detail"]
    third = recover(e, ex.wallet, source="etherscan")
    assert third["exit_code"] == 0 and check(third, "fingerprint")["compared_with_previous"] is True
    e.storage.close()


def ledger_until(e, wallet: str, end: int) -> None:
    """接口账本只拉到 end（真实流程里是“现在减 10 分钟”），再构建。"""
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades
    e.data.fetch_wallet(wallet, "all", "resume", end=end, parallel=1)
    e.gamma.markets_by_conditions([r[0] for r in e.storage.rows(
        "SELECT DISTINCT condition_id FROM api_activity WHERE wallet = ? AND condition_id IS NOT NULL", [wallet])])
    build_fact_trades(e.storage, e.cfg, wallet, e.run_id)
    build_ledger(e.storage, e.cfg, wallet, e.run_id)


def test_trades_after_the_end_of_the_api_ledger_do_not_fail_an_active_wallet(cfg, ex):
    """接口账本只到“现在减 10 分钟”，链上扫到最新区块：一直在交易的钱包两边总差最近的几笔。修复前成交笔数、手续费、
    已实现盈亏、成交盈亏合计都“与接口账本不相等，没有找到原因”，run --chain 每次都是未通过。"""
    s = active_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    ledger_until(e, ex.wallet, s["cut"])
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    for name in ("成交笔数", "市场数", "手续费", "已实现盈亏", "成交盈亏合计", "含返佣的盈亏"):
        assert it[name]["status"] == EXPLAINED and "接口账本截止于" in it[name]["reason"], (name, it[name])
    assert res["reconciliation"]["verdict"] == PENDING and res["exit_code"] == 0
    md = (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "成交笔数（与接口账本相差 1）" in section(md, "这个“通过”由什么组成")         # 与官方相等：写的是与哪一边不同
    e.storage.execute("UPDATE wallet_summary SET summary_json = replace(summary_json, '\"realized_fifo\": \"4.95', "
                      "'\"realized_fifo\": \"5.95') WHERE wallet = ?", [ex.wallet])
    res = recover(e, ex.wallet)                               # 算到账本的截止时刻仍然对不上的，照旧是未解释
    assert items(out_dir(e, ex))["已实现盈亏"]["ledger"] == "5.950000"
    assert items(out_dir(e, ex))["已实现盈亏"]["status"] == UNEXPLAINED and res["exit_code"] == 4
    e.storage.close()


def test_a_position_open_when_the_ledger_ended_is_valued_differently_later(cfg, ex):
    """账本截止时还持有 10 份没结算的仓位，之后市场结算、赎回：账本按当时的市价估值，链上按结算价。差额不超过这 10 份
    才算估值时刻不同。"""
    m = ex.market(1, "btc-updown-5m-1780000200", closed=False, prices=("0.5", "0.5"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", 10, "0.5", usdc="5.05")
    e = make_env(rc_cfg(cfg), ex)
    ledger_until(e, ex.wallet, T0 + 5000)
    ex.markets[m].update(closed=True, outcomePrices=json.dumps(["1", "0"]))
    ex.redeem(T0 + 7000, m, 0, 10, 10)
    for status in ("OPEN", "CLOSED"):
        e.data.positions(ex.wallet, status)                   # 官方持仓是实时的（测试里的时钟早于真实时间，不会自动刷新）
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert (it["成交盈亏合计"]["chain"], it["成交盈亏合计"]["ledger"]) == ("4.950000", "-0.050000")
    assert it["成交盈亏合计"]["status"] == EXPLAINED and "10.000000" in it["成交盈亏合计"]["reason"]
    assert res["reconciliation"]["verdict"] == PENDING and res["exit_code"] == 0, res["reconciliation"]["summary"]
    e.storage.execute("UPDATE wallet_summary SET summary_json = replace(summary_json, '\"total_pnl_fifo\": \"-0.05', "
                      "'\"total_pnl_fifo\": \"-10.05') WHERE wallet = ?", [ex.wallet])
    res = recover(e, ex.wallet)                               # 相差 15，比那 10 份还多：不是估值时刻的问题
    assert items(out_dir(e, ex))["成交盈亏合计"]["ledger"] == "-10.050000"
    assert items(out_dir(e, ex))["成交盈亏合计"]["status"] == UNEXPLAINED and res["exit_code"] == 4
    e.storage.close()


# ============================================================================ 4. 该有的东西在输出里找得到
def test_positions_still_on_chain_are_listed_with_the_chain_balance(cfg, ex):
    """positions_onchain.csv：每个链上仍有份额的代币一行，重建的净额与链上 balanceOf 并排，写明是否结算、价值和状态。"""
    won = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    lost = ex.market(2, "btc-updown-5m-1780000500", prices=("0", "1"))
    live = ex.market(3, "long-market-x", closed=False, prices=("0.5", "0.5"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, won, 0, "BUY", 10, "0.5")
    ex.redeem(T0 + 900, won, 0, 7, 7)                         # 剩 3 份赢的
    ex.trade(T0 + 20, won, 1, "BUY", 2, "0.5")
    ex.trade(T0 + 25, won, 1, "SELL", 2, "0.4")               # 已经卖光：不列
    ex.trade(T0 + 30, lost, 0, "BUY", 4, "0.5")
    ex.trade(T0 + 40, live, 1, "BUY", 6, "0.5")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    said: list[str] = []
    rec = cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client, say=said.append)
    res = rec.run(ex.wallet, source="rpc-logs")
    d = out_dir(e, ex)
    with open(d / "positions_onchain.csv", encoding="utf-8", newline="") as fh:
        rows = {r["slug"]: r for r in csv.DictReader(fh)}
    assert list(rows["long-market-x"]) == ["token_id", "condition_id", "slug", "outcome", "shares", "balance_of", "equal",
                                           "resolved", "final_price", "mark_price", "mark_source", "value", "status",
                                           "to_block"]
    assert set(rows) == {"btc-updown-5m-1780000200", "btc-updown-5m-1780000500", "long-market-x"}
    w = rows["btc-updown-5m-1780000200"]
    assert (w["token_id"], w["condition_id"], w["outcome"]) == (ex.tokens(won)[0], won, "Up")
    assert (w["shares"], w["balance_of"], w["equal"], w["resolved"], w["final_price"], w["value"], w["status"]) == \
        ("3.000000", "3.000000", "true", "true", "1", "3.000000", "已结算获胜未赎回")
    x = rows["btc-updown-5m-1780000500"]
    assert (x["shares"], x["final_price"], x["value"], x["status"]) == ("4.000000", "0", "0.000000", "已结算失败")
    y = rows["long-market-x"]
    assert (y["shares"], y["resolved"], y["final_price"], y["mark_price"], y["mark_source"], y["value"], y["status"]) == \
        ("6.000000", "false", "", "0.5", "data_api_positions", "3.000000", "未结算")
    assert all(r["to_block"] == str(res["to_block"]) for r in rows.values())
    assert res["positions_onchain"] == {"rows": 3, "value": "6.000000", "mismatched": 0, "by_status": {
        "已结算失败": 1, "已结算获胜未赎回": 1, "未结算": 1}}
    assert any("positions_onchain.csv" in ln and "3 个代币" in ln for ln in said)
    e.storage.close()


def test_positions_on_chain_say_so_when_the_balance_differs_or_cannot_be_read(cfg, ex):
    from pm_data.collectors.chain import NodeFailure
    holder(ex)
    e = make_env(rc_cfg(cfg), ex)
    real = e.chain.erc1155_balances_at
    e.chain.erc1155_balances_at = lambda *a, **kw: {t: v - 1 if v else v for t, v in real(*a, **kw).items()}
    res = recover(e, ex.wallet)
    with open(out_dir(e, ex) / "positions_onchain.csv", encoding="utf-8", newline="") as fh:
        row = next(csv.DictReader(fh))
    assert (row["shares"], row["balance_of"], row["equal"], row["value"]) == ("10.000000", "9.000000", "false", "")
    assert check(res, "balance_identity")["status"] == "failed" and res["positions_onchain"]["mismatched"] == 1

    def boom(*a, **kw):
        raise NodeFailure("no archive")
    e.chain.erc1155_balances_at = boom
    recover(e, ex.wallet)
    with open(out_dir(e, ex) / "positions_onchain.csv", encoding="utf-8", newline="") as fh:
        row = next(csv.DictReader(fh))
    assert (row["shares"], row["balance_of"], row["equal"]) == ("10.000000", "", "")      # 查不到不写成 0
    e.storage.close()


def test_notes_say_that_orders_are_matched_off_chain(cfg, ex):
    simple_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    recover(e, ex.wallet)
    notes = (out_dir(e, ex) / "reconstruction_notes.md").read_text(encoding="utf-8").split("## 数据来源与假设")[1]
    assert "下单和撤单在链下撮合，不上链" in notes and "成交了的部分" in notes and "positions_onchain.csv" in notes
    e.storage.close()


def test_run_with_page_fetch_reads_the_profile_once_and_can_reach_a_full_pass(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"]) == 0
    assert "真实盈亏核对：通过（网页数字待人工复核）" in capsys.readouterr().out and ex.profile_requests == []
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain", "--page-fetch"]) == 0
    out = capsys.readouterr().out
    assert out.rstrip().split("真实盈亏核对：")[-1].splitlines()[0] == PASS and len(ex.profile_requests) == 1
    assert "主页内嵌数据已写入" in out
    # 不做链上重建时没有地方用它：是参数错误，不悄悄忽略
    n = len(ex.calls)
    assert cli.main([*base, "run", ex.wallet, "--page-fetch"]) == 2
    assert "--chain" in capsys.readouterr().err and len(ex.calls) == n


def test_verify_script_passes_page_fetch_on_and_reports_the_full_verdict(monkeypatch, capsys, tmp_path):
    """scripts/verify_wallet.py --chain --page-fetch：主页读到并对上时，“真实盈亏核对”一项写的结论是“通过”。"""
    mod = _verify_script()
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    ran = []

    def run(args):                                            # 不另起进程：直接调命令行入口，接到假交易所上
        ran.append(args)
        code = cli.main([*base[:2], *args])
        return code, capsys.readouterr().out
    monkeypatch.setattr(mod, "run", run)
    for extra, verdict in (([], PENDING), (["--page-fetch"], PASS)):
        ran.clear()
        monkeypatch.setattr("sys.argv", ["verify_wallet.py", "--wallet", ex.wallet, "--data-dir", str(tmp_path / "d"),
                                         "--out", str(tmp_path / "s.json"), "--chain", *extra])
        mod.main()
        capsys.readouterr()
        doc = json.loads((tmp_path / "s.json").read_text(encoding="utf-8"))
        assert ("--page-fetch" in ran[1]) == bool(extra) and "--chain" in ran[1]
        got = {c["check"]: c for c in doc["checks"]}
        assert got["真实盈亏核对"]["passed"] is True and got["真实盈亏核对"]["detail"] == verdict
        assert doc["numbers"]["chain_recovery"]["reconciliation_verdict"] == verdict


def test_biggest_win_is_judged_by_the_fills_of_that_market_only(cfg, ex):
    """“单个市场的最大盈利”：容差用那个市场自己的成交笔数。修复前用整个钱包的笔数，差得多也算一致。"""
    a = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    b = ex.market(2, "btc-updown-5m-1780000500", prices=("1", "0"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, a, 0, "BUY", 10, "0.5")                 # 这个市场只有 1 笔成交，赢 5
    ex.redeem(T0 + 900, a, 0, 10, 10)
    for i in range(5):
        ex.trade(T0 + 1000 + i, b, 0, "BUY", 1, "0.9")
    ex.redeem(T0 + 2000, b, 0, 5, 5)
    e = make_env(rc_cfg(cfg, **{"reconcile.official_rounding_per_fill": "0.01"}), ex)       # 整个钱包 0.06，这个市场 0.01
    real, win = ex.user_stats, {}

    def stats():
        return {**real(), "biggest_win": win["v"]}
    ex.user_stats = stats
    win["v"] = 5.03
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["单个市场的最大盈利"]
    assert row["status"].startswith("仅供参考") and "1 笔成交" in row["reason"]
    n = res["reconciliation"]["consistent"]
    assert res["exit_code"] == 0 and res["reconciliation"]["verdict"] == PENDING
    win["v"] = 5.005
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["单个市场的最大盈利"]
    assert row["status"] == ROUND_OK and "1 × 0.01" in row["reason"] and res["reconciliation"]["consistent"] == n + 1
    e.storage.close()


def section(md: str, title: str) -> str:
    return md.split(f"## {title}")[1].split("\n## ")[0]


def test_the_report_says_what_a_pass_is_made_of(cfg, ex):
    """结论下面分三层写：精确成立的；按容差判一致的（哪几项、容差怎么算、实测差多少）；只能推断的。"""
    s = simple_wallet(ex)
    ex.official_overrides[s["up"]] = D("8.200012")            # 3 笔成交，容差 0.000015：几个盈亏口径都差 0.000012
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet)
    md = (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert md.index("- 结论：") < md.index("## 这个“通过”由什么组成") < md.index("## 口径")
    part = section(md, "这个“通过”由什么组成")
    exact, rest = part.split("**2. ")[0], part.split("**2. ")[1]
    judged, inferred = rest.split("**3. ")
    assert "**1. 精确成立的" in exact
    for text in ("余额恒等式", "逐交易对照", "两边都有的 5 笔", "成交笔数", "、手续费、", "买入金额"):
        assert text in exact, text
    assert "扣手续费前的盈亏" not in exact
    for name in ("扣手续费前的盈亏", "成交盈亏合计", "扣手续费后的盈亏", "排行榜盈亏", "含返佣的盈亏"):
        line = next(ln for ln in judged.splitlines() if ln.startswith(f"| {name} |"))
        assert "-0.000012" in line and "3 × 0.000005 = 0.000015" in line, line
    assert "STEP 4" in judged and "1.000000" in judged        # 累计盈亏一项的标准宽得多，不拿它当证据
    assert "推断" in inferred and "8.300000" in inferred and "-0.000012" in inferred and "无法进一步确认" in inferred
    e.storage.close()
    ex2 = FakeExchange()                                      # 结论不是“通过”时，标题不写“通过”
    simple_wallet(ex2)
    stats_over(ex2, fees_paid=-9.0)
    e2 = env_of(cfg, "bad", ex2)
    recover(e2, ex2.wallet)
    md2 = (out_dir(e2, ex2) / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "这个“通过”由什么组成" not in md2
    part2 = section(md2, "这个结论由什么组成")
    assert "逐交易对照没有做" in part2 and "、手续费、" not in part2.split("**2. ")[0]
    e2.storage.close()


# ============================================================================ 5. 配置
def test_local_config_files_are_ignored_by_git(tmp_path):
    """自己的覆盖配置放在 config/local.yaml 或 config/<名字>.local.yaml：不会被提交；随仓库发布的示例仍然要提交。"""
    import shutil
    import subprocess
    from tests.conftest import ROOT
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True, capture_output=True)
    shutil.copy(ROOT / ".gitignore", tmp_path / ".gitignore")

    def ignored(path: str) -> bool:
        return subprocess.run(["git", "check-ignore", "-q", path], cwd=tmp_path).returncode == 0
    assert ignored("config/local.yaml") and ignored("config/mine.local.yaml")
    assert not ignored("config/config.example.yaml") and not ignored("config/wallets.example.txt")

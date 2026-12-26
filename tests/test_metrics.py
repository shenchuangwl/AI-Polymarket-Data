"""指标口径：平仓计数、回撤、胜率、集中度、评分。SYNTHETIC TEST FIXTURE。"""
from decimal import Decimal as D

from pm_data.clean import iso
from pm_data.metrics import closing_metrics, daily_curve_drawdown, drawdown
from pm_data.scoring import normalize, score_wallets


def c(ts, pnl, cid="m1", kind="SELL", tx="0x1"):
    return {"ts": ts, "pnl_fifo": D(pnl), "condition_id": cid, "kind": kind, "tx_hash": tx}


def test_win_rate_profit_factor_and_concentration_by_closing():
    m = closing_metrics([c(1, 100), c(2, -50), c(3, 300), c(4, -50, "m2")], D(100))
    assert m["closings"] == 4 and m["win_rate"] == 0.5 and m["profit_factor"] == 4.0
    assert m["concentration"] == 0.75 and m["net_realized"] == D(300)
    assert m["win_rate_by_market"] == 0.5 and m["markets"] == 2 and m["sells"] == 4


def test_drawdown_percentage_only_after_the_peak_reaches_the_floor():
    """峰值还不到门槛的阶段只列回撤额、不算百分比：开头小赚后亏损的钱包不会算出没有意义的数。"""
    early = closing_metrics([c(1, 10), c(2, -9), c(3, 2000), c(4, -200)], D(1000))
    assert early["max_drawdown_pct"] == 200 / 2001 and early["max_drawdown_usdc"] == D(200)
    never = closing_metrics([c(1, 10), c(2, -9)], D(1000))
    assert never["max_drawdown_pct"] is None and never["max_drawdown_usdc"] == D(9)


def test_merged_redeem_does_not_create_a_phantom_trough():
    """赢、输两行逐行计算时，先记输的一侧会出现并不存在的低谷；合成一次平仓后没有。"""
    rowwise = closing_metrics([c(1, 2000), c(2, -1500, kind="REDEEM"), c(2, 1600, kind="REDEEM")], D(1000))
    merged = closing_metrics([c(1, 2000), c(2, 100, kind="REDEEM")], D(1000))
    assert rowwise["max_drawdown_pct"] == 0.75 and merged["max_drawdown_pct"] == 0.0


def test_same_second_closings_have_a_stable_order():
    a = [c(5, -10, "m2", tx="0xb"), c(5, 20, "m1", tx="0xa")]
    assert closing_metrics(a, D(1)) == closing_metrics(list(reversed(a)), D(1))


def test_amount_and_percentage_drawdowns_are_reported_with_their_own_time_and_peak():
    """金额最大的一次和百分比最大的一次多半不是同一次：开头峰值 1,714.15 时跌掉 740.83 是 43.2%，后来峰值 194,970 时跌掉
    5,898.38 只有 3%。两次各写各的时间和峰值（数字取自一个真实钱包）。"""
    m = closing_metrics([c(1, "1714.15"), c(2, "-740.83"), c(3, "193996.68"), c(4, "-5898.38"), c(5, 1)], D(1000))
    assert round(m["max_drawdown_pct"], 3) == 0.432 and m["peak_at_max_drawdown"] == D("1714.15")
    assert m["max_drawdown_at"] == iso(2)
    assert m["max_drawdown_usdc"] == D("5898.38") and m["peak_at_max_drawdown_usdc"] == D("194970.00")
    assert m["max_drawdown_usdc_at"] == iso(4)
    none = closing_metrics([c(1, 5)], D(1000))
    assert none["max_drawdown_usdc_at"] is None and none["peak_at_max_drawdown_usdc"] is None


def test_round_ends_remove_a_peak_that_exists_only_between_two_redemptions():
    """同一回合里 BTC 赚 1,213.30、ETH 亏 4,335.16，BTC 的赎回早 3 秒入账：按平仓时刻会多出一个只存在 3 秒的高点。
    按回合结束时刻排，两个市场是同一步（数字取自一个真实钱包）。"""
    rows = [c(1000, 20000, "early"), c(5000, "1213.30", "btc", "REDEEM"), c(5003, "-4335.16", "eth", "REDEEM")]
    by_time = closing_metrics(rows, D(1000))
    by_round = closing_metrics(rows, D(1000), round_ends={"early": 900, "btc": 4800, "eth": 4800})
    assert by_time["max_drawdown_usdc"] == D("4335.16")
    assert by_round["max_drawdown_usdc"] == D("3121.86") and by_round["max_drawdown_usdc_at"] == iso(4800)
    assert by_round["max_peak_usdc"] == D(20000) and by_round["net_realized"] == by_time["net_realized"]


def test_round_ends_do_not_swing_with_the_two_sides_of_a_split():
    """拆分进场、两边都留到结算：每套按两边各 0.5 记成本，赎回赢的一边 +700、输的一边 −700。一个回合实际不赚不亏，
    按市场汇总之后没有回撤；胜率、盈亏比等按平仓算的指标照旧。"""
    rows = [c(1000, 5000, "a")] + [x for n in (1, 2, 3) for x in
                                   (c(2000 * n, 700, f"m{n}", "REDEEM"), c(2000 * n + 9, -700, f"m{n}", "REDEEM"))]
    ends = {"a": 900, "m1": 1800, "m2": 3600, "m3": 5400}
    assert closing_metrics(rows, D(1000))["max_drawdown_usdc"] == D(700)
    m = closing_metrics(rows, D(1000), round_ends=ends)
    assert m["max_drawdown_usdc"] == 0 and m["max_drawdown_pct"] == 0.0 and m["max_drawdown_pct_of_max_peak"] == 0.0
    assert m["closings"] == 7 and m["win_rate"] == 4 / 7


def test_round_ends_put_early_exits_at_the_end_of_their_round():
    """没等结算就卖掉的那部分，也归到这个市场的回合结束时刻：先卖后赎回、先赎回后卖，曲线相同。"""
    ends = {"a": 900, "b": 1200}
    one = [c(100, 2000, "a"), c(1000, -300, "b"), c(1300, 900, "b", "REDEEM")]
    two = [c(100, 2000, "a"), c(1000, 900, "b"), c(1300, -300, "b", "REDEEM")]
    a, b = (closing_metrics(x, D(1000), round_ends=ends) for x in (one, two))
    assert a["max_drawdown_usdc"] == b["max_drawdown_usdc"] == 0 and a["max_peak_usdc"] == b["max_peak_usdc"] == D(2600)


def test_win_rate_by_market_counts_only_markets_with_fills():
    """只拆分、没有任何成交、盈亏为 0 的市场不算参与过的市场：真实的一个钱包有 1,366 个，胜率从 54.1% 被拉到 45.4%。
    没有成交但盈亏不为 0 的（别处转进来的份额）照算。"""
    rows = [c(1, 5, "win"), c(2, -5, "lose"), c(3, 0, "split_only", "REDEEM"), c(4, 0, "traded_flat"),
            c(5, 9, "moved_in", "REDEEM")]
    assert closing_metrics(rows, D(1))["win_rate_by_market"] == 2 / 5
    m = closing_metrics(rows, D(1), traded={"win", "lose", "traded_flat"})
    assert m["win_rate_by_market"] == 2 / 4 and m["markets"] == 4
    assert m["closings"] == 5 and m["concentration_by_market"] == 9 / 14


def test_daily_curve_drawdown_from_cumulative_points():
    d = daily_curve_drawdown([(1, D(1000)), (2, D(1500)), (3, D(900)), (4, D(1200))], D(1000))
    assert d["max_drawdown_pct"] == 0.4 and d["max_drawdown_usdc"] == D(600)
    assert drawdown([], D(1))["max_drawdown_pct"] is None


def test_v1_score_normalises_then_weights():
    assert normalize([1.0, 3.0, None]) == [0.0, 1.0, 0.0] and normalize([2.0, 2.0]) == [0.5, 0.5]
    w = {"return_rate": 0.35, "profit_factor": 0.25, "stability": 0.15, "risk_inverse": 0.15, "capital_efficiency": 0.10}
    ranked = score_wallets([{"wallet": "a", "return_rate": 0.1, "profit_factor": 1.0, "stability": 0.5,
                             "risk_inverse": 0.5, "capital_efficiency": 1.0},
                            {"wallet": "b", "return_rate": 0.3, "profit_factor": 2.0, "stability": 0.9,
                             "risk_inverse": 0.9, "capital_efficiency": 2.0}], w)
    assert [r["wallet"] for r in ranked] == ["b", "a"] and ranked[0]["score"] == 1.0 and ranked[1]["score"] == 0.0

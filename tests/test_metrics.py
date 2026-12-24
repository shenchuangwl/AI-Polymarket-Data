"""指标口径：平仓计数、回撤、胜率、集中度、评分。SYNTHETIC TEST FIXTURE。"""
from decimal import Decimal as D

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

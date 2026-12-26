"""钱包筛选（pm-data screen）：独立复核（自写程序从官方接口重算真实钱包）查出的次要指标问题的回归测试。
盈利、成交笔数、活跃天数、日均成交的算法当时已经逐个对上，这里不改。SYNTHETIC TEST FIXTURE（钱包、市场是编造的）。"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from tests.fixtures.fakeapi import NOW, FakeExchange
from tests.test_screening import BASE, DAY, LARGE, profiles, tf_wallet
from tests.test_screening_review import pm, section  # noqa: F401

CRYPTO = ("--preset", "crypto5m")
FIVE_A_DAY = "screen: {presets: {crypto5m: {min_daily_trades: 5}}}\n"
both_bases = pytest.mark.parametrize("large", [False, True], ids=["full_history", "recent_30d"])


def wallet_of(large: bool, byte: int = 0xa1) -> FakeExchange:
    ex = FakeExchange("0x" + f"{byte:02x}" * 20, tx_base=byte * 10 ** 6)
    if large:
        ex.stats_trade_count = LARGE
    return ex


LAST = "最后成交（该周期，UTC）"


def column(report: str, title: str, name: str) -> list[str]:
    """报告里某一段第一张表的某一列。"""
    rows = [[c.strip() for c in ln.strip("|").split("|")] for ln in section(report, title).splitlines()
            if ln.startswith("|")]
    return [r[rows[0].index(name)] for r in rows[2:]]


def held(ex: FakeExchange, n: int, coin: str, start: int, pnl, redeem_at: int, size: int = 20000) -> str:
    """一个留到结算才赎回的市场：分 5 笔买入 size 份赢方，赎回得 size，盈亏正好是 pnl；亏损的买的是输方（赎回得 0）。"""
    won = D(pnl) > 0
    m = ex.market(n, f"{coin}-updown-5m-{start}", prices=("1", "0") if won else ("0", "1"))
    price = 1 - D(pnl) / size if won else -D(pnl) / size
    for k in range(5):
        ex.trade(start + 10 + 2 * k, m, 0, "BUY", D(size) / 5, price)
    ex.redeem(redeem_at, m, 0, size, size if won else 0)
    return m


# ============================================================================ 最大回撤
@both_bases
def test_drawdown_treats_markets_that_settle_together_as_one_step(pm, large):
    """同一回合里 BTC 赚 1,213.30、ETH 亏 4,335.16，BTC 的赎回早 3 秒入账。按赎回时刻记账会多出一个只存在 3 秒的高点，
    回撤写成 4,335.16；两个市场是同时结算的，实际只回落 3,121.86。真实的一个钱包因此写成 4,354.46（应为 3,421.28）。"""
    ex = wallet_of(large)
    tf_wallet(ex, [30000, 30000])
    start = BASE + 3 * DAY
    held(ex, 50, "btc", start, "1213.30", start + 400)
    held(ex, 51, "eth", start, "-4335.16", start + 403)
    r = pm(ex, [ex.wallet], *CRYPTO).results[ex.wallet]
    assert D(r["net_profit_realized_usdc"]) == D("56878.14") and r["status"] == "selected", r
    assert D(r["max_drawdown_usdc"]) == D("3121.86") and D(r["max_peak_usdc"]) == D(60000)
    assert D(r["peak_at_max_drawdown_usdc"]) == D(60000)
    assert r["max_drawdown_pct"] == r["max_drawdown_pct_of_max_peak"] == float(D("3121.86") / 60000)


@both_bases
def test_a_split_that_is_held_to_settlement_is_not_a_drawdown(pm, large):
    """拆分进场、两边都留到结算：每套按两边各 0.5 记成本，输的一边先赎回是 −10,000，赢的一边再赎回是 +10,000。
    这个市场不赚不亏，不能算成一次 10,000 的回撤。"""
    ex = wallet_of(large)
    tf_wallet(ex, [30000, 30000])
    start = BASE + 3 * DAY
    m = ex.market(50, f"btc-updown-5m-{start}")
    ex.split(start + 10, m, 20000)
    ex.redeem(start + 400, m, 1, 20000, 0)
    ex.redeem(start + 420, m, 0, 20000, 20000)
    r = pm(ex, [ex.wallet], *CRYPTO).results[ex.wallet]
    assert D(r["net_profit_realized_usdc"]) == D(60000) and D(r["max_drawdown_usdc"]) == 0
    assert r["max_drawdown_pct"] == 0.0 and r["max_drawdown_usdc_at"] is None


@both_bases
def test_the_return_rate_counts_the_cash_put_into_splits(pm, large):
    """拆分支出也是投入的现金。真实的一个钱包买入 25 万、拆分 2,197 万 USDC，只除以买入额写成 5.96%，实际是 0.067%，
    反而排到第一；另有两个钱包只拆分、不买入，这两列是空的。"""
    plain, split = wallet_of(large), wallet_of(large, 0xb2)
    for ex in (plain, split):
        tf_wallet(ex, [30000, 30000])
    start = BASE + 3 * DAY
    m = split.market(50, f"btc-updown-5m-{start}")
    split.split(start + 10, m, 20000)
    split.redeem(start + 400, m, 1, 20000, 0)
    split.redeem(start + 420, m, 0, 20000, 20000)
    a, b = (pm(ex, [ex.wallet], *CRYPTO).results[ex.wallet] for ex in (plain, split))
    bought = 60000 / a["return_rate"]
    assert D(b["net_profit_realized_usdc"]) == D(60000) and a["active_days"] == b["active_days"]
    assert b["return_rate"] == pytest.approx(60000 / (bought + 20000))
    assert b["capital_efficiency"] == pytest.approx(b["return_rate"] * b["active_days"])


def test_the_two_largest_drawdowns_are_written_with_their_own_time_and_peak(pm):
    """金额最大的一次（后期）和百分比最大的一次（开头峰值还小的时候）是两次回撤，各写各的时间和当时的峰值。"""
    ex = wallet_of(False)
    tf_wallet(ex, [2000, -800, 90000, -5000, 1000], per_day=1)
    res = pm(ex, [ex.wallet], *CRYPTO)
    r, row = res.results[ex.wallet], profiles(res.out_dir)[ex.wallet]
    day = [BASE + i * DAY + 300 for i in range(5)]                     # 回合结束时刻
    from pm_data.clean import iso
    assert r["max_drawdown_pct"] == 0.4 and r["max_drawdown_at"] == iso(day[1])
    assert D(r["peak_at_max_drawdown"]) == D(2000)
    assert D(r["max_drawdown_usdc"]) == D(5000) and r["max_drawdown_usdc_at"] == iso(day[3])
    assert D(r["peak_at_max_drawdown_usdc"]) == D(91200)
    assert row["max_drawdown_usdc_at"] == iso(day[3]) and D(row["peak_at_max_drawdown_usdc"]) == D(91200)


# ============================================================================ 最后成交、是否已停止交易
def test_a_wallet_that_stopped_long_ago_is_shown_as_stopped(pm):
    """真实的一轮里，入选的全历史钱包有 7 个早已停止交易 4–9 个月，stopped_trading 却都写 false、最后成交时间都是空的。"""
    ex = wallet_of(False)
    start = NOW // DAY * DAY - 100 * DAY
    tf_wallet(ex, [30000, 30000], base=start, per_day=1)
    last = start + DAY + 200
    res = pm(ex, [ex.wallet], *CRYPTO, overrides=FIVE_A_DAY)
    r, row = res.results[ex.wallet], profiles(res.out_dir)[ex.wallet]
    from pm_data.clean import iso
    assert r["stopped_trading"] is True and r["last_trade_utc"] == r["last_tf_trade_utc"] == iso(last)
    assert r["days_since_last_trade"] == r["days_since_last_tf_trade"] == (NOW - last) // DAY
    assert row["stopped_trading"] == "True" and row["last_tf_trade_utc"] == iso(last)
    assert row["days_since_last_tf_trade"] == str((NOW - last) // DAY)
    assert D(r["net_profit_realized_usdc"]) == D(60000) and r["as_of_utc"] == iso(NOW)     # 统计窗口的终点不变
    assert column(res.report, "## 入选（全历史口径）", LAST) == [f"{iso(last)[:16]}（已停止交易 {(NOW - last) // DAY} 天）"]
    assert "stopped_trading" not in r["risk_flags"]                    # 只是说明，不算风险标注


def test_a_wallet_that_moved_on_to_other_markets_has_not_stopped(pm):
    ex = wallet_of(False)
    start = NOW // DAY * DAY - 100 * DAY
    tf_wallet(ex, [30000, 30000], base=start, per_day=1)
    other = ex.market(70, "will-it-rain-tomorrow")
    ex.trade(NOW - 3600, other, 0, "BUY", 100, "0.5")
    res = pm(ex, [ex.wallet], *CRYPTO, overrides=FIVE_A_DAY)
    r = res.results[ex.wallet]
    idle = (NOW - (start + DAY + 200)) // DAY
    assert r["stopped_trading"] is False and r["days_since_last_trade"] == 0 and r["days_since_last_tf_trade"] == idle
    assert column(res.report, "## 入选（全历史口径）", LAST)[0].endswith(f"（{idle} 天前，仍在交易别的市场）")


def test_a_wallet_that_left_the_timeframe_long_before_it_stopped_shows_both_ages(pm):
    """真实的一个钱包：15 分钟市场最后成交在 190 天前，后来只做别的市场，40 天前才全部停下。报告写成“2026-06-18（已停止交易
    40 天）”，日期和天数对不上。"""
    ex = wallet_of(False)
    start = NOW // DAY * DAY - 100 * DAY
    tf_wallet(ex, [30000, 30000], base=start, per_day=1)
    other = ex.market(70, "will-it-rain-tomorrow")
    ex.trade(NOW - 40 * DAY - 3600, other, 0, "BUY", 100, "0.5")
    res = pm(ex, [ex.wallet], *CRYPTO, overrides=FIVE_A_DAY)
    r = res.results[ex.wallet]
    idle = (NOW - (start + DAY + 200)) // DAY
    assert (r["stopped_trading"], r["days_since_last_trade"], r["days_since_last_tf_trade"]) == (True, 40, idle)
    assert column(res.report, "## 入选（全历史口径）", LAST)[0].endswith(f"（{idle} 天前，之后只交易别的市场，已全部停止 40 天）")


@pytest.mark.parametrize("idle_days, stopped", [(6, False), (8, True)])
def test_the_recent_basis_reports_the_last_trade_too(pm, idle_days, stopped):
    ex = wallet_of(True)
    tf_wallet(ex, [30000, 30000], base=NOW - idle_days * DAY - 3600 - 300)
    res = pm(ex, [ex.wallet], *CRYPTO)
    r = res.results[ex.wallet]
    assert r["basis"] == "recent_30d" and r["status"] == "selected"
    assert r["stopped_trading"] is stopped and r["days_since_last_tf_trade"] == idle_days
    text = f"（已停止交易 {idle_days} 天）" if stopped else f"（{idle_days} 天前）"
    assert column(res.report, "## 入选（近 30 天口径）", LAST)[0].endswith(text)


def test_wallets_that_only_went_through_the_quick_step_do_not_claim_to_be_active(pm):
    """第一步不知道最后一笔成交是什么时候：留空，不能写“没有停止”。"""
    ex = wallet_of(False)
    tf_wallet(ex, [10])
    res = pm(ex, [ex.wallet], *CRYPTO)
    r, row = res.results[ex.wallet], profiles(res.out_dir)[ex.wallet]
    assert r["stage"] == "quick" and r["stopped_trading"] is None
    assert row["stopped_trading"] == "" and row["last_trade_utc"] == ""


# ============================================================================ 按市场的胜率、盈利日占比只看该周期、窗口内
@both_bases
def test_markets_without_any_fill_do_not_lower_the_win_rate_by_market(pm, large):
    """只拆分再合并、没有成交的市场不赚不亏，不算“参与了没赚”。真实的一个钱包有 1,366 个，45.4% 应为 54.1%。"""
    ex = wallet_of(large)
    tf_wallet(ex, [60000, -1000])
    for n in range(3):
        m = ex.market(60 + n, f"sol-updown-5m-{BASE + 2 * DAY + n * 300}")
        ex.split(BASE + 2 * DAY + n * 300 + 5, m, 100)
        ex.merge(BASE + 2 * DAY + n * 300 + 50, m, 100)
    r = pm(ex, [ex.wallet], *CRYPTO).results[ex.wallet]
    assert r["win_rate_by_market_full"] == 0.5 and r["closings"] == 5


def test_the_official_win_rate_by_market_covers_the_timeframe_inside_the_window(pm):
    """快速筛由官方逐市场记录算的胜率和集中度，原来统计这个钱包的全部市场、全部时间。"""
    ex = wallet_of(False)
    tf_wallet(ex, [30000, 30000, -1000])                                  # 该周期、窗口内：3 个赚 2 个
    tf_wallet(ex, [-500, -500], tf="15m", first_market=20)                # 别的周期
    tf_wallet(ex, [-700], base=NOW // DAY * DAY - 400 * DAY, first_market=30)      # 窗口之外
    r = pm(ex, [ex.wallet], *CRYPTO).results[ex.wallet]
    assert r["tf_markets"] == 3 and r["win_rate_by_market"] == pytest.approx(2 / 3)
    assert r["concentration_by_market"] == pytest.approx(0.5)


def test_the_share_of_profitable_days_covers_the_timeframe_inside_the_window(pm):
    """盈利日占比（stability）原来用全部市场、全部历史的每日序列。"""
    ex = wallet_of(False)
    tf_wallet(ex, [30000, 30000, -1000, 5000], per_day=1)                 # 该周期：4 个平仓日，3 个盈利
    tf_wallet(ex, [-40, -40, -40], per_day=1, tf="15m", base=BASE + 6 * DAY, first_market=20)
    r = pm(ex, [ex.wallet], *CRYPTO).results[ex.wallet]
    assert r["stability"] == 0.75


# ============================================================================ 只统计已经走完的回合，整个市场一起算
def late(ex: FakeExchange, start: int, sold: int, price: str, closed: bool = False) -> str:
    """窗口末尾的一个市场：买入 1,000 份（0.5），卖出 sold 份。closed=False：Gamma 上还没有结算结果。"""
    m = ex.market(50, f"btc-updown-5m-{start}", closed=closed, prices=("1", "0") if closed else ("0.6", "0.4"))
    ex.trade(start + 10, m, 0, "BUY", 1000, "0.5")
    ex.trade(start + 100, m, 0, "SELL", sold, price)
    return m


@both_bases
def test_a_market_without_a_result_yet_is_left_out_and_counted(pm, large):
    """回合早已结束、还没有结算结果，手里还有份额：只看得到已经卖掉的那部分，盈亏是片面的。真实的两个钱包因此与独立重算差
    0.11% 和 0.14%。整个市场不计入（盈亏和笔数都是），只记个数。"""
    ex = wallet_of(large)
    tf_wallet(ex, [30000, 30000])
    late(ex, NOW - 7200, 400, "0.1")
    res = pm(ex, [ex.wallet], *CRYPTO)
    r = res.results[ex.wallet]
    assert D(r["net_profit_realized_usdc"]) == D(60000) and r["status"] == "selected", r
    assert r["fills_in_window"] == 10 and r["unsettled_markets_excluded"] == 1
    assert profiles(res.out_dir)[ex.wallet]["unsettled_markets_excluded"] == "1"
    assert r["days_since_last_tf_trade"] == 0                             # 最后成交时间照样看得到它


@both_bases
def test_a_position_closed_before_the_result_is_known_still_counts(pm, large):
    """还没有结算结果、但已经全部卖掉的市场，盈亏是确定的：照常计入。"""
    ex = wallet_of(large)
    tf_wallet(ex, [30000, 30000])
    late(ex, NOW - 7200, 1000, "0.6")
    r = pm(ex, [ex.wallet], *CRYPTO, overrides=FIVE_A_DAY).results[ex.wallet]
    assert D(r["net_profit_realized_usdc"]) == D(60100) and r["fills_in_window"] == 12, r
    assert r["unsettled_markets_excluded"] == 0


@both_bases
@pytest.mark.parametrize("before_cutoff, counted", [(900, True), (899, False)])
def test_a_round_counts_once_its_fills_can_be_complete(pm, large, before_cutoff, counted):
    """钱包仍在交易时，数据只取到“现在 − 10 分钟”；回合结束之后几分钟里还会有成交。结束的时候离数据截止不满 15 分钟的回合，
    成交可能没有取全：哪怕已经有了结算结果，也整个不计入。"""
    ex = wallet_of(large)
    tf_wallet(ex, [30000, 30000])
    late(ex, NOW - 600 - before_cutoff - 300, 1000, "0.6", closed=True)
    r = pm(ex, [ex.wallet], *CRYPTO, overrides=FIVE_A_DAY).results[ex.wallet]
    assert D(r["net_profit_realized_usdc"]) == D(60100 if counted else 60000), r
    assert r["fills_in_window"] == (12 if counted else 10) and r["unsettled_markets_excluded"] == int(not counted)


def test_winnings_redeemed_after_the_end_of_the_window_count_like_the_losses(pm):
    """全历史口径，统计窗口的终点之后几小时才赎回：赢的那个市场也要算。原来按平仓的时刻挑，赢的（赎回在终点之后）丢了，
    输的（不赎回，按结算时刻记）照记，盈利被低估。真实运行里第二步比第一步晚几小时，这几小时里赎回的盈利都会丢。"""
    from pm_data.clean import iso
    ex = wallet_of(False)
    tf_wallet(ex, [30000, 30000])
    day = BASE + 4 * DAY
    start = day + 22 * 3600                                                # 当天 22:00 的回合
    for n, coin, prices in ((50, "btc", ("1", "0")), (51, "eth", ("0", "1"))):
        m = ex.market(n, f"{coin}-updown-5m-{start}", prices=prices, closedTime=iso(start + 330) + "+00")
        for k in range(5):
            ex.trade(start + 10 + 2 * k, m, 0, "BUY", 2000, "0.5")
        if coin == "btc":
            ex.redeem(start + 4 * 3600, m, 0, 10000, 10000)                # 第二天 02:00 才赎回：赚 5,000
    r = pm(ex, [ex.wallet], *CRYPTO, "--as-of", iso(day)[:10]).results[ex.wallet]
    assert r["as_of_utc"] == iso(day + DAY - 1) and D(r["net_profit_realized_usdc"]) == D(60000), r
    assert r["fills_in_window"] == 20 and r["win_rate_by_market_full"] == 0.75


# ============================================================================ 近期口径不去问用不到的市价
def test_open_positions_of_a_large_wallet_are_not_priced_one_by_one(pm):
    """近 30 天口径只统计已经走完的回合，用不到没结算的持仓现在值多少钱。真实数据里一个钱包有 1,236 个没结算的代币，
    逐个去问盘口要多花 4 分多钟。结果必须与问了的时候一样。"""
    ex = wallet_of(large=True)
    tf_wallet(ex, [1000] * 5)
    for n in range(3):                                          # 三个还没结算的别的市场，手里有份额
        m = ex.market(60 + n, f"will-it-rain-{n}", closed=False)
        ex.trade(NOW - 5 * DAY + n * 600, m, 0, "BUY", 100, "0.5")
    res = pm(ex, [ex.wallet], *CRYPTO)
    asked = [p for p, _ in ex.calls if p in ("/book", "/last-trade-price", "/v2/prices-history")]
    r = res.results[ex.wallet]
    assert r["basis"] == "recent_30d" and r["stage"] == "window" and D(r["net_profit_realized_usdc"]) == 5000
    assert r["fills_in_window"] == 25 and r["integrity_status"] == "window" and asked == []

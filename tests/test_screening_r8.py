"""数据不完整的钱包，不能凭官方少记的笔数、没走完的回合的浮亏、跨零点的重复行就写成“无论如何都不达标”；官方数据缺失或自相矛盾时
照实说。都从 `pm-data screen` 命令进去，看写出来的结果。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from pm_data.clean import iso
from pm_data.screening import count_conflict
from tests.fixtures.fakeapi import NOW, FakeExchange
from tests.test_screening import BASE, DAY, LARGE, tf_wallet, unknown_fee_fill
from tests.test_screening_r3 import NoMetadata, big_wallet
from tests.test_screening_r7 import DEEP, TWICE_AT, boards, head_of, official_says, old_style_wallet, screened
from tests.test_screening_review import OfficialCurve, pm  # noqa: F401

NODES = {"polygon.drpc.org", "polygon-bor-rpc.publicnode.com"}


def settled_stats(ex: FakeExchange) -> FakeExchange:
    """官方统计的截止时刻早于数据流的截止时刻：笔数能比。"""
    real = ex.user_stats

    def stats() -> dict:
        st = real()
        st["all_time_pnl"].update(timestamp=NOW - 7200, source_block=ex.block(NOW - 7200))
        return st
    ex.user_stats = stats
    return ex


def seen_by_the_official(ex: FakeExchange, twin: FakeExchange) -> FakeExchange:
    """官方的持仓和每日曲线是全的（从链上统计），只有两个成交接口漏了。"""
    ex.official_positions, ex.pnl_point = twin.official_positions, twin.pnl_point
    return ex


def holder(shown: int, hidden: int, claimed: int | None) -> FakeExchange:
    """买了拿到结算、从不卖出的 v2 钱包：每个市场买 100 份（0.5），八成赢。前 shown 笔接口里有，后 hidden 笔只在链上有。"""
    ex = FakeExchange()
    ex.deposit(NOW - 200 * DAY + 100, 1_000_000)
    base = (NOW - 50 * DAY) // DAY * DAY
    for i in range(shown + hidden):
        t, m = base + (i // 6) * DAY + (i % 6) * 3600, ex.market(1001 + i, f"some-event-{i}")
        ex.trade(t + 10, m, 0 if i % 5 else 1, "BUY", 100, "0.5", in_api=i < shown)
        if i % 5:
            ex.redeem(t + 900, m, 0, 100, 100)
    ex.stats_trade_count = claimed
    return settled_stats(ex)


def checked_first(r: dict) -> None:
    assert r["status"] == "selected" and r["reason_codes"] == [] and r["chain_check"] == "done", r


# ================================================================ 官方的笔数自己会少记：不能拿它断定“一笔都不缺”
@pytest.mark.parametrize("claimed", [205, 196, 190])                 # 官方不少记、少记 4.4%、少记 7.3%（真实钱包里最多 10.7%）
def test_an_official_count_that_runs_low_does_not_prove_nothing_is_missing(pm, claimed):       # noqa: F811
    """真实 205 笔（门槛 200），接口漏了 10 笔。官方说 190 笔时比我方还少，看上去一笔不缺。"""
    r = screened(pm, holder(195, 10, claimed), "v2")
    checked_first(r)
    assert r["fills_in_window"] == 205


@pytest.mark.parametrize("preset, shown, hidden, claimed, per_day", [
    ("v2", 78, 3, 162, 3), ("v2", 78, 3, 156, 3), ("v2", 78, 3, 150, 3),        # 卖出 78 笔，补上是 81（门槛 80）
    ("v1", 19, 1, 40, 1), ("v1", 19, 1, 38, 1), ("v1", 19, 1, 37, 1)])          # 19 个活跃天，补上是 20（门槛 20）
def test_official_markets_we_know_nothing_about_are_looked_up_on_chain(pm, preset, shown, hidden, claimed, per_day):  # noqa: F811
    """官方逐市场记录里多出几个市场，笔数却因为官方少记而看不出缺。"""
    ex = seen_by_the_official(old_style_wallet(shown, hidden, claimed=claimed, per_day=per_day),
                              old_style_wallet(shown + hidden, per_day=per_day))
    checked_first(screened(pm, ex, preset))


@pytest.mark.parametrize("claimed", [5, 0])
@pytest.mark.parametrize("preset, shown, hidden, per_day", [("v2", 75, 30, 3), ("v1", 19, 1, 1)])
def test_a_contradictory_official_count_says_nothing_about_what_is_missing(pm, preset, shown, hidden, per_day, claimed):  # noqa: F811
    """官方说 5 笔，却有几十个市场：这个数不能用，缺几笔就是不知道。"""
    checked_first(screened(pm, official_says(old_style_wallet(shown, hidden, per_day=per_day), trade_count=claimed), preset))


@pytest.mark.parametrize("claimed", [212, 200, 150])
def test_an_unknown_fee_does_not_hide_missing_fills(pm, claimed):                              # noqa: F811
    """手续费没确定、又漏了 60 笔、官方还少记：不能当成“只差手续费”。"""
    ex = old_style_wallet(75, 30)
    unknown_fee_fill(ex)
    ex.stats_trade_count = claimed
    checked_first(screened(pm, ex, "v2"))


def short_term(tf: str, claimed: int, listed_as_positions: bool) -> FakeExchange:
    """短周期钱包：真实 55 笔 ÷ 5 天 = 11，接口漏了各在一个市场里的 5 笔小额买入，只剩 10。"""
    def build(everything: bool) -> FakeExchange:
        ex = FakeExchange()
        ex.deposit(BASE - DAY, 1_000_000)
        tf_wallet(ex, [6000] * 10, tf=tf)
        for k in range(5):
            start = BASE + DAY + 7200 + 900 * k
            ex.trade(start + 10, ex.market(60 + k, f"btc-updown-{tf}-{start}"), 0, "BUY", 10, "0.5", in_api=everything)
        return settled_stats(ex)
    ex = build(False)
    ex.stats_trade_count = claimed
    return seen_by_the_official(ex, build(True)) if listed_as_positions else ex


@pytest.mark.parametrize("tf", ["5m", "15m"])
@pytest.mark.parametrize("claimed, positions", [(55, False), (50, True), (47, True)])
def test_a_short_term_wallet_short_of_the_daily_count_is_checked_first(pm, tf, claimed, positions):   # noqa: F811
    """日均差一点、又有成交漏了。补回来的 5 笔都算进这个周期，包括官方持仓里也没有的市场（按代币编号问出来是哪个市场）。"""
    ex = short_term(tf, claimed, positions)
    r = screened(pm, ex, f"crypto{tf}", f"screen: {{presets: {{crypto{tf}: {{min_daily_trades: 11}}}}}}\n")
    checked_first(r)
    assert r["fills_in_window"] == 55 and r["daily_trades"] == 11 and r["markets_without_slug"] == 0


@pytest.mark.parametrize("preset, conf, per_day, status", [
    ("crypto5m", "{min_daily_trades: 11}", 10, "needs_review"),          # 55 笔 ÷ 5 天 = 11，认不出的 5 笔只差一点
    ("crypto5m", "{min_daily_trades: 12}", 10, "rejected"),              # 全算上也只有 11：无论如何都不达标
    ("crypto5m", "{min_daily_trades: 10}", 10, "needs_review")])         # 数值上达标：认不出的可能是同一个周期里的亏损
def test_fills_of_an_unknown_market_do_not_reject_a_wallet(pm, preset, conf, per_day, status):   # noqa: F811
    """从链上补回了 5 笔，Gamma 和官方持仓里都查不到它们是哪个市场：可能就是这个周期的，不能当它们不存在。"""
    ex = short_term("5m", 55, False)
    lost = {m for m in ex.markets if m not in {t["condition_id"] for t in ex.trades}}
    assert len(lost) == 5
    r = pm(NoMetadata(ex, lost), [ex.wallet], "--preset", preset, overrides=f"screen: {{presets: {{{preset}: {conf}}}}}\n"
           ).results[ex.wallet]
    assert r["status"] == status and "data_incomplete" in r["reason_codes"], r
    assert r["daily_trades"] == per_day and "5 个代币查不到是哪个市场" in r["reason_detail"], r["reason_detail"]


# ================================================================ 短周期预设：浮亏、跨零点的重复行、说不准的重复行
def test_the_floating_loss_of_a_running_round_does_not_reject_an_incomplete_wallet(pm):       # noqa: F811
    """走完的回合赚 54,000，其中一个市场（6,000）接口漏了；另有一个没走完的回合浮亏 8,000。快速筛不拿浮亏淘汰，第二步也不能。"""
    def build(everything: bool) -> FakeExchange:
        ex = FakeExchange()
        ex.deposit(NOW - 200 * DAY, 1_000_000)
        gone = tf_wallet(ex, [6000] * 9, buys=5)[-1]
        if not everything:
            ex.activity = [r for r in ex.activity if r.get("condition_id") != gone]
            ex.trades = [r for r in ex.trades if r["condition_id"] != gone]
        at = NOW // 300 * 300
        m = ex.market(90, f"btc-updown-5m-{at}", closed=False)
        ex.trade(at - 60, m, 0, "BUY", 18000, "0.5")
        ex.prices[ex.tokens(m)[0]] = "0.055555"
        return ex
    ex, full = build(False), build(True)
    seen_by_the_official(ex, full).user_stats = full.user_stats
    r = screened(pm, ex, "crypto5m")
    checked_first(r)
    assert D(r["net_profit_realized_usdc"]) == D(54000) and not [k for k in r if k.startswith("_")]


def test_a_floating_loss_that_was_left_out_is_named(pm):                                       # noqa: F811
    """走完的回合赚 48,000、接口漏了一笔，没走完的回合浮亏 8,000；节点不可用，停在“待人工”。说明里官方的盈利只有 40,000 出头，却写着可能
    达标：要写明判定时不算那笔浮亏。"""
    ex = FakeExchange()
    ex.deposit(NOW - 200 * DAY, 1_000_000)
    tf_wallet(ex, [6000] * 8, buys=5)
    at = NOW // 300 * 300
    m = ex.market(90, f"btc-updown-5m-{at}", closed=False)
    ex.trade(at - 60, m, 0, "BUY", 18000, "0.5")
    ex.prices[ex.tokens(m)[0]] = "0.055555"
    ex.trade(BASE + 9 * DAY, ex.market(91, f"btc-updown-5m-{BASE + 9 * DAY}"), 0, "BUY", 10, "0.5", in_api=False)
    ex.rpc_fail_hosts = NODES
    ex.stats_trade_count = 60
    r = screened(pm, settled_stats(ex), "crypto5m")
    assert r["status"] == "needs_review" and "可能达标" in r["reason_detail"], r
    assert "含没走完的回合的浮亏 8000.01，判定时不算" in r["reason_detail"], r["reason_detail"]


@pytest.mark.parametrize("tf", ["5m", "15m"])
def test_a_double_listing_across_midnight_does_not_reject_a_wallet(pm, tf):                   # noqa: F811
    """真实 52 笔 ÷ 5 天。当天最后一笔又被列在 4 秒之后，落到第二天：变成 53 笔 ÷ 6 天，日均不够。要先对照回执。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10, tf=tf)
    last = BASE + 5 * DAY - (300 if tf == "5m" else 900)
    m = ex.market(70, f"btc-updown-{tf}-{last}")
    ex.trade(last + 10, m, 0, "BUY", 10, "0.5")
    ex.relist(ex.trade(BASE + 5 * DAY - 2, m, 0, "SELL", 10, "0.5"), BASE + 5 * DAY + 2)
    r = screened(pm, ex, f"crypto{tf}", f"screen: {{presets: {{crypto{tf}: {{min_daily_trades: 10}}}}}}\n")
    checked_first(r)
    assert r["fills_in_window"] == 52 and r["active_days"] == 5


@pytest.mark.parametrize("listed_twice, node, status", [(False, True, "rejected"), (True, True, "rejected"),
                                                        (True, False, "needs_review")])
def test_an_unsettled_double_listing_matters_even_in_a_market_that_is_not_counted(pm, listed_twice, node, status):  # noqa: F811
    """还没有结算结果的市场：买 9,000 份（0.5）全部以 0.1 卖掉，真实亏 3,600。买入被列两次时看上去还有持仓，于是不计入统计；
    取不到回执就说不准，不能悄悄当它没有。"""
    ex = big_wallet([600] * 10)
    m = ex.market(50, f"btc-updown-5m-{TWICE_AT}", closed=False, prices=("0.5", "0.5"))
    tx = ex.trade(TWICE_AT + 10, m, 0, "BUY", 9000, "0.5")
    ex.trade(TWICE_AT + 200, m, 0, "SELL", 9000, "0.1")
    if listed_twice:
        ex.relist(tx, TWICE_AT + 14)
    ex.receipt_fail = set() if node else {tx}
    r = screened(pm, ex, "crypto5m")
    assert r["status"] == status, r
    assert r["reason_codes"] == (["data_incomplete"] if status == "needs_review" else ["recent_profit_below_min"]), r


# ================================================================ 重复行与漏单互相抵消；核对通过之后不再凭空假设
def sells_and_copies(markets: int, missing: int, copies: int, claimed: int | None = None) -> FakeExchange:
    """每个市场一买一卖、一天三个市场。最后 missing 笔卖出接口漏了，另有 copies 笔买入被列在两个时刻：接口的笔数不多不少。"""
    ex = old_style_wallet(markets - missing)
    base = (NOW - 50 * DAY) // DAY * DAY
    for i in range(markets - missing, markets):
        t, m = base + (i // 3) * DAY + (i % 3) * 3600, ex.market(1001 + i, f"some-event-{i}")
        ex.trade(t + 10, m, 0, "BUY", 100, "0.5")
        ex.trade(t + 600, m, 0, "SELL", 100, "0.8", in_api=False)
    for tx, ts in [(r["transaction_hash"], r["timestamp"]) for r in ex.activity if r["type"] == "TRADE" and r["side"] == "BUY"][:copies]:
        ex.relist(tx, ts + 4)
    ex.stats_trade_count = claimed or 2 * markets
    return settled_stats(ex)


@pytest.mark.parametrize("markets, missing, copies", [(80, 1, 1), (82, 4, 4), (82, 4, 2)])
def test_double_listings_do_not_make_up_for_missing_fills(pm, markets, missing, copies):        # noqa: F811
    """真实卖出 80 笔以上（门槛 80）。漏掉的笔数与重复的笔数一样多，合起来正好等于官方的笔数，不等于一笔都不缺。"""
    r = screened(pm, sells_and_copies(markets, missing, copies), "v2")
    checked_first(r)
    assert r["sells_in_window"] == markets and r["fills_in_window"] == 2 * markets


@pytest.mark.parametrize("tf", ["5m", "15m"])
def test_double_listings_do_not_make_up_for_a_missing_day(pm, tf):                              # noqa: F811
    """短周期钱包：第 6 天只有一笔，接口漏了它；另有一笔长期市场的买入被列在两个时刻，笔数恰好补平。活跃天数要大于 5。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10, tf=tf)
    start = BASE + 5 * DAY + 7200
    ex.trade(start + 10, ex.market(60, f"btc-updown-{tf}-{start}"), 0, "BUY", 10, "0.5", in_api=False)
    ex.relist(ex.trade(BASE + DAY + 40000, ex.market(80, "some-long-event"), 0, "BUY", 10, "0.5"), BASE + DAY + 40004)
    ex.stats_trade_count = 52
    r = screened(pm, settled_stats(ex), f"crypto{tf}", f"screen: {{presets: {{crypto{tf}: {{min_daily_trades: 5, min_active_days_over: 5}}}}}}\n")
    checked_first(r)
    assert r["active_days"] == 6


@pytest.mark.parametrize("preset, shown, claimed, per_day, conf", [
    ("v2", 60, 121, 3, ""), ("v2", 60, 125, 3, ""), ("v2", 75, 151, 3, ""), ("v1", 15, 31, 1, ""), ("crypto5m", 50, 51, 0, "11"),
    ("crypto5m", 50, 53, 0, "11"), ("crypto5m 另有拆分", 50, 50, 0, "20")])
def test_once_the_cash_agrees_no_more_fills_are_imagined(pm, preset, shown, claimed, per_day, conf):   # noqa: F811
    """接口一笔不漏，官方多说几笔（或者只拆分、合并的市场很多，官方的市场数比笔数还多）。现金余额核对通过之后，最多只缺官方多出来的那几笔：
    补上也不够的，直接淘汰，不停在“待人工”。"""
    split, preset = preset.endswith("拆分"), preset.split()[0]
    if preset == "crypto5m":
        ex = FakeExchange()
        ex.deposit(BASE - DAY, 1_000_000)
        tf_wallet(ex, [6000] * 10)
        for i in range(60 if split else 0):
            at = BASE + (i % 5) * DAY + 36000 + (i // 5) * 600
            m = ex.market(200 + i, f"btc-updown-5m-{at}")
            ex.split(at + 10, m, 10)
            ex.merge(at + 100, m, 10)
        ex.stats_trade_count = claimed
        settled_stats(ex)
        if split:                                                    # 一个代币的官方份额多 5 份：先要核对
            real = ex.official_positions
            ex.official_positions = lambda: [{**p, "total_size": p["total_size"] + (5 if i == 0 else 0)} for i, p in enumerate(real())]
        conf = f"screen: {{presets: {{crypto5m: {{min_daily_trades: {conf}, min_active_days_over: 0}}}}}}\n"
    else:
        ex = old_style_wallet(shown, claimed=claimed, per_day=per_day)
    r = screened(pm, ex, preset, conf)
    assert (r["status"], r["chain_check"]) == ("rejected", "done"), r
    assert "无论如何都不达标" in r["reason_detail"], r["reason_detail"]


@pytest.mark.parametrize("copies, status", [(5, "selected"), (0, "rejected")])
def test_every_unsettled_copy_may_take_a_day_of_its_own(pm, copies, status):                    # noqa: F811
    """真实 50 笔 ÷ 5 天 = 10（门槛 10）。同一种情形的重复行有 5 笔，各自单独占着一天，看上去是 55 笔 ÷ 10 天：按笔数算可能多占了 5 天，
    要先核对；没有重复行、真的有 10 个活跃天的，日均不够就是不够。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10)
    rows = [r for r in ex.activity if r["type"] == "TRADE"]
    for k in range(5):
        day = BASE + (5 + k) * DAY + 100
        if copies:
            ex.relist(rows[k]["transaction_hash"], day)
        else:
            ex.trade(day, rows[k]["condition_id"], 0, "BUY", 1, "0.5")
    r = screened(pm, settled_stats(ex), "crypto5m", "screen: {presets: {crypto5m: {min_daily_trades: 10, min_active_days_over: 4}}}\n")
    assert r["status"] == status, r
    if copies:
        checked_first(r)


# ================================================================ 官方数据缺失或自相矛盾：照实说
@pytest.mark.parametrize("what, said", [("窗口里一个点都没有", "窗口里一个点都没有"), ("终点之前 40 天就断了", "只到")])
def test_a_curve_that_stops_early_is_missing_data_not_a_low_profit(pm, what, said):           # noqa: F811
    """官方每日曲线逐日都有点，停止交易的钱包也一直有。窗口里没有点、或早就断了，是没有给全，不能当成盈利 0 或旧的数淘汰。"""
    ex, until = old_style_wallet(105), NOW - (180 if what == "窗口里一个点都没有" else 40) * DAY
    r = screened(pm, OfficialCurve(ex, lambda ps: [p for p in ps if p["timestamp"] <= until]), "v2", code=3)
    assert r["status"] == "needs_review" and r["reason_codes"] == ["official_data_unavailable"], r
    assert said in r["reason_detail"], r["reason_detail"]
    assert screened(pm, ex, "v2")["status"] == "selected"


@pytest.mark.parametrize("as_of", ["", "20 天前", "last-trade"])
def test_a_daily_curve_is_complete_for_a_window_in_the_past_too(pm, as_of):                     # noqa: F811
    """真实接口的曲线逐日都有点。窗口的终点在过去（--as-of）时，终点以后没有拿来用的点，不是曲线没给全。"""
    ex = old_style_wallet(105)
    first = min(r["timestamp"] for r in ex.activity if r["type"] == "TRADE") // DAY * DAY
    curve = OfficialCurve(ex, lambda ps: [ex.pnl_point(d) for d in range(first, NOW + 1, DAY)])
    args = () if not as_of else ("--as-of", iso(NOW - 20 * DAY)[:10] if as_of == "20 天前" else as_of)
    r = pm(curve, [ex.wallet], "--preset", "v2", *args).results[ex.wallet]
    assert r["status"] == "selected" and D(r["window_profit"]) > 0, r


@pytest.mark.parametrize("empty, status", [((-1,), "needs_review"), ((-2, -1), "needs_review"), ((100,), "selected"), ((0,), "selected"),
                                           ("字段", "needs_review"), ("全部", "needs_review")])
def test_an_empty_last_point_is_not_replaced_by_the_day_before(pm, empty, status):              # noqa: F811
    """官方曲线里有的点是空的（null）。最后一个是空的，终点就没有给出：真实盈利 1,200（门槛 1,000），拿前一天的 800 当终点会把它淘汰。
    夹在中间的空点跳过，不影响结论。"""
    ex = FakeExchange()
    ex.deposit(NOW - 200 * DAY, 1_000_000)
    tf_wallet(ex, [80] * 10, buys=21)
    tf_wallet(ex, [400], base=NOW // DAY * DAY + 3600, first_market=40, buys=21)

    def edit(_):
        ps = [ex.pnl_point(NOW // DAY * DAY - k * DAY) for k in range(200, -1, -1)] + [ex.pnl_point(NOW)]
        if empty == "字段":
            return ps[:-1] + [{**ps[-1], "realized_market_pnl": None}]
        return [None if empty == "全部" or i in [k % len(ps) for k in empty] else p for i, p in enumerate(ps)]
    r = screened(pm, OfficialCurve(ex, edit), "v2", code=0 if status == "selected" else 3)
    assert r["status"] == status, r
    if status == "selected":
        assert round(D(r["window_profit"]), 6) == 1200
    else:
        assert r["reason_codes"] == ["official_data_unavailable"] and "官方每日曲线" in r["reason_detail"], r


@pytest.mark.parametrize("empty", ["第一个", "最后一个"])
def test_an_empty_first_or_last_point_of_the_recent_curve_is_missing_data(pm, empty):           # noqa: F811
    """超大钱包的近 30 天数字是首尾两点相减：缺了哪一头都算不出来，不拿旁边一天的顶替。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 21, base=NOW // DAY * DAY - 20 * DAY + 3600, per_day=1)
    ex.stats_trade_count = LARGE
    curve = OfficialCurve(ex, lambda ps: [None, *ps[1:]] if empty == "第一个" else [*ps[:-1], None])
    r = screened(pm, curve, "crypto5m", "screen: {presets: {crypto5m: {min_daily_trades: 1}}}\n", code=3)
    assert (r["status"], r["reason_codes"]) == ("needs_review", ["official_recent_stats_unavailable"]), r


@pytest.mark.parametrize("days_before, code", [(3, 0), (4, 3)])
def test_a_point_long_before_the_window_is_no_starting_figure(pm, days_before, code):         # noqa: F811
    """窗口起点之前的最后一个点离得太远：中间那几天的盈亏会算成窗口里赚的。"""
    curve = [(180 + days_before, 1000), (1, 4000)]
    ex = OfficialCurve(old_style_wallet(105), lambda ps: [{"timestamp": NOW - d * DAY, "realized_market_pnl": v} for d, v in curve])
    r = screened(pm, ex, "v2", code=code)
    if code:
        assert r["status"] == "needs_review" and r["window_profit"] is None and "在窗口起点" in r["reason_detail"], r
    else:
        assert r["status"] == "selected" and D(r["window_profit"]) == 3000, r


def test_a_window_that_ends_before_the_first_point_is_an_honest_zero(pm):                    # noqa: F811
    """窗口在这个钱包开始交易之前就结束了（--as-of）：不是曲线没给全，窗口里就是没有盈利。"""
    ex = old_style_wallet(105)
    late = OfficialCurve(ex, lambda ps: [p for p in ps if p["timestamp"] > NOW - 60 * DAY])
    r = pm(late, [ex.wallet], "--preset", "v2", "--as-of", iso(NOW - 100 * DAY)[:10]).results[ex.wallet]
    assert (r["status"], r["reason_codes"]) == ("rejected", ["profit_below_min"]), r


@pytest.mark.parametrize("preset, conf", [
    ("v2", "screen: {presets: {v2: {min_win_rate: 0.95}}}\n"), ("v1", "screen: {presets: {v1: {min_active_days: 60}}}\n"), ("crypto5m", "")])
@pytest.mark.parametrize("missing", [0, 2])
def test_the_contradiction_is_still_told_when_the_second_step_rejects(pm, preset, conf, missing):      # noqa: F811
    if preset == "crypto5m":
        ex = FakeExchange()
        ex.deposit(NOW - 200 * DAY, 1_000_000)
        tf_wallet(ex, [4900] * 10)                                   # 官方 49,000，过得了快速筛的 95%；第二步按 50,000 判
        said = official_says(ex, trade_count=9)
    else:
        said = official_says(old_style_wallet(105, missing), trade_count=5)
    r = screened(pm, said, preset, conf)
    assert r["status"] == "rejected" and r["reason_detail"].count("官方统计自相矛盾") == 1, r


def test_an_official_count_below_the_number_of_listed_markets_does_not_reject(pm):            # noqa: F811
    """官方说一共 8 笔成交、8 个市场，逐市场记录里却有 10 个这个周期的市场：笔数不能拿来淘汰，由第二步按真实成交判定。"""
    ex = FakeExchange()
    ex.deposit(NOW - 200 * DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10)
    r = screened(pm, official_says(ex, trade_count=8, trades=8), "crypto5m")
    assert r["status"] == "selected" and r["fills_in_window"] == 50, r
    assert "官方统计对不上：成交 8 笔，逐市场记录里却有 10 个市场" in r["reason_detail"], r["reason_detail"]


def test_a_count_equal_to_the_listed_markets_is_no_conflict():
    """每个市场恰好一笔成交：对得上，不能写“官方统计对不上”。"""
    assert count_conflict(60, 60, 60) == "" and "对不上" in count_conflict(60, 60, 61) and "自相矛盾" in count_conflict(60, 61, 60)


def test_a_node_that_is_down_is_not_said_to_have_blocked_only_qualified_wallets(pm):           # noqa: F811
    ex = old_style_wallet(75, 30)
    ex.rpc_fail_hosts = NODES
    res = pm(ex, [ex.wallet], "--preset", "v2")
    assert "1 个钱包数值上达标、或补齐后可能达标，但节点不可用" in res.out + res.err


@pytest.mark.parametrize("pnls, said", [([], "总榜没有返回任何钱包"), ([90_000, 60_000, 49_000], "往下翻到盈利低于 50,000 为止")])
def test_a_short_or_empty_leaderboard_is_described_as_it_is(pm, pnls, said):                  # noqa: F811
    router = boards(pnls or [90_000])
    if not pnls:
        router.leaderboard_rows["all"] = []
    res = pm(router, [], *DEEP, "--max-full", "0")
    line = next(ln for ln in head_of(res.report).splitlines() if ln.startswith("- 排行榜候选："))
    assert said in line and "翻到了榜尾" not in line, line

"""钱包筛选：判定用的数字哪里会算偏（正式运行之前的数值复核发现的问题）的回归测试。SYNTHETIC TEST FIXTURE（钱包、市场和金额都是编造的）。"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal as D

import pytest

from pm_data import screening
from tests.fixtures.fakeapi import EXCHANGE_V1, NOW, FakeExchange, FakeRouter
from tests.test_screening import BASE, DAY, official_says_more_shares, tf_wallet
from tests.test_screening_r3 import LARGE, five_min, lines
from tests.test_screening_review import pm  # noqa: F401

A, B, C = ("0x" + x * 40 for x in "abc")
MIDNIGHT = NOW // DAY * DAY
LONG_AGO = (NOW - 40 * DAY) // DAY * DAY + 36000        # 40 天前的 10:00


def closed_at(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00")


def daily(wallet: str, k: int, pnls: list, base: int = LONG_AGO, large: bool = False) -> FakeExchange:
    """每天一个回合、每回合 17 笔成交的钱包；k 让几个钱包的交易和市场编号互不相同。"""
    ex = FakeExchange(wallet, tx_base=k * 10 ** 6)
    ex.rounds = tf_wallet(ex, pnls, base, per_day=1, buys=16, first_market=1000 * k)
    if large:
        ex.stats_trade_count = LARGE
    return ex


# ============================================================================ 近期快速筛：官方曲线能说明哪几天有成交
class EarlyPoints(FakeExchange):
    """官方每日曲线：点上标着 0 点，实际只统计到将近一小时之前（真实数据里早 45–60 分钟），之后的成交算进下一个点。"""

    def pnl_point(self, d: int) -> dict:
        return {**super().pnl_point(d - 3000 if d % DAY == 0 else d), "timestamp": d}


def test_a_session_across_midnight_counts_as_two_days_in_the_official_curve(pm):      # noqa: F811
    """12 个普通的交易日，另有 5 场从 23:20 做到次日 00:40：真实活跃 22 天，曲线却只有 17 段增加。原来按“增加的天数 + 2”
    当上界，19 天不够，第一步就淘汰了。"""
    ex, n = EarlyPoints(A, tx_base=10 ** 6), 0
    ex.stats_trade_count = LARGE
    starts = [MIDNIGHT - (29 - i) * DAY + 36000 + 300 * j for i in range(12) for j in (0, 1)]
    starts += [MIDNIGHT - (13 - 2 * i) * DAY + s for i in range(5) for s in (-2400, -1800, 600, 1500)]
    for n, start in enumerate(starts, 1):
        m = ex.market(n, five_min(start))
        for j in range(6):
            ex.trade(start + 10 + 2 * j, m, 0, "BUY", 2000, "0.5")
        ex.trade(start + 100, m, 0, "SELL", 12000, "0.54")
    r = pm(ex, [A], "--preset", "crypto5m", overrides=lines(10, 20)).results[A]
    assert r["stage"] == "window" and r["active_days"] == 22 and r["status"] == "selected", r
    assert r["official_recent_active_days"] == 17


def test_the_bound_from_the_official_curve_is_exactly_the_days_that_could_have_a_fill():
    """点在 0 点、窗口从第一天的 10:00 到最后一天的 10:00：连着 n 天有增加，最多 n + 2 天有成交；隔天有增加的，每段都可能跨两天。"""
    first = MIDNIGHT - 30 * DAY
    at = [first + i * DAY for i in range(31)]

    def bound(grown: set[int]) -> tuple[int, int]:
        total, series = 600000, []
        for i, t in enumerate(at):
            total += 300 if i - 1 in grown else 0
            series.append((t, {"trade_count": total}))
        return screening.curve_active_days(series, first + 36000, MIDNIGHT + 36000)
    assert bound(set(range(18))) == (18, 20) and bound(set(range(12, 30))) == (18, 20)
    assert bound(set(range(0, 30, 2))) == (15, 31)          # 每段增加都可能有一部分在前一天的最后一小时
    assert bound({5}) == (1, 4) and bound({29}) == (1, 3)   # 第 5 天和它的前一天，加曲线看不全的最后两天


# ============================================================================ 疑似同一人：不合格的不占名额
def test_rejected_wallets_do_not_push_the_only_qualified_one_out_of_its_group(pm):    # noqa: F811
    """三个钱包的充值来自同一个地址。盈利最高的两个只活跃 15 天，不合格；第三个全部达标。原来名额被那两个占掉，它变成待人工。"""
    exs = [daily(A, 1, [20000] * 15), daily(B, 2, [13500] * 15), daily(C, 3, [4000] * 25)]
    for ex in exs:
        ex.deposit(LONG_AGO - DAY, 1000000)
    res = pm(FakeRouter(*exs), [A, B, C], "--preset", "crypto5m", overrides=lines(10, 20))
    r = res.results
    assert r[C]["status"] == "selected" and r[C]["rank_by_profit"] == 1 and r[C]["reason_codes"] == [], r[C]
    assert [r[w]["reason_codes"] for w in (A, B)] == [["active_days_not_over_min"]] * 2
    assert len({r[w]["entity_group"] for w in (A, B, C)}) == 1 and r[A]["entity_group"]      # 仍然写明是一组


# ============================================================================ 与短周期无关的多结果市场
def test_an_unrelated_market_the_official_data_does_not_book_does_not_hold_back_a_qualified_wallet(pm):   # noqa: F811
    """官方对多结果市场的盈亏记 0，说明官方的合计不准；5 分钟市场的盈利是用真实成交算的，不受影响，只写一句说明。"""
    ex = daily(A, 1, [2500] * 24)
    m = ex.market(500, "who-will-win-the-award", negRisk=True)
    ex.trade(NOW - 50 * DAY, m, 0, "BUY", 10, "0.5")
    ex.trade(NOW - 50 * DAY + 60, m, 0, "SELL", 10, "0.5")
    real = ex.official_positions

    def rows():
        return [{**p, "metadata": {"module": "neg_risk"}, "total_pnl": 0.0, "realized_pnl": 0.0}
                if p["condition_id"] == m else p for p in real()]
    ex.official_positions = rows
    r = pm(ex, [A], "--preset", "crypto5m", overrides=lines(10, 20)).results[A]
    assert r["status"] == "selected" and r["reason_codes"] == [] and D(r["net_profit_realized_usdc"]) == 60000, r
    assert "多结果市场" in r["reason_detail"] and "不影响" in r["reason_detail"]
    assert r["risk_level"] == "low" and r["risk_flags"] == r["risk_notes"] == []      # 与这里的盈利无关，不占“风险标注”一栏


# ============================================================================ 快速筛的盈利：官方合计可能偏低
def test_the_floating_loss_of_a_running_round_does_not_reject_a_wallet(pm):           # noqa: F811
    """已经走完的回合赚了 50,100；正在走的一个回合浮亏 8,000，官方合计只有 42,100。第二步不计没走完的回合，所以这笔浮亏不能算。"""
    ex = daily(A, 1, [5010] * 10, BASE + 36000)
    ex.deposit(BASE, 1000000)                     # 最后一笔在数据流的截止时刻之后，笔数没法比：第二步要去链上核对余额，本金要有来处
    start = (NOW - 100) // 300 * 300
    m = ex.market(90, five_min(start), closed=False)
    ex.trade(start + 10, m, 0, "BUY", 20000, "0.9")
    r = pm(ex, [A], "--preset", "crypto5m").results[A]
    assert D(r["window_profit"]) == D(42100) and r["status"] == "selected", r
    assert D(r["net_profit_realized_usdc"]) == D(50100)


@pytest.mark.parametrize("short, stage", [(50, "full"), (2500, "full"), (D("2500.01"), "quick"), (9000, "quick")])
def test_official_totals_slightly_below_the_line_are_decided_by_the_real_fills(pm, short, stage):     # noqa: F811
    """真实数据里，官方逐市场的合计比按成交算出的少过 1.8%。差得不多的（门槛的 95% 以上）留给第二步，差得远的才在第一步淘汰。"""
    ex = daily(A, 1, [5000] * 10, BASE + 36000)                                        # 按成交算正好 50,000
    ex.official_overrides[ex.tokens(ex.rounds[0])[0]] = D(5000) - D(short)
    r = pm(ex, [A], "--preset", "crypto5m").results[A]
    assert r["stage"] == stage and D(r["window_profit"]) == 50000 - D(short), r
    if stage == "full":
        assert r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == 50000
    else:
        assert r["status"] == "rejected" and r["reason_codes"] == ["profit_below_min"]
        assert "95%" in r["reason_detail"]


def test_a_position_redeemed_between_the_two_reads_is_not_lost(pm):                    # noqa: F811
    """持仓分两次读（还开着的、已经平掉的）。两次之间自动赎回的那个仓位，先读已平的话两边都看不到：真实盈利 51,090，读成 45,090。"""
    class Redeems(FakeExchange):
        late = None

        def handler(self, request):
            res = super().handler(request)
            if "/v2/positions" in str(request.url) and self.late:
                (m, n), self.late = self.late, None
                self.redeem(NOW - 300, m, 0, n, n)
            return res
    ex = Redeems(A, tx_base=10 ** 6)
    tf_wallet(ex, [5010] * 9, buys=30)
    start = (NOW - 3600) // 300 * 300
    m = ex.market(77, five_min(start))
    for q in range(30):
        ex.trade(start + 4 + 2 * q, m, 0, "BUY", 400, "0.5")                           # 花 6,000 买 12,000 份，结算得 12,000
    ex.late = (m, 12000)
    r = pm(ex, [A], "--preset", "crypto5m").results[A]
    assert round(D(r["window_profit"]), 6) == D(51090) and r["status"] == "selected", r


# ============================================================================ 没有成本的份额
def with_transfer(pnls: list, *shares: int) -> FakeExchange:
    """每天一个回合的钱包，另有几个回合从别处转入赢的一侧若干份（接口不列出），赎回了。"""
    ex = daily(A, 1, pnls, (NOW - 26 * DAY) // DAY * DAY + 36000)
    for j, n in enumerate(shares):
        start = (NOW - 23 * DAY) // DAY * DAY + j * DAY + 43200
        m = ex.market(500 + j, five_min(start))
        ex.trade(start + 4, m, 0, "BUY", 100, "0.5")
        ex.token_transfer_in(start + 20, m, 0, n)
        ex.redeem(start + 900, m, 0, 100 + n, 100 + n)
    return ex


def test_redeemed_shares_without_a_cost_cannot_carry_a_wallet_over_the_line(pm):       # noqa: F811
    """自己只赚 10,100，另外赎回了转入的 50,000 份：成本不知道，原来按 0 算成纯盈利，以 60,100 入选。"""
    r = pm(with_transfer([400] * 25, 25000, 25000), [A], "--preset", "crypto5m", overrides=lines(10, 20)).results[A]
    assert r["stage"] == "full" and r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"], r
    text = r["reason_detail"]
    assert "2 个 5m 市场" in text and "btc-updown-5m-" in text and "50000.00 份" in text, text
    assert "10100.00 到 60100.00" in text and r["window_gap_markets"] == 2 and r.get("risk_level") is None


def test_shares_without_a_cost_that_cannot_change_the_verdict_are_only_mentioned(pm):  # noqa: F811
    r = pm(with_transfer([2500] * 25, 1000), [A], "--preset", "crypto5m", overrides=lines(10, 20)).results[A]
    assert r["status"] == "selected" and r["reason_codes"] == [], r                    # 62,550 到 63,550，都过 50,000
    assert "62550.00 到 63550.00" in r["reason_detail"] and any("1000.00 份" in n for n in r["risk_notes"])
    r = pm(with_transfer([400] * 25, 1000), [A], "--preset", "crypto5m",
           overrides=lines(10, 20).replace("{min_daily", "{min_profit: 12000, min_daily")).results[A]
    assert r["status"] == "rejected" and "profit_below_min" in r["reason_codes"], r    # 最多 11,050：按 0 成本算也不够


def test_crumbs_are_not_reported_as_shares_without_a_cost(pm):                         # noqa: F811
    """不到 0.01 份的成交接口本来就不列出，卖出比买入多出这点零头很常见：不写进说明，近期口径也不因此转人工。"""
    for large in (False, True):
        ex = daily(A, 1, [2500] * 24, (NOW - 26 * DAY) // DAY * DAY + 36000, large=large)
        start = (NOW - 23 * DAY) // DAY * DAY + 43200
        m = ex.market(500, five_min(start))
        ex.trade(start + 4, m, 0, "BUY", 100, "0.5")
        ex.token_transfer_in(start + 20, m, 0, D("0.009"))
        ex.trade(start + 60, m, 0, "SELL", D("100.009"), "0.5")
        r = pm(ex, [A], "--preset", "crypto5m", overrides=lines(10, 20)).results[A]
        assert r["status"] == "selected" and r["window_gap_markets"] == 0 and not r.get("reason_detail"), r


def test_missing_costs_are_looked_up_on_the_chain_before_giving_up(pm):                # noqa: F811
    """缺的是接口空洞里的一笔买入（花了 9,800），卖出只收回 5,000。按 0 成本算有 51,500，像是够了：先做链上核对把它补回来，其实只有
    46,200，不合格；不能因为“成本不知道”就直接转人工。"""
    ex, conf = almost()
    s = 1771487100
    m = ex.market(300, five_min(s, "eth"), prices=("0", "1"), closedTime=closed_at(s + 360))
    ex.trade(s + 100, m, 0, "BUY", 10000, "0.98", exchange=EXCHANGE_V1, role="maker", in_api=False)
    ex.trade(s + 200, m, 0, "SELL", 10000, "0.5", exchange=EXCHANGE_V1, role="maker")
    ex.stats_trade_count += 2
    r = pm(ex, [A], "--preset", "crypto5m", overrides=conf, now=NOW + 7200).results[A]
    assert r["chain_check"] == "done" and r["integrity_status"] == "complete", r
    assert D(r["net_profit_realized_usdc"]) == D(46200) and r["status"] == "rejected", r
    assert r["reason_codes"] == ["profit_below_min"] and r["window_gap_markets"] == 0


# ============================================================================ 数据不完整、数值上差一点
HOLE = (1771487162, 1771487726)                       # 接口的已知空洞：2026-02-19T07:46:02Z 到 07:55:26Z


def almost(found_on_chain: bool = True) -> tuple[FakeExchange, str]:
    """24 天各赚 2,000；第 25 天的回合有一笔卖出（+4,500）接口里没有：按接口的数据算出 46,500，官方逐市场合计 51,000。"""
    ex = FakeExchange(A, tx_base=10 ** 6)
    ex.deposit(HOLE[0] - 40 * DAY, 10_000_000)
    base = (HOLE[0] - 30 * DAY) // DAY * DAY + 36000

    def maker(ts: int, m: str, side: str, qty: int, price, **kw):
        ex.trade(ts, m, 0, side, qty, price, exchange=EXCHANGE_V1, role="maker", **kw)
    for i in range(24):
        s = base + i * DAY
        m = ex.market(100 + i, five_min(s), closedTime=closed_at(s + 360))
        for q in range(11):
            maker(s + 10 + 2 * q, m, "BUY", 1000, "0.5")
        maker(s + 200, m, "SELL", 11000, D("0.5") + D(2000) / 11000)
    s = 1771487100
    m = ex.market(200, five_min(s), prices=("0", "1"), closedTime=closed_at(s + 360))
    for q in range(11):
        maker(s + 4 + 2 * q, m, "BUY", 1000, "0.5")
    maker(s + 30, m, "SELL", 5000, "0.8")
    if found_on_chain:
        maker(s + 120, m, "SELL", 6000, "0.75", in_api=False)
    ex.stats_trade_count = sum(1 for r in ex.activity if r["type"] == "TRADE") + 1
    ex.official_overrides[ex.tokens(m)[0]] = D(3000)
    conf = ("chain: {api_gaps: [{name: '2026-02-19', start: '2026-02-19T07:46:02Z', end: '2026-02-19T07:55:26Z', "
            f"from_block: {ex.block(HOLE[0])}, to_block: {ex.block(HOLE[1])}, exchange: ctf_exchange_v1, "
            "topic: order_filled_v1}]}\n" + lines(10, 20))
    return ex, conf


def test_a_wallet_short_of_profit_on_incomplete_data_gets_the_chain_check_first(pm):   # noqa: F811
    """缺的那笔补回来就过线。原来直接淘汰，还写“无论如何都不达标”。"""
    ex, conf = almost()
    r = pm(ex, [A], "--preset", "crypto5m", overrides=conf, now=NOW + 7200).results[A]
    assert r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == D(51000), r
    assert r["chain_check"] == "done" and r["integrity_status"] == "complete" and D(r["window_profit"]) == D(51000)


def test_a_wallet_that_stays_incomplete_just_below_the_line_is_not_called_unqualified(pm):    # noqa: F811
    """链上也找不到缺的那一笔：官方说够、我方算出来不够，下不了结论，转人工并写明两边的数。"""
    ex, conf = almost(found_on_chain=False)
    r = pm(ex, [A], "--preset", "crypto5m", overrides=conf, now=NOW + 7200).results[A]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["profit_below_min", "data_incomplete"], r
    assert r["chain_check"] == "done" and "46500.00" in r["reason_detail"] and "51000.00" in r["reason_detail"]
    assert "无论如何" not in r["reason_detail"] and r.get("risk_level") is None


def test_a_wallet_rejected_after_the_chain_check_says_that_the_check_was_made(pm, monkeypatch):      # noqa: F811
    """核对之后数据仍不完整、而且怎样都不达标了：淘汰，但“链上核对”一列是做过了，不是跳过。"""
    ex, conf = almost(found_on_chain=False)
    real, calls = screening.could_qualify, []
    monkeypatch.setattr(screening, "could_qualify", lambda *a: calls.append(1) or (len(calls) == 1 and real(*a)))
    r = pm(ex, [A], "--preset", "crypto5m", overrides=conf, now=NOW + 7200).results[A]
    assert r["status"] == "rejected" and r["reason_codes"] == ["profit_below_min", "data_incomplete"], r
    assert r["chain_check"] == "done" and "无论如何都不达标" in r["reason_detail"]


@pytest.mark.parametrize("profit, fills, days, official, lacking, ok", [
    (46500, 6000, 24, 51000, 1, True), (46500, 6000, 24, 47500, 1, True), (46500, 6000, 24, 47499, 1, False),
    (60000, 5000, 20, 60000, 1, True), (60000, 5000, 20, 60000, 0, False),            # 缺的一笔可能在第 21 天
    (60000, 5999, 24, 60000, 1, True), (60000, 5998, 24, 60000, 1, False),            # 24 天要 6,000 笔
    (60000, 5999, 24, 60000, 0, False), (46500, 5000, 24, 51000, 3, False)])
def test_which_incomplete_wallets_could_still_qualify(cfg, profit, fills, days, official, lacking, ok):
    preset = cfg.get("screen.presets.crypto5m")
    out = {"net_profit_realized_usdc": D(profit), "fills_in_window": fills, "active_days": days}
    # 官方说 50 笔，按它最多少记 15% 算，实际最多 59 笔；我方有 59 − lacking 笔（lacking = 0：两边一样，没有漏的迹象）
    integ = {"counts": {"official_trade_count": 50, "diff_vs_official": 9 - lacking if lacking else 0}, "pairing": {}}
    assert screening.could_qualify(preset, out, {"window_profit": D(official)}, integ) is ok
    integ = {"counts": {"official_trade_count": 50, "diff_vs_official": 0}, "pairing": {"unpaired_trades": lacking}}
    assert screening.could_qualify(preset, out, {"window_profit": D(official)}, integ) is ok


def test_official_shares_we_lack_do_not_excuse_a_wallet_that_trades_too_little(pm):    # noqa: F811
    """缺的不是成交（官方多记了几份），日均差得远：补什么都不达标，照旧直接淘汰，不做链上核对。"""
    ex = daily(A, 1, [6000] * 10, BASE + 36000)
    official_says_more_shares(ex, ex.rounds[0])
    r = pm(ex, [A], "--preset", "crypto5m", overrides=lines(100, 0)).results[A]
    assert r["status"] == "rejected" and r["reason_codes"] == ["daily_trades_below_min", "data_incomplete"], r
    assert r["chain_check"] == "skipped_not_qualified"


# ============================================================================ 近 90 天、近 180 天
def hoarder(wallet: str, k: int, together: bool) -> FakeExchange:
    """130–111 天前每天两个回合，赢多输少；最近 30 天每天亏一点。together：老回合赢的份额攒到 5 天前才一起赎回。"""
    ex, n = FakeExchange(wallet, tx_base=k * 10 ** 6), 0

    def one(start: int, win: bool, size: int, fills: int) -> str:
        nonlocal n
        n += 1
        m = ex.market(n + 1000 * k, five_min(start), prices=("1", "0") if win else ("0", "1"), closedTime=closed_at(start + 360))
        for q in range(fills):
            ex.trade(start + 10 + 2 * q, m, 0, "BUY", D(size) / fills, "0.5")
        return m
    base = (NOW - 130 * DAY) // DAY * DAY + 36000
    for i in range(20):
        for j, win in enumerate((True, i % 5 != 0)):
            start = base + i * DAY + j * 600
            m = one(start, win, 5000 if win else 2000, 8)
            if win:
                ex.redeem(NOW - 5 * DAY + 2 * n if together else start + 1200, m, 0, 5000, 5000)
    for i in range(10):
        one((NOW - 30 * DAY) // DAY * DAY + i * DAY + 36000, False, 1200, 12)
    return ex


def test_recent_profit_goes_by_when_the_round_took_place_not_by_when_it_was_redeemed(pm):      # noqa: F811
    """盈利、回撤都按回合归属，近 90 天也要一样：老回合赢的份额最近才赎回，不能把它们算成最近赚的（输的那些却不算）。"""
    res = pm(FakeRouter(hoarder(A, 1, True), hoarder(B, 2, False)), [A, B], "--preset", "crypto5m")
    late, prompt = res.results[A], res.results[B]
    for key in ("net_profit_realized_usdc", "profit_90d", "profit_180d", "win_rate_90d", "win_rate_180d", "risk_flags",
                "risk_level"):
        assert late[key] == prompt[key], (key, late[key], prompt[key])
    assert D(late["profit_90d"]) == D(-6000) and "no_profit_last_90d" in late["risk_flags"]
    assert D(late["profit_180d"]) == D(late["net_profit_realized_usdc"]) == D(80000)
    # 与把统计窗口设成 90 天算出来的是同一个数
    alone = pm(hoarder(A, 1, True), [A], "--preset", "crypto5m", "--window-days", "90",
               overrides="screen: {presets: {crypto5m: {min_profit: -100000}}}").results[A]
    assert D(alone["net_profit_realized_usdc"]) == D(-6000) and alone["win_rate"] == late["win_rate_90d"]


# ============================================================================ 窗口的终点
@pytest.mark.parametrize("tf, last_start", [("5m", DAY - 1200), ("5m", DAY - 300), ("15m", DAY - 1800), ("15m", DAY - 900)])
@pytest.mark.parametrize("as_of", ["last-trade", "date", None])
def test_the_last_rounds_of_the_final_day_count_when_the_data_is_complete(pm, tf, last_start, as_of):    # noqa: F811
    """60 多天前停手的钱包，最后一天只做了深夜的一个回合。终点是那天的 23:59:59，数据早就齐了：不能因为回合离终点不到 15 分钟就当成
    “没走完”。原来少算一天，活跃 20 天，被淘汰。"""
    ex = FakeExchange(A, tx_base=10 ** 6)
    base = (NOW - 90 * DAY) // DAY * DAY
    for i in range(21):
        s = base + i * DAY + (36000 if i < 20 else last_start)
        m = ex.market(1 + i, f"btc-updown-{tf}-{s}", closedTime=closed_at(s + 960))
        for q in range(11):
            ex.trade(s + 10 + 2 * q, m, 0, "BUY", 1000, "0.5")
        ex.trade(s + 200, m, 0, "SELL", 11000, D("0.5") + D(2500) / 11000)
    last_day = datetime.fromtimestamp(base + 20 * DAY, timezone.utc).strftime("%Y-%m-%d")
    args = ["--as-of", last_day if as_of == "date" else as_of] if as_of else []
    r = pm(ex, [A], "--preset", f"crypto{tf}", *args, overrides=lines(10, 20, f"crypto{tf}")).results[A]
    assert r["status"] == "selected" and r["active_days"] == 21 and D(r["net_profit_realized_usdc"]) == D(52500), r
    assert r["unsettled_markets_excluded"] == 0 and r["after_window_markets_excluded"] == 0


@pytest.mark.parametrize("large", [False, True])
def test_rounds_played_while_the_screening_was_running(pm, large):                     # noqa: F811
    """第二步比快速筛晚 3 小时，钱包一直在交易。全历史口径的窗口到快速筛的时刻为止：那时正在走的回合，现在走完了，要计入；之后开始的
    不计入，但它们不是“没走完”，单独计数。近期口径的窗口到拉取的时刻为止，都计入。"""
    clock = [NOW]

    class Ticking(FakeExchange):
        def handler(self, request):
            res = super().handler(request)
            if "/v2/user-pnl" in str(request.url) or "status=OPEN" in str(request.url):
                clock[0] = NOW + 3 * 3600
            return res
    ex = Ticking(A, tx_base=10 ** 6)
    ex.deposit(NOW - 300 * DAY, 10_000_000)
    tf_wallet(ex, [2500] * 22, (NOW - 25 * DAY) // DAY * DAY + 36000, per_day=1, buys=16)
    ex.stats_trade_count = LARGE if large else 22 * 17
    for i in range(31):                                 # 第 0 个在快速筛的时候正在走
        s = (NOW // 300 + i) * 300
        m = ex.market(500 + i, five_min(s))
        ex.trade(s + 10, m, 0, "BUY", 10000, "0.5")
        ex.trade(s + 60, m, 0, "SELL", 10000, "0.6")
    r = pm(ex, [A], "--preset", "crypto5m", overrides=lines(10, 20), now=lambda: clock[0]).results[A]
    counted = 31 if large else 1
    assert r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == 55000 + 1000 * counted, r
    assert r["unsettled_markets_excluded"] == 0 and r["after_window_markets_excluded"] == 31 - counted
    # 别人要独立复算，得知道窗口的终点和数据取到了哪一刻：全历史口径两者不同，近期口径是同一个时刻
    fetched_to = NOW + 3 * 3600 - 600                   # 仍在交易的钱包取到运行时刻之前 10 分钟
    assert r["data_end_ts"] == fetched_to and r["as_of_ts"] == (fetched_to if large else NOW), r


# ============================================================================ 名单里显示的数字
def test_wallets_that_made_nothing_here_are_listed_with_their_own_numbers(pm):         # noqa: F811
    """超大钱包近 30 天一笔 5 分钟市场都没做，别的市场赚了 90 万：这里的盈利是 0、笔数是 0，不能按 90 万排在前面，也不能把全部历史的
    笔数写在“成交”一列。"""
    sports = FakeExchange(A, tx_base=10 ** 6)
    sports.stats_trade_count = 1990872
    for i in range(25):
        m = sports.market(1000 + i, f"nba-game-{i}")
        ts = (NOW - 26 * DAY) // DAY * DAY + i * DAY + 36000
        sports.trade(ts, m, 0, "BUY", 100000, "0.5")
        sports.trade(ts + 60, m, 0, "SELL", 100000, "0.86")
    small = daily(B, 2, [120] * 25, (NOW - 26 * DAY) // DAY * DAY + 36000, large=True)
    res = pm(FakeRouter(sports, small), [A, B], "--preset", "crypto5m", overrides=lines(10, 20))
    assert [r["wallet"] for r in res.doc["results"]] == [B, A], res.report
    rows = [[x.strip() for x in line.split("|")] for line in res.report[res.report.index("## 不合格"):].splitlines()
            if line.startswith("| `0x")]
    assert [(c[1].strip("`"), c[-3], c[-2]) for c in rows] == [(B, "3,000.00", "425"), (A, "0.00", "0")], rows


def test_the_profit_of_a_large_wallet_stopped_at_the_first_step_says_what_it_covers(pm):      # noqa: F811
    """只做了第一步的超大钱包，手里只有全部市场的官方盈亏：写明它不是这个周期的盈利。"""
    ex = daily(A, 1, [4000] * 5, (NOW - 26 * DAY) // DAY * DAY + 36000, large=True)
    res = pm(ex, [A], "--preset", "crypto5m", overrides=lines(10, 20))
    assert res.results[A]["stage"] == "quick" and res.results[A]["reason_codes"] == ["active_days_not_over_min"]
    row = next(line for line in res.report.splitlines() if line.startswith(f"| `{A}`"))
    assert "20,000.00（官方，全部市场）" in row, row

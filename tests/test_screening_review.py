"""钱包筛选（pm-data screen）的回归测试。
近期口径里“窗口之前的仓位”怎样认、近期快速筛用什么淘汰。SYNTHETIC TEST FIXTURE（钱包、市场和金额都是编造的）。"""
from __future__ import annotations

import json
from decimal import Decimal as D

import httpx
import pytest

from pm_data import cli
from pm_data.config import load_config
from tests.fixtures.fakeapi import NOW, FakeExchange
from tests.test_screening import BASE, DAY, LARGE, SHRINK, WARMUP, by_wallet, calls, conf_text, tf_wallet

WINDOW_START = NOW - 30 * DAY            # 近期口径的窗口起点（运行时刻往前 30 天）


class Run:
    """一次 `pm-data screen` 的结果：退出码、数据目录、标准输出和标准错误。"""

    def __init__(self, code: int, data, out: str, err: str):
        self.code, self.data, self.out, self.err = code, data, out, err

    @property
    def out_dir(self):
        dirs = sorted((self.data / "screening").glob("*")) if (self.data / "screening").exists() else []
        return dirs[-1] if dirs else None

    @property
    def doc(self) -> dict | None:
        p = self.out_dir / "screening.json" if self.out_dir else None
        return json.loads(p.read_text(encoding="utf-8")) if p is not None and p.exists() else None

    @property
    def results(self) -> dict[str, dict]:
        return by_wallet(self.doc)

    @property
    def report(self) -> str:
        return (self.out_dir / "screening_report.md").read_text(encoding="utf-8")


@pytest.fixture
def pm(monkeypatch, tmp_path, capsys):
    """用假交易所跑一遍 `pm-data screen`。ex 只要有 handler 方法就行；data 给出时沿用那个数据目录（续跑用）；
    now 是这一次运行的“现在”（也可以给一个函数，让时间在运行途中往前走）；small 见 conf_text。"""
    n = [0]
    real = cli.ApiClient

    def run(ex, wallets: list[str], *args: str, overrides: str = "", data=None, now: int = NOW, small: bool = True
            ) -> Run:
        monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(
            cfg, transport=httpx.MockTransport(ex.handler), sleep=lambda s: None, **kw))
        for mod in ("pm_data.incremental", "pm_data.collectors.data_api", "pm_data.screening"):
            monkeypatch.setattr(f"{mod}.now_unix", now if callable(now) else lambda: now)
        inner = ex
        while inner is not None and not hasattr(inner, "clock") and not hasattr(inner, "exchanges"):       # 包了一层的，找到里面的
            inner = getattr(inner, "inner", None) or getattr(inner, "ex", None)
        for one in getattr(inner, "exchanges", [inner] if inner is not None else []):
            one.clock = now if callable(now) else lambda: now                              # 链上最新的区块跟着“现在”走
        conf = tmp_path / "test.yaml"
        conf.write_text(conf_text(tmp_path, overrides, small), encoding="utf-8")
        cand = tmp_path / "candidates.txt"
        cand.write_text("".join(w + "\n" for w in wallets), encoding="utf-8")
        if data is None:
            n[0] += 1
            data = tmp_path / f"d{n[0]}"
        cmd = ["--config", str(conf), "--data-dir", str(data), "-q", "screen", *args]
        if wallets:
            cmd += ["--candidates", str(cand)]
        capsys.readouterr()
        code = cli.main(cmd)
        io = capsys.readouterr()
        return Run(code, data, io.out, io.err)
    return run


# ============================================================================ 近期口径：窗口之前的仓位
def test_a_missing_buy_in_the_middle_of_the_window_is_a_data_problem_not_a_position_opened_before_it(pm):
    """窗口开始后第 11 天的一个市场，买入没出现在接口里（接口空洞），卖出亏了 5,000。它不是“窗口之前买入的仓位”：
    不能把这个亏损的市场悄悄剔除后让钱包入选（其余市场合计 6,000，过折算门槛；真实盈亏只有 1,000）。"""
    ex = FakeExchange()
    tf_wallet(ex, [600] * 10)
    start = BASE + 2 * DAY + 7200
    assert start - WINDOW_START > 10 * DAY
    m = ex.market(50, f"btc-updown-5m-{start}")
    ex.trade(start + 10, m, 0, "BUY", 100000, "0.5", in_api=False)
    ex.trade(start + 200, m, 0, "SELL", 100000, "0.45")
    ex.stats_trade_count = LARGE
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert res.code == 0 and r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"], r
    assert r["basis"] == "recent_30d" and r["stage"] == "window" and r["integrity_status"] == "incomplete"
    assert r["warmup_markets_excluded"] == 0 and r.get("recent_tier") is None and r.get("risk_level") is None
    detail = r["reason_detail"]
    assert "1 个" in detail and "卖出或赎回多于买入" in detail and f"btc-updown-5m-{start}" in detail
    assert r["window_gap_markets"] == 1


def test_a_round_inside_the_window_keeps_its_buys_from_before_the_window(pm):
    """窗口之前就买入、回合在窗口里开始的市场，不管是窗口起点之后的第几个回合，都照常计入：拉取往前多取一段，买入在账本里。
    原来只认第一个回合，而且是把它整个剔除；再晚一个回合的就当成数据问题，把钱包转人工。"""
    first = (WINDOW_START // 300 + 1) * 300                     # 窗口起点之后开始的第一个回合
    for round_start in (first, first + 300):
        ex = FakeExchange()
        tf_wallet(ex, [600] * 10, buys=9, size=90000)
        m = ex.market(50, f"btc-updown-5m-{round_start}")
        ex.trade(WINDOW_START - 100, m, 0, "BUY", 100000, "0.1")      # 窗口之前买入
        ex.trade(round_start + 20, m, 0, "SELL", 100000, "0.9")       # 窗口内卖出：净赚 80,000
        ex.stats_trade_count = LARGE
        r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
        assert r["status"] == "selected" and r["reason_codes"] == [] and r["recent_tier"] == "full_threshold", r
        assert D(r["net_profit_realized_usdc"]) == D(86000) and r["integrity_status"] == "window"
        assert r["warmup_markets_excluded"] == 0 and r["window_gap_markets"] == 0


def test_round_start_comes_from_the_slug_and_falls_back_to_the_market_start_time():
    from pm_data.screening import round_start_ts
    assert round_start_ts("btc-updown-5m-1797000300", None, None) == 1797000300
    assert round_start_ts("btc-up-or-down-15m-1797000300", 5, None) == 1797000300      # slug 优先
    assert round_start_ts("will-something-happen", 1797000600, None) == 1797000600     # 取不到：市场的开始时间
    from datetime import datetime
    assert round_start_ts(None, None, datetime(2026, 12, 1, 0, 5)) == 1796083500       # 库里的时间按 UTC
    assert round_start_ts(None, None, None) is None


def test_several_gap_markets_are_counted_and_only_the_first_few_slugs_are_listed(pm):
    ex = FakeExchange()
    tf_wallet(ex, [600] * 10)
    slugs = []
    for i in range(7):
        start = BASE + 3 * DAY + i * 600
        m = ex.market(50 + i, f"btc-updown-5m-{start}")
        ex.trade(start + 10, m, 0, "BUY", 1000, "0.5", in_api=False)
        ex.trade(start + 200, m, 0, "SELL", 1000, "0.45")
        slugs.append(f"btc-updown-5m-{start}")
    ex.stats_trade_count = LARGE
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "needs_review" and r["window_gap_markets"] == 7 and "7 个" in r["reason_detail"]
    assert all(s in r["reason_detail"] for s in slugs[:5]) and slugs[6] not in r["reason_detail"]
    assert D(r["net_profit_realized_usdc"]) == D(6000)             # 说明里写明这些市场没有计入这个数字
    assert "没有计入" in r["reason_detail"]


# ============================================================================ 近期快速筛：只用“没有成交”淘汰
def test_large_wallet_is_not_rejected_in_the_quick_step_by_official_profit_that_covers_all_markets(pm):
    """硬性条件说的是“该周期涨跌市场的盈利”。官方的近期盈亏是全部市场的：5m 赚 6,000、同期 15m 亏 4,000 的钱包，
    官方数字是 2,000（不到折算门槛 4,109.59），但它的 5m 盈利过了折算门槛，应当入选。"""
    ex = FakeExchange()
    tf_wallet(ex, [600] * 10)
    tf_wallet(ex, [-400] * 10, tf="15m", first_market=11, coin="eth")
    ex.stats_trade_count = LARGE
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert r["status"] == "selected" and r["recent_tier"] == "prorated_threshold" and r["stage"] == "window", r
    assert D(r["official_recent_pnl"]) == D(2000) and D(r["net_profit_realized_usdc"]) == D(6000)
    head = res.report[:res.report.index("## ")]
    assert "只用来排序" in head and "没有成交" in head            # 报告开头写明近期快速筛用什么淘汰


def test_official_recent_loss_does_not_reject_and_recent_profit_below_min_only_comes_from_the_window(pm):
    """官方近期盈亏是负的也照常做窗口拉取；recent_profit_below_min 只在算出该周期盈利之后出现。"""
    ex = FakeExchange()
    tf_wallet(ex, [300] * 10)                                        # 5m 只赚 3,000
    other = ex.market(60, "will-something-happen")
    ex.trade(BASE + 50, other, 0, "BUY", 100000, "0.5")
    ex.trade(BASE + 900, other, 0, "SELL", 100000, "0.1")            # 别的市场亏 40,000
    ex.stats_trade_count = LARGE
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert D(r["official_recent_pnl"]) == D(-37000)
    assert r["status"] == "rejected" and r["reason_codes"] == ["recent_profit_below_min"] and r["stage"] == "window"
    assert len(calls(ex, "/v2/activity")) > 0 and "3000.00" in r["reason_detail"]


def test_large_wallet_max_defaults_to_no_limit(tmp_path):
    cfg = load_config(env_file=tmp_path / "none.env", data_dir=tmp_path)
    assert cfg.get("screen.large_wallet_max") == 0


# ============================================================================ 近期快速筛：官方每日曲线用不了的时候
W = "0x" + "1" * 40


def official_series(days: int = 30, fills0: int = 600000, pnl0: int = 100000) -> list[dict]:
    """官方 interval=1m 的样子：过去 days 天每天 0 点一个点，再加“现在”一个点，都是累计值。
    每天成交 3,000 笔、盈利 2,000。"""
    midnight = NOW - NOW % DAY
    stamps = [midnight - k * DAY for k in range(days - 1, -1, -1)] + [NOW]
    return [{"timestamp": t, "trade_count": fills0 + i * 3000, "realized_pnl": str(pnl0 + i * 2000),
             "fees_paid": str(-10 * i), "wallet_income": "0", "volume_usdc": str(i * 1000)}
            for i, t in enumerate(stamps)]


@pytest.fixture
def recent_quick(cfg, monkeypatch):
    """直接调近期快速筛，官方每日曲线由测试给出。"""
    from types import SimpleNamespace

    import pm_data.screening as screening
    monkeypatch.setattr(screening, "now_unix", lambda: NOW)

    def run(points: list) -> dict:
        app = SimpleNamespace(cfg=cfg, data=SimpleNamespace(
            user_pnl=lambda w, interval="max", fidelity="1d", store=True: points))
        out = {"wallet": W, "status": "needs_review", "reason_codes": [], "stage": "quick", "trade_count": 690000}
        return screening.recent_quick(app, W, cfg.get("screen.presets.crypto5m"), out, 365)
    return run


def test_recent_quick_subtracts_the_first_point_from_the_last(recent_quick):
    r = recent_quick(official_series())
    assert r["status"] == "passed_quick_recent" and r["reason_codes"] == [] and r["recent_days"] == 30
    assert r["official_recent_fills"] == 90000 and r["official_recent_pnl"] == D(60000)
    assert r["official_recent_fees"] == D(-300) and r["official_recent_volume_usdc"] == D(30000)


@pytest.mark.parametrize("which, key", [(-1, "trade_count"), (-1, "realized_pnl"), (0, "trade_count"),
                                        (0, "realized_pnl")])
@pytest.mark.parametrize("how", ["null", "absent", "garbage"])
def test_recent_quick_does_not_count_a_missing_field_as_zero(recent_quick, which, key, how):
    """首尾两点任一缺成交笔数或盈亏（缺键、null、解析不了）：算不出近期的量，转人工，不按 0 算。
    原来最后一个点缺 trade_count 会得到“近期成交 −600,000 笔”并被当成没有成交而淘汰。"""
    pts = official_series()
    if how == "absent":
        del pts[which][key]
    else:
        pts[which][key] = None if how == "null" else "n/a"
    r = recent_quick(pts)
    assert r["status"] == "needs_review" and r["reason_codes"] == ["official_recent_stats_unavailable"], r
    assert r.get("official_recent_fills") is None and r.get("official_recent_pnl") is None
    assert key in r["reason_detail"] and "不按 0" in r["reason_detail"]


def test_recent_quick_with_a_missing_last_profit_cannot_pass_on_a_bogus_difference(recent_quick):
    """累计亏 20 万、30 天只赚 300、最后一个点缺 realized_pnl：原来按 0 − (−200000) 算出“近期盈利 20 万”。"""
    pts = official_series()
    for i, p in enumerate(pts):
        p["realized_pnl"] = str(-200000 + 10 * i)
    pts[-1]["realized_pnl"] = None
    r = recent_quick(pts)
    assert r["status"] == "needs_review" and r.get("official_recent_pnl") is None


def test_recent_quick_keeps_other_columns_empty_when_only_they_are_missing(recent_quick):
    pts = official_series()
    pts[-1]["fees_paid"] = None
    del pts[0]["volume_usdc"]
    r = recent_quick(pts)
    assert r["status"] == "passed_quick_recent" and r["official_recent_fills"] == 90000
    assert r["official_recent_fees"] is None and r["official_recent_volume_usdc"] is None    # 留空，不按 0 算


def test_recent_quick_drops_points_whose_timestamp_cannot_be_parsed(recent_quick):
    """时间戳解析不了的点丢弃（原来会抛 TypeError，终止整轮）；丢弃后不足 2 个点同样转人工。"""
    pts = official_series()
    pts[5]["timestamp"] = "not-a-time"
    pts[9]["timestamp"] = None
    r = recent_quick(pts)
    assert r["status"] == "passed_quick_recent" and r["official_recent_fills"] == 90000
    pts = official_series()
    for p in pts[1:]:
        p["timestamp"] = "not-a-time"
    r = recent_quick(pts)
    assert r["status"] == "needs_review" and r["reason_codes"] == ["official_recent_stats_unavailable"]
    assert "1 个" in r["reason_detail"] and "30 个" in r["reason_detail"]         # 可用 1 个，丢弃 30 个
    assert recent_quick([])["reason_codes"] == ["official_recent_stats_unavailable"]
    assert recent_quick(["not-a-point", None])["reason_codes"] == ["official_recent_stats_unavailable"]


def test_recent_quick_does_not_subtract_when_the_series_starts_later_than_the_window(recent_quick):
    """序列的第一个点晚于“窗口起点 + 84 小时”（钱包比窗口新，或接口只给了后半段）：第一个点之前的累计不在
    这段时间之外，首尾相减不代表最近 30 天。不做减法，标 official_recent_series_short，照常进入窗口拉取。
    真实样本：一个 17.5 天的序列，第一个点之前已有 1,992 笔成交。"""
    r = recent_quick(official_series(days=18))               # 第一个点在 17.9 天前
    assert r["status"] == "passed_quick_recent" and r["reason_codes"] == [] and r["recent_days"] == 30, r
    assert r.get("official_recent_fills") is None and r.get("official_recent_pnl") is None
    assert r["official_fills_by_window"] == {} and r["recent_fills_unknown"] is True
    assert r["risk_notes"][0].startswith("official_recent_series_short") and "17.9 天" in r["risk_notes"][0]
    assert "official_recent_series_short" in r["reason_detail"]
    # 分界：第一个点恰好在窗口起点 + 84 小时不算短，再晚 1 秒就算
    edge = official_series()
    edge[0]["timestamp"] = WINDOW_START + 84 * 3600
    del edge[1:4]                                            # 让第一个点仍然是最早的
    r = recent_quick(edge)
    assert r["official_recent_fills"] == 90000 and "risk_notes" not in r
    edge[0]["timestamp"] += 1
    assert recent_quick(edge).get("official_recent_fills") is None


def test_recent_quick_with_a_shrinking_trade_count_is_not_treated_as_no_trades(recent_quick):
    pts = official_series()
    pts[-1]["trade_count"] = pts[0]["trade_count"] - 5
    r = recent_quick(pts)
    assert r["status"] == "needs_review" and r["reason_codes"] == ["official_recent_stats_unavailable"]
    still = official_series()
    for p in still:
        p["trade_count"] = 600000
    assert recent_quick(still)["reason_codes"] == ["no_trades_in_recent_window"]      # 真的没有成交才淘汰


class OfficialCurve:
    """假交易所外面包一层：只改 /v2/user-pnl 的应答（points 交给 edit 处理），其余请求原样转给假交易所。"""

    def __init__(self, ex: FakeExchange, edit):
        self.ex, self.edit, self.wallet = ex, edit, ex.wallet

    def handler(self, request: httpx.Request) -> httpx.Response:
        resp = self.ex.handler(request)
        if request.url.path == "/v2/user-pnl" and resp.status_code == 200:
            body = json.loads(resp.content)
            body["data"]["points"] = self.edit(body["data"]["points"])
            return httpx.Response(200, json=body)
        return resp


def test_large_wallet_with_a_missing_official_field_needs_review_and_is_not_fetched(pm):
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    ex.stats_trade_count = LARGE

    def drop_count(points):
        points[-1]["trade_count"] = None
        return points
    r = pm(OfficialCurve(ex, drop_count), [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["official_recent_stats_unavailable"], r
    assert r["stage"] == "quick" and calls(ex, "/v2/activity") == []


def test_an_empty_point_in_the_official_curve_is_skipped(pm):
    """官方曲线里夹着一个 null：跳过它，判定和各列数字与没有它时一样。修复前整个钱包按出错处理。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    ex.stats_trade_count = LARGE
    clean = pm(OfficialCurve(ex, lambda points: points), [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    r = pm(OfficialCurve(ex, lambda points: points[:5] + [None] + points[5:]), [ex.wallet], "--preset", "crypto5m")
    got = r.results[ex.wallet]
    assert r.code == 0 and got["status"] == clean["status"] == "selected", got
    assert got["official_recent_fills"] == clean["official_recent_fills"] is not None
    assert got["official_recent_pnl"] == clean["official_recent_pnl"]


def test_large_wallet_with_a_short_official_series_is_still_fetched_and_judged_on_the_window(pm):
    """官方点用不了（序列比窗口短）时照常做窗口拉取：窗口里的成交是真实的，不依赖那组官方点。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    ex.stats_trade_count = LARGE
    res = pm(OfficialCurve(ex, lambda points: points[-18:]), [ex.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert res.code == 0 and r["status"] == "selected" and r["recent_tier"] == "full_threshold", r
    assert r["recent_days"] == 30 and r["stage"] == "window" and D(r["net_profit_realized_usdc"]) == D(60000)
    assert r.get("official_recent_fills") is None and r.get("official_recent_pnl") is None
    assert r["risk_flags"] == [] and r["risk_level"] == "low"             # 这条说明不算风险标注
    assert len(r["risk_notes"]) == 1 and r["risk_notes"][0].startswith("official_recent_series_short")
    assert {int(q["start"]) for q in calls(ex, "/v2/activity")} == {NOW - 30 * DAY - WARMUP}
    assert "official_recent_series_short" in res.report


def test_window_is_shortened_during_the_fetch_when_there_is_no_official_estimate(pm):
    """官方点用不了时没法事先预估数据量：直接按 30 天拉，拉取中实际笔数超过 recent_max_fills 就缩短重来（配置了
    recent_shrink_days 时）。"""
    ex = FakeExchange()
    tf_wallet(ex, [4500] * 5, buys=9, per_day=1, size=90000)                 # 20–16 天前：50 笔
    tf_wallet(ex, [4500] * 5, buys=9, per_day=1, size=90000, base=BASE + 10 * DAY, first_market=6)   # 10–6 天前：50 笔
    ex.stats_trade_count = LARGE
    res = pm(OfficialCurve(ex, lambda points: points[-18:]), [ex.wallet], "--preset", "crypto5m", overrides=SHRINK)
    r = res.results[ex.wallet]
    assert r["status"] == "selected" and r["recent_days"] == 14 and r["window_days"] == 14, r
    assert r["fills_in_window"] == 50 and D(r["net_profit_realized_usdc"]) == D(22500)   # 30 天那次的数据没有留下
    assert r["recent_tier"] == "prorated_threshold" and "1917.81" in r["hard_conditions"]
    starts = [int(q["start"]) for q in calls(ex, "/v2/activity")]
    assert set(starts) == {NOW - 30 * DAY - WARMUP, NOW - 14 * DAY - WARMUP} and starts[0] == NOW - 30 * DAY - WARMUP
    assert any("14 天" in n and "30 天" in n for n in r["risk_notes"])       # 写明为什么缩短
    # 7 天仍然超过：转人工
    ex2 = FakeExchange()
    tf_wallet(ex2, [4500] * 10, buys=9, size=90000, base=BASE + 15 * DAY)    # 最近 5 天里 100 笔
    ex2.stats_trade_count = LARGE
    res = pm(OfficialCurve(ex2, lambda points: points[-18:]), [ex2.wallet], "--preset", "crypto5m", overrides=SHRINK)
    r = res.results[ex2.wallet]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["too_large_even_for_recent_window"], r
    assert {int(q["start"]) for q in calls(ex2, "/v2/activity")} == {NOW - d * DAY - WARMUP for d in (30, 14, 7)}
    assert all(f"{d} 天" in r["reason_detail"] for d in (30, 14, 7))


def test_window_is_chosen_before_the_fetch_when_the_official_estimate_is_available(pm):
    """有官方近期成交笔数时照旧事先选好窗口：只拉一次，不先按 30 天试。"""
    ex = FakeExchange()
    tf_wallet(ex, [4500] * 5, buys=9, per_day=1, size=90000)
    tf_wallet(ex, [4500] * 5, buys=9, per_day=1, size=90000, base=BASE + 10 * DAY, first_market=6)
    ex.stats_trade_count = LARGE
    r = pm(ex, [ex.wallet], "--preset", "crypto5m", overrides=SHRINK).results[ex.wallet]
    assert r["recent_days"] == 14 and r["official_fills_by_window"] == {"30": 100, "14": 50, "7": 20}
    assert [int(q["start"]) for q in calls(ex, "/v2/activity")] == [NOW - 14 * DAY - WARMUP]
    assert not r.get("recent_fills_unknown")


# ============================================================================ 报告、退出码和错误信息
def section(md: str, title: str) -> str:
    start = md.index(title)
    nxt = md.find("\n## ", start + 1)
    return md[start:nxt if nxt > 0 else len(md)]


def test_reason_counts_in_the_rejected_and_review_sections_only_count_their_own_wallets(cfg):
    """“不合格”“未评估或待人工”两段各自数本段的钱包。原来两段都印全体的数：1 个不合格加 2 个待人工都带
    data_incomplete 时，两段都写“3 个”。"""
    from types import SimpleNamespace

    import pm_data.screening as screening

    def row(n: int, status: str, codes: list[str], profit: int) -> dict:
        return {"wallet": "0x" + f"{n:02x}" * 20, "status": status, "stage": "full", "basis": "full_history",
                "reason_codes": codes, "net_profit_realized_usdc": D(profit)}
    results = [row(0xa1, "rejected", ["profit_below_min", "data_incomplete"], 10),
               row(0xb2, "needs_review", ["data_incomplete"], 60000),
               row(0xc3, "needs_review", ["data_incomplete"], 70000)]
    out_dir = screening.write_outputs(SimpleNamespace(cfg=cfg), "RID", "crypto5m", results,
                                      {"candidates": 3, "sources": {"file": 3}})
    md = (out_dir / "screening_report.md").read_text(encoding="utf-8")
    rejected, review = section(md, "## 不合格"), section(md, "## 未评估或待人工")
    assert "- full:data_incomplete：1 个" in rejected and "- full:profit_below_min：1 个" in rejected
    assert "- full:data_incomplete：2 个" in review and "profit_below_min" not in review.split("| 钱包")[0]
    assert "3 个" not in rejected.split("| 钱包")[0] and "3 个" not in review.split("| 钱包")[0]


def test_market_sampling_that_finds_no_market_is_an_api_problem_not_a_usage_error(pm):
    """spread 取样一个市场都取不到：接口的问题（退出码 3），不是“没有候选钱包”的参数错误（退出码 2）。
    信息里写明查了几次、是什么情况。"""
    ex = FakeExchange()                                        # Gamma 对每个 slug 都正常应答，但没有市场
    res = pm(ex, [], "--preset", "crypto5m", "--from-markets", "4")
    assert res.code == 3 and res.out_dir is None, res.err
    assert "参数错误" not in res.err and "接口不可用" in res.err
    lookups = [q for p, q in ex.calls if p == "/markets"]
    assert len(lookups) == 12 and "4 个回合" in res.err and "12 次" in res.err      # 每个回合试 3 次
    assert "正常应答" in res.err and "slug" in res.err
    res = pm(ex, [], "--preset", "crypto5m", "--from-markets", "2", "--market-sample", "recent",
             overrides="screen: {coins: [btc]}\n")
    assert res.code == 3 and "recent" in res.err and "参数错误" not in res.err
    # 没有给任何候选来源仍然是参数错误
    res = pm(ex, [], "--preset", "crypto5m")
    assert res.code == 2 and "没有候选钱包" in res.err


def test_error_text_is_redacted_before_it_is_cut_and_carries_no_local_path(tmp_path, monkeypatch):
    from pm_data.screening import safe_error
    from tests.fixtures.fakeapi import ETHERSCAN_KEY
    monkeypatch.setenv("ETHERSCAN_API_KEY", ETHERSCAN_KEY)
    db = tmp_path / "data dir" / "pm_data.duckdb"
    db.parent.mkdir()
    exc = OSError(f'IO Error: Cannot open file "{db}": lock held; see {tmp_path}/logs/pm-data.log '
                  f"(GET https://data-api.polymarket.com/v2/positions?apikey={ETHERSCAN_KEY}) " + "x" * 400)
    text = safe_error(exc)
    assert text.startswith("OSError: IO Error: Cannot open file") and len(text) <= 200
    assert str(tmp_path) not in text and str(tmp_path.parent) not in text and "/tmp" not in text
    assert "pm_data.duckdb" in text and "pm-data.log" in text and "<本机路径>" in text     # 文件名留着
    assert ETHERSCAN_KEY not in text and "/v2/positions" in text                          # 接口路径不是本机路径
    # 密钥恰好落在截断处：先隐去再截短，不会留下半截密钥
    cut = safe_error(RuntimeError("y" * 190 + f" apikey={ETHERSCAN_KEY}"))
    assert ETHERSCAN_KEY[:8] not in cut and len(cut) <= 200
    assert safe_error(ValueError("/v2/positions: expected list at 'data'")) == \
        "ValueError: /v2/positions: expected list at 'data'"


def test_error_field_of_a_failed_wallet_is_redacted_and_has_no_local_path(pm, monkeypatch, tmp_path):
    import pm_data.screening as screening
    from tests.fixtures.fakeapi import ETHERSCAN_KEY
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)

    def boom(app, wallet, *rest):
        raise RuntimeError(f'Cannot open file "{app.cfg.data_dir}/pm_data.duckdb" (apikey={ETHERSCAN_KEY})')
    monkeypatch.setattr(screening, "full_metrics", boom)
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert res.code == 1                                       # 唯一的候选出错了：没有一个得到判定，不算“筛选完成”
    assert r["status"] == "needs_review" and r["reason_codes"] == ["full_history_failed"]
    assert r["error"].startswith("RuntimeError: Cannot open file") and "pm_data.duckdb" in r["error"]
    for text in (r["error"], res.report, (res.out_dir / "screening.json").read_text(encoding="utf-8")):
        assert str(tmp_path) not in text and ETHERSCAN_KEY not in text


def test_prorated_threshold_is_capped_at_the_full_threshold():
    from pm_data.screening import prorated_threshold
    preset = {"min_profit": 50000}
    assert round(prorated_threshold(preset, 30, 365), 2) == D("4109.59")
    assert round(prorated_threshold(preset, 14, 365), 2) == D("1917.81")
    assert prorated_threshold(preset, 30, 30) == D(50000)
    assert prorated_threshold(preset, 30, 20) == D(50000)            # 原来是 75,000，比全额门槛还高
    assert prorated_threshold(preset, 7, 20) == D(17500)


def test_window_days_shorter_than_the_recent_window_does_not_raise_the_bar_above_the_full_threshold(pm):
    """--window-days 小于近期窗口天数（30）：按天数折算会得到比全额门槛更高的数，盈利 ≥ 50,000 的也会被淘汰。
    折算门槛取 min(全额门槛, 折算值)，报告里写明。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)                                        # 窗口内盈利 60,000
    ex.stats_trade_count = LARGE
    res = pm(ex, [ex.wallet], "--preset", "crypto5m", "--window-days", "20")
    r = res.results[ex.wallet]
    assert r["status"] == "selected" and r["recent_tier"] == "full_threshold", r
    assert "或 ≥ 50000.00（prorated_threshold" in r["hard_conditions"] and "不高于全额门槛" in r["hard_conditions"]
    recent = section(res.report, "## 入选（近 30 天口径）")
    assert "不高于全额门槛" in recent and "75000" in recent and "两档相同" in recent    # 写明折算值和取法
    ex2 = FakeExchange()
    tf_wallet(ex2, [4000] * 10)                                       # 40,000：两档都不到
    ex2.stats_trade_count = LARGE
    r = pm(ex2, [ex2.wallet], "--preset", "crypto5m", "--window-days", "20").results[ex2.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["recent_profit_below_min"]
    assert "50000.00" in r["reason_detail"]


# ============================================================================ 边算边落盘、单个钱包出错、中断和续跑
def three_wallets() -> tuple[list[FakeExchange], object]:
    """三个都能入选的普通钱包（该周期盈利 60,000、66,000、72,000），合用一个路由。第二步按盈利从高到低：c、b、a。"""
    from tests.fixtures.fakeapi import FakeRouter
    exs = []
    for i, (byte, pnl) in enumerate(((0xa1, 6000), (0xb2, 6600), (0xc3, 7200))):
        ex = FakeExchange("0x" + f"{byte:02x}" * 20, tx_base=i * 10 ** 6)
        tf_wallet(ex, [pnl] * 10, first_market=1 + i * 100)
        exs.append(ex)
    return exs, FakeRouter(*exs)


def partial_lines(run: Run) -> list[dict]:
    path = run.out_dir / "partial.jsonl"
    return [json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]


def key_numbers(run: Run) -> dict:
    return {w: (r["status"], r["reason_codes"], r.get("stage"), r.get("net_profit_realized_usdc"), r.get("win_rate"),
                r.get("risk_level"), r.get("fills_in_window")) for w, r in run.results.items()}


class Answer:
    """路由外面包一层：match(路径, 参数) 为真时改用 reply 的应答。"""

    def __init__(self, inner, match, reply):
        self.inner, self.match, self.reply = inner, match, reply

    def handler(self, request: httpx.Request) -> httpx.Response:
        if self.match(request.url.path, dict(request.url.params)):
            return self.reply()
        return self.inner.handler(request)


def test_an_unexpected_answer_for_one_wallet_in_the_quick_step_does_not_end_the_run(pm):
    """快速筛里一个钱包的持仓接口返回了不合预期的内容（不是 HTTP 错误）：只影响它自己。原来整轮以退出码 3 结束，
    什么结果都不写。"""
    (a, b, c), router = three_wallets()
    broken = Answer(router, lambda path, q: path == "/v2/positions" and q.get("user") == b.wallet,
                    lambda: httpx.Response(200, json={"unexpected": True}))
    res = pm(broken, [a.wallet, b.wallet, c.wallet], "--preset", "crypto5m")
    assert res.code == 0, res.err
    r = res.results
    assert r[b.wallet]["status"] == "needs_review" and r[b.wallet]["reason_codes"] == ["quick_failed"], r[b.wallet]
    assert r[b.wallet]["stage"] == "quick" and "expected list" in r[b.wallet]["error"]
    assert r[b.wallet]["error"].startswith("PaginationError: ")
    assert r[a.wallet]["status"] == r[c.wallet]["status"] == "selected"
    assert "quick:quick_failed：1 个" in res.report


def test_an_http_failure_in_the_quick_step_keeps_its_own_reason_code_too(pm):
    (a, b, c), router = three_wallets()
    down = Answer(router, lambda path, q: path == "/v2/user-stats" and q.get("user") == a.wallet,
                  lambda: httpx.Response(500, json={"error": "boom"}))
    res = pm(down, [a.wallet, b.wallet, c.wallet], "--preset", "crypto5m")
    r = res.results[a.wallet]
    assert res.code == 0 and r["status"] == "needs_review"
    assert r["reason_codes"] == ["quick_failed", "official_data_unavailable"] and "HttpError" in r["error"]


def test_a_failure_while_cleaning_up_a_wallet_keeps_its_result(pm, monkeypatch):
    """算完一个钱包之后的清理（取充值提现交易、删明细表）出错：结果已经算出来了，不能丢，也不能终止整轮。"""
    import pm_data.screening as screening
    (a, b, c), router = three_wallets()

    def broken_purge(app, wallet, keep_raw):
        raise RuntimeError("disk hiccup")
    monkeypatch.setattr(screening, "purge_wallet", broken_purge)
    res = pm(router, [a.wallet, b.wallet, c.wallet], "--preset", "crypto5m")
    assert res.code == 0, res.err
    assert all(r["status"] == "selected" and r["cleanup_error"] == "RuntimeError: disk hiccup"
               for r in res.results.values())


def test_candidates_and_each_result_are_on_disk_while_the_run_is_still_going(pm, monkeypatch):
    """运行一开始写 run_state.json（候选清单和参数）；每个钱包在快速筛和第二步各自算完就往 partial.jsonl 追加一行。"""
    import pm_data.screening as screening
    (a, b, c), router = three_wallets()
    poor = FakeExchange("0x" + "e5" * 20, tx_base=4 * 10 ** 6)
    tf_wallet(poor, [600] * 10, first_market=401)                    # 快速筛就淘汰
    from tests.fixtures.fakeapi import FakeRouter
    router = FakeRouter(a, b, c, poor)
    wallets = [a.wallet, b.wallet, c.wallet, poor.wallet]
    seen_on_disk: list[list[tuple]] = []
    real = screening.full_metrics

    def watching(app, wallet, *rest):
        d = next((app.cfg.data_dir / "screening").glob("*"))
        state = json.loads((d / "run_state.json").read_text(encoding="utf-8"))
        assert [x["wallet"] for x in state["candidates"]] == sorted(wallets)
        lines = [json.loads(ln) for ln in (d / "partial.jsonl").read_text(encoding="utf-8").splitlines()]
        seen_on_disk.append([(ln["stage"], ln["wallet"]) for ln in lines])
        return real(app, wallet, *rest)
    monkeypatch.setattr(screening, "full_metrics", watching)
    res = pm(router, wallets, "--preset", "crypto5m", "--max-full", "3", overrides="screen: {threads: 1}\n")
    assert res.code == 0, res.err
    quick = [("quick", w) for w in sorted(wallets)]
    assert seen_on_disk == [quick, quick + [("full", c.wallet)], quick + [("full", c.wallet), ("full", b.wallet)]]
    state = json.loads((res.out_dir / "run_state.json").read_text(encoding="utf-8"))
    assert state["run_id"] == res.out_dir.name and state["args"]["preset"] == "crypto5m"
    assert state["args"]["max_full"] == 3 and state["args"]["as_of"] is None and state["discovery"] is False
    assert state["candidates"][0] == {"wallet": a.wallet, "sources": ["file:candidates.txt"]}
    assert str(res.data) not in json.dumps(state, ensure_ascii=False)          # 不带本机路径
    lines = partial_lines(res)
    assert [(ln["stage"], ln["wallet"]) for ln in lines] == quick + [("full", w) for w in (c.wallet, b.wallet, a.wallet)]
    last = lines[-1]
    assert last["status"] == "selected" and last["reason_codes"] == [] and last["seq"] == 3 and last["of"] == 3
    assert last["result"]["wallet"] == a.wallet and "at_utc" in last and last["requests"] > 0 and "seconds" in last
    rejected = next(ln for ln in lines if ln["wallet"] == poor.wallet)
    assert (rejected["stage"], rejected["status"], rejected["reason_codes"]) == ("quick", "rejected", ["profit_below_min"])
    assert rejected["seq"] <= 4 and rejected["of"] == 4


def interrupt_on(monkeypatch, name: str, nth: int, exc=KeyboardInterrupt) -> list[str]:
    """screening.<name> 第 nth 次被调用时抛出 exc，只抛这一次（nth 为 0 时从不抛）。返回记录每次调用的钱包的列表；
    调用方清空这个列表不影响计数。"""
    import pm_data.screening as screening
    real, seen, n = getattr(screening, name), [], [0]

    def wrapped(app, wallet, *rest):
        seen.append(wallet)
        n[0] += 1
        if n[0] == nth:
            raise exc() if isinstance(exc, type) else exc
        return real(app, wallet, *rest)
    monkeypatch.setattr(screening, name, wrapped)
    return seen


def test_interrupt_in_the_second_step_writes_what_is_done_and_resume_continues_from_there(pm, monkeypatch):
    """第二步中途 Ctrl-C：已有的结果照常写出，没算完的钱包标 not_evaluated_run_interrupted，报告开头写明不完整，
    退出码 1，提示用 --resume。续跑不重算已经算完的钱包，输出目录沿用同一个运行编号，结果与一次跑完的相同。"""
    (a, b, c), router = three_wallets()
    wallets = [a.wallet, b.wallet, c.wallet]
    whole = pm(router, wallets, "--preset", "crypto5m")                      # 对照：一次跑完
    assert whole.code == 0
    seen = interrupt_on(monkeypatch, "full_metrics", 2)
    res = pm(router, wallets, "--preset", "crypto5m")
    rid = res.out_dir.name
    assert res.code == 1 and seen == [c.wallet, b.wallet]
    assert f"--resume {rid}" in res.err and "已中断" in res.err and "从断点继续" not in res.err
    r = res.results
    assert r[c.wallet]["status"] == "selected" and D(r[c.wallet]["net_profit_realized_usdc"]) == D(72000)
    for w in (a.wallet, b.wallet):
        assert r[w]["status"] == "needs_review" and r[w]["reason_codes"] == ["not_evaluated_run_interrupted"], r[w]
    head = res.report[:res.report.index("## ")]
    assert "本次运行被中断，结果不完整：已完成 1 / 3" in head and f"--resume {rid}" in head
    assert res.doc["info"]["summary"]["needs_review"] == 2 and res.doc["info"]["run"]["interrupted"] is True
    assert {p.name for p in res.out_dir.iterdir()} >= {
        "screening_report.md", "profitable_wallets.csv", "wallet_profiles.csv", "wallet_rejection_reasons.csv",
        "screening.json", "run_state.json", "partial.jsonl"}
    assert "未评估或待人工：2 个" in res.report and "not_evaluated_run_interrupted：2 个" in res.report

    seen.clear()
    quick_calls = interrupt_on(monkeypatch, "quick_screen", 0)
    again = pm(router, [], "--resume", rid, data=res.data)
    assert again.code == 0, again.err
    assert [p.name for p in (res.data / "screening").iterdir()] == [rid] and again.out_dir.name == rid
    assert seen == [b.wallet, a.wallet] and quick_calls == []                # 算完的不重算，快速筛不重做
    assert key_numbers(again) == key_numbers(whole)
    assert "被中断" not in again.report and "72,000.00" in again.report       # 从 partial.jsonl 读回的数字照常排版
    assert again.doc["info"]["run"] == {"interrupted": False, "invocations": 2, "done": 3, "total": 3}
    assert "分 2 次" in again.report
    state = json.loads((again.out_dir / "run_state.json").read_text(encoding="utf-8"))
    assert [x["outcome"] for x in state["invocations"]] == ["interrupted", "completed"]


def test_interrupt_in_the_quick_step_keeps_the_finished_wallets_and_resume_screens_only_the_rest(pm, monkeypatch):
    (a, b, c), router = three_wallets()
    wallets = [a.wallet, b.wallet, c.wallet]
    seen = interrupt_on(monkeypatch, "quick_screen", 2)
    res = pm(router, wallets, "--preset", "crypto5m", overrides="screen: {threads: 1}\n")
    rid = res.out_dir.name
    assert res.code == 1 and seen == [a.wallet, b.wallet] and f"--resume {rid}" in res.err
    assert [(ln["stage"], ln["wallet"], ln["status"]) for ln in partial_lines(res)] == [("quick", a.wallet, "passed_quick")]
    r = res.results
    assert r[a.wallet]["stage"] == "quick" and r[b.wallet]["stage"] == r[c.wallet]["stage"] == "not_started"
    assert all(x["status"] == "needs_review" and x["reason_codes"] == ["not_evaluated_run_interrupted"]
               for x in r.values())
    assert "本次运行被中断，结果不完整：已完成 0 / 3" in res.report
    seen.clear()
    again = pm(router, [], "--resume", rid, data=res.data, overrides="screen: {threads: 1}\n")
    assert again.code == 0 and seen == [b.wallet, c.wallet]                  # a 的快速筛不重做
    assert all(x["status"] == "selected" for x in again.results.values())


def test_interrupt_and_resume_on_the_recent_window_path(pm, monkeypatch):
    big1 = FakeExchange("0x" + "b2" * 20, tx_base=10 ** 6)
    tf_wallet(big1, [6000] * 10, first_market=101)
    big2 = FakeExchange("0x" + "c3" * 20, tx_base=2 * 10 ** 6)
    tf_wallet(big2, [800] * 10, first_market=201)
    big1.stats_trade_count = big2.stats_trade_count = LARGE
    from tests.fixtures.fakeapi import FakeRouter
    router = FakeRouter(big1, big2)
    seen = interrupt_on(monkeypatch, "recent_metrics", 2)
    res = pm(router, [big1.wallet, big2.wallet], "--preset", "crypto5m")
    assert res.code == 1 and seen == [big1.wallet, big2.wallet]
    assert res.results[big1.wallet]["status"] == "selected"
    assert res.results[big2.wallet]["reason_codes"] == ["not_evaluated_run_interrupted"]
    assert partial_lines(res)[-1]["stage"] == "window" and "已完成 1 / 2" in res.report
    seen.clear()
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and seen == [big2.wallet]
    assert [again.results[w]["recent_tier"] for w in (big1.wallet, big2.wallet)] == ["full_threshold",
                                                                                  "prorated_threshold"]
    assert D(again.results[big1.wallet]["official_recent_pnl"]) == D(60000)


def test_resume_does_not_redo_wallets_rejected_in_the_quick_step_but_retries_the_ones_that_failed(pm, monkeypatch):
    """续跑：快速筛淘汰的、第二步已经有结果的都不重算；出过错的（quick_failed、full_history_failed）重做一次。"""
    import pm_data.screening as screening
    (a, b, c), router = three_wallets()
    poor = FakeExchange("0x" + "e5" * 20, tx_base=4 * 10 ** 6)
    tf_wallet(poor, [600] * 10, first_market=401)
    from tests.fixtures.fakeapi import FakeRouter
    router = FakeRouter(a, b, c, poor)
    wallets = [a.wallet, b.wallet, c.wallet, poor.wallet]
    full_seen = interrupt_on(monkeypatch, "full_metrics", 2, RuntimeError("temporary trouble"))     # b 第二步出错
    real_quick, fail_quick = screening.quick_screen, {a.wallet}

    def quick(app, wallet, *rest):
        quick_seen.append(wallet)
        if wallet in fail_quick:
            raise ValueError("odd answer")
        return real_quick(app, wallet, *rest)
    quick_seen: list[str] = []
    monkeypatch.setattr(screening, "quick_screen", quick)
    res = pm(router, wallets, "--preset", "crypto5m")
    assert res.code == 0                                                     # 一次跑完（有两个钱包出错）
    r = res.results
    assert r[a.wallet]["reason_codes"] == ["quick_failed"] and r[b.wallet]["reason_codes"] == ["full_history_failed"]
    assert r[b.wallet]["error"] == "RuntimeError: temporary trouble"
    assert r[c.wallet]["status"] == "selected" and r[poor.wallet]["status"] == "rejected"
    full_seen.clear()
    quick_seen.clear()
    fail_quick.clear()
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and quick_seen == [a.wallet]                      # poor 在快速筛已淘汰：不重算
    assert full_seen == [b.wallet, a.wallet]                                 # c 已有第二步结果：不重算
    assert [again.results[w]["status"] for w in wallets] == ["selected", "selected", "selected", "rejected"]
    assert "error" not in again.results[b.wallet] or not again.results[b.wallet]["error"]


def test_resume_refuses_candidate_sources_changed_settings_and_unknown_runs(pm, monkeypatch):
    (a, b, c), router = three_wallets()
    interrupt_on(monkeypatch, "full_metrics", 1)
    res = pm(router, [a.wallet, b.wallet, c.wallet], "--preset", "crypto5m")
    rid = res.out_dir.name
    assert res.code == 1
    bad = pm(router, [a.wallet], "--resume", rid, data=res.data)             # 又给了 --candidates
    assert bad.code == 2 and "--resume" in bad.err and "--candidates" in bad.err
    for extra in (["--from-markets", "3"], ["--leaderboard"], ["--timeframe", "5m"], ["--market-sample", "recent"],
                  ["--top-wallets", "3"], ["--top-wallets", "0"]):
        bad = pm(router, [], "--resume", rid, *extra, data=res.data)
        assert bad.code == 2 and extra[0] in bad.err, (extra, bad.err)
    bad = pm(router, [], "--resume", rid, "--preset", "v2", data=res.data)
    assert bad.code == 2 and "crypto5m" in bad.err and "v2" in bad.err
    bad = pm(router, [], "--resume", rid, "--window-days", "90", data=res.data)
    assert bad.code == 2 and "--window-days" in bad.err
    for missing in ("20200101T000000Z", "../" + rid, ""):
        bad = pm(router, [], "--resume", missing, data=res.data)
        assert bad.code == 2, missing
    assert partial_lines(res) and len(list((res.data / "screening").iterdir())) == 1     # 这些都没有动那次运行
    ok = pm(router, [], "--resume", rid, "--preset", "crypto5m", data=res.data)         # 与保存的相同：可以
    assert ok.code == 0 and all(x["status"] == "selected" for x in ok.results.values())


def test_resume_survives_a_half_written_last_line(pm, monkeypatch):
    """进程在写 partial.jsonl 的一行时被杀：最后那半行读不出来，续跑时丢掉它，那个钱包重算。"""
    (a, b, c), router = three_wallets()
    seen = interrupt_on(monkeypatch, "full_metrics", 3)
    res = pm(router, [a.wallet, b.wallet, c.wallet], "--preset", "crypto5m")
    path = res.out_dir / "partial.jsonl"
    text = path.read_text(encoding="utf-8")
    assert res.code == 1 and text.endswith("\n")
    lines = text.splitlines()
    path.write_text("\n".join(lines[:-1]) + "\n" + lines[-1][:len(lines[-1]) // 2], encoding="utf-8")   # b 那行只剩一半
    seen.clear()
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and seen == [b.wallet, a.wallet]
    assert all(x["status"] == "selected" for x in again.results.values())
    assert all(json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines())   # 续跑后的文件每行都读得出


def test_max_full_can_be_raised_when_resuming_and_the_budget_counts_what_is_already_done(pm, monkeypatch):
    (a, b, c), router = three_wallets()
    wallets = [a.wallet, b.wallet, c.wallet]
    res = pm(router, wallets, "--preset", "crypto5m", "--max-full", "1")
    assert res.code == 0 and [res.results[w]["reason_codes"] for w in wallets] == [
        ["full_history_not_run"], ["full_history_not_run"], []]
    seen = interrupt_on(monkeypatch, "full_metrics", 0)
    same = pm(router, [], "--resume", res.out_dir.name, data=res.data)                 # 预算没变：什么都不用再算
    assert same.code == 0 and seen == [] and key_numbers(same) == key_numbers(res)
    more = pm(router, [], "--resume", res.out_dir.name, "--max-full", "2", data=res.data)
    assert more.code == 0 and seen == [b.wallet]
    assert [more.results[w]["status"] for w in wallets] == ["needs_review", "selected", "selected"]


def test_a_run_wide_error_still_writes_what_is_done_and_keeps_its_own_exit_code(pm, monkeypatch):
    """磁盘空间不足不是某一个钱包的问题：整轮停下，已有的结果照常写出，退出码还是原来的 1，提示 --resume。"""
    from pm_data.http import DiskSpaceError
    (a, b, c), router = three_wallets()
    seen = interrupt_on(monkeypatch, "full_metrics", 2, DiskSpaceError("磁盘剩余 0.1 GB，低于下限 5.0 GB，已停止写入"))
    res = pm(router, [a.wallet, b.wallet, c.wallet], "--preset", "crypto5m")
    assert res.code == 1 and "磁盘空间不足" in res.err and f"--resume {res.out_dir.name}" in res.err
    assert seen == [c.wallet, b.wallet]                                      # 没有接着去算 a
    assert res.results[c.wallet]["status"] == "selected"
    assert res.results[a.wallet]["reason_codes"] == ["not_evaluated_run_interrupted"]
    assert "本次运行被中断，结果不完整：已完成 1 / 3" in res.report


def test_sigterm_is_handled_like_ctrl_c(pm, monkeypatch):
    """kill（SIGTERM）默认不给进程收尾的机会：筛选把它当成 Ctrl-C，已有的结果照常写出。"""
    import os
    import signal

    import pm_data.screening as screening
    (a, b, c), router = three_wallets()
    real, seen = screening.full_metrics, []

    def killed(app, wallet, *rest):
        seen.append(wallet)
        if len(seen) == 2:
            os.kill(os.getpid(), signal.SIGTERM)
        return real(app, wallet, *rest)
    monkeypatch.setattr(screening, "full_metrics", killed)

    def guard(signum, frame):              # 筛选没有接管这个信号时，不让它把测试进程杀掉
        raise AssertionError("SIGTERM was not handled by pm-data screen")
    before = signal.signal(signal.SIGTERM, guard)
    try:
        res = pm(router, [a.wallet, b.wallet, c.wallet], "--preset", "crypto5m")
        assert signal.getsignal(signal.SIGTERM) is guard                     # 用完恢复成原来的处理函数
    finally:
        signal.signal(signal.SIGTERM, before)
    assert res.code == 1 and f"--resume {res.out_dir.name}" in res.err
    assert res.results[c.wallet]["status"] == "selected" and "已完成 1 / 3" in res.report


def test_interrupt_before_the_candidates_are_known_says_there_is_nothing_to_resume(pm, monkeypatch):
    import pm_data.screening as screening

    def interrupted(*args, **kw):
        raise KeyboardInterrupt
    monkeypatch.setattr(screening, "candidates_from_markets", interrupted)
    res = pm(FakeExchange(), [], "--preset", "crypto5m", "--from-markets", "4")
    assert res.code == 1 and res.out_dir is None
    assert "从断点继续" not in res.err and "--resume" not in res.err and "从头" in res.err


def test_resume_screens_again_the_wallets_that_were_neither_rejected_nor_passed_in_the_quick_step(pm, monkeypatch):
    """快速筛里转人工的钱包（这里是官方每日曲线缺字段）既没有被淘汰、也没有第二步结果：续跑时接着算，重新做快速筛。"""
    from tests.fixtures.fakeapi import FakeRouter
    a = FakeExchange("0x" + "a1" * 20)
    tf_wallet(a, [6000] * 10)
    big = FakeExchange("0x" + "b2" * 20, tx_base=10 ** 6)
    tf_wallet(big, [6000] * 10, first_market=101)
    big.stats_trade_count = LARGE
    broken = [True]

    def edit(points):
        if broken[0] and points:
            points[-1]["trade_count"] = None
        return points

    class Curve(OfficialCurve):
        def __init__(self, router):
            self.ex, self.edit = router, edit
    router = Curve(FakeRouter(a, big))
    interrupt_on(monkeypatch, "full_metrics", 1)
    res = pm(router, [a.wallet, big.wallet], "--preset", "crypto5m")
    assert res.code == 1 and res.results[big.wallet]["reason_codes"] == ["official_recent_stats_unavailable"]
    broken[0] = False                                                        # 这次官方的点是完整的
    quick_seen = interrupt_on(monkeypatch, "quick_screen", 0)
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and quick_seen == [big.wallet]
    assert again.results[big.wallet]["status"] == "selected" and again.results[big.wallet]["stage"] == "window"
    assert again.results[a.wallet]["status"] == "selected"

"""钱包筛选（pm-data screen）的口径：两种回撤、短周期预设的硬性条件与风险标注、新增的输出列。
标准是 2026-12-24 和 2026-12-25 定的。SYNTHETIC TEST FIXTURE（钱包、市场和金额都是编造的）。"""
from __future__ import annotations

import csv
import json
from decimal import Decimal as D

import httpx
import pytest
import yaml

from pm_data import cli
from pm_data.config import _merge, load_config
from pm_data.metrics import closing_metrics, drawdown
from tests.conftest import make_env
from tests.fixtures.fakeapi import EXCHANGE_V1, NOW, FakeExchange, FakeRouter

DAY = 86400
BASE = (NOW - 20 * DAY) // DAY * DAY          # 20 天前的 UTC 零点：落在统计窗口和“近 90 天”之内

# 测试里的钱包多半只有几天、几十笔成交，测的是别的规矩：把短周期预设的两条频率门槛按比例调小，让它们过得了。
# 真实的默认值和“正好在线上”的情况由 test_screening_r3.py 的“频率和活跃天数”一节测
SMALL_LINES = {"min_daily_trades": 10, "min_active_days_over": 0}


def conf_text(tmp_path, overrides: str = "", small: bool = True) -> str:
    """测试用的配置文件：限速放开、重试不等待。small：频率和活跃天数两条门槛用 SMALL_LINES，否则用包内的默认值。
    overrides 是一段 YAML，写了的键以它为准。"""
    fast = {"capacity": 100000, "refill_per_second": 100000}
    conf = {"rate_limits": {g: dict(fast) for g in load_config(env_file=tmp_path / "none.env").get("rate_limits")},
            "http": {"max_retries": 2, "backoff_base_seconds": 0}, "storage": {"min_free_gb": 0}}
    if small:
        conf["screen"] = {"presets": {name: dict(SMALL_LINES) for name in ("crypto5m", "crypto15m")}}
    return yaml.safe_dump(_merge(conf, yaml.safe_load(overrides) or {}), allow_unicode=True)


def c(ts, pnl, cid="m1"):
    return {"ts": ts, "pnl_fifo": D(pnl), "condition_id": cid, "kind": "SELL", "tx_hash": f"0x{ts}"}


# ============================================================================ 指标
def test_drawdown_is_reported_against_the_running_peak_and_against_the_highest_peak():
    """早期小峰值上的一次大回撤、后期大盈利：÷ 当时峰值超过 100%，÷ 全程最高峰值不到 10%。两个数都给。"""
    rows = [c(1, 1000), c(2, -1500), c(3, 100000)]
    m = closing_metrics(rows, D(1000))
    assert m["max_drawdown_usdc"] == D(1500)
    assert m["max_drawdown_pct"] == 1.5 and m["max_drawdown_pct"] > 1.0             # 1500 ÷ 当时的峰值 1000
    assert m["max_drawdown_pct_of_max_peak"] == float(D(1500) / D(99500)) < 0.10     # 1500 ÷ 全程最高 99500
    assert m["max_peak_usdc"] == D(99500)
    d = drawdown([(1, D(1000)), (2, D(-1500)), (3, D(100000))], D(1000))
    assert d["max_drawdown_pct_of_max_peak"] == float(D(1500) / D(99500))


def test_drawdown_against_the_highest_peak_is_empty_when_the_curve_never_goes_above_zero():
    m = closing_metrics([c(1, -10), c(2, -20)], D(1000))
    assert m["max_drawdown_pct_of_max_peak"] is None and m["max_drawdown_usdc"] == D(30)
    assert drawdown([], D(1))["max_drawdown_pct_of_max_peak"] is None
    # 峰值没到“当时峰值”口径的门槛（1,000）时，那一种留空，÷ 全程最高峰值的照算
    small = closing_metrics([c(1, 10), c(2, -9)], D(1000))
    assert small["max_drawdown_pct"] is None and small["max_drawdown_pct_of_max_peak"] == 0.9


# ============================================================================ 配置
def test_short_presets_ask_for_profit_frequency_and_active_days(tmp_path):
    """硬性条件三条：盈利；日均成交，5 分钟 250 笔、15 分钟 90 笔；活跃天数大于 20。"""
    cfg = load_config(env_file=tmp_path / "none.env", data_dir=tmp_path)
    for name, per_day in (("crypto5m", 250), ("crypto15m", 90)):
        p = cfg.get(f"screen.presets.{name}")
        assert p["min_profit"] == 50000 and p["min_daily_trades"] == per_day and p["min_active_days_over"] == 20
        assert "min_win_rate" not in p and "max_drawdown" not in p          # 不再是硬性条件
        assert p["risk_win_rate_below"] == 0.60 and p["risk_drawdown_above"] == 0.20      # 只标注，不淘汰
        assert p["risk_recent_profit_days"] == 90 and p["risk_single_trade_share"] == 0.5
        assert "risk_min_active_days" not in p                              # 活跃天数已经是硬性条件，不再标注
    v2 = cfg.get("screen.presets.v2")                                       # v2 的判定不变
    assert v2["min_win_rate"] == 0.55 and v2["max_drawdown"] == 0.35 and v2["min_realized_profit"] == 1000
    assert cfg.get("screen.target_selected") == 10 and cfg.get("screen.full_history_max_wallets") == 25


# ============================================================================ 端到端（离线）
def tf_wallet(ex: FakeExchange, pnls: list, base: int = BASE, tf: str = "5m", buys: int = 4, per_day: int = 2,
              coin: str = "btc", first_market: int = 1, size: int = 100000) -> list[str]:
    """每个市场：分 buys 笔买入 size 份（0.5），再一笔卖出，盈亏依次是 pnls。每天 per_day 个市场。
    相邻两笔隔 2 秒：假交易所 2 秒一个区块，同一个区块里的交易应当是同一个时间戳。"""
    out = []
    for i, pnl in enumerate(pnls):
        start = base + (i // per_day) * DAY + (i % per_day) * 3600
        m = ex.market(first_market + i, f"{coin}-updown-{tf}-{start}")
        for k in range(buys):
            ex.trade(start + 10 + 2 * k, m, 0, "BUY", D(size) / buys, "0.5")
        ex.trade(start + 200, m, 0, "SELL", size, D("0.5") + D(pnl) / size)
        out.append(m)
    return out


@pytest.fixture
def screen(monkeypatch, tmp_path):
    """用假交易所跑一遍 `pm-data screen`，返回 (退出码, screening.json, 输出目录)。每次调用用一个新的数据目录。"""
    runs = []
    real = cli.ApiClient

    def run(ex, wallets: list[str], *args: str, overrides: str = "") -> tuple[int, dict, object]:
        monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(
            cfg, transport=httpx.MockTransport(ex.handler), sleep=lambda s: None, **kw))
        for mod in ("pm_data.incremental", "pm_data.collectors.data_api", "pm_data.screening"):
            monkeypatch.setattr(f"{mod}.now_unix", lambda: NOW)
        conf = tmp_path / "test.yaml"
        conf.write_text(conf_text(tmp_path, overrides), encoding="utf-8")
        cand = tmp_path / "candidates.txt"
        cand.write_text("".join(w + "\n" for w in wallets), encoding="utf-8")
        runs.append(1)
        data = tmp_path / f"d{len(runs)}"
        cmd = ["--config", str(conf), "--data-dir", str(data), "-q", "screen", *args]
        if wallets:
            cmd += ["--candidates", str(cand)]
        code = cli.main(cmd)
        out_dir = sorted((data / "screening").glob("*"))[-1]
        return code, json.loads((out_dir / "screening.json").read_text(encoding="utf-8")), out_dir
    return run


def by_wallet(doc: dict) -> dict[str, dict]:
    return {r["wallet"]: r for r in doc["results"]}


def profiles(out_dir) -> dict[str, dict]:
    with open(out_dir / "wallet_profiles.csv", encoding="utf-8", newline="") as fh:
        return {r["wallet"]: r for r in csv.DictReader(fh)}


# 3 赢 7 输：先赚 2,000，连亏 7 次（每次 230），再赚两次 30,000。盈利 60,390，胜率 30%，
# 回撤 1,610：÷ 当时峰值 2,000 是 80.5%，÷ 全程最高 60,390 是 2.7%
LOW_WIN_HIGH_DD = [2000, -230, -230, -230, -230, -230, -230, -230, 30000, 30000]


def test_short_preset_selects_on_profit_and_frequency_and_only_flags_win_rate_and_drawdown(screen):
    """短周期预设的硬性条件只有盈利和频率。胜率 30%、回撤 80% 的钱包照样入选，只带风险标注。"""
    ex = FakeExchange()
    tf_wallet(ex, LOW_WIN_HIGH_DD)
    code, doc, out_dir = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert code == 0 and r["status"] == "selected" and r["reason_codes"] == [], r
    assert D(r["net_profit_realized_usdc"]) == D(60390) and r["win_rate"] == 0.3
    assert r["fills_in_window"] == 50 and r["active_days"] == 5 and r["daily_trades"] == 10.0
    assert abs(r["max_drawdown_pct"] - 0.805) < 1e-9
    assert abs(r["max_drawdown_pct_of_max_peak"] - 1610 / 60390) < 1e-9
    assert r["risk_flags"] == ["low_win_rate", "high_drawdown"] and r["risk_level"] == "high"
    notes = "；".join(r["risk_notes"])
    assert "÷ 当时峰值" in notes and "÷ 全程最高峰值" not in notes           # 写明是哪一种回撤超过了参考线
    assert r["basis"] == "full_history"
    assert "盈利 ≥ 50000" in r["hard_conditions"] and "日均成交" in r["hard_conditions"]
    assert "胜率" not in r["hard_conditions"] and "回撤" not in r["hard_conditions"]
    # 日均成交的另一种算法：成交笔数 ÷ 第一笔到最后一笔的日历天数（这里 5 天都有成交，两种相同）
    assert r["daily_trades_calendar"] == 10.0
    row = profiles(out_dir)[ex.wallet]
    for col in ("max_drawdown_pct", "max_drawdown_pct_of_max_peak", "active_days", "daily_trades",
                "daily_trades_calendar", "basis", "hard_conditions", "risk_flags", "risk_notes", "risk_level"):
        assert col in row, col
    assert row["risk_flags"] == "low_win_rate|high_drawdown" and row["basis"] == "full_history"
    assert float(row["max_drawdown_pct_of_max_peak"]) == pytest.approx(1610 / 60390, abs=1e-6)


def test_risk_level_counts_the_flags_and_rejected_wallets_get_none(screen):
    """没有标注 low，1 个 medium，2 个及以上 high；被淘汰的钱包不给风险等级。"""
    ex = FakeExchange()
    # 10 次全赢、每次 6,000，分布在 5 天：没有任何标注
    tf_wallet(ex, [6000] * 10)
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "selected" and r["risk_flags"] == [] and r["risk_level"] == "low"


def test_one_flag_is_medium_and_calendar_days_differ_from_active_days(screen):
    """胜率 50%、回撤很小：只有一个标注，medium。只在 2 天里成交、中间隔了 8 天：活跃天数 2，日历天数 10；活跃天数是硬性条件，
    不再有 few_active_days 标注。"""
    ex = FakeExchange()
    tf_wallet(ex, [12000, -200, 12000, -200, 12000], per_day=5)             # 第 1 天 5 个市场
    tf_wallet(ex, [-200, 12000, -200, 12000, -200], base=BASE + 9 * DAY, per_day=5, first_market=6)     # 第 10 天 5 个市场
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "selected" and r["risk_flags"] == ["low_win_rate"] and r["risk_level"] == "medium"
    assert r["active_days"] == 2 and r["daily_trades"] == 25.0              # 50 笔 ÷ 2 个有成交的天
    assert r["calendar_days"] == 10 and r["daily_trades_calendar"] == 5.0   # 50 笔 ÷ 10 个日历天


def test_single_trade_dominant_and_no_profit_in_the_last_90_days_are_flagged(screen):
    ex = FakeExchange()
    old = (NOW - 150 * DAY) // DAY * DAY                                     # 全部成交都在 150 天前
    tf_wallet(ex, [50000, 2000, 2000, 2000, 2000, 2000, 2000, 2000, 2000, 2000], base=old)
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "selected", r
    assert r["risk_flags"] == ["no_profit_last_90d", "single_trade_dominant"] and r["risk_level"] == "high"
    assert D(r["profit_90d"]) == 0 and D(r["profit_180d"]) == D(68000)


def test_short_preset_still_rejects_on_profit_and_on_frequency(screen):
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10, buys=1)                                       # 20 笔 ÷ 5 天 = 4 笔/天
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["daily_trades_below_min"]
    assert r.get("risk_level") is None and r["stage"] == "full"
    ex2 = FakeExchange()
    tf_wallet(ex2, [600] * 10)                                               # 盈利 6,000
    code, doc, _ = screen(ex2, [ex2.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex2.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["profit_below_min"] and r["stage"] == "quick"
    assert r.get("risk_level") is None


class _App:
    def __init__(self, e):
        self.cfg, self.storage, self.client, self.data, self.gamma, self.chain = \
            e.cfg, e.storage, e.client, e.data, e.gamma, e.chain


def test_quick_screen_does_not_reject_short_presets_by_drawdown(cfg, monkeypatch):
    """快速筛：短周期预设按天曲线的回撤再大也不淘汰。"""
    import pm_data.screening as screening
    monkeypatch.setattr(screening, "now_unix", lambda: NOW)
    ex = FakeExchange()
    # 第 1 天赚 2,000，第 2 天亏 1,900（按天曲线回撤 95%），之后每天赚 30,000
    tf_wallet(ex, [2000, -1900, 30000, 30000], per_day=1)
    e = make_env(cfg, ex)
    preset = {**e.cfg.get("screen.presets.crypto5m"), **SMALL_LINES}
    r = screening.quick_screen(_App(e), ex.wallet, "crypto5m", preset, None, None)
    assert r["daily_drawdown_pct"] == 0.95
    assert r["status"] == "passed_quick" and r["reason_codes"] == []
    e.storage.close()


def test_v2_decision_is_unchanged_and_gets_the_new_columns(screen):
    """v2 的阈值出自阶段 A 页面，判定不变：胜率不到 55% 仍然淘汰。新列照样输出。"""
    ex = FakeExchange()
    # 220 笔成交（每个市场 21 买 1 卖），盈利 6,039，胜率 30%
    tf_wallet(ex, [200, -23, -23, -23, -23, -23, -23, -23, 3000, 3000], buys=21)
    code, doc, out_dir = screen(ex, [ex.wallet], "--preset", "v2")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "rejected" and "win_rate_below_min" in r["reason_codes"], r
    assert r["basis"] == "full_history" and "胜率 ≥ 0.55" in r["hard_conditions"]
    assert r["max_drawdown_pct_of_max_peak"] is not None and r["daily_trades_calendar"] == 44.0
    assert "max_drawdown_pct_of_max_peak" in profiles(out_dir)[ex.wallet]


# ============================================================================ 超大钱包：近 30 天口径
LARGE = 600000           # 官方统计的成交笔数，超过规模上限 screen.max_fills_full（50 万）
WARMUP = 26 * 3600       # 窗口拉取从窗口起点再往前多取的一段（screen.recent_warmup_hours）
SHRINK = "screen: {recent_max_fills: 60, recent_shrink_days: [14, 7]}\n"      # 缩短窗口默认关着，要自己开


def calls(ex, path: str) -> list[dict]:
    return [q for p, q in ex.calls if p == path]


def test_large_wallet_is_evaluated_on_the_recent_window_without_reading_positions(screen):
    """成交超过规模上限的钱包不再直接转人工：用官方近 30 天的首尾两点做快速筛，再只拉窗口内的成交和活动。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    ex.stats_trade_count = LARGE
    code, doc, out_dir = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert code == 0 and r["status"] == "selected" and r["reason_codes"] == [], r
    assert r["basis"] == "recent_30d" and r["recent_days"] == 30 and r["recent_tier"] == "full_threshold"
    assert r["stage"] == "window" and r["trade_count"] == LARGE
    assert D(r["net_profit_realized_usdc"]) == D(60000) and r["daily_trades"] == 10.0
    assert r["warmup_markets_excluded"] == 0 and r["window_gap_markets"] == 0
    # 官方的近期数字：每个钱包一次请求（interval=1m），首尾两点相减
    assert (r["official_recent_fills"], D(r["official_recent_pnl"])) == (50, D(60000))
    assert D(r["official_recent_volume_usdc"]) == D(1060000) and D(r["official_recent_fees"]) == 0
    assert [q["interval"] for q in calls(ex, "/v2/user-pnl")][0] == "1m"
    assert calls(ex, "/v2/positions") == []                                  # 不读持仓接口
    starts = {int(q["start"]) for q in calls(ex, "/v2/activity")}
    assert starts == {NOW - 30 * DAY - WARMUP}                               # 只拉窗口，外加窗口起点之前的预热期
    assert "近 30 天口径" in r["hard_conditions"] and "full_threshold" in r["hard_conditions"]
    assert "4109.59" in r["hard_conditions"]                                 # 折算门槛 50000 × 30 ÷ 365
    assert r["integrity_status"] == "window" and r["risk_level"] == "low"
    row = profiles(out_dir)[ex.wallet]
    for col in ("official_recent_fills", "official_recent_pnl", "official_recent_fees", "official_recent_income",
                "official_recent_volume_usdc", "recent_days", "recent_tier", "warmup_markets_excluded",
                "official_window_fills"):
        assert col in row, col
    assert row["official_recent_fills"] == "50" and row["recent_tier"] == "full_threshold"


def test_large_wallet_between_the_two_thresholds_is_selected_in_the_prorated_tier(screen):
    ex = FakeExchange()
    tf_wallet(ex, [600] * 10)                                                # 窗口内盈利 6,000：过折算门槛，不到 50,000
    ex.stats_trade_count = LARGE
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "selected" and r["recent_tier"] == "prorated_threshold" and r["basis"] == "recent_30d"


def test_large_wallet_without_recent_trades_is_rejected_in_the_quick_step_low_profit_only_after_the_window(screen):
    """最近窗口内没有成交的钱包在近期快速筛就淘汰。官方近期盈亏是全部市场的，不拿来淘汰（原来在这一步用它淘汰）：
    盈利不足（recent_profit_below_min）要等窗口拉取算出该周期的盈利之后才判定。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10, base=(NOW - 150 * DAY) // DAY * DAY)          # 最近 30 天没有成交
    ex.stats_trade_count = LARGE
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["no_trades_in_recent_window"]
    assert r["basis"] == "recent_30d" and r["stage"] == "quick" and r["official_recent_fills"] == 0
    assert len(calls(ex, "/v2/user-pnl")) == 1 and calls(ex, "/v2/positions") == [] and calls(ex, "/v2/activity") == []
    ex2 = FakeExchange()
    tf_wallet(ex2, [300] * 10)                                               # 该周期近 30 天盈利 3,000，不到折算门槛
    ex2.stats_trade_count = LARGE
    code, doc, _ = screen(ex2, [ex2.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex2.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["recent_profit_below_min"] and r["stage"] == "window"
    assert "3000" in r["reason_detail"] and "4109.59" in r["reason_detail"]    # 写明数值
    assert calls(ex2, "/v2/activity") != []                                  # 做了窗口拉取之后才淘汰


def test_recent_window_is_shortened_when_the_official_recent_fill_count_is_too_high(screen):
    """使用者配置了 recent_shrink_days 时：用官方近期成交笔数预估，30 天超过 recent_max_fills 就缩到 14 天，再到 7 天；
    实际用了几天写进 recent_days。"""
    ex = FakeExchange()
    tf_wallet(ex, [4500] * 5, buys=9, per_day=1, size=90000)                 # 20–16 天前：50 笔
    tf_wallet(ex, [4500] * 5, buys=9, per_day=1, size=90000, base=BASE + 10 * DAY, first_market=6)   # 10–6 天前：50 笔
    ex.stats_trade_count = LARGE
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m", overrides=SHRINK)
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "selected" and r["recent_days"] == 14 and r["basis"] == "recent_30d", r
    assert r["official_recent_fills"] == 100 and r["fills_in_window"] == 50
    assert D(r["net_profit_realized_usdc"]) == D(22500) and r["recent_tier"] == "prorated_threshold"
    assert "1917.81" in r["hard_conditions"]                                 # 50000 × 14 ÷ 365
    assert {int(q["start"]) for q in calls(ex, "/v2/activity")} == {NOW - 14 * DAY - WARMUP}
    # 7 天仍然超过：不拉，转人工
    ex2 = FakeExchange()
    tf_wallet(ex2, [4500] * 10, buys=9, size=90000, base=BASE + 15 * DAY)    # 最近 5 天里 100 笔
    ex2.stats_trade_count = LARGE
    code, doc, _ = screen(ex2, [ex2.wallet], "--preset", "crypto5m", overrides=SHRINK)
    r = by_wallet(doc)[ex2.wallet]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["too_large_even_for_recent_window"]
    assert calls(ex2, "/v2/activity") == []


def test_positions_opened_before_the_recent_window_are_left_out_and_counted(screen):
    """回合早就开始了、窗口内才卖出的仓位：这个市场不属于最近 30 天的回合，整个不计入，只计数。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    old = ex.market(50, f"btc-updown-5m-{NOW - 40 * DAY}")
    ex.trade(NOW - 40 * DAY + 10, old, 0, "BUY", 100000, "0.1")              # 40 天前买入
    ex.trade(BASE + 500, old, 0, "SELL", 100000, "0.9")                      # 窗口内卖出：账面上像是净赚 90,000
    ex.stats_trade_count = LARGE
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "selected" and r["warmup_markets_excluded"] == 1 and r["window_gap_markets"] == 0
    assert D(r["net_profit_realized_usdc"]) == D(60000) and r["fills_in_window"] == 50


def test_recent_profit_from_other_markets_does_not_count(screen):
    """官方近期盈亏是全部市场的；第二步只统计该周期的涨跌市场，不够折算门槛的仍然淘汰。"""
    ex = FakeExchange()
    tf_wallet(ex, [300] * 10)                                                # 5 分钟市场只赚 3,000
    other = ex.market(60, "will-something-happen")
    ex.trade(BASE + 50, other, 0, "BUY", 100000, "0.5")
    ex.trade(BASE + 900, other, 0, "SELL", 100000, "0.9")                    # 别的市场赚 40,000
    ex.stats_trade_count = LARGE
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["recent_profit_below_min"] and r["stage"] == "window"
    assert D(r["official_recent_pnl"]) == D(43000) and D(r["net_profit_realized_usdc"]) == D(3000)
    assert r.get("recent_tier") is None and r.get("risk_level") is None


def test_only_the_top_large_wallets_by_official_recent_profit_are_evaluated(screen):
    a = FakeExchange("0x" + "a1" * 20)
    tf_wallet(a, [6000] * 10)
    b = FakeExchange("0x" + "b2" * 20, tx_base=10 ** 6)
    tf_wallet(b, [700] * 10, first_market=101)
    a.stats_trade_count = b.stats_trade_count = LARGE
    router = FakeRouter(a, b)
    code, doc, _ = screen(router, [a.wallet, b.wallet], "--preset", "crypto5m",
                          overrides="screen: {large_wallet_max: 1}\n")
    res = by_wallet(doc)
    assert res[a.wallet]["status"] == "selected" and res[a.wallet]["stage"] == "window"
    assert res[b.wallet]["status"] == "needs_review" and res[b.wallet]["reason_codes"] == ["large_wallet_not_evaluated"]
    assert res[b.wallet]["basis"] == "recent_30d" and D(res[b.wallet]["official_recent_pnl"]) == D(7000)
    assert calls(b, "/v2/activity") == []


# ============================================================================ 数据不完整时自动补齐
RPC_HOSTS = {"polygon.drpc.org", "polygon-bor-rpc.publicnode.com"}
LEGACY = 1775001600          # 2026-04-01 00:00 UTC：旧合约收费期，其他类别吃单卖出的手续费两个接口都不显示


def rpc_methods(ex) -> set[str]:
    return {m for m, _ in ex.rpc_calls}


def unknown_fee_fill(ex: FakeExchange) -> None:
    """一笔手续费要靠链上回执才能确定的成交（不是涨跌市场）：全量拉取后完整性是“数据不完整”，链上核对能补齐。"""
    m = ex.market(90, "will-team-a-win", feeType="sports_fees_v2")
    ex.deposit(LEGACY - 100, 10_000_000)
    ex.trade(LEGACY - 50, m, 0, "BUY", 10, "0.4", role="maker", exchange=EXCHANGE_V1)
    ex.trade(LEGACY, m, 0, "SELL", 10, "0.5", chain_cash="4.925", exchange=EXCHANGE_V1)


def official_says_more_shares(ex: FakeExchange, market: str) -> None:
    """官方记录里这个代币多 3 份（等于我方漏了 3 份的买入），链上也找不到：补不齐。"""
    real = ex.official_positions

    def tampered():
        rows = real()
        for r in rows:
            if r["token_id"] == ex.tokens(market)[0]:
                r["total_size"] += 3
        return rows
    ex.official_positions = tampered


def test_incomplete_but_qualifying_wallet_gets_the_chain_check_automatically_and_is_then_selected(screen):
    """全量拉取后数据不完整、但硬性条件数值上达标：自动做一次链上核对（已知空洞、用回执确定手续费、转换入账、
    现金余额核对），重新构建后数据完整，照常判定。"""
    ex = FakeExchange()
    unknown_fee_fill(ex)
    tf_wallet(ex, [6000] * 10)
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert code == 0 and r["status"] == "selected" and r["reason_codes"] == [], r
    assert r["chain_check"] == "done" and r["integrity_status"] == "complete"
    assert D(r["net_profit_realized_usdc"]) == D(60000) and r["risk_level"] == "low"
    assert {"eth_call", "eth_getTransactionReceipt"} <= rpc_methods(ex)      # 取了回执，也做了现金余额核对


def test_incomplete_wallet_that_fails_the_hard_conditions_anyway_is_rejected_without_a_chain_check(screen):
    ex = FakeExchange()
    unknown_fee_fill(ex)
    tf_wallet(ex, [6000] * 10, buys=1)                                       # 20 笔 ÷ 5 天 = 4 笔/天：频率不达标
    code, doc, out_dir = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["daily_trades_below_min", "data_incomplete"], r
    assert r["chain_check"] == "skipped_not_qualified" and r["integrity_status"] == "incomplete"
    assert "无论如何都不达标" in r["reason_detail"] and r.get("risk_level") is None
    assert not {"eth_call", "eth_getLogs"} & rpc_methods(ex)                 # 没有做链上核对
    assert "指标来自不完整的数据，但无论如何都不达标" in (out_dir / "screening_report.md").read_text(encoding="utf-8")


def test_wallet_still_incomplete_after_the_chain_check_needs_review_and_says_what_is_missing(screen):
    ex = FakeExchange()
    ex.deposit(BASE - 100, 10_000_000)
    markets = tf_wallet(ex, [6000] * 10)
    official_says_more_shares(ex, markets[0])
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"], r
    assert r["chain_check"] == "done" and "买入份额少于官方" in r["reason_detail"]
    assert D(r["net_profit_realized_usdc"]) == D(60000) and r.get("risk_level") is None
    assert "eth_call" in rpc_methods(ex)


def test_unavailable_node_does_not_fail_the_run_it_marks_the_wallet_for_review(screen):
    ex = FakeExchange()
    ex.deposit(BASE - 100, 10_000_000)
    markets = tf_wallet(ex, [6000] * 10)
    official_says_more_shares(ex, markets[0])
    ex.rpc_fail_hosts = set(RPC_HOSTS)                                       # 所有节点都不可用
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    r = by_wallet(doc)[ex.wallet]
    assert code == 0 and r["status"] == "needs_review" and r["reason_codes"] == ["chain_check_unavailable"], r
    assert r["chain_check"] == "unavailable" and r["stage"] == "full"


# ============================================================================ 候选市场的取法
def test_spread_plan_takes_evenly_spaced_round_starts_rotates_coins_and_is_reproducible():
    """最近 30 天里均匀取 N 个回合开始时刻：每一等份里取一个，币种一轮一轮地取，固定种子，同一天里重复执行结果相同。"""
    from pm_data.collectors.gamma import spread_plan
    coins = ["btc", "eth", "sol", "xrp"]
    plan = spread_plan("5m", 12, NOW, 30, coins, 20261224)
    assert len(plan) == 12 and all(sorted(c for c, _ in plan[i:i + 4]) == sorted(coins) for i in (0, 4, 8))    # 币种轮流：每一轮各一个
    day_end = NOW // DAY * DAY
    starts = [t for _, t in plan]
    assert all(t % 300 == 0 and day_end - 30 * DAY <= t < day_end for t in starts)
    width = 30 * DAY // 12                                                       # 每一等份 2.5 天
    assert [(t - (day_end - 30 * DAY)) // width for t in starts] == list(range(12))    # 每一等份恰好一个
    assert len({t // DAY for t in starts}) >= 10                                 # 覆盖的日期多，不再只有 3 个开始时刻
    assert plan == spread_plan("5m", 12, NOW + 3600, 30, coins, 20261224)        # 同一天里再执行一次：相同
    assert plan != spread_plan("5m", 12, NOW, 30, coins, 7)                      # 换种子：不同
    assert all(t % 900 == 0 for _, t in spread_plan("15m", 8, NOW, 30, coins, 20261224))


def spread_markets(ex: FakeExchange, plan: list[tuple[str, int]], tf: str = "5m", first: int = 1) -> dict[str, str]:
    """按取样计划在假交易所里开市：slug 由币种、周期和开始时刻拼出来。返回 {slug: 条件编号}。"""
    return {f"{coin}-updown-{tf}-{start}": ex.market(first + i, f"{coin}-updown-{tf}-{start}")
            for i, (coin, start) in enumerate(plan)}


def test_spread_sampling_fetches_markets_by_slug_and_moves_to_a_neighbour_round_when_one_is_missing(cfg):
    from pm_data.collectors.gamma import spread_plan
    coins = ["btc", "eth", "sol", "xrp"]
    plan = spread_plan("5m", 6, NOW, 30, coins, 20261224)
    ex = FakeExchange()
    opened = list(plan)
    opened[1] = (plan[1][0], plan[1][1] + 300)        # 第 2 个回合没有开市：下一个回合有
    opened[2] = (plan[2][0], plan[2][1] - 300)        # 第 3 个：下一个也没有，上一个回合有
    opened[4] = (plan[4][0], plan[4][1] + 3000)       # 第 5 个：相邻的两个都没有 -> 跳过
    spread_markets(ex, opened)
    e = make_env(cfg, ex)
    got, info = e.gamma.spread_closed_updown("5m", 6, NOW, 30, coins, 20261224)
    want = [f"{c}-updown-5m-{t}" for i, (c, t) in enumerate(opened) if i != 4]
    assert [m["slug"] for m in got] == want
    assert (info["planned"], info["found"], info["replaced"], info["skipped"]) == (6, 5, 2, 1)
    asked = [q["slug"] for p, q in ex.calls if p == "/markets"]
    assert asked.count(f"{plan[4][0]}-updown-5m-{plan[4][1]}") == 1 and info["lookups"] == len(asked) == 1 + 2 + 3 + 1 + 3 + 1
    assert all(q.get("closed") == "true" for p, q in ex.calls if p == "/markets")      # 只要已结束的市场
    e.storage.close()


def test_screen_from_markets_uses_spread_sampling_for_short_presets_and_reports_each_market(screen):
    """--from-markets 在短周期预设下默认用 spread：取了哪些市场、覆盖的日期范围、每个市场的成交笔数和钱包数都写出来。"""
    from pm_data.collectors.gamma import spread_plan
    plan = spread_plan("5m", 4, NOW, 30, ["btc", "eth", "sol", "xrp"], 20261224)
    a = FakeExchange("0x" + "a1" * 20)
    slugs = spread_markets(a, plan)
    b = FakeExchange("0x" + "b2" * 20, tx_base=10 ** 6)
    b.markets.update(a.markets)
    for i, (slug, m) in enumerate(slugs.items()):
        start = plan[i][1]
        a.trade(start + 10, m, 0, "BUY", 100, "0.5")
        a.trade(start + 20, m, 0, "SELL", 100, "0.6")
        if i < 2:
            b.trade(start + 30, m, 1, "BUY", 5, "0.4")
    router = FakeRouter(a, b)
    code, doc, out_dir = screen(router, [], "--preset", "crypto5m", "--from-markets", "4")
    mk = doc["info"]["markets"]
    assert code == 0 and mk["sample"] == "spread" and mk["market_slugs"] == list(slugs)
    assert (mk["markets"], mk["fills"], mk["wallets_seen"], mk["skipped"]) == (4, 10, 2, 0)
    assert [(x["slug"], x["fills"], x["wallets"]) for x in mk["per_market"]] == \
        [(s, 3 if i < 2 else 2, 2 if i < 2 else 1) for i, s in enumerate(slugs)]
    assert mk["date_from"] < mk["date_to"] and mk["date_from"].startswith("2026-11")
    assert {r["wallet"] for r in doc["results"]} == {a.wallet, b.wallet}
    assert doc["info"]["sources"] == {"markets": 2} and doc["info"]["candidates"] == 2
    md = (out_dir / "screening_report.md").read_text(encoding="utf-8")
    assert "spread" in md and all(s in md for s in slugs) and mk["date_from"] in md


def test_market_sample_recent_keeps_the_old_way_of_taking_the_latest_markets(screen):
    a = FakeExchange("0x" + "a1" * 20)
    step = 300
    latest = (NOW // step) * step - 2 * step                         # 最近一个肯定已结束的回合
    m = a.market(1, f"btc-updown-5m-{latest}")
    a.trade(latest + 10, m, 0, "BUY", 100, "0.5")
    router = FakeRouter(a)
    code, doc, _ = screen(router, [], "--preset", "crypto5m", "--from-markets", "1", "--market-sample", "recent",
                          overrides="screen: {coins: [btc]}\n")
    mk = doc["info"]["markets"]
    assert mk["sample"] == "recent" and mk["market_slugs"] == [f"btc-updown-5m-{latest}"] and mk["fills"] == 1


def test_market_sample_defaults(tmp_path):
    cfg = load_config(env_file=tmp_path / "none.env", data_dir=tmp_path)
    assert cfg.get("screen.market_sample") == "recent"
    assert cfg.get("screen.presets.crypto5m.market_sample") == cfg.get("screen.presets.crypto15m.market_sample") == "spread"
    assert cfg.get("screen.market_sample_days") == 30
    assert cfg.get("screen.market_sample_coins") == ["btc", "eth", "sol", "xrp"]
    assert "market_sample" not in cfg.get("screen.presets.v2")


# ============================================================================ 报告
def test_report_has_four_sections_whose_counts_add_up_to_the_candidates(screen):
    """结果分四段：入选（全历史口径）、入选（近 30 天口径，两档各一张表）、不合格、未评估或待人工。
    四段各自计数，合计等于候选数；两种口径的入选名单分开列，不合并。"""
    def wallet(n: int) -> str:
        return "0x" + f"{n:02x}" * 20
    normal = FakeExchange(wallet(0xa1))
    tf_wallet(normal, LOW_WIN_HIGH_DD)                                       # 全历史口径入选，带两个风险标注
    big_full = FakeExchange(wallet(0xb2), tx_base=10 ** 6)
    tf_wallet(big_full, [6000] * 10, first_market=101)                       # 近期口径，不折算的一档
    big_pro = FakeExchange(wallet(0xc3), tx_base=2 * 10 ** 6)
    tf_wallet(big_pro, [800] * 10, first_market=201)                         # 近期口径，折算的一档
    big_last = FakeExchange(wallet(0xd4), tx_base=3 * 10 ** 6)
    tf_wallet(big_last, [700] * 10, first_market=301)                        # 排在 large_wallet_max 之后：没有评估
    poor = FakeExchange(wallet(0xe5), tx_base=4 * 10 ** 6)
    tf_wallet(poor, [600] * 10, first_market=401)                            # 盈利不足：不合格
    for ex in (big_full, big_pro, big_last):
        ex.stats_trade_count = LARGE
    unknown = wallet(0xf6)                                                   # 官方没有它的统计：不合格
    router = FakeRouter(normal, big_full, big_pro, big_last, poor)
    wallets = [normal.wallet, big_full.wallet, big_pro.wallet, big_last.wallet, poor.wallet, unknown]
    code, doc, out_dir = screen(router, wallets, "--preset", "crypto5m", overrides="screen: {large_wallet_max: 2}\n")
    res = by_wallet(doc)
    assert code == 0
    assert [res[w]["status"] for w in wallets] == ["selected", "selected", "selected", "needs_review", "rejected",
                                                   "rejected"]
    summary = doc["info"]["summary"]
    assert summary == {"candidates": 6, "selected_full_history": 1, "selected_recent": 2,
                       "selected_recent_full_threshold": 1, "selected_recent_prorated_threshold": 1,
                       "rejected": 2, "needs_review": 1}
    assert summary["selected_full_history"] + summary["selected_recent"] + summary["rejected"] + \
        summary["needs_review"] == summary["candidates"] == len(doc["results"])
    md = (out_dir / "screening_report.md").read_text(encoding="utf-8")
    heads = [ln for ln in md.splitlines() if ln.startswith("## ") or ln.startswith("### ")]
    for title in ("## 入选（全历史口径）：1 个", "## 入选（近 30 天口径）：2 个", "### full_threshold",
                  "### prorated_threshold", "## 不合格：2 个", "## 未评估或待人工：1 个"):
        assert any(h.startswith(title) for h in heads), (title, heads)
    assert "1 + 2 + 2 + 1 = 6" in md and "候选 6 个" in md                    # 四段之和等于候选数

    def section(title: str) -> str:
        start = md.index(title)
        nxt = md.find("\n## ", start + 1)
        return md[start:nxt if nxt > 0 else len(md)]
    full, recent = section("## 入选（全历史口径）"), section("## 入选（近 30 天口径）")
    assert normal.wallet in full and big_full.wallet not in full and big_pro.wallet not in full
    tier1 = recent[recent.index("### full_threshold"):recent.index("### prorated_threshold")]
    tier2 = recent[recent.index("### prorated_threshold"):]
    assert big_full.wallet in tier1 and big_pro.wallet not in tier1 and big_pro.wallet in tier2
    assert normal.wallet not in recent
    assert "50000 × 30 ÷ 365" in recent and "不读持仓" in recent and "互相印证" in recent
    assert poor.wallet in section("## 不合格") and unknown in section("## 不合格")
    assert big_last.wallet in section("## 未评估或待人工") and "large_wallet_not_evaluated" in section("## 未评估或待人工")
    # 开头：硬性条件、风险参考线、统计窗口、候选来源和数量、代码版本
    head = md[:md.index("## ")]
    from pm_data import __version__
    for text in ("硬性条件", "盈利 ≥ 50000", "日均成交", "风险参考线", "low_win_rate", "high_drawdown", "统计窗口",
                 "2025-12-14", "2026-12-14", "候选 6 个", "清单文件 6 个", f"pm-data {__version__}",
                 "- 标准（2026-12-25 确定）："):
        assert text in head, text
    # 入选钱包一行：盈利、两种胜率、两种回撤、两种日均成交、活跃天数、近 180 天和近 90 天盈利、风险标注、完整性
    header = next(ln for ln in full.splitlines() if ln.startswith("| 钱包"))
    for col in ("盈利", "胜率（按平仓）", "胜率（按市场）", "回撤（÷ 当时峰值）", "回撤（÷ 全程最高峰值）",
                "日均成交（÷ 有成交的天数）", "日均成交（÷ 日历天数）", "活跃天数", "近 180 天盈利", "近 90 天盈利",
                "风险等级", "风险标注", "数据完整性"):
        assert col in header, col
    row = next(ln for ln in full.splitlines() if normal.wallet in ln)
    for cell in ("60,390.00", "30.0%", "80.5%", "2.7%", "10.0", "low_win_rate", "high_drawdown", "high", "complete"):
        assert cell in row, (cell, row)
    # CSV：原因表带说明；入选名单按盈利从高到低
    with open(out_dir / "wallet_rejection_reasons.csv", encoding="utf-8", newline="") as fh:
        reasons = list(csv.DictReader(fh))
    assert {r["reason_code"] for r in reasons} == {"profit_below_min", "no_official_stats", "large_wallet_not_evaluated"}
    assert all("detail" in r for r in reasons)
    with open(out_dir / "profitable_wallets.csv", encoding="utf-8", newline="") as fh:
        top = list(csv.DictReader(fh))
    assert [r["wallet"] for r in top[:3]] == [normal.wallet, big_full.wallet, big_pro.wallet]
    assert [r["basis"] for r in top[:3]] == ["full_history", "recent_30d", "recent_30d"]


# ============================================================================ 报告里的三处提示
def test_shortfall_note_uses_the_configured_target_not_a_fixed_five(screen):
    """“合格的不足 N 个”里的 N 是 screen.target_selected（现在是 10），不是写死的 5。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    assert code == 0 and "合格的钱包 1 个，不足 10 个" in doc["info"]["note"]
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m", overrides="screen: {target_selected: 1}\n")
    assert code == 0 and "不足" not in (doc["info"].get("note") or "")


def test_note_about_unchecked_token_transfers_does_not_depend_on_the_explorer_key(screen, monkeypatch):
    """筛选从不查全部代币互转，有没有区块浏览器密钥都一样：有密钥时这句提示不能消失。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    monkeypatch.setenv("ETHERSCAN_API_KEY", "fake-key-for-tests-0000")
    code, doc, out_dir = screen(ex, [ex.wallet], "--preset", "crypto5m")
    note = doc["info"]["note"]
    assert code == 0 and "token_transfers_unchecked" in note and "没有 ETHERSCAN_API_KEY" not in note
    report = (out_dir / "screening_report.md").read_text(encoding="utf-8")
    assert "token_transfers_unchecked" in report and "没有 ETHERSCAN_API_KEY 时" not in report


def test_old_hard_condition_keys_in_a_short_preset_are_reported_as_ignored(screen):
    """短周期预设里的 min_win_rate、max_drawdown 已改名为风险参考线；自己的配置里还写着旧键时要说出来，不能悄悄忽略。"""
    ex = FakeExchange()
    tf_wallet(ex, LOW_WIN_HIGH_DD)
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m",
                          overrides="screen:\n  presets:\n    crypto5m: {min_win_rate: 0.6, max_drawdown: 0.2}\n")
    r = by_wallet(doc)[ex.wallet]
    note = doc["info"]["note"]
    assert code == 0 and r["status"] == "selected"                 # 旧键不起作用：胜率 30% 照样入选
    assert "min_win_rate" in note and "max_drawdown" in note and "不再是硬性条件" in note
    assert "risk_win_rate_below" in note and "risk_drawdown_above" in note
    code, doc, _ = screen(ex, [ex.wallet], "--preset", "crypto5m")
    assert "不再是硬性条件" not in (doc["info"].get("note") or "")

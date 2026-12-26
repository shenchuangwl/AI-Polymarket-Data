"""钱包筛选（pm-data screen）的回归测试：缺字段、结算、断点续跑和报告里的数。SYNTHETIC TEST FIXTURE（钱包、市场和金额都是编造的）。"""
from __future__ import annotations

import csv
import json
import os
import re
import signal
import threading
import time
from decimal import Decimal as D

import duckdb
import httpx
import pytest

from pm_data.config import load_config
from tests.fixtures.fakeapi import NOW, FakeExchange, FakeRouter
from tests.test_screening import BASE, DAY, LARGE, SHRINK, WARMUP, calls, profiles, spread_markets, tf_wallet
from tests.test_screening_review import (Answer, OfficialCurve, Run, interrupt_on, key_numbers,  # noqa: F401
                                         official_series, partial_lines, pm, recent_quick, section, three_wallets)

WINDOW_START = NOW - 30 * DAY            # 近期口径的窗口起点（运行时刻往前 30 天）
DETAIL_TABLES = {"feed_state": "wallet", "api_activity": "wallet", "api_trades": "wallet",
                 "fact_trades": "query_wallet", "fact_activity": "query_wallet", "ledger_full": "wallet",
                 "positions_event_driven": "wallet", "positions_event_driven_costed": "wallet",
                 "positions_snapshot_daily": "wallet"}


def big_wallet(pnls: list, byte: int = 0xa1, first_market: int = 1, **kw) -> FakeExchange:
    """一个超大钱包（官方成交笔数超过规模上限，走近期口径）：最近 30 天里 5 分钟市场的盈亏依次是 pnls。"""
    ex = FakeExchange("0x" + f"{byte:02x}" * 20, tx_base=byte * 10 ** 6)
    tf_wallet(ex, pnls, first_market=first_market, **kw)
    ex.stats_trade_count = LARGE
    return ex


def rows_left(data, wallet: str) -> dict[str, int]:
    """测试自己的数据库里，这个钱包在各张明细表里还剩多少行（只列不是 0 的）。"""
    con = duckdb.connect(str(data / "pm_data.duckdb"), read_only=True)
    try:
        n = {t: con.execute(f'SELECT COUNT(*) FROM {t} WHERE "{c}" = ?', [wallet]).fetchone()[0]
             for t, c in DETAIL_TABLES.items()}
    finally:
        con.close()
    return {t: k for t, k in n.items() if k}


# ============================================================================ 结果先落盘，清理可以安全重来
class MidPurge:
    """真实的 purge_wallet 执行期间，第一次轮到以 sql 开头的语句时出事（只一次）：exc 为 None 时给自己发一个真的
    SIGTERM，否则抛出 exc。before 在出事之前调用（拿来看当时磁盘上有什么）。"""

    def __init__(self, monkeypatch, sql: str, exc: Exception | None = None, before=None):
        import pm_data.screening as screening
        from pm_data.storage import Storage
        self.fired, inside = 0, [0]
        real_purge, real_execute = screening.purge_wallet, Storage.execute

        def purge(app, wallet, keep_raw):
            inside[0] += 1
            try:
                return real_purge(app, wallet, keep_raw)
            finally:
                inside[0] -= 1

        def execute(storage, statement, params=None):
            if inside[0] and not self.fired and statement.startswith(sql):
                self.fired = 1
                if before:
                    before(params[0])
                if exc is not None:
                    raise exc
                os.kill(os.getpid(), signal.SIGTERM)
            return real_execute(storage, statement, params)
        monkeypatch.setattr(screening, "purge_wallet", purge)
        monkeypatch.setattr(Storage, "execute", execute)


@pytest.fixture
def sigterm_guard():
    """筛选没有接管 SIGTERM 时，不让它把测试进程杀掉。"""
    def guard(signum, frame):
        raise AssertionError("SIGTERM was not handled by pm-data screen")
    before = signal.signal(signal.SIGTERM, guard)
    yield
    signal.signal(signal.SIGTERM, before)


@pytest.mark.parametrize("sql", ["DELETE FROM api_trades", "DELETE FROM fact_trades"])
def test_sigterm_in_the_middle_of_the_cleanup_then_resume_full_history(pm, monkeypatch, sigterm_guard, sql):
    """全历史口径：第一个算完的钱包清理到一半时收到 SIGTERM，再续跑。结论与一次跑完相同。
    原来结果要等清理做完才落盘，而清理先删明细、最后才删“已拉取完成”的记录：续跑时用半空的表重算，
    入选、盈利 72,000 的钱包变成不合格、盈利 0，而且没有任何出错标记。"""
    exs, router = three_wallets()
    wallets = [ex.wallet for ex in exs]
    whole = pm(router, wallets, "--preset", "crypto5m")
    accident = MidPurge(monkeypatch, sql)
    res = pm(router, wallets, "--preset", "crypto5m")
    assert res.code == 1 and accident.fired == 1
    c = wallets[2]
    assert res.results[c]["status"] == "selected" and D(res.results[c]["net_profit_realized_usdc"]) == D(72000)
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and key_numbers(again) == key_numbers(whole)
    assert rows_left(res.data, c) == {}                    # 上次没做完的清理，续跑时补做


@pytest.mark.parametrize("sql", ["DELETE FROM api_trades", "DELETE FROM fact_trades"])
def test_sigterm_in_the_middle_of_the_cleanup_then_resume_recent_window(pm, monkeypatch, sigterm_guard, sql):
    a, b = big_wallet([6000] * 10), big_wallet([800] * 10, 0xb2, first_market=101)
    router = FakeRouter(a, b)
    whole = pm(router, [a.wallet, b.wallet], "--preset", "crypto5m")
    assert [whole.results[x.wallet]["recent_tier"] for x in (a, b)] == ["full_threshold", "prorated_threshold"]
    accident = MidPurge(monkeypatch, sql)
    res = pm(router, [a.wallet, b.wallet], "--preset", "crypto5m")
    assert res.code == 1 and accident.fired == 1
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and key_numbers(again) == key_numbers(whole)
    assert again.results[a.wallet]["recent_tier"] == "full_threshold" and rows_left(res.data, a.wallet) == {}


def test_the_result_is_on_disk_before_the_cleanup_starts(pm, monkeypatch, tmp_path):
    """第二步算完先追加进 partial.jsonl（含核对“疑似同一人”要用的充值、提现交易），再删明细表。"""
    a = FakeExchange()
    tx = a.deposit(BASE - 100, 10_000_000)
    tf_wallet(a, [6000] * 10)
    data, seen = tmp_path / "order", []

    def look(wallet):
        path = next((data / "screening").glob("*/partial.jsonl"))
        seen.append(json.loads(path.read_text(encoding="utf-8").splitlines()[-1]))
    accident = MidPurge(monkeypatch, "DELETE FROM", RuntimeError("disk hiccup"), before=look)
    res = pm(a, [a.wallet], "--preset", "crypto5m", data=data)
    assert res.code == 0 and accident.fired == 1
    assert (seen[0]["stage"], seen[0]["wallet"], seen[0]["status"]) == ("full", a.wallet, "selected")
    assert seen[0]["result"]["_entity_txs"] == [tx]
    r = res.results[a.wallet]                               # 清理失败不影响结论，只记下来
    assert r["status"] == "selected" and r["cleanup_error"] == "RuntimeError: disk hiccup"


def test_resuming_does_not_delete_data_the_user_fetched_afterwards(pm, monkeypatch, tmp_path):
    """续跑时补做没做完的清理，只动这次筛选自己拉的数据：筛选之后又在同一个数据目录里单独拉了入选的钱包，那是使用者要的。
    运行编号精确到秒：紧接着就续跑、两条命令同号时也不能认错。"""
    from pm_data import cli
    real, run_ids = cli.App.__init__, iter(["20261214T000000Z", "20261214T000100Z", "20261214T000100Z"])

    def init(app, *args, **kw):
        real(app, *args, **kw)
        app.run_id = next(run_ids)
    monkeypatch.setattr(cli.App, "__init__", init)
    exs, router = three_wallets()
    wallets = [ex.wallet for ex in exs]
    res = pm(router, wallets, "--preset", "crypto5m", "--max-full", "1")
    c = wallets[2]
    assert res.results[c]["status"] == "selected" and rows_left(res.data, c) == {}
    assert cli.main(["--config", str(tmp_path / "test.yaml"), "--data-dir", str(res.data), "-q", "fetch", c]) == 0
    fetched = rows_left(res.data, c)
    assert fetched["api_activity"] == 50 and fetched["api_trades"] == 100
    again = pm(router, [], "--resume", res.out_dir.name, "--max-full", "2", data=res.data)
    assert again.code == 0 and again.results[wallets[1]]["status"] == "selected"
    assert rows_left(res.data, c) == fetched


@pytest.mark.parametrize("sql", ["DELETE FROM api_trades", "DELETE FROM fact_trades"])
def test_ordinary_error_in_the_cleanup_does_not_poison_a_new_run_in_the_same_data_dir(pm, monkeypatch, sql):
    """清理到一半抛普通异常：这一轮的结论是对的。两天之后在同一个数据目录新开一轮，结论也要与在空目录里一次跑完相同。
    原来新的一轮看到“已拉取完成”就只补两天的新数据，用半空的表把入选的钱包判成不合格。
    近期口径的钱包在旧窗口最初两天有成交：这些行不在新窗口里，留在库里会让两个成交接口配不上。"""
    a = FakeExchange()
    tf_wallet(a, [7200] * 10)
    b = big_wallet([600] * 10, 0xb2, first_market=101)
    tf_wallet(b, [50] * 4, base=WINDOW_START + 3600, per_day=4, first_market=151)
    router, wallets, later = FakeRouter(a, b), [a.wallet, b.wallet], NOW + 2 * DAY
    want = pm(router, wallets, "--preset", "crypto5m", now=later)
    assert [want.results[w]["status"] for w in wallets] == ["selected", "selected"]
    accident = MidPurge(monkeypatch, sql, RuntimeError("disk hiccup"))
    one = pm(router, wallets, "--preset", "crypto5m")
    assert one.code == 0 and accident.fired == 1 and [r["status"] for r in one.results.values()] == ["selected"] * 2
    accident.fired = 0                                      # 近期口径的那个钱包也清理到一半
    pm(router, [b.wallet], "--preset", "crypto5m", data=one.data)
    assert accident.fired == 1
    accident.fired = 1
    two = pm(router, wallets, "--preset", "crypto5m", data=one.data, now=later)
    assert two.code == 0 and len(list((one.data / "screening").iterdir())) == 3
    assert key_numbers(two) == key_numbers(want)


def test_a_data_dir_half_cleaned_by_an_older_version_is_fetched_again(pm):
    """旧版本先删明细、后删完成记录：库里可能留着“已拉取完成”而明细是空的。新的一轮要认出来，整个重拉。"""
    exs, router = three_wallets()
    big = big_wallet([6000] * 10, 0xd4, first_market=401)
    router = FakeRouter(*exs, big)
    wallets = [ex.wallet for ex in exs] + [big.wallet]
    one = pm(router, wallets, "--preset", "crypto5m", "--keep-raw")
    want, one_id = key_numbers(one), one.out_dir.name       # 先取出来：Run 总是读数据目录里最新的那一次
    con = duckdb.connect(str(one.data / "pm_data.duckdb"))
    for w in (wallets[0], big.wallet):
        con.execute("DELETE FROM api_activity WHERE wallet = ?", [w])
        con.execute("DELETE FROM api_trades WHERE wallet = ?", [w])
    con.close()
    two = pm(router, wallets, "--preset", "crypto5m", data=one.data)
    assert two.code == 0 and two.out_dir.name != one_id and key_numbers(two) == want


def test_fetch_mode_compares_the_stored_rows_with_what_the_feed_state_recorded(cfg, ex):
    """feed_state 里记着每个数据流入库了多少行（与明细同一个事务写入）：与明细表里实际的行数不同，就整个重拉。"""
    from types import SimpleNamespace

    from pm_data.screening import fetch_mode
    from tests.conftest import make_env
    tf_wallet(ex, [600] * 3)
    e = make_env(cfg, ex)
    app = SimpleNamespace(cfg=cfg, storage=e.storage, data=e.data)
    assert fetch_mode(app, ex.wallet) == "resume"           # 什么都没有：从头拉，不用先删
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, positions=False)
    assert fetch_mode(app, ex.wallet) == "resume"           # 完整：只补新增
    e.data.fetch_wallet(ex.wallet, "all", end=NOW + 60, positions=False)
    assert fetch_mode(app, ex.wallet) == "resume"
    e.storage.execute("DELETE FROM api_trades WHERE wallet = ? AND variant = 'taker'", [ex.wallet])
    assert fetch_mode(app, ex.wallet) == "force"            # 记着已完成，明细却少了
    e.data.fetch_wallet(ex.wallet, "all", "force", end=NOW, positions=False)
    assert fetch_mode(app, ex.wallet) == "resume"
    e.storage.execute("DELETE FROM feed_state WHERE wallet = ?", [ex.wallet])
    assert fetch_mode(app, ex.wallet) == "force"            # 没有完成记录，明细却还在：上一次清理只做了一半
    e.storage.close()


# ============================================================================ 近期口径：按回合归属
BUSY = {"buys": 9, "size": 90000}         # tf_wallet 的每个市场 10 笔成交：5 天 100 笔，再多几个交易日也过得了日均 10 笔


def five_min(start: int, coin: str = "btc") -> str:
    return f"{coin}-updown-5m-{start}"


@pytest.mark.parametrize("lead, offset", [(60, 366), (205, 519), (1117, 2089), (22 * 3600, 3600)])
def test_buys_made_before_the_window_belong_to_rounds_that_start_inside_it(pm, lead, offset):
    """涨跌市场在回合开始前约 24 小时就接受下单：窗口起点之前几分钟到几小时就能买到窗口里的回合。拉取往前多取 26 小时，
    这些买入都在账本里，市场照常计入。偏移取自真实的一轮：三个钱包因此被误标成 data_incomplete，其中两个本该入选。"""
    ex = big_wallet([600] * 10, **BUSY)
    start = WINDOW_START + offset
    m = ex.market(50, five_min(start))
    ex.trade(WINDOW_START - lead, m, 0, "BUY", 1000, "0.5")
    ex.trade(start + 100, m, 0, "SELL", 1000, "0.6")
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "selected" and r["reason_codes"] == [] and r["recent_tier"] == "prorated_threshold", r
    assert D(r["net_profit_realized_usdc"]) == D(6100) and r["fills_in_window"] == 102     # 窗口起点之前的那笔买入也算
    assert r["window_gap_markets"] == 0 and r["warmup_markets_excluded"] == 0 and r["integrity_status"] == "window"
    assert {int(q["start"]) for q in calls(ex, "/v2/activity")} == {WINDOW_START - WARMUP}
    assert {int(q["start"]) for q in calls(ex, "/v2/trades") if "start" in q} == {WINDOW_START - WARMUP}


def test_shares_split_before_the_window_are_the_cost_of_a_round_inside_it(pm):
    ex = big_wallet([600] * 10, **BUSY)
    start = WINDOW_START + 819
    m = ex.market(50, five_min(start))
    ex.split(WINDOW_START - 600, m, 1000)                       # 1,000 USDC 拆成两边各 1,000 份
    ex.trade(start + 50, m, 0, "SELL", 1000, "0.7")
    ex.trade(start + 60, m, 1, "SELL", 1000, "0.4")
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == D(6100) and r["window_gap_markets"] == 0, r


def test_rounds_that_started_before_the_window_are_left_out_completely(pm):
    """回合开始早于窗口起点的市场整个不计入：盈亏、笔数、活跃天数都不算，只记个数（不占报告的表格列）。"""
    ex = big_wallet([600] * 10, **BUSY)
    m = ex.market(50, five_min(WINDOW_START - 300))
    ex.trade(WINDOW_START - 200, m, 0, "BUY", 100000, "0.1")
    ex.trade(WINDOW_START + 20, m, 0, "SELL", 100000, "0.9")    # 窗口里才卖出：账面上赚 80,000
    m = ex.market(51, five_min(WINDOW_START - 7200))
    ex.trade(WINDOW_START - 7100, m, 0, "BUY", 100000, "0.9")
    ex.trade(WINDOW_START - 7000, m, 0, "SELL", 100000, "0.1")  # 买卖都在预热期里：亏 80,000
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == D(6000), r
    assert (r["fills_in_window"], r["active_days"], r["markets_in_window"]) == (100, 5, 10)
    assert r["warmup_markets_excluded"] == 2 and r["window_gap_markets"] == 0 and "boundary_positions" not in r
    row = profiles(res.out_dir)[ex.wallet]
    assert row["warmup_markets_excluded"] == "2" and "boundary_positions" not in row
    recent = section(res.report, "## 入选（近 30 天口径）")
    assert "回合开始早于窗口起点的市场整个不计入" in recent and "合计 2 个" in recent
    header = next(ln for ln in recent.splitlines() if ln.startswith("| 钱包"))
    assert "窗口前" not in header and "窗口之前买入" not in res.report


def test_the_window_is_defined_by_the_start_time_of_the_round(pm):
    """恰好在窗口起点开始的回合计入，早 1 秒的不计入；离数据截止不到 15 分钟的算没走完，运行时刻才开始的算窗口之后的，都不计入，哪怕
    买进又卖出、已经赚到了（窗口末尾的界线见 test_screening_metrics.py）。"""
    ex = big_wallet([600] * 10, **BUSY)
    for i, (start, pnl) in enumerate(((WINDOW_START, 1), (WINDOW_START - 1, 10), (NOW - 3600, 100), (NOW - 900, 500),
                                      (NOW, 1000))):
        m = ex.market(50 + i, five_min(start))
        at = start + 10 if start < NOW else NOW - 3000                     # 最后一个：回合开始之前就买进又卖出
        ex.trade(at, m, 0, "BUY", 100000, "0.5")
        ex.trade(at + 4, m, 0, "SELL", 100000, D("0.5") + D(pnl) / 100000)
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert D(r["net_profit_realized_usdc"]) == D(6101) and r["fills_in_window"] == 104, r
    assert r["markets_in_window"] == 12 and r["warmup_markets_excluded"] == 1 and r["unsettled_markets_excluded"] == 1
    assert r["after_window_markets_excluded"] == 1


def test_a_gap_in_the_first_hours_of_the_window_is_a_data_problem_too(pm):
    """窗口头 24 小时里的回合缺了买入：买入本该在预热期或窗口里，没有就是接口漏了，不能当成窗口之前的仓位剔除。"""
    ex = big_wallet([600] * 10)
    start = WINDOW_START + 1800
    m = ex.market(50, five_min(start))
    ex.trade(WINDOW_START - 300, m, 0, "BUY", 100000, "0.5", in_api=False)
    ex.trade(start + 100, m, 0, "SELL", 100000, "0.45")
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"] and r["window_gap_markets"] == 1, r
    detail = r["reason_detail"]
    assert "1 个" in detail and "卖出或赎回多于买入" in detail and five_min(start) in detail
    assert "窗口之前" not in detail and "窗口起点" not in detail


def test_warmup_trades_do_not_count_towards_recent_max_fills(pm):
    """没有官方预估、边拉边数时：预热期里的成交只是拿来补成本的，不算进 screen.recent_max_fills。"""
    ex = big_wallet([600] * 10)                                  # 窗口里 50 笔
    m = ex.market(50, five_min(WINDOW_START - 7200))
    for i in range(30):
        ex.trade(WINDOW_START - 7000 + 2 * i, m, 0, "BUY", 1, "0.5")
    curve = OfficialCurve(ex, lambda points: points[-18:])       # 官方曲线太短：没有预估
    r = pm(curve, [ex.wallet], "--preset", "crypto5m", overrides="screen: {recent_max_fills: 60}\n").results[ex.wallet]
    assert r["status"] == "selected" and r["fills_in_window"] == 50 and r["recent_days"] == 30, r
    r = pm(curve, [ex.wallet], "--preset", "crypto5m", overrides="screen: {recent_max_fills: 49}\n").results[ex.wallet]
    assert r["reason_codes"] == ["too_large_even_for_recent_window"], r


@pytest.mark.parametrize("page_size, deep", [(10, 20), (5, 10)])
def test_rows_fetched_again_by_a_new_query_are_counted_once(pm, page_size, deep):
    """边拉边数时，翻得太深的页换成新的查询，没到齐的那一秒会重新取回来：不能数两遍，把正好 50 笔的窗口说成超过 50 笔。"""
    ex = big_wallet([600] * 10)
    curve = OfficialCurve(ex, lambda points: points[-18:])
    ex.feed_deep = deep
    for limit, reasons in ((50, []), (49, ["too_large_even_for_recent_window"])):
        conf = f"screen: {{recent_max_fills: {limit}}}\napis: {{data: {{page_size: {page_size}}}}}\n"
        r = pm(curve, [ex.wallet], "--preset", "crypto5m", overrides=conf).results[ex.wallet]
        assert r["reason_codes"] == reasons, r


def test_a_settlement_after_the_data_cutoff_still_counts(pm):
    """数据截止在运行时刻之前 10 分钟。截止之前就走完、截止之后才结算的回合，结算结果已经知道：输掉的那笔要算进去。"""
    from pm_data.clean import iso
    ex = big_wallet([600] * 10)
    m = ex.market(50, five_min(NOW - 1800), prices=("0", "1"), closedTime=iso(NOW - 390) + "+00")
    ex.trade(NOW - 1790, m, 0, "BUY", 1000, "0.5")               # 输了，从不赎回
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert D(r["net_profit_realized_usdc"]) == D(5500) and r["fills_in_window"] == 51 and r["closings"] == 11, r


def test_calendar_days_run_from_the_first_trade_inside_the_window(pm):
    """日均成交（÷ 日历天数）的分母：窗口里第一笔到最后一笔。前一天为窗口里的回合提前买入的那一笔计入笔数，但不把日历天数
    拉长到窗口之外，那天也不算活跃天数。"""
    ex = big_wallet([600] * 10)
    start = WINDOW_START + 500
    m = ex.market(50, five_min(start))
    ex.trade(WINDOW_START - 22 * 3600, m, 0, "BUY", 1000, "0.5")
    ex.trade(start + 100, m, 0, "SELL", 1000, "0.6")
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    last = BASE + 4 * DAY + 3600 + 200
    assert r["calendar_days"] == last // DAY - (start + 100) // DAY + 1 and r["active_days"] == 6, r
    assert r["daily_trades"] == 52 / 6 and r["daily_trades_calendar"] == 52 / r["calendar_days"]


# ============================================================================ 不再自作主张缩短窗口、截取钱包
def test_defaults_evaluate_every_large_wallet_on_the_full_30_days(tmp_path):
    cfg = load_config(env_file=tmp_path / "none.env", data_dir=tmp_path)
    assert cfg.get("screen.recent_shrink_days") == [] and cfg.get("screen.recent_max_fills") == 1500000
    assert cfg.get("screen.large_wallet_max") == 0 and cfg.get("screen.large_wallet_recent_days") == 30
    assert cfg.get("screen.recent_warmup_hours") == 26 and cfg.get("screen.recent_series_grace_hours") == 84
    assert cfg.get("screen.boundary_grace_seconds") is None                    # 从没发布过的那套判定删掉了


def busy_series(per_day: int) -> list[dict]:
    """官方每日曲线，每天成交 per_day 笔。"""
    points = official_series()
    for i, p in enumerate(points):
        p["trade_count"] = 600000 + i * per_day
    return points


def test_the_window_is_not_shortened_by_default(recent_quick):
    """近 30 天 144 万笔：原来会缩到 14 天或 7 天，或者因为 7 天也超过 20 万笔而不评估；现在照样按满 30 天评估。"""
    r = recent_quick(busy_series(48000))
    assert r["status"] == "passed_quick_recent" and r["recent_days"] == 30 and r["official_recent_fills"] == 1440000
    assert r["official_fills_by_window"] == {30: 1440000}
    r = recent_quick(busy_series(51000))                         # 153 万笔：超过防止失控的上限
    assert r["status"] == "needs_review" and r["reason_codes"] == ["too_large_even_for_recent_window"]
    assert "未评估，不是不合格" in r["reason_detail"] and "1,530,000" in r["reason_detail"]


def test_wallets_on_a_shortened_window_get_their_own_section_and_count(pm):
    """使用者自己开了缩短：缩短了的钱包单独成表，表名写明实际天数，不和满 30 天的混在一起计数；官方笔数列的是对应的窗口。"""
    a = big_wallet([600] * 10)                                                       # 30 天 50 笔
    b = big_wallet([4500] * 5, 0xb2, first_market=101, buys=9, per_day=1, size=90000)      # 20–16 天前 50 笔
    tf_wallet(b, [4500] * 5, buys=9, per_day=1, size=90000, base=BASE + 10 * DAY, first_market=106)   # 10–6 天前 50 笔
    res = pm(FakeRouter(a, b), [a.wallet, b.wallet], "--preset", "crypto5m",
             overrides=SHRINK)
    ra, rb = res.results[a.wallet], res.results[b.wallet]
    assert (ra["recent_days"], rb["recent_days"]) == (30, 14) and rb["status"] == ra["status"] == "selected"
    sm = res.doc["info"]["summary"]
    assert (sm["selected_recent"], sm["selected_recent_shortened"], sm["candidates"]) == (1, 1, 2)
    assert sm["selected_recent_full_threshold"] + sm["selected_recent_prorated_threshold"] == 1
    assert ra["rank_by_profit"] == ra["rank_by_risk"] == rb["rank_by_profit"] == rb["rank_by_risk"] == 1     # 各排各的
    full = section(res.report, "## 入选（近 30 天口径）：1 个")
    short = section(res.report, "## 入选（窗口缩短，不满 30 天）：1 个")
    assert a.wallet in full and b.wallet not in full and b.wallet in short and a.wallet not in short
    assert "### 实际窗口 14 天：1 个" in short and "0 + 1 + 1 + 0 + 0 = 2" in res.report
    head = next(ln for ln in short.splitlines() if ln.startswith("| 钱包"))
    row = next(ln for ln in short.splitlines() if b.wallet in ln)
    assert "官方最近 14 天成交（全部市场）" in head and "30 天" not in head and row.rstrip(" |").endswith("| 50")
    csv_row = profiles(res.out_dir)
    assert (csv_row[b.wallet]["official_window_fills"], csv_row[b.wallet]["official_recent_fills"]) == ("50", "100")
    assert (csv_row[a.wallet]["official_window_fills"], csv_row[a.wallet]["official_recent_fills"]) == ("50", "50")


def test_official_recent_columns_say_which_days_and_which_markets_they_cover(pm):
    a = big_wallet([600] * 10)
    res = pm(a, [a.wallet], "--preset", "crypto5m")
    recent = section(res.report, "## 入选（近 30 天口径）")
    head = next(ln for ln in recent.splitlines() if ln.startswith("| 钱包"))
    assert "官方最近 30 天盈亏（全部市场）" in head and "官方最近 30 天成交（全部市场）" in head
    assert "窗口缩短，不满" not in res.report                                   # 没有缩短的钱包就没有这一段


def test_every_large_wallet_is_evaluated_unless_a_limit_is_set(pm):
    """screen.large_wallet_max 默认 0 = 不限。设了上限时按官方近期盈亏从高到低截取；官方数字用不了的不参与截取，总是评估。"""
    strong = big_wallet([6000] * 10, 0xb2, first_market=101)     # 5 分钟市场赚 60,000，但官方曲线太短，近期盈亏留空
    mid, weak = big_wallet([2] * 10, 0xc3, first_market=201), big_wallet([1] * 10, 0xd4, first_market=301)
    router, wallets = FakeRouter(strong, mid, weak), [strong.wallet, mid.wallet, weak.wallet]

    class Curve:
        def handler(self, request):
            resp = router.handler(request)
            if request.url.path == "/v2/user-pnl" and dict(request.url.params).get("user") == strong.wallet:
                body = json.loads(resp.content)
                body["data"]["points"] = body["data"]["points"][-18:]
                return httpx.Response(200, json=body)
            return resp
    r = pm(Curve(), wallets, "--preset", "crypto5m").results
    assert [r[w]["stage"] for w in wallets] == ["window"] * 3
    res = pm(Curve(), wallets, "--preset", "crypto5m", overrides="screen: {large_wallet_max: 1}\n")
    r = res.results
    assert r[strong.wallet]["status"] == "selected" and r[mid.wallet]["stage"] == "window"
    assert r[weak.wallet]["reason_codes"] == ["large_wallet_not_evaluated"]
    assert "第 2 位" in r[weak.wallet]["reason_detail"] and "未评估，不是不合格" in r[weak.wallet]["reason_detail"]


def test_a_wallet_cut_off_by_the_limit_keeps_its_earlier_note(pm, monkeypatch):
    import pm_data.screening as screening
    a, b = big_wallet([600] * 10), big_wallet([500] * 10, 0xb2, first_market=101)
    real = screening.quick_screen

    def noted(app, wallet, *rest):
        r = real(app, wallet, *rest)
        r["reason_detail"] = "原来的说明"
        return r
    monkeypatch.setattr(screening, "quick_screen", noted)
    r = pm(FakeRouter(a, b), [a.wallet, b.wallet], "--preset", "crypto5m",
           overrides="screen: {large_wallet_max: 1}\n").results[b.wallet]
    assert r["reason_codes"] == ["large_wallet_not_evaluated"] and r["reason_detail"].startswith("原来的说明；")


# ============================================================================ 官方每日曲线从哪一刻开始
def test_a_series_that_misses_the_first_days_cannot_prove_there_were_no_trades(recent_quick):
    """第一个点比窗口起点晚 36 小时以上时，开头那几天官方点看不到：首尾笔数差是 0 也不能判“近期没有成交”。"""
    points = official_series()
    for p in points:
        p["trade_count"] = 600000
    points[0]["timestamp"] = WINDOW_START + 36 * 3600
    del points[1]
    assert recent_quick(points)["reason_codes"] == ["no_trades_in_recent_window"]
    points[0]["timestamp"] += 1
    r = recent_quick(points)
    assert r["status"] == "passed_quick_recent" and r["reason_codes"] == [] and r["recent_days"] == 30, r
    assert r["recent_fills_unknown"] is True and r.get("official_recent_fills") is None
    assert r["risk_notes"][0].startswith("official_recent_series_short") and "36" in r["risk_notes"][0]


def test_a_wallet_that_only_traded_in_the_days_the_series_misses_is_still_evaluated(pm):
    ex = big_wallet([6000] * 10, base=WINDOW_START + 3600, per_day=10)          # 成交都在窗口最初 10 小时里
    res = pm(OfficialCurve(ex, lambda points: points[2:]), [ex.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == D(60000) and r["stage"] == "window", r


# ============================================================================ Gamma 查不到元数据的市场
class NoMetadata:
    """假交易所外面包一层：Gamma 按条件编号查 hidden 里的市场时查不到（真实日志里每个钱包有 1–11 个这样的市场）。"""

    def __init__(self, inner, hidden: set[str]):
        self.inner, self.hidden = inner, hidden

    def handler(self, request: httpx.Request) -> httpx.Response:
        resp = self.inner.handler(request)
        if request.url.path == "/markets":
            return httpx.Response(200, json=[m for m in json.loads(resp.content) if m["conditionId"] not in self.hidden])
        return resp


@pytest.mark.parametrize("large", [False, True])
def test_a_market_without_gamma_metadata_counts_for_profit_as_well_as_for_fills(pm, large):
    """Gamma 查不到的市场，成交接口自己带着 slug：盈亏和笔数都用它认，口径一致。原来平仓记录的 slug 是空的，
    这个市场亏的 13,000 不算进盈利，而它的成交笔数照算。"""
    ex = FakeExchange()
    markets = tf_wallet(ex, [7000] * 10 + [-13000], **BUSY)                      # 回撤 18.6%，低于参考线：没有任何标注
    if large:
        ex.stats_trade_count = LARGE
    r = pm(NoMetadata(ex, {markets[-1]}), [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "selected" and r["fills_in_window"] == 110, r
    assert D(r["net_profit_realized_usdc"]) == D(57000) and r["markets_in_window"] == 11 and r["closings"] == 11
    assert r["markets_without_slug"] == 0 and r["risk_notes"] == [] and not r.get("reason_detail")


@pytest.mark.parametrize("large", [False, True])
def test_a_market_that_nobody_gives_a_slug_for_is_counted_and_mentioned(pm, large):
    """Gamma、成交接口、官方持仓都没有 slug：认不出是哪种周期的市场，盈亏和笔数都不计入，个数写进说明。"""
    ex = FakeExchange()
    markets = tf_wallet(ex, [7000] * 10 + [-15000], **BUSY)
    if large:
        ex.stats_trade_count = LARGE
    for row in ex.trades + ex.activity:
        if row["condition_id"] == markets[-1]:
            row["slug"] = ""
    held = ex.official_positions
    ex.official_positions = lambda: [{**p, "slug": "", "event_slug": ""} if p["condition_id"] == markets[-1] else p for p in held()]
    res = pm(NoMetadata(ex, {markets[-1]}), [ex.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert r["status"] == "selected" and r["fills_in_window"] == 100 and D(r["net_profit_realized_usdc"]) == D(70000), r
    assert r["markets_without_slug"] == 1 and "1 个市场" in r["reason_detail"] and "都没有 slug" in r["reason_detail"]
    assert r["risk_flags"] == [] and r["reason_detail"] in res.report            # 只是说明，不算风险标注


def test_unredeemed_shares_in_a_market_without_metadata_are_mentioned(pm):
    """Gamma 查不到的市场里还有没赎回的份额：结算结果不知道，这部分盈亏没法算，要写明，不能悄悄漏掉。"""
    ex = big_wallet([6000] * 10)
    start = BASE + 2 * DAY + 7200
    m = ex.market(50, five_min(start), prices=("0", "1"))
    ex.trade(start + 10, m, 0, "BUY", 1000, "0.5")               # 输了，从不赎回；没有元数据就不知道输赢
    early = ex.market(51, five_min(WINDOW_START - 600), prices=("0", "1"))
    ex.trade(WINDOW_START - 500, early, 0, "BUY", 1000, "0.5")   # 回合开始得更早，本来就不计入：不提它
    r = pm(NoMetadata(ex, {m, early}), [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "selected" and r["fills_in_window"] == 51 and D(r["net_profit_realized_usdc"]) == D(60000), r
    assert "1 个 5m 市场" in r["reason_detail"] and "没赎回的份额" in r["reason_detail"]


# ============================================================================ 大钱包的平仓记录怎样读
def test_closings_are_read_in_the_same_order_as_sort_closings(cfg):
    """平仓记录按天分段从库里读、由数据库排序（一次全读进来，百万笔的钱包要占 1 GB 上下的内存）。同一秒里有很多次平仓、
    结算那一行没有交易哈希时，先后也要与 metrics.sort_closings 完全相同：回撤取决于先后。"""
    import random
    from types import SimpleNamespace

    from pm_data.metrics import closing_metrics
    from pm_data.screening import read_closings
    from pm_data.storage import Storage
    rng, w = random.Random(7), "0x" + "a1" * 20
    st = Storage(cfg)
    rows = [{"wallet": w, "ts": BASE + rng.choice([0, 1, 86399, 86400, 86401, 3 * DAY]) + rng.randrange(3),
             "tx_hash": rng.choice([None, "0x01", "0x02", "0xff"]), "condition_id": rng.choice(["0xa", "0xb", "0xc"]),
             "kind": rng.choice(["SELL", "REDEEM", "SETTLE", "MERGE"]), "pnl_fifo": D(rng.randrange(-900, 1000)),
             "pnl_avg": D(1), "qty": D(rng.randrange(1, 5)), "slug": "x"} for _ in range(400)]
    st.insert_rows("closings", rows)
    app = SimpleNamespace(cfg=cfg, storage=st)
    for markets in (None, {"0xa", "0xc"}):
        want = closing_metrics([r for r in rows if markets is None or r["condition_id"] in markets], D(1000))
        got = closing_metrics(read_closings(app, w, BASE, BASE + 9 * DAY, markets), D(1000), presorted=True)
        assert got == want and want["max_drawdown_usdc"] > 0
    assert len(read_closings(app, w, BASE + 1, BASE + DAY, None)) == sum(1 for r in rows if BASE < r["ts"] <= BASE + DAY)
    st.close()


# ============================================================================ 为什么停下来：达到上限的要写明
def leaderboard(*exs: FakeExchange) -> FakeRouter:
    """发现式筛选：候选来自排行榜。target_selected、full_history_max_wallets 只在这时起作用。"""
    router = FakeRouter(*exs)
    router.leaderboard_rows["month"] = [{"user_id": ex.wallet} for ex in exs]
    return router


def head_of(report: str) -> str:
    return report[:report.index("## ")]


@pytest.mark.parametrize("args, overrides, why", [
    ([], "screen: {target_selected: 1}\n", "入选达到 1 个（screen.target_selected）后停止"),
    ([], "screen: {full_history_max_wallets: 1}\n", "拉全量达到 1 个（screen.full_history_max_wallets）后停止"),
    (["--max-full", "1"], "", "拉全量达到 1 个（--max-full）后停止")])
def test_the_report_says_why_it_stopped_and_lists_who_was_not_evaluated(pm, args, overrides, why):
    """达到上限就不再拉全量：“入选 1 个”是上限，不是总数。结果行和“未评估”一段都写明，并列出没评估的钱包的官方盈利。
    真实的一轮里入选满 10 个就停了，另有 5 个官方盈利都高于 50,000 的没有评估，报告里看不出来。"""
    exs, _ = three_wallets()
    a, b, c = [ex.wallet for ex in exs]                          # 快速筛里的官方盈利：60,000、66,000、72,000
    res = pm(leaderboard(*exs), [], "--preset", "crypto5m", "--leaderboard", *args, overrides=overrides)
    assert res.code == 0 and res.results[c]["status"] == "selected"
    said = f"{why}，另有 2 个通过快速筛的没有评估"
    line = next(ln for ln in head_of(res.report).splitlines() if ln.startswith("- 结果："))
    review = section(res.report, "## 未评估或待人工")
    before_table = review[:review.index("| 钱包")]
    assert said in line and said in before_table and said in res.out
    assert before_table.index(b) < before_table.index(a)         # 官方盈利从高到低
    assert "66,000.00" in before_table and "60,000.00" in before_table and "未评估，不是不合格" in before_table
    for w in (a, b):
        r = res.results[w]
        assert r["status"] == "needs_review" and r["reason_codes"] == ["full_history_not_run"]
        assert why in r["reason_detail"] and "未评估，不是不合格" in r["reason_detail"]


def test_zero_means_no_limit_for_the_full_history_step(pm):
    exs, _ = three_wallets()
    res = pm(leaderboard(*exs), [], "--preset", "crypto5m", "--leaderboard",
             overrides="screen: {target_selected: 0, full_history_max_wallets: 0}\n")
    assert res.code == 0 and [r["status"] for r in res.results.values()] == ["selected"] * 3
    assert "后停止" not in res.report and "没有评估" not in head_of(res.report) and "不足 0 个" not in res.report
    # 恰好用完、没有人被落下：不说“停止”
    res = pm(leaderboard(*exs), [], "--preset", "crypto5m", "--leaderboard", overrides="screen: {target_selected: 3}\n")
    assert [r["status"] for r in res.results.values()] == ["selected"] * 3 and "后停止" not in res.report


def test_the_rest_can_be_evaluated_later_by_raising_the_limit_and_resuming(pm):
    exs, _ = three_wallets()
    router = leaderboard(*exs)
    res = pm(router, [], "--preset", "crypto5m", "--leaderboard", overrides="screen: {target_selected: 1}\n")
    assert "另有 2 个" in res.report
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides="screen: {target_selected: 0}\n")
    assert again.code == 0, again.err                            # 只改“做多少”，不影响已有的判定：不拦
    assert [r["status"] for r in again.results.values()] == ["selected"] * 3 and "后停止" not in again.report


def test_max_full_zero_still_means_quick_screen_only(pm):
    exs, router = three_wallets()
    res = pm(router, [ex.wallet for ex in exs], "--preset", "crypto5m", "--max-full", "0")
    assert res.code == 0 and all(r["reason_codes"] == ["full_history_not_run"] for r in res.results.values())
    assert "另有 3 个通过快速筛的没有评估" in head_of(res.report)


def test_the_result_line_mentions_large_wallets_left_out_by_the_limit(pm):
    a, b = big_wallet([600] * 10), big_wallet([500] * 10, 0xb2, first_market=101)
    res = pm(FakeRouter(a, b), [a.wallet, b.wallet], "--preset", "crypto5m", overrides="screen: {large_wallet_max: 1}\n")
    said = "超大钱包按官方近期盈亏取前 1 个（screen.large_wallet_max），另有 1 个没有评估"
    assert said in head_of(res.report) and said in section(res.report, "## 未评估或待人工")


# ============================================================================ 风险参考线、入选名单的先后和名次
def test_the_risk_lines_are_sixty_and_twenty_percent(cfg):
    """参考线：胜率低于 60%、两种回撤任一高于 20%。正好在线上的不标。活跃天数不再标注。"""
    from pm_data.screening import risk_assessment, risk_lines_text
    for name in ("crypto5m", "crypto15m"):
        preset = cfg.get(f"screen.presets.{name}")

        def flags(**kw) -> list[str]:
            r = {"win_rate": 0.9, "max_drawdown_pct": 0.1, "max_drawdown_pct_of_max_peak": 0.1, "active_days": 21, **kw}
            return risk_assessment(preset, r, None)[0]
        assert flags(win_rate=0.60, max_drawdown_pct=0.20, max_drawdown_pct_of_max_peak=0.20) == []
        assert flags(win_rate=0.599) == ["low_win_rate"]
        assert flags(max_drawdown_pct=0.201) == flags(max_drawdown_pct_of_max_peak=0.201) == ["high_drawdown"]
        assert flags(active_days=1) == []
        text = risk_lines_text(preset)
        assert "60%" in text and "20%" in text and "few_active_days" not in text, text


def test_selected_wallets_are_listed_by_profit_and_ranked_in_two_ways(pm):
    """入选名单按盈利从高到低排，风险等级是单独一列。两份 CSV 另有两列名次：rank_by_profit 按盈利；rank_by_risk 先按风险等级
    （low、medium、high），同级再按盈利。两种口径、两档各自从 1 排起；没有入选的留空。"""
    def wallet(byte: int, pnls: list, large: bool = False) -> FakeExchange:
        ex = FakeExchange("0x" + f"{byte:02x}" * 20, tx_base=byte * 10 ** 6)
        tf_wallet(ex, pnls, first_market=byte * 100)
        if large:
            ex.stats_trade_count = LARGE
        return ex
    rough, half = [2000] + [-230] * 7 + [60000, 60000], [18000, -10] * 5      # 两个标注（high）；胜率 50%，一个标注（medium）
    full = [wallet(0xa1, rough), wallet(0xb2, half), wallet(0xd4, [6000] * 10), wallet(0xc3, [5500] * 10)]
    tier1 = [wallet(0xe5, rough, True), wallet(0xe7, [5400] * 10, True), wallet(0xe6, [5200] * 10, True)]
    tier2 = [wallet(0xe8, [1600, -20] * 5, True), wallet(0xe9, [600] * 10, True)]
    poor = wallet(0xf1, [100] * 10)
    exs = full + tier1 + tier2 + [poor]
    res = pm(FakeRouter(*exs), sorted(ex.wallet for ex in exs), "--preset", "crypto5m")
    r = res.results
    assert [r[ex.wallet].get("risk_level") for ex in exs] == ["high", "medium", "low", "low", "high", "low", "low", "medium",
                                                          "low", None]
    with open(res.out_dir / "profitable_wallets.csv", encoding="utf-8", newline="") as fh:
        top = list(csv.DictReader(fh))
    assert [row["wallet"] for row in top] == [ex.wallet for ex in exs]       # 上面各组本来就是按盈利从高到低写的
    ranks = [("1", "4"), ("2", "3"), ("3", "1"), ("4", "2"), ("1", "3"), ("2", "1"), ("3", "2"), ("1", "2"), ("2", "1"),
             ("", "")]
    assert [(row["rank_by_profit"], row["rank_by_risk"]) for row in top] == ranks
    prof = profiles(res.out_dir)
    assert [(prof[ex.wallet]["rank_by_profit"], prof[ex.wallet]["rank_by_risk"]) for ex in exs] == ranks

    def order(text: str, group: list[FakeExchange]) -> list[str]:
        return sorted((ex.wallet for ex in group), key=text.index)
    sec_full, sec_recent = section(res.report, "## 入选（全历史口径）"), section(res.report, "## 入选（近 30 天口径）")
    assert order(sec_full, full[::-1]) == [ex.wallet for ex in full]
    assert order(sec_recent, (tier1 + tier2)[::-1]) == [ex.wallet for ex in tier1 + tier2]
    assert "按盈利从高到低" in sec_full and "按盈利从高到低" in sec_recent and "rank_by_risk" in sec_full
    assert "先按风险等级排" not in res.report


def test_the_report_opens_with_the_conditions_their_source_and_how_the_numbers_were_read(pm):
    """报告开头：三条硬性条件和它们的数值、近期快速筛淘汰哪两种、风险参考线、标准的日期，以及“90 多笔、250 多笔”“大于 20 个活跃天”
    各取了什么数。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    for preset, tf, per_day in (("crypto5m", "5m", 250), ("crypto15m", "15m", 90)):
        head = head_of(pm(ex, [ex.wallet], "--preset", preset, small=False).report)
        assert (f"- 硬性条件（不达标就淘汰）：{tf} 涨跌市场窗口内盈利 ≥ 50000；日均成交（成交笔数 ÷ 有成交的天数）≥ {per_day}；"
                f"活跃天数（有成交的 UTC 日数）> 20") in head
        recent = next(x for x in head.splitlines() if x.startswith("- 成交超过 500,000 笔的钱包"))
        assert f"≥ {per_day}；活跃天数（窗口里有成交的 UTC 日数）> 20" in recent and "两种" in recent
        assert "没有成交" in recent and "把可能有成交的日子都算上，活跃天数最多也不超过 20 天的" in recent and "只用来排序" in recent
        assert "胜率低于 60% 标 low_win_rate" in head and "高于 20% 标 high_drawdown" in head
        source = next(x for x in head.splitlines() if x.startswith("- 标准（2026-12-25 确定）："))
        for said in ("盈利、交易频率和活跃天数", "都不淘汰", "取 90 和 250 作下限", "96 和 288", "取 > 20"):
            assert said in source, (said, source)


def test_every_row_in_the_report_has_as_many_cells_as_its_header(pm):
    """三条可以同时没达到，一行里就有好几个原因代码：代码之间用竖线分开的话，Markdown 表格会多出几列。"""
    poor, good, large = (FakeExchange("0x" + b * 20, tx_base=i * 10 ** 6) for i, b in enumerate(("a1", "b2", "c3")))
    tf_wallet(poor, [-6000] * 10)
    tf_wallet(good, [6000] * 10, first_market=101)
    tf_wallet(large, [6000] * 10, first_market=201)
    large.stats_trade_count = LARGE
    exs = [poor, good, large]
    for small, tables in ((True, 3), (False, 1)):                 # 两种口径的入选、不合格各一张表；默认条件下全部不合格
        res = pm(FakeRouter(*exs), [ex.wallet for ex in exs], "--preset", "crypto5m", small=small)
        cells = None
        for line in res.report.splitlines():
            if not line.startswith("|"):
                cells = None
                continue
            n = len(re.findall(r"(?<!\\)\|", line))
            assert cells in (None, n), line
            tables -= cells is None
            cells = n
        assert tables == 0
    codes = ["too_few_trades", "profit_below_min", "active_days_not_over_min"]
    assert res.results[poor.wallet]["reason_codes"] == codes
    assert "、".join(codes) in section(res.report, "## 不合格")


def test_when_too_few_wallets_qualify_the_note_points_to_the_rejected_section(pm):
    """合格的不够时照实写个数，不把差一点的单独列出来；每个钱包差在哪一条，看“不合格”一段（按盈利从高到低）。"""
    good, near, poor = (FakeExchange("0x" + b * 20, tx_base=i * 10 ** 6) for i, b in enumerate(("a1", "b2", "c3")))
    tf_wallet(good, [6000] * 10)
    tf_wallet(poor, [-6000] * 10, first_market=101)
    tf_wallet(near, [4900] * 10, first_market=201)
    res = pm(FakeRouter(good, near, poor), [ex.wallet for ex in (good, near, poor)], "--preset", "crypto5m")
    note = res.doc["info"]["note"]
    assert "合格的钱包 1 个，不足 10 个" in note and "“不合格”一段" in note and "最接近" not in res.report
    rejected = section(res.report, "## 不合格")
    assert rejected.index(near.wallet) < rejected.index(poor.wallet) and "按盈利从高到低" in rejected


# ============================================================================ 候选范围：成交额前多少名
@pytest.fixture
def crowd():
    """4 个回合里 5 个钱包在成交，成交额依次是 500、400、300、200、100（地址的先后正好相反）。返回 (按成交额从高到低的假交易所, 路由)。"""
    from pm_data.collectors.gamma import spread_plan
    plan = spread_plan("5m", 4, NOW, 30, ["btc", "eth", "sol", "xrp"], 20261224)
    exs = [FakeExchange("0x" + f"{0xf5 - i:02x}" * 20, tx_base=i * 10 ** 6) for i in range(5)]
    cids = list(spread_markets(exs[0], plan).values())
    for i, ex in enumerate(exs):
        ex.markets.update(exs[0].markets)
        for part in (0, 1):                                       # 两个市场各一半：按钱包合计，不是按市场
            ex.trade(plan[(i + part) % 4][1] + 10 + i, cids[(i + part) % 4], part, "BUY", 500 - 100 * i, "0.5")
    return exs, FakeRouter(*exs)


def test_candidates_are_the_top_wallets_by_volume(pm, crowd, tmp_path):
    """--from-markets 从这些市场里按成交额取前多少个钱包：默认 300，配置可改，--top-wallets 优先，
    0 表示不限。取了多少个、一共出现过多少个，写进报告和 screening.json。"""
    exs, router = crowd
    assert load_config(env_file=tmp_path / "none.env", data_dir=tmp_path).get("screen.from_markets_top_wallets") == 300

    def taken(top: int, n: int, *args: str, conf: str = "") -> str:
        res = pm(router, [], "--preset", "crypto5m", "--from-markets", "4", *args, overrides=conf)
        assert res.code == 0, res.err
        mk = res.doc["info"]["markets"]
        assert (mk["top"], mk["taken"], mk["wallets_seen"]) == (top, n, 5)
        assert set(res.results) == {ex.wallet for ex in exs[:n]} and res.doc["info"]["sources"] == {"markets": n}
        given = json.loads((res.out_dir / "run_state.json").read_text(encoding="utf-8"))["args"]["top_wallets"]
        assert given == (int(args[1]) if args else None)
        return next(x for x in res.report.splitlines() if x.startswith("- 候选市场"))
    line = taken(2, 2, "--top-wallets", "2")
    assert "出现过的钱包 5 个" in line and "按成交额取前 2 个" in line, line
    line = taken(0, 5, "--top-wallets", "0")
    assert "出现过的钱包 5 个，全部作为候选（不限个数）" in line, line
    line = taken(300, 5)
    assert "出现过的钱包 5 个，全部作为候选（上限 300 个）" in line, line
    conf = "screen: {from_markets_top_wallets: 3}\n"
    assert "按成交额取前 3 个" in taken(3, 3, conf=conf)
    taken(4, 4, "--top-wallets", "4", conf=conf)
    taken(0, 5, "--top-wallets", "0", conf=conf)


def test_top_wallets_that_make_no_sense_are_refused_before_any_request(pm, crowd):
    exs, router = crowd
    res = pm(router, [exs[0].wallet], "--preset", "crypto5m", "--top-wallets", "5")      # 候选来自清单：没有市场可取
    assert res.code == 2 and "--top-wallets" in res.err and "--from-markets" in res.err, res.err
    res = pm(router, [], "--preset", "crypto5m", "--from-markets", "4", "--top-wallets", "-1")
    assert res.code == 2 and "--top-wallets" in res.err and "-1" in res.err, res.err
    res = pm(router, [], "--preset", "crypto5m", "--from-markets", "4",
             overrides="screen: {from_markets_top_wallets: -5}\n")
    assert res.code == 2 and "screen.from_markets_top_wallets" in res.err and "-5" in res.err, res.err
    assert not router.calls and res.out_dir is None


# ============================================================================ 续跑：条件变了要认得出来
def state_of(run: Run) -> dict:
    return json.loads((run.out_dir / "run_state.json").read_text(encoding="utf-8"))


def files_of(run: Run) -> tuple[str, str]:
    return tuple((run.out_dir / name).read_text(encoding="utf-8") for name in ("run_state.json", "partial.jsonl"))


@pytest.fixture
def stopped_after_one(pm, monkeypatch):
    """三个钱包（盈利 60,000、66,000、72,000），第二步算完第一个（72,000 的 c）之后被中断。返回 (Run, 路由, [a, b, c])。"""
    exs, router = three_wallets()
    wallets = [ex.wallet for ex in exs]
    interrupt_on(monkeypatch, "full_metrics", 2)
    res = pm(router, wallets, "--preset", "crypto5m")
    assert res.code == 1 and [res.results[w]["status"] for w in wallets] == ["needs_review", "needs_review", "selected"]
    return res, router, wallets


def min_profit(n: int) -> str:
    return f"screen: {{presets: {{crypto5m: {{min_profit: {n}}}}}}}\n"


def test_the_settings_and_the_code_behind_every_result_are_recorded(stopped_after_one):
    from pm_data import __version__
    from pm_data.screening import code_id
    res, _, _ = stopped_after_one
    state = state_of(res)
    assert state["code"] == code_id() and state["code"].startswith(__version__ + "+")
    s = state["settings"]
    assert s["screen.presets.crypto5m.min_profit"] == 50000 and s["screen.recent_max_fills"] == 1500000
    assert s["screen.recent_shrink_days"] == [] and s["screen.presets.crypto5m.risk_win_rate_below"] == 0.6
    assert s["screen.presets.crypto5m.min_active_days_over"] == 0                # 夹具里调小了的那一条
    # 只决定候选从哪里来、评估多少个、跑多快的，不影响判定
    for key in ("threads", "target_selected", "full_history_max_wallets", "large_wallet_max", "market_sample", "coins"):
        assert f"screen.{key}" not in s
    assert not [k for k in s if ".v2." in k or ".crypto15m." in k]              # 别的预设不相干
    inv = state["invocations"][0]
    assert (inv["code"], inv["settings_id"], inv["settings"]) == (state["code"], state["settings_id"], s)
    lines = partial_lines(res)
    assert len(lines) == 4 and all((ln["code"], ln["settings"]) == (state["code"], state["settings_id"]) for ln in lines)


@pytest.mark.parametrize("overrides, key, was, now", [
    (min_profit(100000), "screen.presets.crypto5m.min_profit", "50000", "100000"),
    (min_profit(20000), "screen.presets.crypto5m.min_profit", "50000", "20000"),
    ("screen: {recent_warmup_hours: 30}\n", "screen.recent_warmup_hours", "26", "30"),
    ("screen: {some_new_rule: 1}\n", "screen.some_new_rule", "没有", "1")])
def test_resume_stops_when_a_setting_that_changes_verdicts_is_different(pm, stopped_after_one, overrides, key, was, now):
    """原来只比较三个命令行参数：配置里的门槛变了照样接着算，报告开头写新门槛，已有的结果却是按旧门槛判的。"""
    res, router, _ = stopped_after_one
    before = files_of(res)
    bad = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides=overrides)
    assert bad.code == 2 and f"{key}：{was} → {now}" in bad.err and "--accept-changed-settings" in bad.err, bad.err
    assert files_of(res) == before                               # 什么都没有动


def test_accepting_changed_settings_keeps_old_results_and_says_which_are_old(pm, stopped_after_one):
    res, router, (a, b, c) = stopped_after_one
    old = state_of(res)
    args = ["--resume", res.out_dir.name, "--accept-changed-settings"]
    again = pm(router, [], *args, data=res.data, overrides=min_profit(100000))
    assert again.code == 0, again.err
    r = again.results
    assert r[c]["status"] == "selected" and [r[w]["reason_codes"] for w in (a, b)] == [["profit_below_min"]] * 2
    new = state_of(again)
    head = head_of(again.report)
    assert "1 个钱包是用旧设置或旧代码算的" in head and "2 个是这一次算的" in head
    assert old["settings_id"] in head and new["settings_id"] in head and old["settings_id"] != new["settings_id"]
    assert (r[c]["settings"], r[a]["settings"]) == (old["settings_id"], new["settings_id"])
    assert new["settings"]["screen.presets.crypto5m.min_profit"] == 100000
    assert [i["settings_id"] for i in new["invocations"]] == [old["settings_id"], new["settings_id"]]
    assert any("min_profit" in x for x in new["invocations"][1]["accepted_changes"])
    # 同样的设置再续跑一次：已经接受过了，不用再写
    third = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides=min_profit(100000))
    assert third.code == 0 and "1 个钱包是用旧设置或旧代码算的" in head_of(third.report)


def test_resume_does_not_mind_settings_that_only_change_how_much_is_done(pm, stopped_after_one):
    res, router, _ = stopped_after_one
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data,
               overrides="screen: {threads: 1, target_selected: 3, full_history_max_wallets: 9, large_wallet_max: 5, "
                         "fail_fast_after: 3, market_sample_days: 7}\n")
    assert again.code == 0 and [r["status"] for r in again.results.values()] == ["selected"] * 3
    assert "旧设置" not in again.report


def test_resume_stops_when_the_code_is_different(pm, monkeypatch, stopped_after_one):
    """代码更新过、版本号没有变：原来发现不了。"""
    import pm_data.screening as screening
    res, router, (a, b, c) = stopped_after_one
    old = state_of(res)["code"]
    monkeypatch.setattr(screening, "code_id", lambda: "1.0.0+ffffffffff")
    bad = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert bad.code == 2 and f"{old} → 1.0.0+ffffffffff" in bad.err and "--accept-changed-settings" in bad.err
    again = pm(router, [], "--resume", res.out_dir.name, "--accept-changed-settings", data=res.data)
    head = head_of(again.report)
    assert again.code == 0 and "1 个钱包是用旧设置或旧代码算的" in head and old in head and "1.0.0+ffffffffff" in head
    assert again.results[c]["code"] == old and again.results[a]["code"] == "1.0.0+ffffffffff"


def test_a_run_saved_without_the_settings_needs_the_switch_too(pm, stopped_after_one):
    """旧版本写的 run_state.json 和 partial.jsonl 没有这些记录：没法确认条件相同，按“未知”处理，不能崩溃也不能当成相同。"""
    res, router, _ = stopped_after_one
    state = state_of(res)
    for d in (state, *state["invocations"]):
        for key in ("code", "settings", "settings_id"):
            del d[key]
    (res.out_dir / "run_state.json").write_text(json.dumps(state), encoding="utf-8")
    lines = [{k: v for k, v in ln.items() if k not in ("code", "settings")} for ln in partial_lines(res)]
    for ln in lines:
        ln["result"] = {k: v for k, v in ln["result"].items() if k not in ("code", "settings")}
    (res.out_dir / "partial.jsonl").write_text("".join(json.dumps(ln) + "\n" for ln in lines), encoding="utf-8")
    bad = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert bad.code == 2 and "没有保存" in bad.err and "--accept-changed-settings" in bad.err
    again = pm(router, [], "--resume", res.out_dir.name, "--accept-changed-settings", data=res.data)
    assert again.code == 0 and [r["status"] for r in again.results.values()] == ["selected"] * 3
    head = head_of(again.report)
    assert "1 个钱包是用旧设置或旧代码算的" in head and "没有记录" in head and "2 个是这一次算的" in head


def test_the_code_id_follows_the_package_contents_not_git(tmp_path):
    from pm_data import __version__
    from pm_data.screening import code_id, source_digest
    pkg = tmp_path / "pkg"
    (pkg / "sub" / "__pycache__").mkdir(parents=True)
    (pkg / "a.py").write_bytes(b"x = 1\ny = 2\n")
    (pkg / "sub" / "b.yaml").write_bytes(b"k: 1\n")
    first = source_digest(pkg)
    assert len(first) == 10 and int(first, 16) >= 0
    (pkg / "sub" / "__pycache__" / "a.pyc").write_bytes(b"cache")
    (pkg / "notes.txt").write_bytes(b"not code")
    (pkg / "a.py").write_bytes(b"x = 1\r\ny = 2\r\n")             # 换行符不同不算改过
    assert source_digest(pkg) == first
    (pkg / "a.py").write_bytes(b"x = 1\ny = 3\n")
    second = source_digest(pkg)
    (pkg / "a.py").rename(pkg / "c.py")
    assert len({first, second, source_digest(pkg)}) == 3
    assert code_id() == code_id() and code_id().startswith(f"{__version__}+")


def test_pending_wallets_are_screened_again_when_the_conditions_changed(pm, monkeypatch):
    """只过了近期快速筛、还没有做窗口拉取的钱包，快速筛的结果里带着按旧设置选好的窗口天数。条件变了就从快速筛重来，
    不能拿旧设置选的 14 天去算。"""
    big = big_wallet([4500] * 5, buys=9, per_day=1, size=90000)
    tf_wallet(big, [4500] * 5, buys=9, per_day=1, size=90000, base=BASE + 10 * DAY, first_market=6)
    interrupt_on(monkeypatch, "recent_metrics", 1)
    res = pm(big, [big.wallet], "--preset", "crypto5m", overrides=SHRINK)
    assert res.code == 1 and partial_lines(res)[-1]["result"]["recent_days"] == 14
    again = pm(big, [], "--resume", res.out_dir.name, "--accept-changed-settings", data=res.data)
    r = again.results[big.wallet]
    assert again.code == 0 and r["recent_days"] == 30 and r["fills_in_window"] == 100, r
    assert "旧设置" not in again.report                          # 没有哪个结论是按旧设置算的


# ============================================================================ 续跑：指定重算
def lose_more(ex: FakeExchange, loss: int, n: int = 90) -> None:
    """给这个钱包再加一个亏 loss 的市场（重算之后数字会变，看得出用的是哪一次的结果）。"""
    tf_wallet(ex, [-loss], base=BASE + 2 * DAY + 7200, first_market=int(ex.wallet[2:4], 16) * 1000 + n)


@pytest.mark.parametrize("name, text", [("redo.txt", "{w}\n"), ("redo.csv", "note,wallet\nx,{w}\n")])
def test_redo_recomputes_the_listed_wallets_from_the_quick_step(pm, monkeypatch, tmp_path, name, text):
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    res = pm(router, [a, b, c], "--preset", "crypto5m")
    before = files_of(res)[1]
    lose_more(exs[1], 1000)
    (tmp_path / name).write_text(text.format(w=b), encoding="utf-8")
    quick, full = interrupt_on(monkeypatch, "quick_screen", 0), interrupt_on(monkeypatch, "full_metrics", 0)
    again = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / name), data=res.data)
    assert again.code == 0 and quick == [b] and full == [b], again.err
    r = again.results
    assert D(r[b]["net_profit_realized_usdc"]) == D(65000) and D(r[c]["net_profit_realized_usdc"]) == D(72000)
    after = files_of(again)[1]
    assert after.startswith(before)                              # 只追加，不改已有的行
    assert [(ln["stage"], ln["wallet"]) for ln in partial_lines(again)[-3:]] == [("redo", b), ("quick", b), ("full", b)]
    third = pm(router, [], "--resume", res.out_dir.name, data=res.data)       # 同一步有两行时以最后一行为准
    assert third.code == 0 and quick == [b] and D(third.results[b]["net_profit_realized_usdc"]) == D(65000)


def test_an_interrupted_redo_does_not_bring_the_old_result_back(pm, monkeypatch, tmp_path):
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    res = pm(router, [a, b, c], "--preset", "crypto5m")
    lose_more(exs[1], 1000)
    lose_more(exs[0], 2000)
    (tmp_path / "redo.txt").write_text(f"{a}\n{b}\n", encoding="utf-8")
    interrupt_on(monkeypatch, "quick_screen", 2)                 # a 的快速筛重做完，b 的还没有做
    stopped = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "redo.txt"), data=res.data,
                 overrides="screen: {threads: 1}\n")
    assert stopped.code == 1
    assert [stopped.results[w]["reason_codes"] for w in (a, b)] == [["not_evaluated_run_interrupted"]] * 2
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)        # 不用再写 --redo
    r = again.results
    assert [D(r[w]["net_profit_realized_usdc"]) for w in (a, b, c)] == [D(58000), D(65000), D(72000)]


@pytest.mark.parametrize("keep_raw", [[], ["--keep-raw"]])
def test_redo_review_recomputes_everything_that_needed_review(pm, monkeypatch, keep_raw):
    """接口漏了一笔买入的钱包标 data_incomplete；接口补上之后用 --redo-review 重算。--keep-raw 时库里还留着那次拉到的
    数据：重算要整个重拉，不能只补新增的部分，否则漏掉的那笔永远补不回来。"""
    big, ok = big_wallet([600] * 10, 0xb2, first_market=101), big_wallet([700] * 10)
    start = BASE + 2 * DAY + 7200
    m = big.market(150, five_min(start))
    big.trade(start + 200, m, 0, "SELL", 1000, "0.6")
    router = FakeRouter(big, ok)
    res = pm(router, [big.wallet, ok.wallet], "--preset", "crypto5m", *keep_raw)
    assert res.results[big.wallet]["reason_codes"] == ["data_incomplete"] and res.results[ok.wallet]["status"] == "selected"
    big.trade(start + 10, m, 0, "BUY", 1000, "0.5")
    seen = interrupt_on(monkeypatch, "recent_metrics", 0)
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and seen == []                        # 平常的续跑不重算它
    again = pm(router, [], "--resume", res.out_dir.name, "--redo-review", data=res.data)
    r = again.results[big.wallet]
    assert again.code == 0 and seen == [big.wallet] and r["status"] == "selected", (again.err, r)
    assert D(r["net_profit_realized_usdc"]) == D(6100)


def test_redo_is_checked_before_anything_is_changed(pm, tmp_path):
    exs, router = three_wallets()
    wallets = [ex.wallet for ex in exs]
    (tmp_path / "other.txt").write_text("0x" + "99" * 20 + "\n", encoding="utf-8")
    (tmp_path / "some.txt").write_text("0x" + "99" * 20 + f"\n{wallets[0]}\n", encoding="utf-8")
    for args in (["--redo", str(tmp_path / "some.txt")], ["--redo-review"], ["--accept-changed-settings"]):
        bad = pm(router, wallets, "--preset", "crypto5m", *args)
        assert bad.code == 2 and args[0] in bad.err and "--resume" in bad.err and bad.out_dir is None
    res = pm(router, wallets, "--preset", "crypto5m")
    before = files_of(res)
    bad = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "other.txt"), data=res.data)
    assert bad.code == 2 and "候选清单" in bad.err and files_of(res) == before
    bad = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "missing.txt"), data=res.data)
    assert bad.code == 2 and "missing.txt" in bad.err and files_of(res) == before
    ok = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "some.txt"), data=res.data)
    assert ok.code == 0 and "1 个地址不在" in ok.out


# ============================================================================ 出错要看得见；全都出错时不能说“完成”
def http_500(router, match=lambda path, q: path == "/v2/user-stats") -> Answer:
    return Answer(router, match, lambda: httpx.Response(500, json={"error": "boom"}))


def fail_wallets(monkeypatch, name: str, errors: dict[str, Exception]) -> list[str]:
    """screening.<name> 算到 errors 里的钱包时抛出对应的异常；返回记录每次调用的钱包的列表。调用方之后改 errors 就能换成别的
    错误，清空就是“问题排除了”。（不用 monkeypatch.undo()：它会把 conftest 里不读真实 .env 的保护一起撤掉。）"""
    import pm_data.screening as screening
    real, seen = getattr(screening, name), []

    def wrapped(app, wallet, *rest):
        seen.append(wallet)
        if wallet in errors:
            raise errors[wallet]
        return real(app, wallet, *rest)
    monkeypatch.setattr(screening, name, wrapped)
    return seen


def test_wallets_that_failed_are_counted_at_the_end_and_at_the_top_of_the_report(pm, monkeypatch):
    """部分钱包出错：退出码仍是 0，但结尾的提示和报告开头要写明有几个、怎样重做；CSV 里看得到原因。"""
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    fail_wallets(monkeypatch, "full_metrics", {b: RuntimeError("temporary trouble")})
    down = http_500(router, lambda path, q: path == "/v2/user-stats" and q.get("user") == a)
    res = pm(down, [a, b, c], "--preset", "crypto5m")
    assert res.code == 0 and res.results[c]["status"] == "selected" and "筛选完成" in res.out
    head = head_of(res.report)
    for text in (head, res.out):
        assert "2 个钱包出错" in text and "quick_failed 1" in text and "full_history_failed 1" in text
        assert f"--resume {res.out_dir.name}" in text
    rows = profiles(res.out_dir)
    assert rows[b]["error"] == "RuntimeError: temporary trouble" and rows[c]["error"] == ""
    assert rows[a]["error"].startswith("HttpError: HTTP 500")
    with open(res.out_dir / "wallet_rejection_reasons.csv", encoding="utf-8", newline="") as fh:
        detail = {(r["wallet"], r["reason_code"]): r["detail"] for r in csv.DictReader(fh)}
    assert detail[(b, "full_history_failed")].startswith("RuntimeError: temporary trouble")
    assert detail[(a, "quick_failed")].startswith("HttpError: HTTP 500")


def test_the_error_comes_first_and_the_earlier_note_is_kept(pm, monkeypatch):
    """官方曲线太短的钱包在快速筛就带着一段说明；窗口拉取出错时，原来真正的错误被这段说明盖住，报告里找不到。"""
    ex = big_wallet([6000] * 10)
    ok = big_wallet([700] * 10, 0xb2, first_market=101)
    fail_wallets(monkeypatch, "recent_metrics", {ex.wallet: RuntimeError("temporary | trouble\nsecond line")})
    router = FakeRouter(ex, ok)

    class Curve:
        def handler(self, request):
            resp = router.handler(request)
            if request.url.path == "/v2/user-pnl" and dict(request.url.params).get("user") == ex.wallet:
                body = json.loads(resp.content)
                body["data"]["points"] = body["data"]["points"][-18:]
                return httpx.Response(200, json=body)
            return resp
    res = pm(Curve(), [ex.wallet, ok.wallet], "--preset", "crypto5m")
    r = res.results[ex.wallet]
    assert res.code == 0 and r["reason_codes"] == ["recent_window_failed"]
    assert r["reason_detail"].startswith("RuntimeError: temporary | trouble")
    assert "；official_recent_series_short" in r["reason_detail"]
    row = next(ln for ln in section(res.report, "## 未评估或待人工").splitlines() if ln.startswith(f"| `{ex.wallet}`"))
    assert "RuntimeError: temporary \\| trouble second line" in row     # 报告里看得到，竖线和换行不会弄坏表格


def test_a_result_with_only_an_error_still_has_a_detail_in_the_csv(cfg):
    """旧版本留在 partial.jsonl 里的出错结果没有 reason_detail：CSV 的 detail 用 error。"""
    from types import SimpleNamespace

    import pm_data.screening as screening
    row = {"wallet": "0x" + "a1" * 20, "status": "needs_review", "stage": "quick", "reason_codes": ["quick_failed"],
           "error": "HttpError: HTTP 500 after 3 attempts"}
    out_dir = screening.write_outputs(SimpleNamespace(cfg=cfg), "RID", "crypto5m", [row], {"candidates": 1})
    text = (out_dir / "wallet_rejection_reasons.csv").read_text(encoding="utf-8")
    assert "HttpError: HTTP 500 after 3 attempts" in text


def test_rebates_are_listed_but_never_counted_as_profit(cfg):
    """盈利是扣手续费后的成交盈亏，不含返佣和奖励。真实的一轮里有 5 个钱包加上返佣就够得着门槛：报告开头写明口径，入选的表单列
    官方的返佣，只差盈利、加上它就够的在“不合格”里点名，由使用者决定。"""
    from types import SimpleNamespace

    import pm_data.screening as screening

    def row(n: int, status: str, profit, income, codes=(), basis="full_history", **more) -> dict:
        col = "official_recent_income" if basis != "full_history" else "official_income"
        return {"wallet": "0x" + f"{n:02x}" * 20, "status": status, "stage": "full" if basis == "full_history" else "window",
                "basis": basis, "reason_codes": list(codes), "net_profit_realized_usdc": D(str(profit)),
                col: None if income is None else D(str(income)), **more}
    recent = {"basis": "recent_30d", "recent_days": 30}
    low = ["profit_below_min"]
    rows = [row(0xa1, "selected", 60000, "1234.5"), row(0xa2, "selected", 60001, None),
            row(0xa3, "selected", 5000, "777.7", recent_tier="prorated_threshold", **recent),
            row(0xb1, "rejected", 45000, 5000, low), row(0xb2, "rejected", 45000, "4999.99", low),
            row(0xb3, "rejected", 45000, None, low), row(0xb4, "rejected", 45000, 9000, [*low, ACTIVE]),
            row(0xb5, "rejected", 45000, 6000, [*low, "data_incomplete"]),
            row(0xb6, "rejected", 4000, 200, ["recent_profit_below_min"], **recent),
            row(0xb7, "rejected", 4000, 100, ["recent_profit_below_min"], **recent)]
    # 只做了第一步的：盈利是官方逐市场记录的合计
    rows.append({**row(0xb8, "rejected", 0, 7000, low), "stage": "quick", "net_profit_realized_usdc": None,
                 "window_profit": D(44000)})
    out_dir = screening.write_outputs(SimpleNamespace(cfg=cfg), "RID", "crypto5m", rows, {"candidates": len(rows)})
    md = (out_dir / "screening_report.md").read_text(encoding="utf-8")
    assert "不含返佣和奖励" in head_of(md)

    def cell(n: int) -> str:
        lines = md.splitlines()
        i = next(i for i, x in enumerate(lines) if x.startswith("| `0x" + f"{n:02x}" * 20))
        top = next(x for x in reversed(lines[:i]) if x.startswith("| 钱包"))
        return dict(zip(*[[c.strip() for c in x.split("|")] for x in (top, lines[i])]))["返佣和奖励（官方，全部市场）"]
    assert [cell(n) for n in (0xa1, 0xa2, 0xa3)] == ["1,234.50", "—", "777.70"]
    named = next(x for x in section(md, "## 不合格").splitlines() if "加上返佣和奖励" in x)
    assert [n for n in range(0xb1, 0xb9) if "0x" + f"{n:02x}" * 20 in named] == [0xb1, 0xb5, 0xb6, 0xb8]
    assert "4 个" in named and "45,000.00 + 5,000.00 = 50,000.00" in named and "44,000.00 + 7,000.00 = 51,000.00" in named
    profiles = (out_dir / "wallet_profiles.csv").read_text(encoding="utf-8").splitlines()
    assert "official_income" in profiles[0].split(",") and any("1234.5" in x for x in profiles[1:])
    few = screening.write_outputs(SimpleNamespace(cfg=cfg), "RID2", "crypto5m", rows[:3], {"candidates": 3})
    assert "加上返佣和奖励" not in (few / "screening_report.md").read_text(encoding="utf-8")       # 一个都没有时不写这一段


def test_the_quick_step_keeps_the_official_rebates(quick):
    """快速筛记下官方的 wallet_income（返佣和奖励，全部市场、全部时间）；官方没有给的留空，不按 0。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 15, per_day=1)
    ex.stats_trade_count = 6000
    real = ex.user_stats

    def stats(value):
        def give():
            st = real()
            st["all_time_pnl"].pop("wallet_income", None)
            if value is not None:
                st["all_time_pnl"]["wallet_income"] = value
            return st
        return give
    ex.user_stats = stats("321.5")
    assert D(quick(ex)["official_income"]) == D("321.5")
    ex.user_stats = stats(None)
    assert quick(ex)["official_income"] is None


@pytest.mark.parametrize("value", [None, "n/a", ""])
def test_official_statistics_without_a_trade_count_do_not_reject_a_wallet(quick, value):
    """官方统计有应答，却没有给出成交笔数（没有这个字段，或值不是数字）：不知道它做了多少笔，也判断不了规模，转人工，
    续跑时重做。修复前当成 0 笔，以“成交太少”淘汰。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 15, per_day=1)
    ex.stats_trade_count = 6000
    assert quick(ex)["status"] == "passed_quick"
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"].pop("trade_count")
        if value is not None:
            st["all_time_pnl"]["trade_count"] = value
        return st
    ex.user_stats = stats
    r = quick(ex)
    assert (r["status"], r["reason_codes"], r["trade_count"]) == ("needs_review", ["official_data_unavailable"], None), r
    assert "没有给出成交笔数" in r["reason_detail"]


def test_an_account_that_never_traded_is_rejected_not_left_for_a_person(quick):
    """从没交易过的账户，官方统计是“市场数 0、累计统计为空”（真实应答）：成交就是 0 笔，照常淘汰，不当成“官方没有给出”转人工。"""
    ex = FakeExchange()
    ex.user_stats = lambda: {"trades": 0, "biggest_win": "0.0", "views": 321, "join_date": 1778939695, "all_time_pnl": None}
    r = quick(ex)
    assert (r["status"], r["trade_count"]) == ("rejected", 0) and "too_few_trades" in r["reason_codes"], r


@pytest.mark.parametrize("where", ["quick_api", "quick_bug", "full_bug", "mixed"])
def test_when_every_wallet_fails_the_run_is_not_reported_as_finished(pm, monkeypatch, where):
    """没有一个钱包得到判定：不说“筛选完成”，退出码按异常类别（接口不可用 3，其他运行错误 1）。原来退出码是 0，
    定时任务看不出这一轮什么都没筛出来。"""
    exs, router = three_wallets()
    wallets, bug = [ex.wallet for ex in exs], TypeError("programming error")
    quick_errors = {"quick_bug": dict.fromkeys(wallets, bug), "mixed": {wallets[0]: bug}}.get(where, {})
    full_errors = dict.fromkeys(wallets, bug) if where == "full_bug" else {}
    fail_wallets(monkeypatch, "quick_screen", quick_errors)
    fail_wallets(monkeypatch, "full_metrics", full_errors)
    res = pm(http_500(router) if where in ("quick_api", "mixed") else router, wallets, "--preset", "crypto5m")
    assert res.code == (3 if where == "quick_api" else 1), (res.code, res.err)
    assert "筛选完成" not in res.out + res.err and "3 个候选钱包全部出错" in res.err
    assert f"--resume {res.out_dir.name}" in res.err and "全部出错" in head_of(res.report)
    assert state_of(res)["invocations"][0]["outcome"] == "failed"
    quick_errors.clear()                                         # 问题排除之后接着算
    full_errors.clear()
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and [r["status"] for r in again.results.values()] == ["selected"] * 3
    assert "个钱包出错" not in head_of(again.report) and "全部出错" not in head_of(again.report)


def test_a_dead_api_stops_the_quick_step_instead_of_failing_every_candidate(pm):
    """快速筛开头连续 8 个钱包都以同一种异常失败：接口整体不可用，再试几百个也是白等（真实配置下一个钱包要重试两分多钟）。"""
    exs = [big_wallet([600], byte, first_market=byte * 10) for byte in range(0x11, 0x11 + 12)]
    router, wallets = FakeRouter(*exs), sorted(ex.wallet for ex in exs)
    res = pm(http_500(router), wallets, "--preset", "crypto5m", overrides="screen: {threads: 1}\n")
    assert res.code == 3 and "筛选完成" not in res.out + res.err
    assert "连续 8 个" in res.err and "HttpError" in res.err and f"--resume {res.out_dir.name}" in res.err
    assert [ln["wallet"] for ln in partial_lines(res)] == wallets[:8]
    codes = [res.results[w]["reason_codes"] for w in wallets]
    assert all("quick_failed" in x for x in codes[:8]) and codes[8:] == [["not_evaluated_run_interrupted"]] * 4
    head = head_of(res.report)
    assert "已完成 8 / 12" in head and "8 个钱包出错" in head
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides="screen: {large_wallet_max: 1}\n")
    assert again.code == 0 and sorted(r["stage"] for r in again.results.values()) == ["quick"] * 11 + ["window"]


def test_the_early_stop_needs_the_same_error_from_the_start_and_can_be_changed(pm, monkeypatch):
    exs, router = three_wallets()
    a, b, c = wallets = [ex.wallet for ex in exs]
    errors: dict[str, Exception] = {}
    seen = fail_wallets(monkeypatch, "quick_screen", errors)

    def run(limit: int, **kinds) -> Run:
        seen.clear()
        errors.clear()
        errors.update({{"a": a, "b": b, "c": c}[k]: e("x") for k, e in kinds.items()})
        return pm(router, wallets, "--preset", "crypto5m", overrides=f"screen: {{threads: 1, fail_fast_after: {limit}}}\n")
    res = run(2, b=ValueError, c=ValueError)                     # 第一个成功了：不算“开头连续”
    assert res.code == 0 and seen == wallets and res.results[a]["status"] == "selected"
    res = run(2, a=ValueError, b=TypeError, c=ValueError)        # 不是同一种错误：每个都试
    assert res.code == 1 and seen == wallets and "全部出错" in res.err
    res = run(2, a=ValueError, b=ValueError, c=ValueError)
    assert res.code == 1 and seen == [a, b] and "连续 2 个" in res.err
    res = run(0, a=ValueError, b=ValueError, c=ValueError)       # 0：关掉
    assert res.code == 1 and seen == wallets and "全部出错" in res.err


def test_fail_fast_defaults_to_eight(tmp_path):
    assert load_config(env_file=tmp_path / "none.env", data_dir=tmp_path).get("screen.fail_fast_after") == 8


# ============================================================================ 拉取期间的中断
class Slow:
    """路由外面包一层：match 为真的请求先睡一会儿，记下第一次命中的时刻和已经应答的个数。"""

    def __init__(self, inner, match, delay: float):
        self.inner, self.match, self.delay, self.first, self.answered = inner, match, delay, None, 0

    def handler(self, request: httpx.Request) -> httpx.Response:
        if self.match(request.url.path, dict(request.url.params)):
            self.first = self.first or time.time()
            time.sleep(self.delay)
            self.answered += 1
        return self.inner.handler(request)


def test_a_second_signal_during_a_fetch_ends_the_run_at_once_and_still_writes_the_results(pm, sigterm_guard):
    """第二步拉取期间收到信号，要等当前这个钱包的三路数据流拉完才收尾（真实数据最长约 1 小时）。等不及再发一次同样的信号：
    马上收尾，五个输出文件照常写出，之后能续跑。这是现有的行为，固定下来。"""
    exs, router = three_wallets()
    a, b, c = wallets = [ex.wallet for ex in exs]
    slow = Slow(router, lambda path, q: path in ("/v2/trades", "/v2/activity") and q.get("user") == c and "start" in q
                and q.get("limit") != "1", 0.4)                  # c 第一个做第二步：每页 5 行，共 30 页，一页 0.4 秒
    sent: list[float] = []

    def send():
        while slow.first is None:
            time.sleep(0.01)
        for pause in (0.2, 0.6):
            time.sleep(pause)
            sent.append(time.time())
            os.kill(os.getpid(), signal.SIGTERM)
    threading.Thread(target=send, daemon=True).start()
    res = pm(slow, wallets, "--preset", "crypto5m", overrides="apis: {data: {page_size: 5}}\n")
    done = time.time()
    assert res.code == 1 and len(sent) == 2 and done - sent[1] < 2.0 and slow.answered < 15, (slow.answered, sent, done)
    assert f"--resume {res.out_dir.name}" in res.err and "已中断" in res.err
    assert {p.name for p in res.out_dir.iterdir()} >= {
        "screening_report.md", "profitable_wallets.csv", "wallet_profiles.csv", "wallet_rejection_reasons.csv",
        "screening.json", "run_state.json", "partial.jsonl"}
    assert "本次运行被中断，结果不完整：已完成 0 / 3" in res.report
    time.sleep(0.6)                                              # 让还在睡的那几个请求结束
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and [again.results[w]["status"] for w in wallets] == ["selected"] * 3


# ============================================================================ 硬性条件：频率和活跃天数
DAILY, ACTIVE = "daily_trades_below_min", "active_days_not_over_min"


def lines(per_day: float, over: int, preset: str = "crypto5m") -> str:
    """把两条门槛改成别的数（配置片段）。"""
    return f"screen: {{presets: {{{preset}: {{min_daily_trades: {per_day}, min_active_days_over: {over}}}}}}}\n"


@pytest.fixture
def judged(cfg, monkeypatch):
    """库里放好一个钱包的成交（fills 笔，平均分在最近 days 个 UTC 日里）和一次平仓（盈利 profit），用包内默认的门槛和真正的判定
    代码得出结论。只有拉取和构建换成桩：要测的是正好 250 笔、249.99 笔这样的边界，用假交易所造几万笔成交太慢。"""
    from types import SimpleNamespace

    import pm_data.screening as screening
    from pm_data.storage import Storage
    st, n = Storage(cfg), [0]
    app = SimpleNamespace(cfg=cfg, storage=st)
    window = {"window_start_ts": WINDOW_START, "since_ts": WINDOW_START - WARMUP, "end_ts": NOW, "run_ts": NOW}
    monkeypatch.setattr(screening, "fetch_window", lambda *args, **kw: window)
    monkeypatch.setattr("pm_data.cli.do_markets", lambda app, wallet: None)
    monkeypatch.setattr("pm_data.cli.do_build", lambda app, wallet, **kw: {
        "pairing": {}, "integrity": {"counts": {"feeds_complete": True}}})

    def run(preset_name: str, fills: int, days: int, large: bool, profit: int = 60000) -> dict:
        n[0] += 1
        w, cid = f"0x{n[0]:040x}", f"0x{n[0]:064x}"
        first = NOW // DAY * DAY - (days - 1) * DAY              # 最后一个有成交的日子是今天
        slug = f"btc-updown-{preset_name[6:]}-{first + 3600}"
        st.execute("INSERT INTO fact_trades (query_wallet, condition_id, slug, side, usdc_amount, ts, timestamp_utc) "
                   "SELECT ?, ?, ?, 'BUY', 1, t, make_timestamp(t * 1000000) FROM "
                   "(SELECT ? + (i % ?) * 86400 + i // ? AS t FROM range(?) r(i))", [w, cid, slug, first, days, days, fills])
        st.insert_rows("closings", [{"wallet": w, "ts": first + 7200, "condition_id": cid, "kind": "SELL",
                                     "pnl_fifo": D(profit), "qty": D(1), "slug": slug}])
        preset = cfg.get(f"screen.presets.{preset_name}")
        q = {"wallet": w, "status": "passed_quick", "reason_codes": [], "trade_count": fills, "as_of_ts": NOW,
             "window_start_ts": NOW - 365 * DAY}
        if large:
            return screening.recent_metrics(app, w, preset_name, preset, {
                **q, "basis": "recent_30d", "recent_days": 30, "threshold_window_days": 365})
        return screening.judge_full(app, w, preset_name, preset, q, {"status": "complete", "complete": True, "problems": []})
    yield run
    st.close()


def test_the_frequency_and_the_active_days_lines_are_exact(judged):
    """5 分钟：日均成交正好 250 笔达标，249.99 笔不达标；15 分钟是 90 笔。活跃天数要“大于 20”：20 天不够，21 天才行。
    全历史和近 30 天两种口径用同一套条件。"""
    both = [("crypto5m", 5250, 21, []), ("crypto5m", 5249, 21, [DAILY]), ("crypto5m", 7500, 30, []),
            ("crypto5m", 5000, 20, [ACTIVE]), ("crypto5m", 90000, 20, [ACTIVE]), ("crypto5m", 4999, 20, [DAILY, ACTIVE]),
            ("crypto15m", 1890, 21, []), ("crypto15m", 1889, 21, [DAILY]), ("crypto15m", 1800, 20, [ACTIVE])]
    long = [("crypto5m", 25000, 100, []), ("crypto5m", 24999, 100, [DAILY]), ("crypto15m", 9000, 100, []),
            ("crypto15m", 8999, 100, [DAILY])]
    for name, fills, days, codes in both + long:
        for large in (False, True) if days <= 30 else (False,):
            r = judged(name, fills, days, large)
            said = (name, fills, days, large, r["status"], r["reason_codes"], r.get("reason_detail"))
            assert r["fills_in_window"] == fills and r["active_days"] == days, said
            assert r["reason_codes"] == codes and r["status"] == ("rejected" if codes else "selected"), said


def test_the_detail_of_a_rejected_wallet_gives_the_numbers_and_the_lines(judged):
    """说明写明三个条件各自的实际数值和门槛。差一点的不能四舍五入成看上去达标的 250：249.996 写成 249.99。"""
    r = judged("crypto5m", 24999, 100, False)
    for text in ("盈利 60000.00", "50000", "日均成交 249.99", "24,999 笔 ÷ 100 天", "250", "活跃天数 100", "大于 20"):
        assert text in r["reason_detail"], (text, r["reason_detail"])
    r = judged("crypto5m", 62499, 250, False)                   # 62,499 ÷ 250 = 249.996
    assert r["reason_codes"] == [DAILY] and "日均成交 249.99（62,499 笔 ÷ 250 天" in r["reason_detail"], r["reason_detail"]
    r = judged("crypto5m", 4, 3, False, profit=-120)
    assert r["reason_codes"] == ["profit_below_min", DAILY, ACTIVE] and "盈利 -120.00" in r["reason_detail"]
    assert "日均成交 1.33" in r["reason_detail"] and "活跃天数 3" in r["reason_detail"]
    r = judged("crypto5m", 5000, 20, True, profit=4000)
    assert r["reason_codes"] == ["recent_profit_below_min", ACTIVE] and r["recent_tier"] is None
    assert "盈利 4000.00" in r["reason_detail"] and "折算门槛 4109.59" in r["reason_detail"]
    assert "日均成交 250.00" in r["reason_detail"] and "活跃天数 20" in r["reason_detail"]


class Busy(FakeExchange):
    """成交很多的钱包：官方逐市场记录只在有新成交时重算（假交易所的算法是成交笔数的平方）。"""
    _memo: tuple = (None, [])

    def official_positions(self) -> list[dict]:
        if self._memo[0] != len(self.activity):
            self._memo = (len(self.activity), super().official_positions())
        return [dict(r) for r in self._memo[1]]


def busy_wallet(days: int, markets_a_day: int, large: bool, byte: int = 0xa1) -> Busy:
    """成交量达到真实门槛的钱包：连续 days 个 UTC 日，每天 markets_a_day 个市场，每个市场 24 笔买入、1 笔卖出，赚 300。"""
    ex = Busy("0x" + f"{byte:02x}" * 20, tx_base=byte * 10 ** 6)
    tf_wallet(ex, [300] * (days * markets_a_day), base=NOW // DAY * DAY - days * DAY, per_day=markets_a_day, buys=24,
              size=96000, first_market=byte * 1000)
    if large:
        ex.stats_trade_count = LARGE
    return ex


def test_wallets_exactly_on_the_lines_are_selected_with_the_packaged_defaults(pm):
    """不改配置，从头到尾跑一遍：21 天、每天正好 250 笔（一共 5,250 笔，也正好在快速筛的线上），两种口径都入选。"""
    normal, large = busy_wallet(21, 10, False), busy_wallet(21, 10, True, 0xb2)
    res = pm(FakeRouter(normal, large), [normal.wallet, large.wallet], "--preset", "crypto5m", small=False)
    for ex, basis in ((normal, "full_history"), (large, "recent_30d")):
        r = res.results[ex.wallet]
        assert res.code == 0 and r["status"] == "selected" and r["reason_codes"] == [] and r["basis"] == basis, r
        assert (r["fills_in_window"], r["active_days"], r["daily_trades"]) == (5250, 21, 250.0)
        assert D(r["net_profit_realized_usdc"]) == D(63000)
        for text in ("盈利 ≥ 50000", "日均成交", "≥ 250", "活跃天数", "> 20"):
            assert text in r["hard_conditions"], (text, r["hard_conditions"])
    assert "≥ 250" in head_of(res.report) and "> 20" in head_of(res.report)


def test_active_days_of_the_recent_basis_are_counted_inside_the_window(pm):
    """为窗口里的回合提前买入、日子落在窗口起点之前的那几笔，算进成交笔数（它们属于窗口里的回合），但那天不算活跃天数：
    活跃天数只在 30 天窗口里数。窗口里 20 天、窗口外 1 天的钱包不达标。"""
    def wallet(days: int) -> FakeExchange:
        ex = big_wallet([600] * (days - 1), base=(WINDOW_START // DAY + 3) * DAY, per_day=1)
        start = WINDOW_START + 500
        m = ex.market(50, five_min(start))
        ex.trade(WINDOW_START - 22 * 3600, m, 0, "BUY", 1000, "0.5")      # 窗口起点的前一天
        ex.trade(start + 100, m, 0, "SELL", 1000, "0.6")
        return ex
    for days, codes in ((20, [ACTIVE]), (21, [])):
        ex = wallet(days)
        r = pm(ex, [ex.wallet], "--preset", "crypto5m", overrides=lines(1, 20)).results[ex.wallet]
        assert r["stage"] == "window" and r["reason_codes"] == codes and r["active_days"] == days, r
        assert r["fills_in_window"] == 5 * (days - 1) + 2 and r["daily_trades"] == r["fills_in_window"] / days


def test_windows_that_nobody_could_pass_are_refused_at_the_start(pm):
    """d 天的窗口最多碰到 d + 1 个 UTC 日：短于 20 天的窗口里，谁的活跃天数都不可能大于 20。一开始就报参数错误，不要跑几个小时
    才发现一个都不入选，也不能把“窗口太短”算成钱包不合格。"""
    ex = big_wallet([600] * 10)
    for args, overrides, name in (
            (["--window-days", "19"], "", "--window-days = 19"),
            ([], "screen: {large_wallet_recent_days: 14}\n", "screen.large_wallet_recent_days = 14"),
            ([], "screen: {recent_shrink_days: [25, 14, 7]}\n", "screen.recent_shrink_days = 14")):
        bad = pm(ex, [ex.wallet], "--preset", "crypto5m", *args, overrides=overrides, small=False)
        assert bad.code == 2 and name in bad.err and "min_active_days_over" in bad.err and bad.out_dir is None, bad.err
        assert "= 25" not in bad.err
    ok = pm(ex, [ex.wallet], "--preset", "crypto5m", "--window-days", "20", overrides="screen: {recent_shrink_days: [20]}\n",
            small=False)
    assert ok.code == 0 and ok.results[ex.wallet]["reason_codes"] == [ACTIVE]


def test_resuming_into_a_window_that_nobody_could_pass_is_refused_too(pm, monkeypatch):
    """按旧条件开的一轮用了 14 天的窗口；续跑时接受了新条件，剩下的钱包就谁都过不了：同样停下，什么都不动。"""
    exs, router = three_wallets()
    interrupt_on(monkeypatch, "full_metrics", 1)
    res = pm(router, [ex.wallet for ex in exs], "--preset", "crypto5m", "--window-days", "14")
    before = files_of(res)
    bad = pm(router, [], "--resume", res.out_dir.name, "--accept-changed-settings", data=res.data, small=False)
    assert bad.code == 2 and "--window-days = 14" in bad.err and files_of(res) == before, bad.err


def test_losing_wallets_only_show_up_among_the_rejected(pm):
    """亏损的钱包过不了盈利条件：不出现在任何一张入选的表里，只列在“不合格”。"""
    ok, loser = FakeExchange(), FakeExchange("0x" + "b2" * 20, tx_base=10 ** 6)
    tf_wallet(ok, [6000] * 10)
    tf_wallet(loser, [-6000] * 10, first_market=101)
    big_loser = big_wallet([-600] * 10, 0xc3, first_market=201)
    wallets = [ok.wallet, loser.wallet, big_loser.wallet]
    res = pm(FakeRouter(ok, loser, big_loser), wallets, "--preset", "crypto5m")
    assert [res.results[w]["reason_codes"] for w in wallets] == [[], ["profit_below_min"], ["recent_profit_below_min"]]
    before, rejected = res.report.split("## 不合格")
    assert ok.wallet in before and loser.wallet not in before and big_loser.wallet not in before
    assert loser.wallet in rejected and big_loser.wallet in rejected


# ============================================================================ 快速筛只淘汰一定不达标的
def quick_app(cfg, ex: FakeExchange):
    from types import SimpleNamespace

    from tests.conftest import make_env
    e = make_env(cfg, ex)
    return e, SimpleNamespace(cfg=cfg, storage=e.storage, client=e.client, data=e.data, gamma=e.gamma, chain=e.chain)


@pytest.fixture
def quick(cfg, monkeypatch):
    """对一个假交易所里的钱包只做快速筛，用包内默认的门槛。"""
    import pm_data.screening as screening
    monkeypatch.setattr(screening, "now_unix", lambda: NOW)
    made = []

    def run(ex: FakeExchange, preset_name: str = "crypto5m") -> dict:
        e, app = quick_app(cfg, ex)
        made.append(e)
        return screening.quick_screen(app, ex.wallet, preset_name, cfg.get(f"screen.presets.{preset_name}"), None, None)
    yield run
    for e in made:
        e.storage.close()


@pytest.mark.parametrize("preset_name, least, line", [("crypto5m", 5250, 4463), ("crypto15m", 1890, 1607)])
def test_too_few_trades_means_fewer_than_both_lines_can_take(quick, preset_name, least, line):
    """21 个活跃天、每天至少 250 笔（15 分钟是 90 笔）至少要 5,250 笔（1,890 笔），总笔数比这少的两个条件不可能同时满足。官方的
    笔数会少记（独立复算的真实钱包里最多少 10.7%），所以低于它的 85% 才在这一步淘汰；差得不多的留给第二步按真实成交数。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 15, per_day=1, tf=preset_name[6:])
    ex.stats_trade_count = line
    r = quick(ex, preset_name)
    assert r["status"] == "passed_quick" and r["reason_codes"] == [], r
    ex.stats_trade_count = line - 1
    r = quick(ex, preset_name)
    assert r["status"] == "rejected" and r["reason_codes"] == ["too_few_trades"], r
    assert f"{line - 1:,}" in r["reason_detail"] and f"{least:,}" in r["reason_detail"] and "85%" in r["reason_detail"]
    assert r["window_profit"] == D(90000) and r["active_days"] == 15        # 盈利和参与天数照样列出来，看得出它差在哪里


def spaced_wallet(days: int, every: int = 1, at: int = 3600, pnl: int = 6000) -> FakeExchange:
    """参与的回合落在 days 个 UTC 日，每隔 every 天一个，在当天的第 at 秒开始。"""
    ex = FakeExchange()
    for i in range(days):
        start = BASE - 40 * DAY + i * every * DAY + at
        m = ex.market(1 + i, five_min(start))
        ex.trade(start + 10, m, 0, "BUY", 100000, "0.5")
        ex.trade(start + 100, m, 0, "SELL", 100000, D("0.5") + D(pnl) / 100000)
    ex.stats_trade_count = 6000
    return ex


def test_round_days_reject_only_when_twice_as_many_days_would_still_not_be_enough(quick):
    """成交日最多是回合所在的日子，加上各自的前一天（提前下单）：10 个参与日最多 20 个成交日，不可能大于 20，淘汰；
    11 个参与日可能有 22 个成交日，留给第二步按真实的成交日判定。日子连着还是隔开都一样。"""
    for every in (1, 2, 3):
        r = quick(spaced_wallet(10, every))
        assert r["status"] == "rejected" and r["reason_codes"] == [ACTIVE] and r["active_days"] == 10, (every, r)
        assert "10 个 UTC 日" in r["reason_detail"] and "20" in r["reason_detail"]
        r = quick(spaced_wallet(11, every))
        assert r["status"] == "passed_quick" and r["reason_codes"] == [] and r["active_days"] == 11, (every, r)
    r = quick(spaced_wallet(3, pnl=100))                         # 几个条件都不达标：原因并列
    assert r["reason_codes"] == ["profit_below_min", ACTIVE] and "盈利 300.00" in r["reason_detail"], r


@pytest.mark.parametrize("ahead, codes", [(11, []), (9, [ACTIVE])])
def test_a_wallet_that_buys_a_day_ahead_is_judged_on_its_real_trading_days(pm, ahead, codes):
    """11 个回合落在 11 个日子，其中 ahead 个是前一天买入的：成交有 22 天的应当入选；只有 20 天的，快速筛说不准、放过，第二步
    按真实的成交日淘汰。"""
    ex = FakeExchange()
    for i in range(11):
        start = BASE - 40 * DAY + 2 * i * DAY + 7200
        m = ex.market(1 + i, five_min(start))
        ex.trade(start - 20 * 3600 if i < ahead else start + 10, m, 0, "BUY", 100000, "0.5")
        ex.trade(start + 100, m, 0, "SELL", 100000, "0.56")
    r = pm(ex, [ex.wallet], "--preset", "crypto5m", overrides=lines(1, 20)).results[ex.wallet]
    assert r["stage"] == "full" and r["reason_codes"] == codes and r["active_days"] == 11 + ahead, r
    assert r["status"] == ("rejected" if codes else "selected")


def test_fills_after_midnight_belong_to_the_next_day(pm):
    """当天最后一个回合在午夜结束，收盘后几分钟里还会有成交（真实数据里最晚 625 秒），落在下一个 UTC 日。参与的回合只落在 10 个
    日子，但前一天提前买过、午夜之后又卖过，成交有 30 天：只按“参与日的两倍”算是 20 天，会错杀。"""
    ex = FakeExchange()
    for i in range(10):
        day = BASE - 40 * DAY + 3 * i * DAY
        early, late = ex.market(1 + i, five_min(day + 7200)), ex.market(51 + i, five_min(day + DAY - 300))
        ex.trade(day - 3600, early, 0, "BUY", 100000, "0.5")             # 前一天
        ex.trade(day + 7300, early, 0, "SELL", 100000, "0.56")
        ex.trade(day + DAY - 250, late, 0, "BUY", 100000, "0.5")
        ex.trade(day + DAY + 120, late, 0, "SELL", 100000, "0.5")        # 收盘后两分钟：已经是第二天
    r = pm(ex, [ex.wallet], "--preset", "crypto5m", overrides=lines(1, 20)).results[ex.wallet]
    assert r["status"] == "selected" and r["active_days"] == 30, r


def curve(days_with_trades, per_day: int = 3000) -> list[dict]:
    """官方每日曲线（31 个点，相邻两点之间是一天）：只在 days_with_trades 里的那几天（0–29）成交笔数有增加。"""
    points, total = official_series(), 600000
    for i, p in enumerate(points):
        total += per_day if i - 1 in days_with_trades else 0
        p["trade_count"] = total
    return points


@pytest.mark.parametrize("busy, n", [("first", 18), ("last", 18), ("apart", 9)])
def test_the_official_curve_rejects_only_when_every_possible_day_would_still_not_be_enough(recent_quick, busy, n):
    """官方每日曲线（全部市场）里成交笔数有增加的日子，加上看不全的首尾两天，是活跃天数的上界。每个点又早统计将近一小时，一段增加可能
    有一部分落在前一天：连着的 18 天只多出一天，正好是窗口开头看不全的那天，最多 20 天，淘汰；每隔两天才有一天的，9 段最多 18 天，
    加首尾也是 20 天。再多一段就要留给窗口拉取判定。"""
    def pick(k: int) -> set[int]:
        return {"first": set(range(k)), "last": set(range(30 - k, 30)), "apart": set(range(1, 3 * k, 3))}[busy]
    assert len(pick(n)) == n and len(pick(n + 1)) == n + 1
    r = recent_quick(curve(pick(n)))
    assert r["status"] == "rejected" and r["reason_codes"] == [ACTIVE] and r["stage"] == "quick", r
    assert f"{n} 天" in r["reason_detail"] and "最多 20 天，要大于 20" in r["reason_detail"]
    assert r["official_recent_active_days"] == n and r["official_recent_fills"] == 3000 * n
    r = recent_quick(curve(pick(n + 1)))
    assert r["status"] == "passed_quick_recent" and r["reason_codes"] == [] and r["official_recent_active_days"] == n + 1, r


def test_the_official_curve_is_not_used_when_it_cannot_tell(recent_quick):
    """曲线太短、缺字段、累计笔数变小过：说不清哪几天有成交，不拿它淘汰，照常做窗口拉取。"""
    few = set(range(20, 25))                                     # 看得见的只有 5 天有成交：曲线完整时会淘汰
    assert recent_quick(curve(few))["reason_codes"] == [ACTIVE]

    def passes(points: list[dict]) -> None:
        r = recent_quick(points)
        assert r["status"] == "passed_quick_recent" and r["reason_codes"] == [], r
        assert r.get("official_recent_active_days") is None
    for bad in (None, "n/a"):
        points = curve(few)
        points[10]["trade_count"] = bad
        passes(points)
    points = curve(few)
    del points[10]["trade_count"]
    passes(points)
    points = curve(few)
    points[10]["trade_count"] -= 1                               # 中间的一个点变小过
    passes(points)
    points = curve(few)[2:]
    points[0]["timestamp"] = WINDOW_START + 36 * 3600 + 1        # 开头一天半以上看不到
    passes(points)


def test_days_missing_from_the_official_curve_count_as_possible_days(recent_quick):
    """中间缺了几个点（时间戳解析不了而丢弃）时，一段增加可能跨好几天：跨过的每一天都可能有成交，不能只算一天。"""
    points = curve(set(range(30)))
    for i, p in enumerate(points):
        if i % 3 and i < 30:
            p["timestamp"] = "not-a-time"                        # 每 3 天才剩一个点：10 段增加，30 天都可能有成交
    r = recent_quick(points)
    assert r["status"] == "passed_quick_recent" and r["reason_codes"] == [], r
    points = curve(set(range(12)))
    for p in points[1:4] + points[14:-1]:
        p["timestamp"] = "not-a-time"
    r = recent_quick(points)                                     # 最多 12 天加首尾两天：缺了点也说得清不够
    assert r["reason_codes"] == [ACTIVE], r


def test_the_quick_step_never_rejects_a_wallet_that_could_meet_the_conditions(cfg, monkeypatch):
    """随机的成交日，门槛取在真实活跃天数的附近：凡是被快速筛以“笔数太少”“活跃天数不够”淘汰的，按真实成交算都确实不达标。
    超大钱包（官方曲线）和普通钱包（逐市场记录）两条路都试。"""
    import random
    from types import SimpleNamespace

    import pm_data.screening as screening
    monkeypatch.setattr(screening, "now_unix", lambda: NOW)
    rng, preset = random.Random(20261225), {**cfg.get("screen.presets.crypto5m"), "min_profit": 0}

    def conditions(fills: list[int]) -> tuple[int, dict]:
        """(真实的活跃天数, 门槛取在它附近的预设)。"""
        actual = len({t // DAY for t in fills})
        return actual, {**preset, "min_active_days_over": max(0, actual + rng.randrange(-3, 5)),
                        "min_daily_trades": rng.choice([1, 2])}
    rejected = passed = close = 0
    midnight, first = NOW - NOW % DAY, WINDOW_START // DAY * DAY
    for i in range(600):            # 官方曲线是每天 0 点的累计值，加“现在”一个点；每个点实际早统计 0–60 分钟
        n = rng.randrange(1, 30)
        begin = rng.randrange(-1, 32 - n)
        days = rng.sample(range(-1, 31), n) if i % 3 == 0 else range(begin, begin + n)       # 零散的日子，或连着的一段
        fills = [first + d * DAY + (rng.randrange(DAY) if rng.random() < 0.7 else DAY - 1 - rng.randrange(3600))
                 for d in days for _ in range(rng.choice([1, 3]))]
        fills += [WINDOW_START + rng.randrange(-DAY, 9000)] * rng.randrange(2)
        fills = [t for t in fills if WINDOW_START - WARMUP <= t < NOW]
        points = []
        for p in [midnight - k * DAY for k in range(29, -1, -1)] + [NOW]:
            upto = p - rng.choice([0, 2800, 3590])
            points.append({"timestamp": p, "trade_count": 600000 + sum(1 for t in fills if t <= upto), "realized_pnl": "0"})
        app = SimpleNamespace(cfg=cfg, data=SimpleNamespace(user_pnl=lambda w, interval, store, pts=points: pts))
        actual, conf = conditions([t for t in fills if t >= WINDOW_START])
        r = screening.recent_quick(app, "w", conf, {"wallet": "w", "reason_codes": [], "stage": "quick"}, 365)
        if ACTIVE in r["reason_codes"]:
            rejected += 1
            close += actual >= conf["min_active_days_over"] - 2
            assert actual <= conf["min_active_days_over"], (actual, r["reason_detail"])
        else:
            passed += 1
    assert rejected > 30 and passed > 30 and close > 5, (rejected, passed, close)
    rejected = passed = close = 0
    for _ in range(400):                                         # 参与的回合来自官方逐市场记录
        apart = rng.choice([0, 2, 3])                            # 0：日子随机；2、3：每隔几天参与一次，最接近“参与天数的两倍”
        rounds = [midnight - (i * apart if apart else rng.randrange(-1, 55)) * DAY
                  + 300 * rng.choice([0, 100, 100, rng.randrange(288), 287]) for i in range(rng.randrange(1, 14))]
        fills = [t for s in rounds for t in (s - rng.randrange(DAY), s + rng.randrange(300), s + 300 + rng.randrange(600))
                 if rng.random() < 0.9 and NOW - 50 * DAY <= t <= NOW]
        rows = [{"proxy_wallet": "w", "token_id": str(i), "condition_id": str(i), "slug": five_min(s), "total_pnl": D(1),
                 "module": "v1_ctf", "current_size": D(0), "entry_fees_usdc": D(0), "status": "CLOSED"}
                for i, s in enumerate(rounds)]
        app = SimpleNamespace(cfg=cfg, data=SimpleNamespace(
            user_stats=lambda w, store, n=len(fills): {"all_time_pnl": {"trade_count": n}},
            positions=lambda w, status, store, rows=rows: rows if status == "CLOSED" else []))
        actual, conf = conditions(fills)
        over, need = conf["min_active_days_over"], conf["min_daily_trades"]
        r = screening.quick_screen(app, "w", "crypto5m", conf, None, 50)
        if r["status"] == "rejected":
            rejected += 1
            close += actual == over
            assert actual <= over or len(fills) < need * actual, (over, need, actual, len(fills), r["reason_detail"])
        else:
            passed += 1
    assert rejected > 30 and passed > 30 and close > 5, (rejected, passed, close)

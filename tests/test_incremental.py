"""成交与活动数据流的拉取：修正 1（起始时间）、修正 7（跨页的相同成交、每页之后中断）、重复执行。
SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import httpx
import pytest

from pm_data.http import HttpError
from pm_data.incremental import FeedWalker, number_repeats, resolve_since, slices
from tests.conftest import make_env
from tests.fixtures.fakeapi import NOW, T0, FakeExchange


def scenario(ex: FakeExchange) -> str:
    """7 笔成交，其中 4 笔完全相同（同一交易、同一秒），每页 3 行时必然跨页。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 5, "0.5")
    tx = ex._tx()
    for _ in range(4):
        ex.trade(T0 + 20, c, 0, "BUY", 2, "0.5", tx=tx)
    ex.trade(T0 + 30, c, 0, "SELL", 3, "0.6")
    ex.trade(T0 + 40, c, 1, "BUY", 1, "0.4", role="maker")
    return c


def counts(e, wallet):
    return {r[0]: r[1] for r in e.storage.rows(
        "SELECT 'activity', COUNT(*) FROM api_activity WHERE wallet = ? UNION ALL "
        "SELECT variant, COUNT(*) FROM api_trades WHERE wallet = ? GROUP BY variant", [wallet, wallet])}


def test_resolve_since_never_sends_zero():
    assert resolve_since("all", 1000) == 1 and resolve_since(None, 1000) == 1 and resolve_since(0, 1000) == 1
    assert resolve_since("90d", 10 ** 9) == 10 ** 9 - 90 * 86400
    assert resolve_since("2026-06-01", 0) == 1780272000


def test_slices_do_not_share_endpoints():
    s = slices(1, 100, 30)
    assert s == [(71, 100), (41, 70), (11, 40), (1, 10)]
    covered = [t for lo, hi in s for t in range(lo, hi + 1)]
    assert sorted(covered) == list(range(1, 101))            # 没有重叠，也没有缺口


def test_start_is_always_sent_so_history_older_than_three_years_is_kept(cfg, ex):
    """修正 1：不带 start（或 start=0）时接口只返回最近三年。"""
    c = scenario(ex)
    old = NOW - 4 * 365 * 86400
    ex.trade(old, c, 0, "BUY", 9, "0.5")
    e = make_env(cfg, ex)
    # 修正前的请求方式：不带 start，丢掉 4 年前的那一笔
    res = e.client.get(e.data.ep("/v2/trades"), {"user": ex.wallet, "taker_only": False, "limit": 100,
                                                 "filter_type": "TOKENS", "filter_amount": "0.000001"})
    assert len(res.payload["data"]) == 7
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert counts(e, ex.wallet)["all"] == 8
    feed_calls = [q for p, q in ex.calls if p in ("/v2/trades", "/v2/activity") and "user" in q and "start" in q]
    assert feed_calls and all(int(q["start"]) >= 1 for q in feed_calls)
    e.storage.close()


def test_identical_fills_split_across_pages_are_all_kept(cfg, ex):
    """修正 7：完全相同的多笔成交分到两页时，第二页的不能被当成重复丢掉。"""
    scenario(ex)
    e = make_env(cfg, ex)                                    # 每页 3 行
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    n = counts(e, ex.wallet)
    assert n == {"activity": 8, "all": 7, "taker": 6}
    assert e.storage.one("SELECT MAX(dup_seq) FROM api_trades WHERE variant = 'all'") == 3
    for r in out["feeds"].values():
        assert r.consistent and r.rows_refetched == 0
    # 修正前的做法（只在单页内编号）会丢行：演示旧逻辑
    rows = [{"row_key": "k"}, {"row_key": "k"}]
    page1, page2 = number_repeats([dict(rows[0])]), number_repeats([dict(rows[1])])
    assert page1[0]["dup_seq"] == page2[0]["dup_seq"] == 0   # 两页各编一次号 -> 键相同 -> 第二行被丢
    assert [r["dup_seq"] for r in number_repeats([dict(r) for r in rows])] == [0, 1]
    e.storage.close()


@pytest.mark.parametrize("path,fail_at", [("/v2/trades", 2), ("/v2/trades", 3), ("/v2/trades", 4),
                                          ("/v2/trades", 5), ("/v2/activity", 2), ("/v2/activity", 3)])
def test_interrupt_after_each_page_then_resume_gives_same_rows(cfg, path, fail_at):
    """在每一页之后各中断一次，续传后的行数都要与一次跑完相同；续传用时间边界重新查询，不用旧游标。"""
    ex = FakeExchange()
    scenario(ex)
    ex.fail_plan[path] = [fail_at, fail_at + 1, fail_at + 2]          # 这一页连同重试都失败
    e = make_env(cfg, ex)
    with pytest.raises(HttpError):
        e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    before = len(ex.calls)
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert counts(e, ex.wallet) == {"activity": 8, "all": 7, "taker": 6}
    resumed = [q for p, q in ex.calls[before:] if p == path]
    assert resumed and "cursor" not in resumed[0]                      # 续传的第一个请求不带旧游标
    assert e.storage.one("SELECT COUNT(*) FROM (SELECT row_key, dup_seq, variant FROM api_trades GROUP BY ALL "
                         "HAVING COUNT(*) > 1)") == 0
    e.storage.close()


def test_repeat_run_adds_no_rows_and_new_data_is_appended(cfg, ex):
    c = scenario(ex)
    e = make_env(cfg, ex)
    e.data.fetch_wallet(ex.wallet, "all", end=NOW - 1000, parallel=1)
    first = counts(e, ex.wallet)
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW - 1000, parallel=1)
    assert counts(e, ex.wallet) == first and all(r.rows_stored == 0 for r in out["feeds"].values())
    ex.trade(NOW - 500, c, 0, "BUY", 1, "0.5")                        # 之后新增的一笔
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    after = counts(e, ex.wallet)
    assert after == {"activity": first["activity"] + 1, "all": first["all"] + 1, "taker": first["taker"] + 1}
    assert out["feeds"]["trades_all"].rows_stored == 1
    e.storage.close()


def test_window_then_full_history_fills_the_older_part(cfg, ex):
    scenario(ex)
    e = make_env(cfg, ex)
    e.data.fetch_wallet(ex.wallet, T0 + 25, end=NOW, parallel=1)       # 只取 T0+25 之后
    assert counts(e, ex.wallet)["all"] == 2
    st = e.storage.feed_state(ex.wallet, "trades_all")
    assert st["covered_from"] == T0 + 25
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert counts(e, ex.wallet) == {"activity": 8, "all": 7, "taker": 6}
    assert e.storage.feed_state(ex.wallet, "trades_all")["covered_from"] == 1
    e.storage.close()


def test_plan_windows():
    assert FeedWalker.plan(None, 1, 100, "resume") == [(1, 100, None)]
    done = {"status": "complete", "covered_from": 1, "covered_to": 60}
    assert FeedWalker.plan(done, 1, 100, "resume") == [(60, 100, None)]
    assert FeedWalker.plan(done, 1, 60, "resume") == []
    running = {"status": "running", "window_start": 1, "window_end": 100, "boundary": 40}
    assert FeedWalker.plan(running, 1, 100, "resume") == [(1, 100, 40)]

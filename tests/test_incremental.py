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
    ex.fail_plan[path] = list(range(fail_at, fail_at + 6))            # 这一页连同重试、换成新的查询再试，都失败
    e = make_env(cfg, ex)
    with pytest.raises(HttpError):
        e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    ex.fail_plan.clear()                                              # 接口恢复
    before = len(ex.calls)
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert counts(e, ex.wallet) == {"activity": 8, "all": 7, "taker": 6}
    resumed = [q for p, q in ex.calls[before:] if p == path]
    assert resumed and "cursor" not in resumed[0]                      # 续传的第一个请求不带旧游标
    assert e.storage.one("SELECT COUNT(*) FROM (SELECT row_key, dup_seq, variant FROM api_trades GROUP BY ALL "
                         "HAVING COUNT(*) > 1)") == 0
    e.storage.close()


def test_page_too_deep_for_the_server_is_reached_by_a_new_query(cfg, ex):
    """翻得太深的那一页，官方服务端固定超时（2026-12-26 实测：一个钱包的吃单成交第 65 页，同一个游标换每页行数也一样）。
    从已经入库的位置重新查询就取得到：一次执行取完，不多不少；重试次数也不按“接口不可用”那样用满。"""
    scenario(ex)
    ex.feed_deep = 6                                                  # 每页 3 行：第三页开始取不到
    e = make_env(cfg.with_overrides({"http.max_retries": 9}), ex)
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert counts(e, ex.wallet) == {"activity": 8, "all": 7, "taker": 6}
    assert e.storage.one("SELECT MAX(dup_seq) FROM api_trades WHERE variant = 'all'") == 3      # 跨着断点的 4 笔相同成交都在
    assert all(r.consistent for r in out["feeds"].values())
    assert e.storage.feed_state(ex.wallet, "trades_all")["status"] == "complete"
    failed = [q for p, q in ex.calls if q.get("cursor", "0:").split(":")[0] == "6"]
    assert len(failed) == 5 * len({(q.get("taker_only"), q.get("sort_direction")) for q in failed})
    e.storage.close()


def test_deep_page_without_any_progress_is_still_an_error(cfg, ex):
    """新的查询也没有往前走一步：不再绕圈子，照旧报错；接口恢复之后接着取完。"""
    scenario(ex)
    ex.feed_deep = 3                                                  # 4 笔同一秒的成交占满一页：换新的查询也过不去
    e = make_env(cfg, ex)
    with pytest.raises(HttpError, match="503"):
        e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert len(ex.calls) < 40
    ex.feed_deep = None
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert counts(e, ex.wallet) == {"activity": 8, "all": 7, "taker": 6}
    e.storage.close()


class Broken:
    """一个钱包 30 笔成交、每页 3 行的数据流，时间是虚拟的，重试用出厂配置。reply(第几次请求, 时刻, 偏移) 给出这次的失败，None 是正常。"""

    def __init__(self, cfg, tmp_path, reply, n: int = 30):
        from pm_data.collectors.data_api import DataApiCollector
        from pm_data.config import load_config
        from pm_data.http import ApiClient
        from pm_data.storage import Storage
        self.ex, self.t, self.calls = FakeExchange(), 0.0, []
        c = self.ex.market(1, "btc-updown-15m-1780000200")
        for i in range(n):
            self.ex.trade(T0 + i, c, 0, "BUY", 1, "0.5")

        def handler(req):
            off = int(dict(req.url.params).get("cursor", "0:").split(":")[0])
            r = reply(len(self.calls) + 1, self.t, off)
            self.calls.append((self.t, getattr(r, "status_code", 200 if r is None else None)))
            if isinstance(r, Exception):
                raise r
            return r or self.ex.handler(req)

        def sleep(s):
            self.t += s + 1e-6
        shipped = load_config(env_file=tmp_path / "none.env", data_dir=tmp_path / "data").with_overrides(
            {"apis.data.page_size": 3, "storage.min_free_gb": 0})
        self.st = Storage(shipped, ":memory:")
        client = ApiClient(shipped, transport=httpx.MockTransport(handler), sleep=sleep, clock=lambda: self.t, rng=lambda: 0.5)
        self.spec = DataApiCollector(shipped, client, self.st, "r").feed_specs(self.ex.wallet)["trades_all"]
        self.walker = FeedWalker(client, self.st, "r", 3)

    def fetch(self, mode: str = "resume"):
        return self.walker.fetch(self.ex.wallet, self.spec, 1, NOW, mode)


@pytest.mark.parametrize("first", [1, 4], ids=["first_page", "after_stored_rows"])
@pytest.mark.parametrize("seconds, reply", [
    (60, lambda: httpx.ConnectError("network is unreachable")), (60, lambda: httpx.ReadTimeout("timed out")),
    (60, lambda: httpx.Response(429, json={})), (90, lambda: httpx.Response(429, headers={"retry-after": "15"}, json={})),
    (60, lambda: httpx.Response(503, json={}))], ids=["offline", "read_timeout", "429", "429_retry_after", "503"])
def test_an_outage_of_a_minute_is_survived_wherever_it_starts(cfg, tmp_path, first, seconds, reply):
    """断网、限流一分钟：不管是第一页，还是已经有行入库之后，都撑得过去。只对换得了新查询的失败少重试，别的也跟着少重试的话，
    7.5 秒就放弃了。"""
    until = {}

    def outage(n, t, off):
        if n >= first:
            until.setdefault("t", t + seconds)
        return reply() if t < until.get("t", -1) else None
    b = Broken(cfg, tmp_path, outage)
    r = b.fetch()
    assert (r.rows_stored, r.rows_returned, r.consistent) == (30, 30, True) and b.st.count("api_trades") == 30


@pytest.mark.parametrize("code", [400, 404, 524])
def test_a_refused_page_is_an_error_at_once(cfg, tmp_path, code):
    """换新查询只用在客户端会重试的失败上（http.retry_statuses）；别的，例如接口说请求不对，照旧立刻报错。"""
    b = Broken(cfg, tmp_path, lambda n, t, off: httpx.Response(code, json={}) if off >= 6 else None)
    with pytest.raises(HttpError, match=str(code)):
        b.fetch()
    assert [c for _, c in b.calls] == [200, 200, code]


def test_a_new_query_also_waits_as_long_as_the_server_asked(cfg, tmp_path):
    """服务端给了 Retry-After，就至少等那么久再来；换一个新的查询也一样。"""
    b = Broken(cfg, tmp_path, lambda n, t, off: httpx.Response(503, headers={"retry-after": "30"}, json={}) if off >= 6 else None)
    assert b.fetch().rows_stored == 30
    gaps = [later[0] - now[0] for now, later in zip(b.calls, b.calls[1:]) if now[1] == 503]
    assert gaps and min(gaps) >= 30


def test_a_wait_longer_than_the_limit_is_an_error_at_once(cfg, tmp_path):
    """要等 600 秒，超过 http.max_retry_after_seconds：立刻报错，不能换成新的查询一直问下去。"""
    b = Broken(cfg, tmp_path, lambda n, t, off: httpx.Response(503, headers={"retry-after": "600"}, json={}) if off >= 6 else None)
    with pytest.raises(HttpError, match="Retry-After"):
        b.fetch()
    assert sum(c == 503 for _, c in b.calls) == 1


def test_force_killed_while_clearing_does_not_look_complete(cfg, tmp_path, monkeypatch):
    """--force 清掉旧数据的中途被杀：再执行一次要重新取，不能以为已经取完了、留下一个空的数据流。"""
    b = Broken(cfg, tmp_path, lambda n, t, off: None)
    b.fetch()
    real = b.st.execute
    for stop in (1, 2):                                               # 在第几条删除语句之前被杀
        seen = []

        def execute(sql, params=None):
            seen.append(sql)
            if len(seen) == stop:
                raise KeyboardInterrupt
            return real(sql, params)
        monkeypatch.setattr(b.st, "execute", execute)
        with pytest.raises(KeyboardInterrupt):
            b.fetch("force")
        monkeypatch.setattr(b.st, "execute", real)
        b.fetch()
        assert b.st.count("api_trades") == 30, stop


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

"""请求层：限速、重试、Retry-After、翻页断点（修正 2、3）、小数解析。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal

import httpx
import pytest

from pm_data.http import (ApiClient, DiskSpaceError, Endpoint, HttpError, MemoryFetchLog, PaginationError, Repeated,
                          TokenBucket, ensure_free_space, loads, parse_retry_after, query)

EP = Endpoint("data", "https://data.example.invalid", "/v2/positions", "data_positions")


def client(cfg, handler, log=None, sleeps=None):
    return ApiClient(cfg, transport=httpx.MockTransport(handler), fetch_log=log or MemoryFetchLog(),
                     sleep=(sleeps.append if sleeps is not None else (lambda s: None)))


def paged(rows, fail_on=None):
    """rows 分页的假接口；fail_on：第几次请求返回 500（从 1 数起）。"""
    hits = {"n": 0, "cursors": []}

    def handler(request):
        hits["n"] += 1
        q = dict(request.url.params)
        hits["cursors"].append(q.get("cursor"))
        if fail_on and hits["n"] in fail_on:
            return httpx.Response(500, json={"error": "boom"})
        off = int(q.get("cursor") or 0)
        limit = int(q["limit"])
        more = off + limit < len(rows)
        return httpx.Response(200, json={"data": rows[off:off + limit],
                                         "pagination": {"has_more": more, "next_cursor": str(off + limit) if more else None}})
    return handler, hits


def test_token_bucket_waits_when_empty():
    now = [0.0]
    slept = []
    b = TokenBucket(2, 2, clock=lambda: now[0], sleep=lambda s: (slept.append(s), now.__setitem__(0, now[0] + s)))
    assert b.acquire() == 0 and b.acquire() == 0
    assert b.acquire() == pytest.approx(0.5) and slept == [pytest.approx(0.5)]


def test_parse_retry_after_seconds_and_date():
    assert parse_retry_after("7") == 7.0 and parse_retry_after(None) is None and parse_retry_after("x") is None
    assert parse_retry_after("Wed, 21 Oct 2026 07:28:10 GMT", now=1792567680.0) == pytest.approx(10.0, abs=1)


def test_numbers_are_parsed_as_decimal_not_float():
    assert loads('{"size": 0.1, "n": 3}') == {"size": Decimal("0.1"), "n": 3}


def test_retry_honours_retry_after_then_succeeds(cfg):
    calls, sleeps = [], []

    def handler(request):
        calls.append(1)
        if len(calls) == 1:
            return httpx.Response(429, headers={"Retry-After": "3"}, json={"error": "slow down"})
        return httpx.Response(200, json={"data": []})
    c = client(cfg, handler, sleeps=sleeps)
    assert c.get(EP, {}).payload == {"data": []} and sleeps == [3.0]


def test_5xx_gives_up_after_max_retries_and_4xx_is_not_retried(cfg):
    n = [0]

    def always_500(request):
        n[0] += 1
        return httpx.Response(503, json={})
    with pytest.raises(HttpError) as e:
        client(cfg, always_500).get(EP, {})
    assert e.value.status_code == 503 and n[0] == 3          # 1 次 + 重试 2 次
    m = [0]

    def not_found(request):
        m[0] += 1
        return httpx.Response(400, json={"error": "bad"})
    with pytest.raises(HttpError):
        client(cfg, not_found).get(EP, {})
    assert m[0] == 1


def test_empty_result_is_not_an_error(cfg):
    handler, _ = paged([])
    assert [p.items for p in client(cfg, handler).paginate(EP, {"user": "u"})] == [[]]


def test_only_get_and_readonly_post(cfg):
    with pytest.raises(ValueError):
        client(cfg, lambda r: httpx.Response(200, json={})).request("DELETE", "https://x.invalid")


def test_page_is_checkpointed_only_after_the_consumer_stored_it(cfg):
    """修正 2：页面还没存好就记为完成，中断会永久丢一页。现在消费者中途退出时，这一页没有断点记录。"""
    rows = list(range(7))
    handler, hits = paged(rows)
    log = MemoryFetchLog()
    c = client(cfg, handler, log)
    it = c.paginate(EP, {"user": "u"}, resume=True)
    first = next(it)
    assert first.items == [0, 1, 2] and log.rows == []        # 取到了第一页，但还没“存好”：没有记录
    second = next(it)                                          # 来取第二页，说明第一页已存好
    assert [r["status"] for r in log.rows] == ["page"] and log.rows[0]["cursor"] == "3"
    it.close()                                                 # 第二页处理到一半进程结束
    seen = [x for p in c.paginate(EP, {"user": "u"}, resume=True) for x in p.items]
    assert seen == [3, 4, 5, 6]                                # 续传从第二页重新取，没有丢
    assert second.items == [3, 4, 5]


def test_error_resumes_from_the_failed_page_not_from_the_start(cfg):
    """修正 3：出错后续传会从头开始。现在从失败那一页的游标继续。"""
    rows = list(range(9))
    handler, hits = paged(rows, fail_on={3, 4, 5})            # 第三页连续失败（含重试）
    log = MemoryFetchLog()
    c = client(cfg, handler, log)
    got = []
    with pytest.raises(HttpError):
        for p in c.paginate(EP, {"user": "u"}, resume=True):
            got += p.items
    assert got == [0, 1, 2, 3, 4, 5] and log.rows[-1]["status"] == "error" and log.rows[-1]["cursor"] == "6"
    before = hits["n"]
    got += [x for p in c.paginate(EP, {"user": "u"}, resume=True) for x in p.items]
    assert got == rows and hits["n"] - before == 1 and hits["cursors"][-1] == "6"
    assert list(c.paginate(EP, {"user": "u"}, resume=True)) == []      # 已完成：不再请求
    assert hits["n"] - before == 1


def test_starting_over_voids_the_older_checkpoint_before_the_first_page_arrives(cfg):
    """同一个任务改成从头翻，第一页还没存好就中断：更早那次翻页的断点不能再用。修复前断点要等新的第一页存好才更新，下一次
    续传拿到的是更早的游标，与重新取的第一页接在一起会漏行。"""
    handler, hits = paged(list(range(7)), fail_on={2, 3, 4})
    log = MemoryFetchLog()
    c = client(cfg, handler, log)
    task = {"checkpoint": {"_snapshot": "s1"}}
    with pytest.raises(HttpError):
        list(c.paginate(EP, {"user": "u"}, resume=True, **task))                  # 第二页失败：断点停在游标 3
    assert (log.rows[-1]["status"], log.rows[-1]["cursor"]) == ("error", "3")
    it = c.paginate(EP, {"user": "u"}, **task)                                    # 从头翻
    assert next(it).items == [0, 1, 2]
    it.close()                                                                    # 第一页还没存好，进程就结束了
    n = len(hits["cursors"])
    seen = [x for p in c.paginate(EP, {"user": "u"}, resume=True, **task) for x in p.items]
    assert hits["cursors"][n:] == [None, "3", "6"] and seen == list(range(7))


def test_pagination_detects_gap_and_stuck_cursor(cfg):
    def gap(request):
        return httpx.Response(200, json={"data": [1], "pagination": {"has_more": True, "next_cursor": None}})
    with pytest.raises(PaginationError):
        list(client(cfg, gap).paginate(EP, {}))

    def stuck(request):
        return httpx.Response(200, json={"data": [1], "pagination": {"has_more": True, "next_cursor": "same"}})
    with pytest.raises(PaginationError):
        list(client(cfg, stuck).paginate(EP, {}))


def test_query_cleaning_and_repeated_params(cfg):
    assert query({"a": None, "b": True, "c": ["x", "y"], "d": Repeated(["1", "2"])}) == \
        {"b": "true", "c": "x,y", "d": ["1", "2"]}
    seen = {}

    def handler(request):
        seen["url"] = str(request.url)
        return httpx.Response(200, json=[])
    client(cfg, handler).get(Endpoint("gamma", "https://g.example.invalid", "/markets", "gamma"),
                             {"condition_ids": Repeated(["0x1", "0x2"]), "limit": 50})
    assert "condition_ids=0x1&condition_ids=0x2" in seen["url"]


def test_disk_space_floor(tmp_path):
    assert ensure_free_space(tmp_path, 0) > 0
    with pytest.raises(DiskSpaceError, match="磁盘剩余"):
        ensure_free_space(tmp_path, 10 ** 9)


def test_stateless_request_neither_sends_nor_keeps_cookies(cfg):
    """取网页用单独的、无状态的客户端：对方设置的 Cookie 不留下，之后的请求不会带着它。"""
    seen = []

    def handler(request):
        seen.append((request.url.host, request.headers.get("cookie")))
        if request.url.path.startswith("/profile/"):
            return httpx.Response(200, text="<html></html>", headers={"set-cookie": "sid=abc123; Path=/"})
        return httpx.Response(200, json={"data": {}}, headers={"set-cookie": "api=1; Path=/"})
    c = client(cfg, handler)
    page = "https://page.example.invalid/profile/x"
    res = c.request("GET", page, raw=True, archive=False, stateless=True, headers={"User-Agent": "Mozilla/5.0"})
    assert res.payload == "<html></html>" and len(c.client.cookies) == 0
    c.request("GET", page, raw=True, archive=False, stateless=True)                # 再取一次页面也不带
    c.request("GET", "https://page.example.invalid/api", archive=False)           # 同一个域名的普通请求也不带
    assert [ck for _, ck in seen] == [None, None, None]
    # 没有 stateless 的请求照旧共用一个客户端（行为不变）
    c.request("GET", "https://page.example.invalid/api", archive=False)
    assert seen[-1][1] == "api=1"
    c.close()

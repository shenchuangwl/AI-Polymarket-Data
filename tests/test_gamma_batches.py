"""按条件编号补市场元数据：少发请求、几批同时取，结果与逐批取完全相同。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import threading
from types import SimpleNamespace

import httpx
import pytest

from pm_data.http import HttpError
from tests.conftest import make_env
from tests.fixtures.fakeapi import FakeExchange, cid


def updown(ex: FakeExchange, n: int, closed: bool = True) -> str:
    return ex.market(n, f"btc-updown-5m-{1780000200 + n * 300}", closed=closed)


def market_calls(ex: FakeExchange) -> list[dict]:
    return [q for p, q in ex.calls if p == "/markets"]


def asked(q: dict) -> list[str]:
    ids = q["condition_ids"]
    return ids if isinstance(ids, list) else [ids]


def test_markets_found_among_the_closed_ones_are_not_asked_for_again(cfg, ex):
    """成交里的市场绝大多数已经结束：一批全都找到了就不再问未结束的；没找到的才再问，而且只问没找到的。"""
    closed = [updown(ex, i) for i in range(1, 7)]
    still_open = updown(ex, 7, closed=False)
    e = make_env(cfg.with_overrides({"apis.gamma.condition_batch": 3}), ex)
    assert e.gamma.markets_by_conditions(closed)["fetched"] == 6
    assert [q.get("closed") for q in market_calls(ex)] == ["true", "true"]
    ex.calls.clear()
    e.storage.execute("DELETE FROM dim_markets")
    res = e.gamma.markets_by_conditions(closed[:2] + [still_open])
    assert res["fetched"] == 3 and res["missing"] == []
    assert [(q.get("closed"), len(asked(q))) for q in market_calls(ex)] == [("true", 3), (None, 1)]
    e.storage.close()


def test_a_market_that_closes_between_the_two_questions_is_not_reported_missing(cfg, ex):
    """问已结束的时候它还没结束，问未结束的时候它刚好结束：两次都不会返回它。还缺的要再问一次已结束的。"""
    c = updown(ex, 1, closed=False)

    def handler(request: httpx.Request) -> httpx.Response:
        resp = ex.handler(request)
        ex.markets[c]["closed"] = True                           # 第一次应答之后就结束了
        return resp
    e = make_env(cfg, SimpleNamespace(handler=handler))
    res = e.gamma.markets_by_conditions([c, cid(99)])
    assert res["fetched"] == 1 and res["missing"] == [cid(99)]   # 真的查不到的仍然要报出来
    assert e.storage.one("SELECT closed FROM dim_markets WHERE condition_id = ?", [c])
    e.storage.close()


@pytest.mark.parametrize("threads", [1, 4])
def test_several_batches_are_fetched_at_the_same_time(cfg, ex, threads):
    ids = [updown(ex, i, closed=i % 5 != 0) for i in range(1, 121)]
    lock, now, most = threading.Lock(), [0], [0]
    together = threading.Barrier(threads)

    def handler(request: httpx.Request) -> httpx.Response:
        with lock:
            now[0] += 1
            most[0] = max(most[0], now[0])
        try:
            together.wait(timeout=0.5)                           # 凑不齐也不要紧，最后几批本来就凑不齐
        except threading.BrokenBarrierError:
            pass
        with lock:
            resp = ex.handler(request)
            now[0] -= 1
        return resp
    e = make_env(cfg.with_overrides({"apis.gamma.condition_batch": 10, "apis.gamma.threads": threads}),
                 SimpleNamespace(handler=handler))
    res = e.gamma.markets_by_conditions(ids + [cid(999)])
    assert most[0] == threads
    assert (res["requested"], res["fetched"], res["cached"], res["missing"]) == (121, 120, 0, [cid(999)])
    assert e.storage.count("dim_markets") == 120 and e.storage.count("dim_tokens") == 240
    assert {r[0] for r in e.storage.rows("SELECT condition_id FROM dim_markets WHERE NOT closed")} == set(ids[4::5])
    e.storage.close()


def test_an_error_in_one_batch_is_raised_and_what_was_stored_is_not_fetched_again(cfg, ex):
    ids = sorted(updown(ex, i) for i in range(1, 13))
    broken = [True]

    def handler(request: httpx.Request) -> httpx.Response:
        if broken[0] and ids[-1] in request.url.params.get_list("condition_ids"):
            return httpx.Response(500, json={"error": "boom"})
        return ex.handler(request)
    e = make_env(cfg.with_overrides({"apis.gamma.condition_batch": 3, "apis.gamma.threads": 2, "http.max_retries": 0}),
                 SimpleNamespace(handler=handler))
    with pytest.raises(HttpError):
        e.gamma.markets_by_conditions(ids)
    broken[0] = False
    stored = e.storage.count("dim_markets")
    assert stored == 9
    res = e.gamma.markets_by_conditions(ids)
    assert res["cached"] == stored and res["fetched"] == 3 and res["missing"] == []
    e.storage.close()


def test_the_packaged_defaults_ask_four_batches_at_a_time(cfg):
    assert cfg.get("apis.gamma.threads") == 4


def test_a_market_is_never_stored_without_its_tokens(cfg, ex, monkeypatch):
    """市场和它的两个代币要么一起入库，要么都不入：进程停在两条写入之间的话，以后会把它当成已经有了，不再去问，
    而没有代币那一行就不知道结算结果，近期口径的盈利从此悄悄算错。"""
    ids = [updown(ex, i) for i in range(1, 4)]
    e = make_env(cfg, ex)
    real = e.storage.insert_rows

    def interrupted(table, rows, **kw):
        if table == "dim_tokens":
            raise KeyboardInterrupt
        return real(table, rows, **kw)
    monkeypatch.setattr(e.storage, "insert_rows", interrupted)
    with pytest.raises(KeyboardInterrupt):
        e.gamma.markets_by_conditions(ids)
    assert e.storage.count("dim_markets") == 0
    monkeypatch.setattr(e.storage, "insert_rows", real)
    assert e.gamma.markets_by_conditions(ids)["fetched"] == 3
    assert e.storage.count("dim_markets") == 3 and e.storage.count("dim_tokens") == 6
    e.storage.close()


def test_a_market_stored_without_its_tokens_by_an_older_version_is_asked_for_again(cfg, ex):
    ids = [updown(ex, i) for i in range(1, 4)]
    e = make_env(cfg, ex)
    e.gamma.markets_by_conditions(ids)
    e.storage.execute("DELETE FROM dim_tokens WHERE condition_id = ?", [ids[1]])
    for refresh_open in (True, False):
        res = e.gamma.markets_by_conditions(ids, refresh_open=refresh_open)
        assert (res["fetched"], res["cached"]) == ((1, 2) if refresh_open else (0, 3))
    assert e.storage.count("dim_tokens") == 6
    e.storage.execute("DELETE FROM dim_tokens WHERE condition_id = ?", [ids[2]])
    assert e.gamma.markets_by_conditions(ids, refresh_open=False)["fetched"] == 1
    e.storage.close()


@pytest.mark.parametrize("body", [{"error": "busy"}, "maintenance"])
def test_an_answer_that_is_not_a_list_is_an_error_not_an_empty_result(cfg, ex, body):
    """HTTP 200、内容却不是列表：接口出了问题。当成“查不到这些市场”的话，它们的盈亏会被漏掉。"""
    c = updown(ex, 1)
    e = make_env(cfg, SimpleNamespace(handler=lambda request: httpx.Response(200, json=body)))
    with pytest.raises(HttpError, match="列表"):
        e.gamma.markets_by_conditions([c])
    e.storage.close()

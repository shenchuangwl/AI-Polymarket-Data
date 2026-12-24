"""Data API 的默认参数陷阱（修正 4、5、6）和持仓续传。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import pytest

from pm_data.http import HttpError
from tests.conftest import make_env
from tests.fixtures.fakeapi import NOW, T0, FakeExchange


def build(ex: FakeExchange) -> str:
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 5, "0.5", role="taker")
    ex.trade(T0 + 20, c, 0, "BUY", 4, "0.5", role="maker")
    ex.trade(T0 + 30, c, 0, "BUY", "0.004", "0.5", role="maker")       # 小于 0.01 份
    ex.withdraw(T0 + 40, 10)
    ex.activity.append({**ex.activity[0], "type": "TIP", "timestamp": T0 + 50, "transaction_hash": ex._tx()})
    return c


def test_default_taker_only_hides_maker_fills(cfg, ex):
    """修正 4：/v2/trades 默认 taker_only=true，只给吃单成交。"""
    build(ex)
    e = make_env(cfg, ex)
    default = e.client.get(e.data.ep("/v2/trades"), {"user": ex.wallet, "start": 1, "limit": 100}).payload["data"]
    assert len(default) == 1
    ex.calls.clear()
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert e.storage.count("api_trades", "variant = 'all'") == 3
    assert e.storage.count("api_trades", "variant = 'taker'") == 1
    assert all(q.get("taker_only") in ("true", "false") for p, q in ex.calls if p == "/v2/trades")
    e.storage.close()


def test_default_filter_amount_hides_tiny_fills_and_zero_means_the_same(cfg, ex):
    """修正 5：默认 filter_amount=0.01 会隐去更小的成交，传 0 也一样；要传一个很小的正数。"""
    build(ex)
    e = make_env(cfg, ex)
    for amount in (None, 0):
        got = e.client.get(e.data.ep("/v2/trades"), {"user": ex.wallet, "start": 1, "limit": 100,
                                                     "taker_only": False, "filter_amount": amount}).payload["data"]
        assert len(got) == 2
    ex.calls.clear()
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    sizes = sorted(str(r[0]) for r in e.storage.rows("SELECT size FROM api_trades WHERE variant = 'all'"))
    assert sizes == ["0.004000", "4.000000", "5.000000"]
    assert all(q.get("filter_amount") == "0.000001" and q.get("filter_type") == "TOKENS"
               for p, q in ex.calls if p == "/v2/trades")
    e.storage.close()


def test_deposits_withdrawals_and_tips_are_requested_explicitly(cfg, ex):
    """修正 6：/v2/activity 默认去掉充值和提现；TIP 默认不返回，要在 type 里写明。"""
    build(ex)
    e = make_env(cfg, ex)
    default = e.client.get(e.data.ep("/v2/activity"), {"user": ex.wallet, "start": 1, "limit": 100}).payload["data"]
    assert {r["type"] for r in default} == {"TRADE"}
    ex.calls.clear()
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    types = dict(e.storage.rows("SELECT type, COUNT(*) FROM api_activity GROUP BY 1"))
    assert types == {"DEPOSIT": 1, "WITHDRAWAL": 1, "TRADE": 3, "TIP": 1}
    acts = [q for p, q in ex.calls if p == "/v2/activity"]
    assert all(q["exclude_deposits_withdrawals"] == "false" and "TIP" in q["type"] and q["sort_direction"] == "ASC"
               for q in acts)
    e.storage.close()


def test_positions_all_pages_and_resume_from_failed_page(cfg):
    """持仓没有时间戳：出错后从失败那一页的游标继续（修正 3），取完再整体替换。"""
    ex = FakeExchange()
    c1 = ex.market(1, "btc-updown-15m-1780000200")
    c2 = ex.market(2, "eth-updown-15m-1780000200")
    c3 = ex.market(3, "sol-updown-15m-1780000200")
    for i, c in enumerate((c1, c2, c3)):
        ex.trade(T0 + 10 + i, c, 0, "BUY", 5, "0.5")
        ex.trade(T0 + 20 + i, c, 1, "BUY", 5, "0.4")
        ex.redeem(T0 + 900 + i, c, 0, 5, 5)                       # 一侧平掉（CLOSED），另一侧留着（OPEN）
    e = make_env(cfg, ex)
    e.cfg = cfg.with_overrides({"apis.data.page_size": 2})
    e.data.page_size = 2
    ex.fail_plan["/v2/positions"] = [2, 3, 4]                      # OPEN 的第二页失败
    with pytest.raises(HttpError):
        e.data.positions(ex.wallet, "OPEN", snapshot="snap1")
    assert e.storage.count("api_positions", "status_query = 'OPEN'") == 0        # 没取完：不替换
    n_before = len([1 for p, q in ex.calls if p == "/v2/positions"])
    rows = e.data.positions(ex.wallet, "OPEN", snapshot="snap1")
    assert len(rows) == 3 and e.storage.count("api_positions", "status_query = 'OPEN'") == 3
    resumed = [q for p, q in ex.calls if p == "/v2/positions"][n_before:]
    assert resumed[0].get("cursor") == "2:2" and len(resumed) == 1               # 只重取失败的那一页
    assert e.storage.count("api_positions", "status_query LIKE '_staging%'") == 0
    assert len(e.data.positions(ex.wallet, "CLOSED", snapshot="snap1")) == 3
    e.storage.close()

"""Data API 的默认参数陷阱（修正 4、5、6）和持仓续传。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import pytest

from pm_data.http import HttpError
from tests.conftest import make_env
from tests.fixtures.fakeapi import NOW, T0, FakeExchange, page_at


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


@pytest.mark.parametrize("status, again", [("CLOSED", ["2:2"]), ("OPEN", [None, "2:2"])])
def test_positions_all_pages_and_resume_from_failed_page(cfg, status, again):
    """持仓没有时间戳，取完再整体替换。出错后，已平的从失败那一页的游标继续（修正 3），只重取那一页；没平的按市值排，顺序随
    价格变，从第一页重新取。"""
    ex = FakeExchange()
    c1 = ex.market(1, "btc-updown-15m-1780000200")
    c2 = ex.market(2, "eth-updown-15m-1780000200")
    c3 = ex.market(3, "sol-updown-15m-1780000200")
    for i, c in enumerate((c1, c2, c3)):
        ex.trade(T0 + 10 + i, c, 0, "BUY", 5, "0.5")
        ex.trade(T0 + 20 + i, c, 1, "BUY", 5, "0.4")
        ex.redeem(T0 + 900 + i, c, 0, 5, 5)                       # 一侧平掉（CLOSED），另一侧留着（OPEN）
    e = make_env(cfg, ex)
    e.data.positions_page_size = 2
    ex.fail_plan["/v2/positions"] = [2, 3, 4]                      # 第二页失败
    with pytest.raises(HttpError):
        e.data.positions(ex.wallet, status, snapshot="snap1")
    assert e.storage.count("api_positions", f"status_query = '{status}'") == 0   # 没取完：不替换
    n_before = len([1 for p, q in ex.calls if p == "/v2/positions"])
    rows = e.data.positions(ex.wallet, status, snapshot="snap1")
    assert len(rows) == 3 and e.storage.count("api_positions", f"status_query = '{status}'") == 3
    assert [page_at(q) for p, q in ex.calls if p == "/v2/positions"][n_before:] == again
    assert e.storage.count("api_positions", "status_query LIKE '_staging%'") == 0
    other = "OPEN" if status == "CLOSED" else "CLOSED"
    assert len(e.data.positions(ex.wallet, other, snapshot="snap1")) == 3
    e.storage.close()


def _many_open_positions(n: int) -> FakeExchange:
    ex = FakeExchange()
    for i in range(n):
        c = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", closed=False)
        ex.trade(T0 + 10 + i, c, 0, "BUY", 5, "0.5")
    return ex


def test_positions_have_their_own_page_size(cfg):
    """超大钱包的持仓页在每页 1000 行时会超过服务端超时（实测 503）：持仓单独用较小的每页行数。"""
    from pm_data.config import load_config
    default = load_config(env_file=cfg.data_dir / "none.env", data_dir=cfg.data_dir)
    assert int(default.get("apis.data.positions_page_size")) == 500
    assert int(default.get("apis.data.positions_min_page_size")) == 50
    ex = _many_open_positions(3)
    e = make_env(cfg.with_overrides({"apis.data.page_size": 7, "apis.data.positions_page_size": 2}), ex)
    assert len(e.data.positions(ex.wallet, "OPEN", snapshot="s1")) == 3
    assert [q["limit"] for p, q in ex.calls if p == "/v2/positions" and "cursor" not in q] == ["2"] * 2      # 翻了两遍
    e.storage.close()


def test_positions_page_too_heavy_restarts_with_smaller_pages(cfg):
    """某一页重试用完仍是 503：游标里带着每页行数，改不了，所以从第一页用一半的行数重新翻；已暂存的行不重复入库。"""
    ex = _many_open_positions(7)
    ex.positions_heavy = (4, 2)                    # 偏移 4 之后，每页超过 2 行就超时
    e = make_env(cfg.with_overrides({"apis.data.positions_page_size": 4, "apis.data.positions_min_page_size": 1}), ex)
    rows = e.data.positions(ex.wallet, "OPEN", snapshot="s1")
    assert len(rows) == 7 and len({r["token_id"] for r in rows}) == 7
    assert e.storage.count("api_positions", "status_query = 'OPEN'") == 7
    assert e.storage.count("api_positions", "status_query LIKE '_staging%'") == 0
    first_pages = [q["limit"] for p, q in ex.calls if p == "/v2/positions" and "cursor" not in q]
    assert first_pages == ["4", "2", "2"]           # 先按 4 行翻，第二页超时后改成 2 行从头翻，翻完再翻一遍补漏
    e.storage.close()

    ex2 = _many_open_positions(7)                   # 不入库的调用（筛选的快速筛）走同一套逻辑
    ex2.positions_heavy = (4, 2)
    e2 = make_env(cfg.with_overrides({"apis.data.positions_page_size": 4, "apis.data.positions_min_page_size": 1}), ex2)
    assert len(e2.data.positions(ex2.wallet, "OPEN", store=False)) == 7
    e2.storage.close()


def test_positions_page_still_failing_at_minimum_size_raises(cfg):
    """已经降到下限还是 503：照常报错，不能当成取完。"""
    ex = _many_open_positions(7)
    ex.positions_heavy = (4, 0)                    # 偏移 4 之后任何页都超时
    e = make_env(cfg.with_overrides({"apis.data.positions_page_size": 4, "apis.data.positions_min_page_size": 2}), ex)
    with pytest.raises(HttpError) as err:
        e.data.positions(ex.wallet, "OPEN", snapshot="s1")
    assert err.value.status_code == 503
    assert e.storage.count("api_positions", "status_query = 'OPEN'") == 0          # 没取完：不替换
    assert [q["limit"] for p, q in ex.calls if p == "/v2/positions" and "cursor" not in q] == ["4", "2"]
    e.storage.close()

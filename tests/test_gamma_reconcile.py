"""Gamma 的坑、对账口径。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

from pm_data.collectors.gamma import normalize_market
from pm_data.reconcile import official_by_market, reconcile_markdown, reconcile_wallet
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import NOW, T0, FakeExchange, cid


def test_condition_ids_are_repeated_batched_and_both_closed_states_are_queried(cfg, ex):
    for i in range(1, 8):
        ex.market(i, f"btc-updown-15m-{1780000200 + i * 900}", closed=(i % 2 == 0))
    e = make_env(cfg.with_overrides({"apis.gamma.condition_batch": 3}), ex)
    ids = list(ex.markets) + [cid(99)]
    res = e.gamma.markets_by_conditions(ids)
    assert res["requested"] == 8 and res["fetched"] == 7 and res["missing"] == [cid(99)]      # 缺的要报出来
    calls = [q for p, q in ex.calls if p == "/markets"]
    assert all(q["limit"] == "3" for q in calls)                                             # 写明 limit
    assert all(isinstance(q["condition_ids"], list) or len(q["condition_ids"]) == 66 for q in calls)
    asked = [q["condition_ids"] if isinstance(q["condition_ids"], list) else [q["condition_ids"]] for q in calls]
    assert {c for q, cs in zip(calls, asked) if q.get("closed") == "true" for c in cs} == set(ids)
    # 不带 closed 的那一次只问没在已结束的里面找到的
    assert {c for q, cs in zip(calls, asked) if "closed" not in q for c in cs} == {
        c for c in ids if c not in ex.markets or not ex.markets[c]["closed"]}
    assert e.storage.count("dim_markets") == 7 and e.storage.count("dim_tokens") == 14
    before = len(ex.calls)
    again = e.gamma.markets_by_conditions(ids)
    # 已结束的市场不再取；未结束的每次刷新（结算后价格会变）
    assert again["cached"] == 3 and len(ex.calls) > before
    e.storage.close()


def test_comma_joined_condition_ids_return_nothing(cfg, ex):
    """用逗号连成一个参数会返回空列表，状态码仍是 200：这就是为什么要按同名重复发送。"""
    a = ex.market(1, "btc-updown-15m-1780000200")
    b = ex.market(2, "eth-updown-15m-1780000200")
    e = make_env(cfg, ex)
    res = e.client.get(e.gamma.ep("/markets"), {"condition_ids": [a, b], "limit": 50, "closed": True})
    assert res.status_code == 200 and res.payload == []
    e.storage.close()


def test_normalize_market_resolution_and_timeframe():
    m = {"conditionId": "0xAB", "id": 7, "slug": "eth-updown-5m-1792584000", "closed": True,
         "outcomes": '["Up", "Down"]', "outcomePrices": '["1", "0"]', "clobTokenIds": '["11", "22"]',
         "closedTime": "2026-10-21 12:06:20+00", "feesEnabled": True, "feeType": "crypto_fees_v2",
         "makerRebatesFeeShareBps": 10000, "umaResolutionStatus": "", "events": [{"id": 1, "slug": "ev"}]}
    row, toks = normalize_market(m)
    assert row["condition_id"] == "0xab" and row["timeframe"] == "5m" and row["coin"] == "eth"
    assert row["window_start_ts"] == 1792584000 and str(row["closed_time"]) == "2026-10-21 12:06:20"
    # 不靠 umaResolutionStatus 判断有没有结算
    assert [(t["token_id"], t["resolved"], t["final_price"]) for t in toks] == [("11", True, D(1)), ("22", True, D(0))]
    row, toks = normalize_market({**m, "closed": False})
    assert all(not t["resolved"] and t["final_price"] is None for t in toks)


def two_markets(ex: FakeExchange):
    a = ex.market(1, "btc-updown-15m-1780000200", prices=("1", "0"))
    b = ex.market(2, "eth-updown-15m-1780000200", prices=("0", "1"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, a, 0, "BUY", 10, "0.5")
    ex.redeem(T0 + 900, a, 0, 10, 10)
    ex.trade(T0 + 20, b, 0, "BUY", 10, "0.4")           # 输掉，不赎回
    return a, b


def test_official_rows_are_deduplicated_keeping_the_open_row(cfg, ex):
    """CLOSED 和 OPEN 两边都有的代币只算一次，留 OPEN 那一行；neg_risk 且仍有持仓的行先减去买入手续费。"""
    a, b = two_markets(ex)
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    tok_b = ex.tokens(b)[0]
    dup = e.storage.dicts("SELECT * FROM api_positions WHERE token_id = ?", [tok_b])[0]
    e.storage.insert_rows("api_positions", [{**dup, "status_query": "CLOSED", "status": "CLOSED", "total_pnl": D("-3.55")}])
    off = official_by_market(e.storage, ex.wallet)
    assert off[b]["official"] == D(-4)                                   # 用的是 OPEN 那一行，不是 −3.55，也没有相加
    e.storage.execute("UPDATE api_positions SET module = 'neg_risk', entry_fees_usdc = 0.25, current_size = 10, "
                      "event_slug = 'ev-x' WHERE token_id = ? AND status_query = 'OPEN'", [tok_b])
    off = official_by_market(e.storage, ex.wallet)
    assert off["ev:ev-x"]["official"] == D("-4.25")
    e.storage.close()


def test_small_totals_use_the_absolute_rule_and_official_errors_are_set_aside(cfg, ex):
    a, b = two_markets(ex)
    ex.official_overrides[ex.tokens(b)[0]] = D("-40")                    # 官方把这个市场记错了 36 USDC
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet)
    assert not rep["passed"] and rep["verdict"] == "未达标" and rep["by_reason"]["unexplained"] == 1
    assert rep["all"]["share_le_1"] == 0.5 and rep["all"]["diff_total"] == D(36)

    def explain(key, conditions, neg, diff):
        return {"verdict": "official_error", "detail": "我方与链上一致"}
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, explain)
    assert rep["passed"] and rep["verdict"] == "官方记录有误" and rep["official_errors"] == 1
    assert rep["in_scope"]["markets"] == 1 and rep["in_scope"]["share_le_1"] == 1.0
    text = reconcile_markdown(rep)
    assert "官方记录有误" in text and "official_error" in text
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE reason = 'official_error'")[0]
    assert row["in_scope"] is False and row["diff_usdc"] == D(36)
    e.storage.close()

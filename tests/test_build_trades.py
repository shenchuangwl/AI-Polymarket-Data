"""成交重建：配对、角色（计数差集）、手续费规则（修正 8）。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from pm_data.build.trades import FeeRules, compute_fill
from pm_data.config import iso_unix
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V1, NOW, T0, FakeExchange

T = iso_unix


@pytest.fixture
def rules(cfg):
    return FeeRules.from_config(cfg)


CRYPTO = {"fees_enabled": True, "fee_type": "crypto_fees", "timeframe": "15m", "maker_rebates_fee_share_bps": "10000"}
CRYPTO_V2 = {**CRYPTO, "fee_type": "crypto_fees_v2"}


def test_before_fees_started_nothing_is_charged(rules):
    r = compute_fill("SELL", "taker", T("2026-01-06T12:00:00Z"), D(100), D(50), D("0.5"), D(100), CRYPTO, rules)
    assert r["fee_basis"] == "none" and r["usdc_amount"] == D(50) and r["token_amount"] == D(100)


def test_legacy_taker_buy_fee_is_the_share_difference_between_feeds(rules):
    """旧合约的吃单买入：手续费从份额里扣，activity 的 size 是扣之前的，trades 的 size 是扣之后的。"""
    r = compute_fill("BUY", "taker", T("2026-02-01T00:00:00Z"), D("100"), D("50"), D("0.5"), D("98.4375"), CRYPTO,
                     rules)
    assert r["token_amount"] == D("98.4375") and r["usdc_amount"] == D("50.000000")
    assert r["fee_basis"] == "share_diff" and r["fee_usdc"] == D("0.781250")


def test_legacy_taker_sell_fee_follows_the_schedule_for_each_period(rules):
    """修正 8：2026-04-28 之前卖出的手续费两个接口都不显示（usdc_size 与 size×price 的差额是 0）。
    原代码只看这个差额，手续费全部漏掉。"""
    p, q = D("0.4"), D("0.4") * D("0.6")
    # ① 01-07 00:01 至 01-08 01:04：份额 × 费率项
    a = compute_fill("SELL", "taker", T("2026-01-07T12:00:00Z"), D(100), D(40), p, D(100), CRYPTO, rules)
    assert a["fee_basis"] == "schedule" and a["fee_usdc"] == D(100) * D("0.25") * q * q == D("1.44")
    assert a["usdc_amount"] == D("38.56")
    # ② 01-08 01:04 至 03-31 04:28，feeType 不是 crypto_fees_v2：份额 × 费率项 × p
    b = compute_fill("SELL", "taker", T("2026-02-10T00:00:00Z"), D(100), D(40), p, D(100), CRYPTO, rules)
    assert b["fee_usdc"] == D("0.576") and b["usdc_amount"] == D("39.424")
    # ③ 同一时段、feeType 是 crypto_fees_v2：0.072 × q × p
    c = compute_fill("SELL", "taker", T("2026-03-30T12:00:00Z"), D(100), D(40), p, D(100), CRYPTO_V2, rules)
    assert c["fee_usdc"] == D(100) * D("0.072") * q * p == D("0.6912")
    # ④ 03-31 04:28 之后：份额 × 费率项
    d = compute_fill("SELL", "taker", T("2026-04-10T00:00:00Z"), D(100), D(40), p, D(100), CRYPTO_V2, rules)
    assert d["fee_usdc"] == D("1.728") and d["usdc_amount"] == D("38.272")
    # 修正前的算法：usdc_size 与 size×price 的差额
    assert D(40) - D(100) * p == 0


def test_legacy_maker_sell_and_fee_free_markets_pay_nothing(rules):
    ts = T("2026-02-10T00:00:00Z")
    assert compute_fill("SELL", "maker", ts, D(100), D(40), D("0.4"), D(100), CRYPTO, rules)["fee_basis"] == "none"
    free = {**CRYPTO, "fees_enabled": False}
    assert compute_fill("SELL", "taker", ts, D(100), D(40), D("0.4"), D(100), free, rules)["fee_usdc"] == 0
    # 例外：2026-01-08 以后的 5、15 分钟市场，makerRebatesFeeShareBps 为空就是没有收费
    exc = {**CRYPTO_V2, "maker_rebates_fee_share_bps": None}
    assert compute_fill("SELL", "taker", T("2026-03-31T23:00:00Z"), D(100), D(40), D("0.4"), D(100), exc,
                        rules)["fee_basis"] == "none"
    # 小时级市场不适用这个例外
    hourly = {**exc, "timeframe": None}
    assert compute_fill("SELL", "taker", T("2026-03-31T23:00:00Z"), D(100), D(40), D("0.4"), D(100), hourly,
                        rules)["fee_basis"] == "schedule"


def test_other_categories_and_missing_metadata_are_unknown_not_guessed(rules):
    ts = T("2026-04-01T00:00:00Z")
    sports = {"fees_enabled": True, "fee_type": "sports_fees_v2", "timeframe": None}
    r = compute_fill("SELL", "taker", ts, D(100), D(40), D("0.4"), D(100), sports, rules)
    assert r["fee_basis"] == "unknown" and r["fee_usdc"] is None and r["usdc_amount"] == D(40)
    assert compute_fill("SELL", "taker", ts, D(100), D(40), D("0.4"), D(100), None, rules)["fee_basis"] == "unknown"


def test_v2_fee_is_the_cash_difference_and_legacy_window_ignores_usdc_size(rules):
    after = T("2026-04-28T11:02:00Z")
    buy = compute_fill("BUY", "taker", after, D(10), D("5.05"), D("0.5"), D(10), None, rules)
    assert buy["fee_basis"] == "cash_diff" and buy["fee_usdc"] == D("0.05") and buy["usdc_amount"] == D("5.05")
    sell = compute_fill("SELL", "maker", after, D(10), D("4.9"), D("0.5"), D(10), None, rules)     # 挂单也可能有 builder 费
    assert sell["fee_basis"] == "cash_diff" and sell["fee_usdc"] == D("0.1")
    none = compute_fill("BUY", "maker", after, D("3.571429"), D("2.000000"), D("0.5599999328"), D("3.571429"), None,
                        rules)
    assert none["fee_basis"] == "none"                              # 价格截断带来的微小差额不算手续费
    # 分界之前：现金用 size × price，不用 usdc_size（有几个时段 usdc_size 把退还之前的毛手续费也算了进去）
    before = compute_fill("BUY", "maker", after - 60, D(10), D("5.30"), D("0.5"), D(10), None, rules)
    assert before["usdc_amount"] == D("5.000000") and before["fee_basis"] == "none"


def test_pairing_roles_and_identical_fills(cfg, ex):
    """角色按计数差集：三笔完全相同的成交里有一笔是吃单，只有一笔标 taker（按集合比较会三笔都判成 taker）。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    tx = ex._tx()
    ex.trade(T0 + 10, c, 0, "BUY", 2, "0.5", role="taker", tx=tx)
    ex.trade(T0 + 10, c, 0, "BUY", 2, "0.5", role="maker", tx=tx)
    ex.trade(T0 + 10, c, 0, "BUY", 2, "0.5", role="maker", tx=tx)
    ex.trade(T0 + 20, c, 0, "SELL", 6, "0.6", usdc="3.5", role="taker")
    e = make_env(cfg, ex)
    out, pairing, summary = run_pipeline(e, ex.wallet)
    assert pairing["paired"] == 4 and pairing["unpaired_activity"] == 0 and pairing["unpaired_trades"] == 0
    roles = dict(e.storage.rows("SELECT role, COUNT(*) FROM fact_trades GROUP BY 1"))
    assert roles == {"taker": 2, "maker": 2}
    assert e.storage.rows("SELECT COUNT(*), COUNT(DISTINCT fill_seq) FROM fact_trades WHERE ts = ?", [T0 + 10]) == \
        [(3, 3)]
    sell = e.storage.dicts("SELECT * FROM fact_trades WHERE side = 'SELL'")[0]
    assert sell["fee_basis"] == "cash_diff" and sell["fee_usdc"] == D("0.1") and sell["usdc_amount"] == D("3.5")
    assert sell["chain_id"] == 137 and sell["recon_status"] == "api_only" and sell["block_number"] is None
    assert sell["source"] == "data_api_v2" and str(sell["token_id"]) == ex.tokens(c)[0]
    e.storage.close()


def test_unpaired_rows_are_reported_as_incomplete(cfg, ex):
    """两个接口笔数不同：配不上的说明数据没拿全，要报出来。"""
    from pm_data import dq
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.trade(T0 + 10, c, 0, "BUY", 2, "0.5")
    ex.trade(T0 + 20, c, 0, "BUY", 3, "0.5")
    ex.trades.pop()                                   # trades 接口少一笔
    e = make_env(cfg, ex)
    out, pairing, summary = run_pipeline(e, ex.wallet)
    assert pairing["paired"] == 1 and pairing["unpaired_activity"] == 1
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)
    assert rep["status"] == "incomplete" and not rep["complete"] and "配不上" in "".join(rep["problems"])
    e.storage.close()

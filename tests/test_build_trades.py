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



@pytest.mark.parametrize("when,fee_type,size,price,fee", [
    # 真实成交：fee 是链上回执里的现金净额与 份额 × 价格 之差
    ("2026-01-07T00:11:13Z", "crypto_15_min", "49.81", "0.98", "0.0047"),              # 份额 × 费率项，截到 4 位
    ("2026-01-08T02:27:13Z", "crypto_15_min", "3199.97", "0.99", "0.0776"),            # 还要乘 p，截到 4 位
    ("2026-03-05T02:49:37Z", "crypto_fees", "765.94", "0.01", "0.0001"),               # 0.000188…：不是四舍五入
    ("2026-03-07T01:02:29Z", "crypto_fees", "129.99", "0.09", "0.01961"),              # 截到 5 位
    ("2026-03-30T08:18:54Z", "crypto_fees_v2", "462.44", "0.97", "0.93983"),
    ("2026-04-04T07:10:13Z", "crypto_fees_v2", "189.26", "0.32", "2.96517"),           # 不再乘 p
    ("2026-04-06T02:35:43Z", "crypto_fees", "1600", "0.999", "0.00039")])
def test_fees_on_the_old_contract_are_cut_off_not_rounded(rules, when, fee_type, size, price, fee):
    """旧合约按费率表收的手续费向下截断：2026-03-06 11:16（UTC）之前截到 4 位小数，之后 5 位。按 6 位四舍五入的话，每笔差
    百万分之几到不足万分之一，与链上逐笔对照时全部“不相等”。"""
    r = compute_fill("SELL", "taker", T(when), D(size), D(size) * D(price), D(price), D(size),
                     {**CRYPTO, "fee_type": fee_type}, rules)
    assert r["fee_basis"] == "schedule" and r["fee_usdc"] == D(fee)
    assert r["usdc_amount"] == D(size) * D(price) - D(fee)


def test_the_number_of_decimals_changes_on_the_sixth_of_march(rules):
    """同一笔成交放在切换时刻的前后：最后一笔截到 4 位的在 11:14:51，第一笔截到 5 位的在 11:17:21，中间没有成交。"""
    fee = {when: compute_fill("SELL", "taker", T(f"2026-03-06T{when}Z"), D(100), D(41), D("0.41"), D(100), CRYPTO,
                              rules)["fee_usdc"] for when in ("11:14:51", "11:17:21")}
    assert fee == {"11:14:51": D("0.5997"), "11:17:21": D("0.59978")}                    # 没有截断的数是 0.5997850025


@pytest.mark.parametrize("side,size,price,usdc", [
    # 真实成交：usdc 是接口的 usdc_size，也是链上的现金；份额 × 价格 各差 0.000001 到 0.000002
    ("BUY", "52611", "0.9899712798", "52083.379000"),
    ("SELL", "30762.52", "0.020530555", "631.571610"),
    ("BUY", "21238.79", "0.0198499237", "421.588360")])
def test_cash_on_the_old_contract_is_not_spoiled_by_the_ten_digit_price(rules, side, size, price, usdc):
    """接口的价格只有 10 位小数，份额大的成交按 份额 × 价格 算出来的现金会差百万分之几。与 usdc_size 的差小到只可能是这个原因时
    用 usdc_size；差得更多，说明 usdc_size 里算进了手续费，仍然用 份额 × 价格。"""
    size, price, usdc, ts = D(size), D(price), D(usdc), T("2026-02-20T00:00:00Z")
    r = compute_fill(side, "maker", ts, size, usdc, price, size, CRYPTO, rules)
    assert r["usdc_amount"] == usdc and r["fee_usdc"] == 0 and r["fee_basis"] == "none"
    more = compute_fill(side, "maker", ts, size, usdc + D("0.00001"), price, size, CRYPTO, rules)
    assert more["usdc_amount"] == (size * price).quantize(D("0.000001")) != usdc
    none = compute_fill(side, "maker", ts, size, None, price, size, CRYPTO, rules)
    assert none["usdc_amount"] == more["usdc_amount"]

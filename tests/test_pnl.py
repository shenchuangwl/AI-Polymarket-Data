"""账本与盈亏：旧数据代码的缺陷各有一个回归测试（拆分、合并、赢方赎回、输方赎回、token_id 为空的赎回、
已结算未赎回、未知价格），以及恒等式和平仓计数。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from pm_data.pnl import Event, TokenBook, infer_unlisted_splits, run_ledger, value_holdings

C = "0x" + "c" * 64
UP, DOWN = "111", "222"
TOKENS = {C: [UP, DOWN]}


def buy(ts, tok, qty, usdc, **kw):
    return Event(ts=ts, kind="BUY", tx=f"0xb{ts}", cid=C, token=tok, qty=D(qty), usdc=D(usdc), **kw)


def sell(ts, tok, qty, usdc):
    return Event(ts=ts, kind="SELL", tx=f"0xs{ts}", cid=C, token=tok, qty=D(qty), usdc=D(usdc))


def kinds(out):
    return [(r["event_type"], r["token_id"], r["share_delta"], r["cash_delta"]) for r in out.rows]


def test_fifo_and_average_cost_agree_in_total_but_not_per_sale():
    out = run_ledger([buy(1, UP, 10, 4), buy(2, UP, 10, 6), sell(3, UP, 10, 7)], TOKENS)
    st = out.stats[UP]
    assert st.realized_fifo == D(3) and st.realized_avg == D(2)        # FIFO 先卖 0.4 的那批
    out = run_ledger([buy(1, UP, 10, 4), buy(2, UP, 10, 6), sell(3, UP, 10, 7), sell(4, UP, 10, 8)], TOKENS)
    assert out.stats[UP].realized_fifo == out.stats[UP].realized_avg == D(5)


def test_split_gives_both_tokens_and_is_not_a_buy():
    """旧代码把拆分记成买入。拆分：付 1 USDC 得到两侧各 1 份，成本两侧各一半。"""
    out = run_ledger([Event(ts=1, kind="CTF_SPLIT", tx="0x1", cid=C, qty=D(10), usdc=D(10))], TOKENS)
    assert kinds(out) == [("CTF_SPLIT", UP, D(10), D(-5)), ("CTF_SPLIT", DOWN, D(10), D(-5))]
    assert out.books[UP].qty == out.books[DOWN].qty == D(10)
    assert out.stats[UP].split == D(10) and out.stats[UP].bought == 0 and out.counts["fills"] == 0


def test_merge_removes_both_tokens_and_is_not_a_sell():
    """旧代码的 MERGE 分支永远走不到。合并：两侧各交回 1 份，得到 1 USDC。"""
    ev = [buy(1, UP, 10, 4), buy(2, DOWN, 10, 5), Event(ts=3, kind="CTF_MERGE", tx="0x3", cid=C, qty=D(10), usdc=D(10))]
    out = run_ledger(ev, TOKENS)
    assert out.books[UP].qty == out.books[DOWN].qty == 0
    assert out.stats[UP].realized_fifo + out.stats[DOWN].realized_fifo == D(1)       # 10 − 9
    assert [c["kind"] for c in out.closings] == ["MERGE"] and out.closings[0]["pnl_fifo"] == D(1)   # 合成一次平仓


def test_winner_and_loser_redeem_rows_are_redeems_and_merge_into_one_closing():
    """旧代码把赎回记成卖出；输的一侧赎回得到 0 也是赎回。同一交易同一市场的赢、输两行合成一次平仓。"""
    ev = [buy(1, UP, 10, 4), buy(2, DOWN, 10, 5),
          Event(ts=5, kind="CTF_REDEEM", tx="0xr", cid=C, token=DOWN, qty=D(10), usdc=D(0), outcome_index=1),
          Event(ts=5, kind="CTF_REDEEM", tx="0xr", cid=C, token=UP, qty=D(10), usdc=D(10), outcome_index=0)]
    out = run_ledger(ev, TOKENS)
    assert [r["event_type"] for r in out.rows].count("CTF_REDEEM") == 2 and out.counts["fills"] == 2
    assert out.stats[UP].redeemed == D(10) and out.stats[UP].sold == 0
    assert out.stats[DOWN].realized_fifo == D(-5) and out.stats[UP].realized_fifo == D(6)
    assert len(out.closings) == 1 and out.closings[0]["pnl_fifo"] == D(1) and out.closings[0]["kind"] == "REDEEM"
    assert out.books[UP].qty == out.books[DOWN].qty == 0


def test_redeem_with_empty_token_id_finds_the_token_and_clears_the_other_side():
    """有些 REDEEM 行的 token_id 是空的：按 outcome_index 找到代币并减去 size，再把另一侧的余额清零
    （同一笔交易烧掉了它，接口却没有那一行）。不这样做，现金入了账，份额却还留在持仓里。"""
    ev = [buy(1, UP, 10, 4), buy(2, DOWN, 7, 3),
          Event(ts=5, kind="CTF_REDEEM", tx="0xr", cid=C, token=None, qty=D(10), usdc=D(10), outcome_index=0)]
    out = run_ledger(ev, TOKENS)
    assert out.books[UP].qty == 0 and out.books[DOWN].qty == 0
    assert out.stats[UP].realized_fifo == D(6) and out.stats[DOWN].realized_fifo == D(-3)
    flags = [r["flags"] for r in out.rows if r["event_type"] == "CTF_REDEEM"]
    assert flags == ["token_from_outcome_index", "other_side_cleared"]
    assert len(out.closings) == 1 and out.closings[0]["pnl_fifo"] == D(3)
    assert not out.anomalies


def voided(usdc, ts=5):
    """按 50/50 作废的市场的赎回行，真实接口的写法：没有代币编号，outcome_index 是 999（这里已换成 None），size 填的是现金。"""
    return Event(ts=ts, kind="CTF_REDEEM", tx="0xr", cid=C, token=None, qty=D(usdc), usdc=D(usdc), outcome_index=None)


@pytest.mark.parametrize("bought, usdc, realized", [
    ({UP: ("53.157895", "32.957895")}, "26.578947", {UP: "-6.378948"}),                       # 真实的一笔：每侧的零头舍去
    ({UP: (10, 4), DOWN: (6, 3)}, 8, {UP: "1", DOWN: "0"}),                                   # 两侧都有：一次全部烧掉
    ({UP: ("1.000001", "0.4"), DOWN: ("1.000001", "0.5")}, "1", {UP: "0.1", DOWN: "0"}),      # 两侧各舍去半个最小单位
], ids=["one_side", "both_sides", "both_rounded_down"])
def test_redeem_of_a_market_voided_at_half_clears_what_was_held(bought, usdc, realized):
    """真实的一个钱包有 2 笔，合计 159.888947 USDC：现金记了，份额却还当成持有着，现金流恒等式差的正好是这么多，自检不通过。"""
    out = run_ledger([buy(i + 1, t, *v) for i, (t, v) in enumerate(bought.items())] + [voided(usdc)], TOKENS)
    assert all(b.qty == 0 for b in out.books.values()) and not out.anomalies and out.counts["unknown"] == 0
    assert {t: st.realized_fifo for t, st in out.stats.items()} == {t: D(v) for t, v in realized.items()}
    rows = [r for r in out.rows if r["event_type"] == "CTF_REDEEM"]
    assert sum(r["cash_delta"] for r in rows) == D(usdc) and {r["flags"] for r in rows} == {"voided_half"}
    assert {r["token_id"]: -r["share_delta"] for r in rows} == {t: D(v[0]) for t, v in bought.items()}
    assert all(r["category"] == "settlement" for r in rows) and [c["kind"] for c in out.closings] == ["REDEEM"]


@pytest.mark.parametrize("events", [
    [buy(1, UP, 10, 4), voided("5.1")],                             # 不是持仓的一半
    [buy(1, UP, 10, 4), sell(2, UP, 10, 5), voided(5)],             # 没有持仓了
    [voided(0)],                                                    # 什么都没有
], ids=["not_half", "nothing_held", "empty"])
def test_redeem_without_token_that_is_not_half_of_the_holdings_stays_unknown(events):
    out = run_ledger(events, TOKENS)
    assert out.rows[-1]["event_type"] == "UNKNOWN" and out.anomalies[-1]["kind"] == "unknown_token_id"


@pytest.mark.parametrize("final, kept", [
    ({UP: D(1), DOWN: D(0)}, True), ({DOWN: D(0)}, True), ({UP: D("0.5"), DOWN: D("0.5")}, False), ({}, False),
], ids=["won", "one_side_known", "voided", "unknown_yet"])
def test_a_market_settled_at_one_and_zero_is_never_taken_for_voided(final, kept):
    """结算价已知是 1 和 0 的市场：100 份里只赎回了 50 份、得 50，现金也正好是持仓的一半。当成作废会把没赎回的 50 份一起清掉，
    少算 50 USDC，自检却通过。"""
    out = run_ledger([buy(1, UP, 100, 60), voided(50)], TOKENS, final=final)
    assert (out.books[UP].qty == 100 and out.anomalies[-1]["kind"] == "unknown_token_id") if kept else (
        out.books[UP].qty == 0 and not out.anomalies)


def test_redeem_without_token_and_without_metadata_is_unknown_not_guessed():
    ev = [Event(ts=5, kind="CTF_REDEEM", tx="0xr", cid=C, token=None, qty=D(10), usdc=D(10), outcome_index=None)]
    out = run_ledger(ev, {})
    assert out.rows[0]["event_type"] == "UNKNOWN" and out.anomalies[0]["kind"] == "unknown_token_id"


def test_resolved_unredeemed_positions_are_valued_at_the_resolution_not_zero_or_half():
    """旧代码把未赎回的获胜持仓记为 0，盈亏从正变负；未结算的一律按 0.5 估值。"""
    out = run_ledger([buy(1, UP, 10, 4), buy(2, DOWN, 10, 5)], TOKENS)
    win = value_holdings(out.books[UP], D(1), None)
    lose = value_holdings(out.books[DOWN], D(0), None)
    assert win["status"] == "resolved_unredeemed" and win["settled_fifo"] == D(6)
    assert lose["settled_fifo"] == D(-5)
    half = value_holdings(out.books[UP], D("0.5"), None)             # 偶尔是 0.5 和 0.5
    assert half["settled_fifo"] == D(1)


def test_unknown_price_is_reported_missing_instead_of_a_default():
    out = run_ledger([buy(1, UP, 10, 4)], TOKENS)
    v = value_holdings(out.books[UP], None, None)
    assert v["status"] == "price_missing" and v["value"] is None and v["unrealized_fifo"] == 0
    marked = value_holdings(out.books[UP], None, D("0.7"))
    assert marked["status"] == "open" and marked["unrealized_fifo"] == D(3)


def test_cash_flow_identity_total_pnl_equals_cash_plus_holdings():
    ev = [Event(ts=0, kind="DEPOSIT", tx="0xd", usdc=D(100)), buy(1, UP, 10, 4, fee=D("0.1")), buy(2, DOWN, 10, 5),
          sell(3, UP, 4, 2), Event(ts=4, kind="CTF_SPLIT", tx="0x4", cid=C, qty=D(2), usdc=D(2)),
          Event(ts=6, kind="CTF_REDEEM", tx="0xr", cid=C, token=UP, qty=D(8), usdc=D(8), outcome_index=0),
          Event(ts=7, kind="REWARD", tx="0xw", usdc=D(1)), Event(ts=8, kind="WITHDRAWAL", tx="0xo", usdc=D(50))]
    out = run_ledger(ev, TOKENS)
    realized = sum(s.realized_fifo for s in out.stats.values())
    holdings = sum(value_holdings(b, {UP: D(1), DOWN: D(0)}[t], None)["value"] for t, b in out.books.items())
    settled = sum(value_holdings(b, {UP: D(1), DOWN: D(0)}[t], None)["settled_fifo"] for t, b in out.books.items())
    trading_cash = sum(r["cash_delta"] for r in out.rows if r["category"] in ("trading", "settlement"))
    assert realized + settled == trading_cash + holdings
    assert out.totals["income"] == D(1) and out.totals["deposits"] == D(100) and out.totals["withdrawals"] == D(50)
    assert out.totals["non_external_cash"] == trading_cash + D(1)     # 充值、提现不算盈亏
    assert out.totals["fees"] == D("0.1")                             # 手续费单独列示，不再扣第二次


def test_oversell_is_flagged_as_negative_position():
    out = run_ledger([buy(1, UP, 5, 2), sell(2, UP, 8, 4)], TOKENS, infer_splits=False)
    assert out.counts["negative_position"] == 1 and out.anomalies[0]["kind"] == "negative_position"
    assert out.books[UP].position == D(-3)


def test_unlisted_split_is_inferred_only_when_both_sides_fall_short():
    """活动接口没有列出的拆分：卖出一侧、赎回另一侧，却没有任何取得记录。"""
    ev = [sell(10, UP, 5, 3), Event(ts=20, kind="CTF_REDEEM", tx="0xr", cid=C, token=DOWN, qty=D(5), usdc=D(5))]
    extra = infer_unlisted_splits(ev, TOKENS)
    assert len(extra) == 1 and extra[0].qty == D(5) and extra[0].ts == 9 and extra[0].subtype == "SPLIT:inferred"
    out = run_ledger(ev, TOKENS)
    assert out.counts["negative_position"] == 0 and out.anomalies[0]["kind"] == "inferred_split"
    assert sum(s.realized_fifo for s in out.stats.values()) == D(3)            # 3 + 5 − 5
    assert infer_unlisted_splits([sell(10, UP, 5, 3)], TOKENS) == []           # 只有一侧缺口：不推断
    assert infer_unlisted_splits(ev, TOKENS, skip={C}) == []                   # 多结果市场跳过


def test_unknown_activity_is_kept_and_counted():
    out = run_ledger([Event(ts=1, kind="UNKNOWN", tx="0xu", subtype="THRESHOLD_COMPOSE", usdc=D(3))], TOKENS)
    assert out.counts["unknown"] == 1 and out.rows[0]["event_type"] == "UNKNOWN" and out.rows[0]["cash_delta"] == 0


def test_conversion_moves_cost_to_received_tokens():
    """CONVERSION：换出份额的成本（有现金返还时先减去现金）平均分给得到的每个代币。"""
    a, b, c = "901", "902", "903"
    ev = [Event(ts=1, kind="BUY", tx="0x1", cid="0xe1", token=a, qty=D(10), usdc=D(6)),
          Event(ts=2, kind="CONVERSION", tx="0x2", usdc=D(2), sign=1, legs=[(a, D(-10)), (b, D(10)), (c, D(10))])]
    out = run_ledger(ev, {})
    assert out.books[a].qty == 0 and out.books[b].fifo_cost == out.books[c].fifo_cost == D(2)     # (6 − 2) / 2
    assert sum(r["cash_delta"] for r in out.rows) == D(-4)


def test_token_book_average_cost():
    b = TokenBook()
    b.add(D(10), D(4), 1)
    b.add(D(10), D(6), 2)
    matched, fifo, avg, pieces = b.remove(D(5), 3)
    assert (matched, fifo, avg) == (D(5), D(2), D("2.5")) and b.qty == D(15) and b.avg_unit == D("0.5")


def test_events_with_a_chain_position_are_processed_in_that_order_within_one_second():
    """接口的活动只有秒级时间，同一秒内按“先取得、后卖出”排。链上重建知道真实的先后（区块、交易序号）：
    给了 pos 的事件严格按它排，同一秒里先卖后买也照实处理。"""
    api_order = run_ledger([sell(5, UP, 4, 2), buy(5, UP, 10, 5)], TOKENS)
    assert [r["share_delta"] for r in api_order.rows] == [D(10), D(-4)] and api_order.counts["negative_position"] == 0
    first = Event(ts=5, kind="BUY", tx="0xa", token=UP, qty=D(4), usdc=D(1), pos=0)
    out = run_ledger([Event(ts=5, kind="BUY", tx="0xc", token=UP, qty=D(6), usdc=D(6), pos=2),
                      Event(ts=5, kind="SELL", tx="0xb", token=UP, qty=D(4), usdc=D(2), pos=1), first], {})
    assert [r["tx_hash"] for r in out.rows] == ["0xa", "0xb", "0xc"]
    assert out.stats[UP].realized_fifo == D(1)                # 卖掉的是先买的那 4 份（成本 1），不是后买的

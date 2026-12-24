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

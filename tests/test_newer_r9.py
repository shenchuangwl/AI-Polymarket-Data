"""“官方的记录与账本不是同一刻的”（official_newer）：说得明白才能单独列出，不能把真差错从判定里拿掉。

以前把账本截止之后的成交一段一段地加，凑得上哪一段就算哪一段：后来的小额成交一多，总有一段碰巧凑上，漏单、多算、结算价错都被写成
“官方比账本新”，整个钱包变成达标。现在加哪几笔由官方自己的记录（每个代币的 last_event_at）决定，只比一次。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import json
from decimal import Decimal as D

import httpx
import pytest

from pm_data.reconcile import reconcile_wallet
from tests.conftest import make_env
from tests.fixtures.fakeapi import NOW, T0
from tests.fixtures.flow import Flow
from tests.test_integrity_r7 import refreshed_at
from tests.test_reconcile_reasons import neg_event, pipeline

CUT = NOW - 600                                       # pm-data fetch 的截止时刻


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


def settled_markets(ex, n=40):
    """已经结算、两边一致的市场：让一两个市场的差错不至于只因为占比就判未达标。"""
    ex.deposit(T0 + 1, 100000)
    for i in range(n):
        c = ex.market(100 + i, f"btc-updown-5m-{1780000200 + 300 * i}", prices=("1", "0"))
        ex.trade(T0 + 300 * i + 400, c, 0, "BUY", 200, "0.5")
        ex.trade(T0 + 300 * i + 450, c, 0, "SELL", 200, "0.95")


def still_open(ex, n=7, slug="btc-updown-15m-1797279300"):
    c = ex.market(n, slug, closed=False)
    ex.prices[ex.tokens(c)[0]], ex.prices[ex.tokens(c)[1]] = "0.6", "0.4"
    return c


def settlement_answers(ex, winners=None):
    """/v2/tokens：市场有没有结算、结算价是多少（winners 可以另外指定某个代币的）。"""
    real = ex.handler

    def handler(request):
        if request.url.path != "/v2/tokens":
            return real(request)
        c = request.url.params.get("condition")
        m = ex.markets[c]
        return httpx.Response(200, json={"data": [
            {"token_id": t, "condition_id": c, "resolved": m["closed"], "final_price": (winners or {}).get(t, p) if m["closed"] else None}
            for t, p in zip(ex.tokens(c), json.loads(m["outcomePrices"]))]})
    ex.handler = handler


def rows_of(flow, *slugs):
    return {r[0]: r[1:] for r in flow.rows("SELECT slug, diff_usdc, reason, in_scope, detail FROM reconciliation WHERE reason NOT IN "
                                           "('ok', 'rounding')")}


# ------------------------------------------------------------------ 真差错不会被后来的小额成交盖住
@pytest.mark.parametrize("later", [1, 60, 180])
def test_a_fill_we_missed_is_not_hidden_by_many_small_later_ones(cfg, ex, later):
    """截止之前漏了一笔亏 40 的成交；截止之后同一个市场又成交很多笔，每笔赚 1.2，官方都算进去了。加到第 33 笔时差额正好是 0。"""
    settled_markets(ex)
    c = ex.market(1, "btc-up-or-down-daily", prices=("1", "0"))
    ex.trade(CUT - 300, c, 0, "BUY", 100, "0.4")
    lost = ex.trade(CUT - 290, c, 1, "BUY", 100, "0.4")
    for i in range(later):
        ex.trade(CUT + 5 + 3 * i, c, 0, "BUY", 2, "0.4")
    official = ex.official_positions()
    ex.official_positions = lambda: official
    for feed in (ex.activity, ex.trades):
        feed[:] = [r for r in feed if r["transaction_hash"] != lost]
    e = make_env(cfg.with_overrides({"apis.data.page_size": 100}), ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, None, 10, newer=v.official_newer)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["reason"] == "unexplained" and row["in_scope"] and rep["official_newer"] == 0, row
    assert "仍与官方相差 40.00 USDC" in row["detail"] and not rep["passed"], row["detail"]
    e.storage.close()


@pytest.mark.parametrize("later", [0, 180])
def test_a_wrong_settlement_price_is_not_hidden_by_trades_in_another_market_of_the_event(flow, ex, later):
    """多结果事件按事件对账：B 市场我方用的结算价错了（差 100），同一事件的 C 市场后来又有 180 笔小额成交。默认的 run 也要停下来。"""
    settled_markets(ex)
    a, b, c = neg_event(ex, 7)
    ex.markets[c]["closed"] = False
    ex.prices[ex.tokens(c)[0]], ex.prices[ex.tokens(c)[1]] = "0.6", "0.4"
    ex.trade(CUT - 5000, b, 1, "BUY", 100, "0.4")                       # 我方 +60；官方说这一边输了：−40
    ex.official_overrides[ex.tokens(b)[1]] = D("-40")
    ex.trade(CUT - 4000, c, 0, "BUY", 20, "0.5")
    for i in range(later):
        ex.trade(CUT + 5 + 3 * i, c, 0, "BUY", 10, "0.52")
    settlement_answers(ex, {ex.tokens(b)[1]: "0", ex.tokens(b)[0]: "1"})
    refreshed_at(ex, NOW - 3600)
    assert flow.cmd("run", "--sample", "0") == 4
    rep = flow.json("reconcile")
    assert rep["verdict"] == "未达标" and rep["official_newer"] == 0
    (diff, reason, in_scope, detail), = rows_of(flow).values()
    assert abs(diff) > 99 - D("0.8") * later and reason == "unexplained" and in_scope and "结算价" in detail, detail


# ------------------------------------------------------------------ 正常的、还在交易的钱包
def test_a_market_that_settles_after_the_official_positions_were_read(flow, ex):
    """读官方持仓时市场还没结算（官方按 0.6 估值），建账时已经结算（我方按 1 算），中间又买过一次：不是谁有误，按同一个价格比正好对上。"""
    settled_markets(ex)
    c = still_open(ex)
    ex.trade(CUT - 100, c, 0, "BUY", 100, "0.4")
    ex.trade(CUT + 60, c, 0, "BUY", 20, "0.5")
    only_before = still_open(ex, 8, "eth-updown-15m-1797279300")        # 这个市场截止之后没有成交，一样是读得早
    ex.trade(CUT - 100, only_before, 0, "BUY", 100, "0.4")
    refreshed_at(ex, NOW - 3600)
    settlement_answers(ex)
    assert flow.cmd("fetch") == 0
    for m in (c, only_before):
        ex.markets[m].update(closed=True, outcomePrices=json.dumps(["1", "0"]))
    flow.cmd("markets")
    flow.cmd("build")
    assert flow.verify() == 0 and flow.cmd("reconcile") == 0
    got = rows_of(flow)
    assert {k: v[1:3] for k, v in got.items()} == {s: ("official_newer", False) for s in
                                                   ("btc-updown-15m-1797279300", "eth-updown-15m-1797279300")}
    assert all("结算之前读的" in v[3] and "相差 0.00 USDC" in v[3] for v in got.values()), got
    assert flow.json("reconcile")["passed"]


@pytest.mark.parametrize("answer,said", [("0", "结算价"), (None, "查不到")])
def test_a_price_read_before_settlement_does_not_excuse_a_wrong_settlement_price(flow, ex, answer, said):
    """官方读得早，差额全在价格上；但 /v2/tokens 说这一边其实输了（或者说还没有结算）：我方的结算价没有得到确认，不能单独列出。"""
    settled_markets(ex)
    c = still_open(ex)
    ex.trade(CUT - 100, c, 0, "BUY", 1000, "0.4")
    refreshed_at(ex, NOW - 3600)
    assert flow.cmd("fetch") == 0
    ex.markets[c].update(closed=True, outcomePrices=json.dumps(["1", "0"]))
    flow.cmd("markets")
    flow.cmd("build")
    if answer is None:
        ex.markets[c]["closed"] = False                                # 建账之后，/v2/tokens 仍说没有结算
    settlement_answers(ex, {ex.tokens(c)[0]: answer})
    assert flow.verify() == 0 and flow.cmd("reconcile") == 4
    (diff, reason, in_scope, detail), = rows_of(flow).values()
    assert diff == 400 and reason == "unexplained" and in_scope and said in detail, detail


def test_later_conversions_are_not_guessed(flow, ex):
    """截止之后有份额转换：它影响多少算不出来，不能单独列出，说明里写清楚再拉一次数据。"""
    settled_markets(ex)
    a, b, c = neg_event(ex, 7)
    for m in (a, b, c):
        ex.markets[m]["closed"] = False
    ex.trade(CUT - 90, a, 1, "BUY", 50, "0.4")
    ex.trade(CUT + 10, b, 1, "BUY", 50, "0.45")
    ex.conversion(CUT + 20, "0x" + "9" * 64, "who-wins", {ex.tokens(a)[1]: -50, ex.tokens(b)[1]: -50, ex.tokens(c)[0]: 50}, cash=50)
    ex.official_overrides.update({ex.tokens(a)[1]: D("5"), ex.tokens(b)[1]: D("27.5")})      # 官方把成本转移到换来的份额上
    refreshed_at(ex, NOW - 3600)
    settlement_answers(ex)
    flow.load()
    assert flow.verify() == 0 and flow.cmd("reconcile") == 4
    (_, reason, in_scope, detail), = rows_of(flow).values()
    assert reason == "unexplained" and in_scope and "份额转换" in detail and "再拉一次数据再看" in detail, detail


def test_trades_after_the_positions_were_read_are_not_counted(cfg, ex):
    """问活动接口时，官方持仓是什么时候读的就问到什么时候：那之后的成交不在官方的数里，也不能写成“又有 2 笔”。"""
    c = still_open(ex)
    ex.deposit(T0 + 1, 1000)
    ex.trade(CUT - 100, c, 0, "BUY", 100, "0.4")
    ex.trade(CUT + 60, c, 0, "BUY", 50, "0.5")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    read_at = e.storage.one("SELECT MAX(epoch(snapshot_at_utc)) FROM api_positions")
    ex.trade(int(read_at) + 5, c, 0, "BUY", 50, "0.5")
    state, note = v.official_newer([c], D(-5))
    assert state == "newer" and "还有 1 笔成交" in note, note
    e.storage.close()


# ------------------------------------------------------------------ 相差多少才算说明得了
@pytest.mark.parametrize("off_by,state", [("0.9", "newer"), ("1.1", "short"), ("-1.1", "short")])
def test_what_is_left_must_not_exceed_one_usdc(cfg, ex, off_by, state):
    c = still_open(ex)
    ex.deposit(T0 + 1, 1000)
    ex.trade(CUT + 60, c, 0, "BUY", 100, "0.4")                         # 官方 +20
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    assert v.official_newer([c], D(-20) + D(off_by))[0] == state
    e.storage.close()


@pytest.mark.parametrize("diff,state", [("-1.2", "short"), ("-2.0", "newer")])
def test_what_is_left_must_not_exceed_half_of_the_difference(cfg, ex, diff, state):
    """后来的成交只能说明 1.2 里的 0.4：剩下 0.8 虽然不到 1 USDC，也不能说差额就是它造成的。"""
    c = still_open(ex)
    ex.deposit(T0 + 1, 1000)
    ex.trade(CUT + 60, c, 0, "BUY", 10, "0.56" if diff == "-1.2" else "0.44")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    assert v.official_newer([c], D(diff))[0] == state
    e.storage.close()


# ------------------------------------------------------------------ 没查成时要说没查成
def entered_after_the_cutoff(ex, n=30):
    for i in range(n):
        c = still_open(ex, 300 + i, f"eth-updown-15m-{1797279300 + i}")
        ex.trade(CUT + 10 + i, c, 0, "BUY", 20, "0.4")                  # 官方按 0.6 估值：+4


@pytest.mark.parametrize("how", ["一直出错", "第二页出错"])
def test_when_the_later_trades_cannot_be_read_the_verdict_says_so(flow, ex, capsys, how):
    settled_markets(ex)
    entered_after_the_cutoff(ex)
    refreshed_at(ex, NOW - 3600)
    settlement_answers(ex)
    flow.settings("apis: {data: {page_size: 7}}\nhttp: {max_retries: 1, backoff_base: 0}\n")
    flow.load()
    assert flow.verify() == 0
    real, seen = ex.handler, []

    def broken(request):
        if request.url.path == "/v2/activity":
            seen.append(1)
            if how == "一直出错" or request.url.params.get("cursor"):
                return httpx.Response(500, json={"error": "boom"})
        return real(request)
    ex.handler = broken
    capsys.readouterr()
    assert flow.cmd("reconcile") == 4
    out = capsys.readouterr().out
    assert "30 个市场没有判断出来" in out and "过一会儿再" in out, out
    assert "30 个市场没有判断出来" in flow.text("reconcile_summary.md")
    assert len(seen) < 10 and all("查不到" in v[3] and v[2] for v in rows_of(flow).values())
    ex.handler = real
    assert flow.cmd("reconcile") == 0 and flow.json("reconcile")["official_newer"] == 30


def test_explain_top_0_only_turns_off_the_receipts(flow, ex, capsys):
    """--explain-top 0 不取链上回执；官方的记录是不是更新只用接口数据，照样看。--offline 什么都不查，要写明。"""
    settled_markets(ex)
    entered_after_the_cutoff(ex)
    refreshed_at(ex, NOW - 3600)
    settlement_answers(ex)
    flow.load()
    assert flow.verify() == 0
    assert flow.cmd("reconcile", "--explain-top", "0") == 0 and flow.json("reconcile")["official_newer"] == 30
    capsys.readouterr()
    assert flow.cmd("reconcile", "--offline") == 4
    out = capsys.readouterr().out
    assert "--offline" in out and "官方的记录比账本新" in out, out

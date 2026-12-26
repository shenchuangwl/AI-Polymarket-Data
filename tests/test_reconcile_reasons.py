"""逐市场对账里每个差额的原因要说准。

一、钱包还在交易时，官方的逐市场记录可能比账本新：账本截止之后又有成交的市场，不能说成“官方记录有误”，也不能说成漏了。
真实例子：btc-updown-5m-1798209000，账本截止 1798209093，之后 151–167 秒又买了 4 笔；工具当时写的是
“2 笔交易的链上现金与我方一致，官方记录有误”。
二、卖出或赎回的份额是从别处转入的：现金和份额都与链上一致，只是没有买入成本，不能写成“我方与链上不同”。真实例子：
一场比赛的市场，两边现金都是 75,025，官方记的盈亏是 100。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import httpx
import pytest

from pm_data.build.ledger import build_ledger
from pm_data.build.trades import build_fact_trades
from pm_data.cli import print_reconcile
from pm_data.reconcile import reconcile_markdown, reconcile_wallet
from pm_data.verify_chain import ChainVerifier
from tests.conftest import make_env
from tests.fixtures.fakeapi import NOW, T0

CUT = T0 + 500


def pipeline(e, wallet, end):
    """成交只拉到 end 为止；官方持仓在那之后读，里面已经有后来的成交。"""
    e.data.fetch_wallet(wallet, "all", end=end, parallel=1)
    e.data.positions(wallet, "OPEN"); e.data.positions(wallet, "CLOSED")
    e.gamma.markets_by_conditions(list(e.ex.markets))
    build_fact_trades(e.storage, e.cfg, wallet, "t1")
    build_ledger(e.storage, e.cfg, wallet, "t1")
    v = ChainVerifier(e.cfg, e.storage, e.chain, wallet, "t1")
    v.tokens_fn = lambda condition: [{"token_id": t, "resolved": True, "final_price": p}
                                     for t, p in zip(e.ex.tokens(condition), (1, 0))]
    v.later_fn = e.data.later_moves
    return v


def still_trading(ex, later=True):
    """一个市场在账本截止前买了一次；later=True 时截止之后又买了两次（官方持仓里都有）。"""
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 200)
    ex.trade(T0 + 300, c, 0, "BUY", 10, "0.4")
    if later:
        ex.trade(CUT + 60, c, 1, "BUY", 20, "0.3")
        ex.trade(CUT + 70, c, 1, "BUY", 20, "0.3")
    return c


def test_trades_after_the_cutoff_are_not_an_official_error(cfg, ex):
    c = still_trading(ex)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["ours_usdc"] == D("6") and row["official_usdc"] == D("-6")
    assert row["reason"] == "official_newer" and not row["in_scope"], row
    assert "账本截止" in row["detail"] and "2 笔" in row["detail"] and "有误" not in row["detail"]
    assert "算进去之后与官方相差 0.00 USDC" in row["detail"]              # 不是只看“有没有”，是真的算过
    assert rep["official_errors"] == 0 and rep["official_newer"] == 1 and rep["verdict"] != "官方记录有误"
    assert "official_newer" in reconcile_markdown(rep)
    e.storage.close()


def test_a_wrong_official_record_without_later_trades_is_still_reported(cfg, ex, capsys):
    c = still_trading(ex, later=False)
    ex.official_overrides[ex.tokens(c)[0]] = D("-6")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["reason"] == "official_error" and rep["official_errors"] == 1 and rep["official_newer"] == 0
    # 结论算通过（退出码 0），下面列出来的几项就不能还叫“未达标”
    assert rep["passed"] and rep["verdict"] == "官方记录有误" and rep["why_all"]
    print_reconcile(ex.wallet, rep)
    for text in (capsys.readouterr().out, reconcile_markdown(rep)):
        assert "全部市场都算进去时超出标准" in text and "未达标" not in text, text
    e.storage.close()


def test_a_redeem_after_the_cutoff_does_not_explain_a_difference(cfg, ex):
    """赎回不改变盈亏：截止之后只有赎回，官方的数不同就仍是官方有误。"""
    c = still_trading(ex, later=False)
    ex.redeem(CUT + 900, c, 0, 10, 10)
    ex.official_overrides[ex.tokens(c)[0]] = D("-6")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    assert v.explain_market(c, [c], False, D(12))["verdict"] == "official_error"
    e.storage.close()


def test_when_the_later_trades_cannot_be_read_nothing_is_claimed(cfg, ex):
    c = still_trading(ex)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)

    def down(*a, **k):
        raise httpx.ConnectError("down")
    v.later_fn = down
    res = v.explain_market(c, [c], False, D(12))
    assert res["verdict"] == "unexplained" and "账本截止" in res["detail"]
    e.storage.close()


def test_a_market_entered_after_the_cutoff_is_newer_not_missing(cfg, ex):
    still_trading(ex, later=False)
    late = ex.market(2, "btc-updown-5m-1780000500", prices=("1", "0"))
    ex.trade(CUT + 60, late, 0, "BUY", 10, "0.4")                      # 账本截止之后才开始在这个市场成交
    lost = ex.market(3, "btc-updown-5m-1780000800", prices=("1", "0"))
    ex.trade(T0 + 320, lost, 0, "BUY", 10, "0.4")
    official = ex.official_positions()
    ex.official_positions = lambda: official                           # 官方持仓里两个市场都有
    for feed in (ex.activity, ex.trades):                              # 其中一个市场的成交，明细接口漏掉了
        feed[:] = [r for r in feed if r["condition_id"] != lost]
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    rows = {r["condition_id"]: r for r in e.storage.dicts("SELECT * FROM reconciliation")}
    assert rows[late]["reason"] == "official_newer" and rep["official_newer"] == 1
    assert "账本截止" in rows[late]["detail"] and "1 笔" in rows[late]["detail"]
    assert rows[lost]["reason"] == "only_official" and rows[lost]["in_scope"]      # 截止之前就有、我方没拿到：仍算我方缺
    e.storage.close()


def test_an_event_with_many_markets_is_not_too_long_a_question(cfg, ex):
    """多候选人的事件有几十个市场，接口一次最多接受 20 个市场编号（真实例子：35 个市场的选举事件，接口答 400）：不按市场去问。"""
    many = [ex.market(i, f"btc-updown-5m-{1780000200 + 300 * i}") for i in range(1, 36)]
    ex.deposit(T0 + 1, 200)
    ex.trade(T0 + 300, many[0], 0, "BUY", 10, "0.4")
    ex.trade(CUT + 60, many[34], 0, "BUY", 10, "0.4")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rows = e.data.later_moves(ex.wallet, CUT)
    assert [r["condition_id"] for r in rows] == [many[34]]
    assert e.data.later_moves(ex.wallet, CUT, CUT + 59) == []           # 官方持仓在那笔成交之前读的
    assert v.explain_market("ev:x", many, False, D(6) - D(12))["verdict"] == "official_newer"      # 后来那次 0.4 买 10 份，赢了
    e.storage.close()


def busy_after_the_cutoff(ex, n, wrong=False):
    """n 个市场：账本截止前各买了 10 份赢的，截止之后又各买了 20 份输的，官方的盈亏已经是后来的。wrong=True 时再加一个官方真的记错的市场。"""
    ex.deposit(T0 + 1, 5000)
    for i in range(n):
        c = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", prices=("1", "0"))
        ex.trade(T0 + 300 + i, c, 0, "BUY", 10, "0.4")
        ex.trade(CUT + 60 + i, c, 1, "BUY", 20, "0.3")
    if wrong:
        c = ex.market(n + 1, "btc-updown-5m-1780090000", prices=("1", "0"))
        ex.trade(T0 + 400, c, 0, "BUY", 10, "0.4")
        ex.official_overrides[ex.tokens(c)[0]] = D("4")                # 我方 +6
        return c


@pytest.mark.parametrize("wrong", [False, True])
def test_a_wallet_with_many_newer_markets_is_judged_as_a_whole(cfg, ex, wrong):
    """还在交易的钱包，截止之后又有成交的市场可以有几十个，每个都要看，不能只看差额最大的几个、把其余的算成对不上。真实例子：
    一个钱包只差 6.28 USDC，却因为这样的市场超过 10 个而被判“未达标”。"""
    c = busy_after_the_cutoff(ex, 15, wrong)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market, 1, newer=v.official_newer)
    rows = {r["condition_id"]: r for r in e.storage.dicts("SELECT * FROM reconciliation")}
    assert rep["official_newer"] == 15 and rep["passed"], rep["why_in_scope"]
    assert all("算进去之后与官方相差 0.00 USDC" in r["detail"] for k, r in rows.items() if k != c)
    if wrong:                                                          # 名额只有 1 个，留给了真正对不上的那个市场
        assert rows[c]["reason"] == "official_error" and rep["explained"] == 1, rows[c]
    e.storage.close()


@pytest.mark.parametrize("wrong", [False, True])
def test_small_newer_markets_count_too_when_only_the_total_is_off(cfg, ex, wrong):
    """每个市场都相差不到 1 USDC、合计却超过标准：它们也可能只是官方的记录更新。真实例子：一个钱包总共才赚 14 USDC，截止之后又有成交的 4 个
    市场各差 0.44 到 0.81，合计 2.27，被判“未达标”。真的差错不能因此放过。"""
    ex.deposit(T0 + 1, 5000)
    for i in range(4):
        c = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", prices=("1", "0"))
        ex.trade(T0 + 300 + i, c, 0, "BUY", 10, "0.4")
        ex.trade(CUT + 60 + i, c, 1, "BUY", 2, "0.05" if wrong else "0.3")
        if wrong:
            ex.official_overrides[ex.tokens(c)[0]] = D("5.5")          # 差的 0.6 里，后来的成交只说明 0.1，其余是官方真的少记了
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, None, 10, newer=v.official_newer)
    rows = e.storage.dicts("SELECT * FROM reconciliation")
    assert {r["diff_usdc"] for r in rows} == {D("0.6")}, rows
    if wrong:
        assert not rep["passed"] and rep["by_reason"] == {"rounding": 4}, rows
    else:
        assert rep["passed"] and rep["verdict"] == "达标（不计已单独列出的市场）" and rep["official_newer"] == 4, (rep["why_in_scope"], rows)
        assert all("相差 0.00 USDC" in r["detail"] for r in rows)
    e.storage.close()


def test_when_the_later_trades_cannot_be_read_the_markets_stay_open(cfg, ex):
    busy_after_the_cutoff(ex, 3)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    asked = []

    def down(*a, **k):
        asked.append(1)
        raise httpx.ConnectError("down")
    v.later_fn = down
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, None, 10, newer=v.official_newer)
    assert rep["by_reason"] == {"unexplained": 3} and not rep["passed"]
    assert len(asked) == 1                                             # 只问一次，不是每个市场各问一次
    e.storage.close()


def neg_event(ex, n0):
    """一个多候选人事件的三个市场：第一个的“是”赢，另外两个的“否”赢。官方按事件给出。"""
    ev = [{"id": "777", "slug": "who-wins"}]
    cids = [ex.market(n0 + i, f"will-candidate-{i}-win", prices=("1", "0") if i == 0 else ("0", "1"), negRisk=True, events=ev)
            for i in range(3)]
    real = ex.official_positions

    def rows():
        out = real()
        for p in out:
            if p["condition_id"] in cids:
                p.update(negative_risk=True, event_slug="who-wins", metadata={"module": "neg_risk"})
        return out
    ex.official_positions = rows
    return cids


def official_wrong(ex, c):
    ex.trade(T0 + 300, c, 0, "BUY", 1000, "0.4")                       # 我方 +600
    ex.official_overrides[ex.tokens(c)[0]] = D("-400")


def our_price_wrong(ex, c):
    official_wrong(ex, c)
    ex.final = (0, 1)                                                  # /v2/tokens 也说这一边输了：错的是我方用的结算价


def only_a_split_later(ex, c):
    official_wrong(ex, c)
    ex.later = lambda: ex.split(CUT + 60, c, 1)


def official_has_no_record(ex, c):
    official_wrong(ex, c)
    real = ex.official_positions
    ex.official_positions = lambda: [p for p in real() if p["condition_id"] != c]


def we_missed_a_purchase(ex, c):
    tx = ex.trade(T0 + 300, c, 0, "BUY", 1000, "0.4")
    official = ex.official_positions()
    ex.official_positions = lambda: official
    for feed in (ex.activity, ex.trades):                              # 明细接口漏掉了截止之前的这一笔
        feed[:] = [x for x in feed if x["transaction_hash"] != tx]


@pytest.mark.parametrize("wrong,said", [(official_wrong, "1 笔"), (our_price_wrong, "结算价（0）与我方用的（1"), (only_a_split_later, "1 笔"),
                                        (we_missed_a_purchase, "1 笔")])
def test_one_later_share_does_not_hide_a_thousand(cfg, ex, wrong, said):
    """截止之后在同一个市场又有 1 份的成交，说明不了 1,000 的差额：不能写成“官方比账本新”、从判定里拿掉，让结论变成达标。"""
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 2000)
    ex.final, ex.later = (1, 0), lambda: ex.trade(CUT + 60, c, 0, "BUY", 1, "0.5")
    wrong(ex, c)
    ex.later()
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    v.tokens_fn = lambda condition: [{"token_id": t, "resolved": True, "final_price": p} for t, p in zip(ex.tokens(condition), ex.final)]
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert abs(row["diff_usdc"]) > 500 and row["reason"] != "official_newer" and row["in_scope"], row
    assert not rep["passed"] and rep["official_newer"] == 0
    assert said in row["detail"] and any(x in row["detail"] for x in ("说明不了", "结算价", "官方的记录还没有算进去")), row["detail"]
    e.storage.close()


def test_a_market_the_official_does_not_list_is_judged_by_the_chain_even_while_trading(cfg, ex):
    """官方没有这个市场的记录，截止之后又有 1 份的成交：官方哪一笔都没有算进去，两边比的是同一段，链上又与我方一致，就是官方漏记。"""
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 2000)
    official_has_no_record(ex, c)
    ex.trade(CUT + 60, c, 0, "BUY", 1, "0.5")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["diff_usdc"] == D(600) and row["reason"] == "official_error" and "与我方一致" in row["detail"], row
    assert rep["official_newer"] == 0
    e.storage.close()


def test_a_later_trade_in_another_market_of_the_event_does_not_hide_a_wrong_price(cfg, ex):
    """多候选人事件按事件对账：B 市场我方用错了结算价（差 1,000），C 市场后来买了 1 份。长期活跃的事件里后来的成交一直都有。"""
    a, b, c = neg_event(ex, 7)
    ex.deposit(T0 + 1, 2000)
    ex.trade(T0 + 300, b, 1, "BUY", 1000, "0.4")
    ex.official_overrides[ex.tokens(b)[1]] = D("-400")
    ex.trade(CUT + 60, c, 0, "BUY", 1, "0.5")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    v.tokens_fn = lambda condition: [{"token_id": t, "resolved": True, "final_price": p} for t, p in zip(ex.tokens(condition), (1, 0))]
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = 'ev:who-wins'")[0]
    assert row["reason"] == "unexplained" and row["in_scope"] and not rep["passed"], row
    assert "结算价（0）与我方用的（1" in row["detail"]
    e.storage.close()


def test_the_official_record_may_include_only_the_first_of_the_later_trades(cfg, ex):
    """官方的记录更新到两笔后来的成交之间：算上先发生的那一笔就对得上，仍是官方比账本新。"""
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 200)
    ex.trade(T0 + 300, c, 0, "BUY", 10, "0.4")
    ex.trade(CUT + 60, c, 1, "BUY", 20, "0.3")
    official = ex.official_positions()
    ex.official_positions = lambda: official
    ex.trade(CUT + 70, c, 1, "BUY", 30, "0.3")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["reason"] == "official_newer" and rep["official_newer"] == 1, row
    assert "2 笔" in row["detail"] and "先发生的 1 笔" in row["detail"], row["detail"]
    e.storage.close()


@pytest.mark.parametrize("unpaid,reason", [("2.8", "official_newer"), ("9.8", "only_official")])
def test_the_official_record_may_have_the_shares_of_the_last_trade_but_not_its_cost(cfg, ex, unpaid, reason):
    """真实例子：doge-updown-5m-1798243200，截止之后买了 6 笔，最后一笔 0.56 买 5 份。9 秒后读到的官方持仓是 current_size 20、
    total_size 15、last_event_at 停在第 3 笔：这 5 份已经加进持有的份额，买入的钱还没有扣，官方的盈亏多了它们的市价。按这样算就分毫不差；
    仍对不上的不算。"""
    still_trading(ex, later=False)
    c = ex.market(2, "doge-updown-5m-1780000500", closed=False)
    up, down_ = ex.tokens(c)
    ex.prices[up], ex.prices[down_] = "0.3", "0.56"
    for at, side, price in ((60, 0, "0.44"), (74, 0, "0.42"), (92, 0, "0.53"), (255, 1, "0.21"), (263, 1, "0.2"), (288, 0, "0.56")):
        ex.trade(CUT + at, c, side, "BUY", 5, price)
    whole = ex.official_positions

    def half():
        return [{**p, "total_size": p["total_size"] - 5, "last_event_at": CUT + 92, "total_pnl": float(D(str(p["total_pnl"])) + D(unpaid))}
                if p["token_id"] == up else p for p in whole()]
    ex.official_positions = half
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, None, 10, newer=v.official_newer)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["reason"] == reason, row
    if reason == "official_newer":
        assert "6 笔" in row["detail"] and "其中 1 笔官方刚改了份额" in row["detail"] and "相差 0.00 USDC" in row["detail"], row
        assert rep["passed"], rep["why_in_scope"]
    e.storage.close()


def test_sales_merges_and_open_markets_after_the_cutoff_are_valued_like_the_official_does(cfg, ex):
    """市场还没结算：后来卖掉一部分、又合并了几份，按官方的现价算进去，与官方正好对上。"""
    c = ex.market(1, "btc-updown-5m-1780000200", closed=False)
    ex.prices[ex.tokens(c)[0]], ex.prices[ex.tokens(c)[1]] = "0.7", "0.28"
    ex.deposit(T0 + 1, 200)
    ex.trade(T0 + 300, c, 0, "BUY", 50, "0.4")
    ex.trade(T0 + 310, c, 1, "BUY", 15, "0.3")
    ex.trade(CUT + 60, c, 0, "SELL", 20, "0.9")
    ex.merge(CUT + 70, c, 10)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["diff_usdc"] == D("-4.2") and row["reason"] == "official_newer" and rep["official_newer"] == 1, row
    assert "2 笔" in row["detail"] and "相差 0.00 USDC" in row["detail"]
    e.storage.close()


def test_every_page_of_later_trades_is_read(cfg, ex):
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 500)
    ex.trade(T0 + 300, c, 0, "BUY", 10, "0.4")
    for i in range(7):
        ex.trade(CUT + 60 + i, c, 1, "BUY", 10, "0.3")
    e = make_env(cfg.with_overrides({"apis.data.page_size": 3}), ex)
    v = pipeline(e, ex.wallet, CUT)
    reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["reason"] == "official_newer" and "7 笔" in row["detail"], row
    e.storage.close()


def test_a_trade_in_the_last_second_of_the_ledger_is_not_later(cfg, ex):
    """恰好在截止那一秒的成交已经在账本里，不能再当成“截止之后”的成交。"""
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 200)
    ex.trade(CUT, c, 0, "BUY", 10, "0.4")
    e = make_env(cfg, ex)
    pipeline(e, ex.wallet, CUT)
    assert e.storage.one("SELECT COUNT(*) FROM ledger_full WHERE event_type = 'TRADE_FILL'") == 1
    assert e.data.later_moves(ex.wallet, CUT) == [] and len(e.data.later_moves(ex.wallet, CUT - 1)) == 1
    e.storage.close()


def test_a_later_trade_that_is_already_in_the_ledger_is_not_counted_again(cfg, ex):
    """链上核对会把截止前后的成交补进账本：它已经算在我方的数里，不能再拿来说明差额。"""
    c = still_trading(ex)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, NOW)
    e.storage.execute("UPDATE feed_state SET covered_to = ?", [CUT])   # 账本里已经有后来的两笔
    assert v.explain_market(c, [c], False, D(12))["verdict"] == "official_error"
    e.storage.close()


def test_the_command_line_asks_for_later_trades(cfg, ex, monkeypatch):
    """pm-data reconcile 必须真的去查截止之后的成交（不是只有测试里接上了）。"""
    from types import SimpleNamespace

    from pm_data import cli
    c = still_trading(ex)
    e = make_env(cfg, ex)
    pipeline(e, ex.wallet, CUT)
    app = SimpleNamespace(cfg=e.cfg, storage=e.storage, chain=e.chain, data=e.data, run_id="t1")
    rep = cli.do_reconcile(app, ex.wallet)
    assert rep["official_newer"] == 1 and rep["by_reason"].get("official_newer") == 1
    said = []
    monkeypatch.setattr(cli, "say", lambda *a, **k: said.append(" ".join(str(x) for x in a)))
    cli.print_reconcile(ex.wallet, rep)
    assert any("官方的记录与账本不是同一刻的 1 个市场" in x for x in said), said
    assert c and NOW > CUT
    e.storage.close()


def test_shares_without_a_purchase_are_not_called_a_chain_difference(cfg, ex):
    c = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 200)
    ex.token_transfer_in(T0 + 10, c, 0, 10)                            # 接口不列这笔转入
    ex.trade(T0 + 20, c, 0, "SELL", 10, "0.6", role="maker")
    ex.official_overrides[ex.tokens(c)[0]] = D("0.01")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [c])[0]
    assert row["reason"] == "no_purchase_record", row
    assert "10.000000 份" in row["detail"] and "与我方一致" in row["detail"] and "不能确定" in row["detail"]
    assert row["in_scope"] and not rep["passed"]                       # 仍然算没有对上，不放宽
    # 真的与链上不同时，照旧写明是我方与链上不同
    e.storage.execute("UPDATE ledger_full SET cash_delta = cash_delta - 1 WHERE event_type = 'TRADE_FILL'")
    assert v.explain_market(c, [c], False, D("5.99"))["verdict"] == "ours_error"
    e.storage.close()


def test_a_few_shares_without_a_purchase_do_not_hide_a_wrong_price_in_the_same_event(cfg, ex):
    """多候选人事件按事件对账：A 市场转入 10 份卖掉（没有买入记录，最多影响 10），B 市场我方用错了结算价（差 1,000）。
    只写“10 份没有来源”，会让人以为差额全是它造成的；两件事都要写出来。"""
    a, b, _ = neg_event(ex, 7)
    ex.deposit(T0 + 1, 2000)
    ex.token_transfer_in(T0 + 10, a, 0, 10)
    ex.trade(T0 + 20, a, 0, "SELL", 10, "0.6", role="maker")
    ex.trade(T0 + 300, b, 1, "BUY", 1000, "0.4")
    ex.official_overrides[ex.tokens(b)[1]] = D("-400")
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    v.tokens_fn = lambda condition: [{"token_id": t, "resolved": True, "final_price": p} for t, p in zip(ex.tokens(condition), (1, 0))]
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = 'ev:who-wins'")[0]
    assert abs(row["diff_usdc"]) > 900 and row["reason"] == "unexplained" and row["in_scope"] and not rep["passed"], row
    assert "10.000000 份没有来源" in row["detail"] and "最多影响 10.000000 USDC" in row["detail"], row["detail"]
    assert "结算价（0）与我方用的（1" in row["detail"], row["detail"]
    e.storage.close()


def test_fewer_official_trades_are_named_next_to_the_fee_difference(cfg, ex):
    """官方的累计统计漏记过成交：手续费是逐笔累计的，跟着少。报告只写“误差 45.87%”，读的人会以为是我方错了。
    真实例子：手续费我方 1,414.53、官方 969.72，官方在 2026-08-07 漏记了这个钱包 10,052 笔成交；净盈亏只差 0.009%。"""
    a = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.trade(T0 + 10, a, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.trade(T0 + 20, a, 0, "BUY", 10, "0.5", usdc="5.05")

    def report():
        e = make_env(cfg, ex)
        pipeline(e, ex.wallet, NOW)
        e.data.user_stats(ex.wallet)
        md = reconcile_markdown(reconcile_wallet(e.storage, e.cfg, ex.wallet))
        e.storage.close()
        return next(line for line in md.splitlines() if line.startswith("| 手续费 |"))
    assert "少" not in report()
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"]["trade_count"] -= 1
        st["all_time_pnl"]["fees_paid"] += 0.05
        return st
    ex.user_stats = stats
    row = report()
    assert "官方的成交笔数比我方少 1 笔" in row and "可能因此跟着少" in row, row


@pytest.mark.parametrize("fewer, less, cut, said", [
    (1, "100", None, "官方的成交笔数比我方少 1 笔，它累计的手续费可能因此跟着少"), (0, "99", None, ""), (-1, "99", None, ""),      # 笔数不少：不猜
    (1, "-5", None, ""), (1, "0.000001", None, ""),                                              # 官方的手续费反而多，或只差尾数
    (1, "101", None, "手续费最大的 1 笔合计也只有 100.00 USDC，解释不了这 101.00 USDC 的差额"),
    (0, "1", 30, "官方只统计到 2026-05-28 20:27:10（UTC），之后的 1 笔成交（手续费 1.00 USDC）还没有算进去"),
    (0, "0.25", 30, "手续费 1.00 USDC，比总的差额还多 0.75：官方已经算进去其中一部分"),
    (0, "3", 30, "还没有算进去；其余 2.00 USDC 的差额没有找到原因"),
    (1, "101", 30, "还没有算进去。官方的成交笔数比我方少 1 笔，它累计的手续费可能因此跟着少"),
    (1, "102", 30, "手续费最大的 1 笔合计也只有 100.00 USDC，解释不了这 101.00 USDC 的差额")])
def test_the_fee_note_says_only_what_the_missing_trades_can_explain(cfg, ex, fewer, less, cut, said):
    """三笔成交：手续费 100、0、1，最后一笔在 cut 之后。官方少记 fewer 笔、手续费少 less。少记的那几笔最多说明手续费最大的那几笔；官方只是
    还没有统计到最近的成交时，不能说成“已知缺口”。"""
    a = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 20000)
    ex.trade(T0 + 10, a, 0, "BUY", 10000, "0.5", usdc="5100")
    ex.trade(T0 + 20, a, 0, "BUY", 10, "0.5", role="maker")
    ex.trade(T0 + 40, a, 0, "BUY", 100, "0.5", usdc="51")
    real = ex.user_stats

    def stats():
        st = real()
        a = st["all_time_pnl"]
        a["fees_paid"], a["trade_count"] = -101 + float(less), 3 - fewer - (1 if cut else 0)
        a["timestamp"] = T0 + (cut or 86400)
        return st
    ex.user_stats = stats
    e = make_env(cfg, ex)
    pipeline(e, ex.wallet, NOW)
    e.data.user_stats(ex.wallet)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet)
    row = next(line for line in reconcile_markdown(rep).splitlines() if line.startswith("| 手续费 |"))
    e.storage.close()
    note = row.partition("%")[2].removesuffix(" |")
    assert said in note and (said or not note), row
    assert ("已知缺口" in note) is ("跟着少" in said), row

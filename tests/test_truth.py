"""接口把同一笔交易按两个出块时刻各列一次（链重组留下的），或列出链上不存在的交易：账本只留链上真有的那一次。
判断只认链上回执，拿不准的一行不动、照实报告。第一个例子的数字取自真实交易，钱包和市场是编造的。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import duckdb
import pytest

from pm_data.config import iso_unix
from tests.fixtures.fakeapi import EXCHANGE_V1, NOW, OTHER, T0, FakeExchange, cid
from tests.fixtures.flow import Flow

NODES = ("polygon.drpc.org", "polygon-bor-rpc.publicnode.com")
CUT = iso_unix("2026-04-28T11:02:00Z")                       # 换用 V2 合约的时刻
WAITING = "笔交易在接口里有两个出块时刻"


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


def small(ex: FakeExchange, **kw) -> str:
    """一个有入金、买入、卖出、赎回的普通钱包（V2 合约时期），留出余地给各个测试再加交易。"""
    c = ex.market(1, "btc-updown-15m-1780000200", **kw)
    ex.deposit(T0 + 1, 1000)
    ex.trade(T0 + 100, c, 0, "BUY", 100, "0.5")
    return c


# ======================================================================== A. 同一笔交易按两个出块时刻各列一次
@pytest.mark.parametrize("on_chain", ["早的那次", "晚的那次"])
def test_a_sell_listed_at_two_block_times_is_booked_once(flow, ex, on_chain):
    """真实例子：接口把 10,799.82 × 0.999 的一笔卖出列在相差 2 秒的两个时刻，回执里只收到一次钱。留下时刻等于区块时间的那一行。"""
    early, late = 1751039925, 1751039927
    c = ex.market(1, "will-something-happen-in-june")
    ex.deposit(early - 9000, 9000)
    ex.trade(early - 5000, c, 0, "BUY", "10799.82", "0.5", exchange=EXCHANGE_V1)
    tx = ex.trade(early, c, 0, "SELL", "10799.82", "0.999", exchange=EXCHANGE_V1)
    ex.relist(tx, late)
    real, false = (early, late) if on_chain == "早的那次" else (late, early)
    ex.mined_at(tx, real)
    # 没查清之前不能说完整：build 就把它列成问题
    assert flow.load() == 4
    assert any(p.startswith("1 " + WAITING) and "verify-chain" in p for p in flow.integrity["problems"]), \
        flow.integrity["problems"]
    assert flow.verify() == 0
    assert flow.fills()[1:] == [(real, "SELL", D("10799.82"), D("10789.02018"))]
    integ, cash = flow.integrity, flow.cash
    assert integ["status"] == "complete" and integ["problems"] == [] and integ["shares"]["passed"]
    assert cash["status"] == "explained" and [f["category"] for f in cash["findings"]] == ["api_duplicate"]
    assert cash["findings"][0]["tx_hash"] == tx and D(cash["findings"][0]["amount"]) == D("-10789.02018")
    # 看得见：异常表里一条（两个时刻和区块时间都写着），完整性报告、verify_chain.json、命令输出里都有
    (ts, tx_, amount, severity, detail), = flow.dropped()
    assert (ts, tx_, amount, severity) == (false, tx, D("10789.02018"), "info")
    assert str(early) in detail and str(late) in detail and f"区块时间 {real}" in detail
    assert "接口重复行：剔除 1 行" in flow.text("data_integrity_report.md")
    assert flow.duplicates["dropped_rows"] == 1 and flow.duplicates["txs"] == 1
    # 接口原样的行一行不删
    assert flow.rows("SELECT ts, COUNT(*) FROM api_activity WHERE tx_hash = ? GROUP BY 1 ORDER BY 1", tx) == \
        [(early, 1), (late, 1)]
    assert flow.one("SELECT COUNT(*) FROM api_trades WHERE tx_hash = ?", tx) == 4      # 两个时刻 × 全部成交、吃单成交


@pytest.mark.parametrize("official", ["官方没算重复的行", "官方也算了重复的行"])
def test_a_buy_listed_twice_no_longer_inflates_shares(flow, ex, official):
    """买入被列两次：份额核对要恢复一致；官方自己的统计把重复的行也算进去时，不能反过来说我方少了成交、少了份额。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 1, "BUY", 40, "0.3", role="maker")
    ex.relist(tx, T0 + 302, counted=official == "官方也算了重复的行")
    ex.redeem(T0 + 900, c, 0, 100, 100)
    assert flow.load() == 4
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    integ = flow.integrity
    assert integ["status"] == "complete" and integ["problems"] == []
    assert integ["shares"]["passed"] and integ["shares"]["ok"] == integ["shares"]["compared"] == 2
    assert flow.one("SELECT bought_shares FROM pnl_decomposition WHERE token_id = ?", ex.tokens(c)[1]) == D(40)
    assert len(flow.dropped()) == 1


def test_a_split_the_official_numbers_count_twice(flow, ex):
    """拆分被列两次、官方也算了两次：拆分的行没有代币编号，两个代币都多出同样的份额，同样不算我方少。"""
    c = small(ex)
    ex.relist(ex.split(T0 + 300, c, 50), T0 + 302, counted=True)
    flow.load()
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()


def test_the_official_numbers_may_count_only_some_of_the_repeated_rows(flow, ex):
    """同一个代币有几笔重复的买入，官方只算进了其中一笔：正好是剔除的某一行，不算我方少；不是任何一行、或几行合计的，照旧是我方少。"""
    c = small(ex)
    for i, size in enumerate((40, 25, 7)):
        tx = ex.trade(T0 + 300 + 100 * i, c, 0, "BUY", size, "0.5")
        ex.relist(tx, T0 + 302 + 100 * i, counted=size == 25)
    flow.load()
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()
    official = ex.official_positions                           # 官方的份额又多出 3 份：剔除的行怎么加都不等于它
    ex.official_positions = lambda: [{**p, "total_size": p["total_size"] + 3} for p in official()]
    flow.load("--force")
    assert flow.verify() == 4
    assert [r["diff"] for r in flow.integrity["shares"]["ours_smaller"]] == ["-28.000000"]


@pytest.mark.parametrize("why, lacking", [("官方多出的笔数比剔除的还多", 2), ("现金余额核对没有通过", 1)])
def test_the_dropped_rows_do_not_excuse_everything_the_official_numbers_have(flow, ex, why, lacking):
    """官方比我方多，可以是因为它把重复的行也算了：但只解释得了剔除的那几笔，而且要现金余额证明我方没有漏。否则照旧是我方少。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 1, "BUY", 40, "0.3")
    ex.relist(tx, T0 + 302, counted=lacking == 1)
    ex.redeem(T0 + 900, c, 0, 100, 100)
    stats = ex.user_stats                                      # 官方统计截止在数据流截止之前，笔数才能比较
    ex.user_stats = lambda: {**(u := stats()), "all_time_pnl": {**u["all_time_pnl"], "timestamp": NOW - 86400}}
    if lacking == 2:
        ex.stats_trade_count = 4                               # 我方 2 笔，剔除了 1 笔
    else:
        unseen = ex.hidden_transfer(T0 + 900, 5)               # 与最后一笔在同一个区块，日志里看不到
        ex.drop_logs = {host: {(unseen, i) for i in range(9)} for host in NODES}
    flow.load()
    assert flow.verify() == 4 and len(flow.dropped()) == 1
    integ = flow.integrity
    assert integ["status"] == "incomplete" and integ["counts"]["result"] == "less"
    assert any(p.startswith(f"成交笔数比官方少 {lacking} 笔") for p in integ["problems"]), integ["problems"]
    assert len(integ["shares"]["ours_smaller"]) == (lacking == 1)


@pytest.mark.parametrize("kind", ["SPLIT", "MERGE", "REDEEM", "REDEEM 没有代币编号", "输的一侧 REDEEM", "DEPOSIT", "WITHDRAWAL",
                                  "MAKER_REBATE"])
def test_other_activity_listed_twice_is_booked_once(flow, ex, kind):
    """赎回、合并、拆分、充值、提现、返佣也会被列两次：同样只留一行。"""
    c = small(ex)
    at = T0 + 900
    if kind == "SPLIT":
        tx = ex.split(at, c, 50)
    elif kind == "MERGE":
        ex.split(T0 + 400, c, 50)
        tx = ex.merge(at, c, 50)
    elif kind == "REDEEM":
        tx = ex.redeem(at, c, 0, 100, 100)
    elif kind == "REDEEM 没有代币编号":
        ex.trade(T0 + 500, c, 1, "BUY", 30, "0.4")
        tx = ex.redeem(at, c, 0, 100, 100, with_token=False, burn_other=30)
    elif kind == "输的一侧 REDEEM":
        ex.trade(T0 + 500, c, 1, "BUY", 30, "0.4")
        tx = ex.redeem(at, c, 1, 30, 0)
    elif kind == "DEPOSIT":
        tx = ex.deposit(at, 77)
    elif kind == "WITHDRAWAL":
        tx = ex.withdraw(at, 77)
    else:
        tx = ex.reward(at, "1.25", typ=kind)
    ex.relist(tx, at + 2)
    assert flow.load() == 4 and any(WAITING in p for p in flow.integrity["problems"])
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete" and [r[0] for r in flow.dropped()] == [at + 2]
    assert flow.one("SELECT COUNT(*) FROM fact_activity WHERE tx_hash = ?", tx) == 1
    assert flow.one("SELECT COUNT(*) FROM api_activity WHERE tx_hash = ?", tx) == 2


@pytest.mark.parametrize("second", [("20", "0.61"), ("30", "0.6")])
def test_fills_of_one_transaction_listed_at_two_times_all_stay(flow, ex, second):
    """同一笔交易的两笔真实成交分列在两个时刻（第二组参数：两笔连数量、价格都一样），合起来才是回执：一行都不能剔除。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.trade(T0 + 300, c, 0, "SELL", *second, tx=tx)
    ex.listed_at(tx, T0 + 302, nth=1)
    assert flow.load() == 4                                   # 没用回执判断之前仍然是一个问题
    assert flow.verify() == 0
    assert len(flow.fills()) == 3 and flow.dropped() == []
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete" and flow.cash["status"] in ("passed", "explained")
    d = flow.duplicates
    assert d["txs"] == 1 and d["dropped_rows"] == 0 and d["real_txs"] == 1 and d["pending_txs"] == 0
    assert "接口重复行" not in flow.text("data_integrity_report.md")


@pytest.mark.parametrize("what", ["两次充值", "赎回两个市场", "两个事件的转换", "卖出之外又拆又合", "两次一样的又拆又合"])
def test_different_events_of_one_transaction_listed_at_two_times_all_stay(flow, ex, what):
    """一笔交易里的几件事（不只是成交）分列在两个时刻，都是真的：离区块时间近的那一行单独凑不出回执的，留下全部；后面几种其余的行合起来
    不动钱，或接口根本不写金额，只看净额看不出它们是真是假，也不能剔除。"""
    c, other = small(ex), ex.market(2, "btc-updown-15m-1780001100")
    at, later = T0 + 900, T0 + 902
    if what == "两次充值":
        ex.deposit(later, 40, tx=ex.deposit(at, 60))
    elif what == "赎回两个市场":
        ex.trade(T0 + 200, other, 0, "BUY", 20, "0.4")
        ex.redeem(later, other, 0, 20, 20, tx=ex.redeem(at, c, 0, 100, 100))
    elif what == "两个事件的转换":
        up, down = ex.tokens(c)[0], ex.tokens(other)[1]
        tx = ex.conversion(at, cid(99), "some-event", {up: -20, down: 20}, cash=3)
        ex.conversion(later, cid(98), "another-event", {up: -10, down: 10}, cash=2, tx=tx)
    elif what == "卖出之外又拆又合":
        ex.merge(later, c, 10, tx=ex.split(later, c, 10, tx=ex.trade(at, c, 0, "SELL", 30, "0.6")))
    else:
        tx = ex.merge(at, c, 10, tx=ex.split(at, c, 10))
        ex.merge(later, c, 10, tx=ex.split(later, c, 10, tx=tx))
    listed = [r["timestamp"] for r in ex.activity]
    assert flow.load() == 4
    assert flow.verify() == 0
    assert flow.dropped() == [] and flow.duplicates["real_txs"] == 1
    assert sorted(r[0] for r in flow.rows("SELECT ts FROM fact_trades UNION ALL SELECT ts FROM fact_activity")) == sorted(listed)
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete"


@pytest.mark.parametrize("what", ["两笔成交", "又拆又合", "又拆又合各两次", "两件抵消的事各在一个时刻", "照抄的那行单独就凑得出",
                                  "像是手续费的提现", "两个事件的转换", "照抄的凑齐了另外两个时刻"])
def test_another_listed_time_repeats_a_part_of_what_is_real(flow, ex, what):
    """真的几行分列在几个时刻，另一个时刻又照抄了其中一行：真的全部留下，只剔除照抄的。只留其中一部分也凑得出净额的，不能停在那里。"""
    c, at = small(ex), T0 + 900
    if what == "两笔成交":
        tx = ex.trade(at, c, 0, "SELL", 30, "0.6")
        copied = [ex.activity[-1], ex.trades[-1]]
        ex.trade(at + 2, c, 0, "SELL", 20, "0.61", tx=tx)
    elif what == "两件抵消的事各在一个时刻":
        tx = ex.deposit(at, 10)
        copied = [ex.activity[-1]]
        ex.deposit(at + 2, 25, tx=tx)
        ex.withdraw(at + 4, 10, tx=tx)
    elif what == "照抄的那行单独就凑得出":
        tx = ex.trade(at, c, 0, "SELL", 30, "0.6")
        copied = [ex.activity[-1], ex.trades[-1]]
        ex.withdraw(at + 2, 10, tx=ex.deposit(at, 10, tx=tx))
    elif what == "像是手续费的提现":                     # 旧合约的卖出不显示手续费，比较时允许少收一些；分毫不差的取法优先
        at = CUT - 5000
        ex.deposit(at - 200, 100)
        ex.trade(at - 100, c, 0, "BUY", 100, "0.5", exchange=EXCHANGE_V1)
        tx = ex.withdraw(at, 1, tx=ex.trade(at, c, 0, "SELL", 30, "0.6", exchange=EXCHANGE_V1))
        copied = [ex.activity[-1]]
        ex.withdraw(at + 2, 1, tx=tx)
    elif what == "两个事件的转换":
        up, down = ex.tokens(c)[0], ex.tokens(ex.market(2, "btc-updown-15m-1780001100"))[1]
        tx = ex.conversion(at, cid(99), "some-event", {up: -20, down: 20}, cash=3)
        copied = [ex.activity[-1]]
        ex.conversion(at + 2, cid(98), "another-event", {up: -10, down: 10}, cash=2, tx=tx)
    elif what == "照抄的凑齐了另外两个时刻":              # 与第一个时刻合起来，每件事都有了，只是 10 份的又拆又合多了一次：净额照样对得上
        tx = ex.merge(at, c, 25, tx=ex.split(at, c, 25))
        rest = len(ex.activity)
        ex.merge(at, c, 10, tx=ex.split(at, c, 10, tx=tx))
        ex.split(at + 2, c, 40, tx=tx)
        ex.merge(at + 4, c, 5, tx=ex.split(at + 4, c, 5, tx=tx))
        copied = ex.activity[rest:]
    else:
        tx = ex.split(at, c, 25)
        ex.merge(at, c, 25, tx=tx)
        copied = [ex.activity[-1]]
        if what == "又拆又合各两次":
            ex.merge(at + 2, c, 25, tx=ex.split(at + 4, c, 25, tx=tx))
        else:
            ex.deposit(at + 4, 10, tx=tx)
    listed = [r["timestamp"] for r in ex.activity]
    for r in copied:
        (ex.trades if r in ex.trades else ex.activity).append({**r, "timestamp": at + 8, "_copy": True})
    flow.load()
    assert flow.verify() == 0
    assert [r[0] for r in flow.dropped()] == [at + 8] * len({id(r) for r in copied if r not in ex.trades})
    assert sorted(r[0] for r in flow.rows("SELECT ts FROM fact_trades UNION ALL SELECT ts FROM fact_activity")) == sorted(listed)
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete"


def test_a_copy_in_the_same_second_as_real_rows_is_reported(flow, ex):
    """照抄的一对又拆又合，与真的行列在同一个时刻：剔除是按时刻剔的，剔不掉它，又不能连真的一起剔。它不动钱也不动份额，账本与回执仍然
    一致，但不能说“都是真的”，要写明拆分比日志里多。"""
    c, at = small(ex), T0 + 900
    tx = ex.split(at, c, 40, tx=ex.merge(at, c, 25, tx=ex.split(at, c, 25)))
    copied = [r for r in ex.activity if r["transaction_hash"] == tx and r["size"] == 25.0]
    ex.merge(at + 2, c, 10, tx=ex.split(at + 2, c, 10, tx=tx))
    ex.activity += [{**r, "timestamp": at + 2, "_copy": True} for r in copied]
    flow.load()
    assert flow.verify() == 0 and flow.dropped() == []
    flow.assert_ledger_is_the_chain()
    (item,), d = flow.duplicates["items"], flow.duplicates
    assert (item["status"], d["real_txs"], d["unresolved_txs"]) == ("settled", 1, 0)
    assert "拆分比回执的日志里多" in item["note"]


@pytest.mark.parametrize("mined, kept", [(T0 + 310, T0 + 302), (T0 + 280, T0 + 300)])
def test_neither_listed_time_is_the_block_time(flow, ex, mined, kept):
    """两个时刻都不是最终的出块时间：留离区块时间最近、单独就能凑出回执的那一个。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, T0 + 302)
    ex.mined_at(tx, mined)
    flow.load()
    assert flow.verify() == 0
    assert [f[0] for f in flow.fills()] == [T0 + 100, kept]
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete" and f"区块时间 {mined}" in flow.dropped()[0][4]


def test_the_rows_at_the_block_time_may_be_the_incomplete_ones(flow, ex):
    """时刻等于区块时间的那些行少了一笔，另一个时刻的才完整：以回执的净额为准，不是哪个时刻对就留哪个。"""
    c = small(ex)
    tx = ex.trade(T0 + 302, c, 0, "SELL", 30, "0.6")
    ex.trade(T0 + 302, c, 0, "SELL", 20, "0.61", tx=tx)
    ex.relist(tx, T0 + 300)
    ex.mined_at(tx, T0 + 300)
    for name in ("activity", "trades"):
        rows = getattr(ex, name)
        rows.remove(next(r for r in rows if r["transaction_hash"] == tx and r["timestamp"] == T0 + 300 and r["size"] == 20.0))
    flow.load()
    assert flow.verify() == 0
    assert [f[0] for f in flow.fills()] == [T0 + 100, T0 + 302, T0 + 302] and [r[0] for r in flow.dropped()] == [T0 + 300]
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete"


@pytest.mark.parametrize("listed_twice", [False, True])
def test_identical_real_fills_of_one_transaction_are_never_dropped(flow, ex, listed_twice):
    """同一笔交易、同一时刻有三笔一模一样的真实成交：不受影响；它们又被整组列了一遍时，只剔除多出来的那三笔。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 10, "0.6", role="maker")
    for _ in range(2):
        ex.trade(T0 + 300, c, 0, "SELL", 10, "0.6", role="maker", tx=tx)
    if listed_twice:
        ex.relist(tx, T0 + 302)
    assert flow.load() == (4 if listed_twice else 0)
    assert flow.verify() == 0
    assert flow.fills()[1:] == [(T0 + 300, "SELL", D(10), D(6))] * 3
    flow.assert_ledger_is_the_chain()
    assert len(flow.dropped()) == (3 if listed_twice else 0) == flow.duplicates["dropped_rows"]


@pytest.mark.parametrize("why", ["节点都取不到回执", "两个节点的回执不一致"])
def test_without_a_reliable_receipt_nothing_is_dropped(flow, ex, why):
    """取不到回执、或两个节点给出的回执不一样：不猜，一行不剔除，完整性写明还没有判断；之后能取到了再判断。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, T0 + 302)
    for i in range(40):                                        # 活动够多：现金余额核对的抽样点不一定落在这笔交易上
        ex.trade(T0 + 1000 + 100 * i, c, 0, "BUY", 1, "0.5")
    if why == "节点都取不到回执":
        ex.receipt_fail = {tx}
    else:
        other = ex._receipt(tx)
        ex.node_receipts[(NODES[1], tx)] = {**other, "blockNumber": hex(int(other["blockNumber"], 16) + 1)}
    flow.load()
    before = flow.fills()
    assert flow.verify() in (3, 4)
    assert flow.fills() == before and len(before) == 43 and flow.dropped() == []
    integ = flow.integrity
    assert integ["status"] == "incomplete" and any(p.startswith("1 " + WAITING) for p in integ["problems"])
    assert flow.duplicates["pending_txs"] == 1 and flow.duplicates["dropped_rows"] == 0
    ex.receipt_fail, ex.node_receipts = set(), {}
    assert flow.verify() == 0
    assert len(flow.fills()) == 42 and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("answer", ["rate limited", {"message": "rate limited"}])
def test_a_node_that_answers_garbage_leaves_the_judgement_to_the_other(flow, ex, answer):
    """一个节点把“限流”当成回执返回：不以“运行错误”结束，照另一个节点的回执判断。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, T0 + 302)
    ex.node_receipts[(NODES[1], tx)] = answer
    flow.load()
    assert flow.verify() == 0 and flow.duplicates["dropped_rows"] == 1 and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()


def test_an_adjustment_made_while_waiting_is_undone_with_the_copy(flow, ex):
    """节点说法不一、还没有结论时，重复的那次充值先按“金额与回执不符”冲掉了；有了结论、剔除重复的行之后，那条冲销要作废，不能扣两次。"""
    c = small(ex)
    tx = ex.deposit(T0 + 300, 77)
    ex.relist(tx, T0 + 302)
    ex.trade(T0 + 500, c, 0, "BUY", 5, "0.5")
    other = ex._receipt(tx)
    ex.node_receipts[(NODES[1], tx)] = {**other, "blockNumber": hex(int(other["blockNumber"], 16) + 1)}
    flow.load()
    assert flow.verify() == 4 and flow.duplicates["pending_txs"] == 1
    assert flow.rows("SELECT side, usdc_amount FROM chain_extra_events WHERE kind = 'ERC20_TRANSFER'") == [("OUT", D(77))]
    flow.assert_ledger_is_the_chain()
    ex.node_receipts = {}
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    assert len(flow.dropped()) == 1 and flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE kind = 'ERC20_TRANSFER'") == 0
    flow.assert_ledger_is_the_chain()


def corrected(ex: FakeExchange, tx: str, amount=None, copies: bool = True) -> None:
    """接口后来自己改正了：撤掉重复的行（copies）、把金额改对（amount）。"""
    for name in ("activity", "trades") if copies else ():
        setattr(ex, name, [r for r in getattr(ex, name) if not (r["transaction_hash"] == tx and r.get("_copy"))])
    for r in ex.activity:
        if r["transaction_hash"] == tx and amount is not None:
            r["usdc_size"] = float(amount)


@pytest.mark.parametrize("kind", ["充值", "提现"])
@pytest.mark.parametrize("nodes", ["两个节点说法不一", "金额也写错了，凑不出回执"])
@pytest.mark.parametrize("later", ["撤掉重复的行", "改对金额", "都改了", "还没改"])
def test_an_adjustment_ends_when_the_api_corrects_its_rows(flow, ex, kind, nodes, later):
    """充值或提现被列了两次、又下不了结论时，按回执记了一条差额调整。调整是对着接口当时那几行算的：接口后来自己改正了，它就不再有效，
    不能接着入账；还要调整的，换成重新算出来的那一条。"""
    c, wrong = small(ex), nodes != "两个节点说法不一"
    if kind == "充值":
        tx = ex.deposit(T0 + 300, 55, api_amount=50 if wrong else None)
    else:
        tx = ex.withdraw(T0 + 300, 55)
        corrected(ex, tx, 50 if wrong else None, copies=False)
    ex.relist(tx, T0 + 302)
    ex.trade(T0 + 500, c, 0, "BUY", 5, "0.5")
    if not wrong:
        rec = ex._receipt(tx)
        ex.node_receipts[(NODES[1], tx)] = {**rec, "blockNumber": hex(int(rec["blockNumber"], 16) + 1)}
    flow.load()
    flow.verify()
    flow.assert_ledger_is_the_chain()                           # 这时的账本靠调整与链上一致
    ex.node_receipts = {}
    if later != "还没改":
        corrected(ex, tx, 55 if later != "撤掉重复的行" else None, copies=later != "改对金额")
    flow.load("--force")
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()
    assert flow.verify() == 0 and flow.cash["status"] == "passed"
    flow.assert_ledger_is_the_chain()


def test_a_second_adjustment_of_the_same_transaction_replaces_the_first(flow, ex):
    """节点先给了一份错的回执，差额调整是照它算的；后来给对了，接口的行没有变：新的调整换掉旧的，不是因为已经有一条就跳过。"""
    c = small(ex)
    tx = ex.deposit(T0 + 300, 57, api_amount=50)
    ex.trade(T0 + 500, c, 0, "BUY", 5, "0.5")
    flow.load()
    assert flow.verify() == 0
    ex.chain[tx]["cash"] = D(55)
    con = duckdb.connect(str(flow.data / "pm_data.duckdb"))
    con.execute("DELETE FROM raw_rpc_receipts WHERE tx_hash = ?", [tx])        # 存下的那份错回执也清掉
    con.close()
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()
    assert flow.rows("SELECT side, usdc_amount FROM chain_extra_events WHERE kind = 'ERC20_TRANSFER'") == [("IN", D(5))]


def test_rows_that_fit_no_receipt_are_settled_once_the_ledger_equals_it(flow, ex):
    """一笔交易里两次充值，各列在一个时刻，其中一次的金额接口写多了 2 USDC：怎么取都凑不出回执，一行不动；之后按回执冲掉这 2 USDC，账本与
    回执逐项相同，就不再是问题。"""
    c = small(ex)
    tx = ex.deposit(T0 + 300, 100)
    ex.deposit(T0 + 300, 48, api_amount=50, tx=tx)
    ex.activity[-1]["timestamp"] = T0 + 302
    ex.trade(T0 + 500, c, 0, "BUY", 5, "0.5")
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.dropped() == [] and flow.integrity["status"] == "complete"
    d = flow.duplicates
    assert (d["real_txs"], d["unresolved_txs"], d["items"][0]["status"]) == (1, 0, "settled")


def test_the_verdict_survives_updates_rebuilds_and_a_full_refetch(flow, ex):
    """剔除之后：增量更新、重新 build、整段重取、再核对一次，结论都还在，金额一分不变。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, T0 + 302)
    ex.redeem(T0 + 900, c, 0, 70, 70)
    flow.now = T0 + 86400 * 5
    flow.load()
    assert flow.verify() == 0
    ex.deposit(T0 + 86400 * 6, 5)                              # 之后又有新的活动
    ex.trade(T0 + 86400 * 6 + 10, c, 1, "BUY", 5, "0.2")
    flow.now = NOW
    for step in ("增量更新", "重新 build", "整段重取", "再核对一次"):
        if step == "增量更新":
            assert flow.load() == 0, step
        elif step == "整段重取":
            assert flow.load("--force") == 0, step
        elif step == "重新 build":
            assert flow.cmd("build", "--offline") == 0, step
        else:
            assert flow.verify() == 0, step
        flow.assert_ledger_is_the_chain()
        assert [r[0] for r in flow.dropped()] == [T0 + 302] and flow.integrity["status"] == "complete", step
        assert flow.one("SELECT COUNT(*) FROM api_activity WHERE tx_hash = ?", tx) == 2


def test_a_time_window_is_checked_the_same_way(flow, ex):
    """只取最近一段时间（--since 30d）：没判断过的同样是一个问题，判断之后同样只留一行。"""
    c = small(ex)
    at = NOW - 10 * 86400
    ex.trade(at, c, 0, "BUY", 5, "0.5")
    tx = ex.trade(at + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, at + 302)
    ex.trade(at + 600, c, 0, "BUY", 2, "0.5")
    assert flow.load("--since", "30d") == 4
    assert flow.integrity["window"] and any(p.startswith("1 " + WAITING) for p in flow.integrity["problems"])
    assert flow.verify() == 0
    assert flow.integrity["status"] == "window" and [r[0] for r in flow.dropped()] == [at + 302]
    assert [f[0] for f in flow.fills()] == [at, at + 300, at + 600]


@pytest.mark.parametrize("feeds", [("activity",), ("trades",)])
def test_a_copy_in_only_one_of_the_two_feeds(flow, ex, feeds):
    """只有一个成交接口多列了一遍：两个接口配不上的那一行就是重复的，剔除之后也不再报“配不上”。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, T0 + 302, feeds=feeds)
    assert flow.load() == 4 and any("配不上" in p for p in flow.integrity["problems"])
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete" and [r[0] for r in flow.dropped()] == [T0 + 302]


def test_a_partial_copy_and_a_third_listed_time(flow, ex):
    """同一笔交易三笔成交，另外两个时刻各只重复了其中一部分：只留完整的那个时刻。"""
    c = small(ex)
    tx = ex.trade(T0 + 304, c, 0, "SELL", 10, "0.6")
    ex.trade(T0 + 304, c, 0, "SELL", 20, "0.61", tx=tx)
    ex.trade(T0 + 304, c, 1, "BUY", 5, "0.3", tx=tx)
    ex.relist(tx, T0 + 300)
    ex.relist(tx, T0 + 302)
    for name in ("activity", "trades"):
        rows = getattr(ex, name)
        for ts, gone in ((T0 + 300, 20.0), (T0 + 302, 5.0)):
            rows.remove(next(r for r in rows if r["transaction_hash"] == tx and r["timestamp"] == ts and r["size"] == gone))
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert [f[0] for f in flow.fills()] == [T0 + 100] + [T0 + 304] * 3 and len(flow.dropped()) == 4
    assert flow.integrity["status"] == "complete"


def test_overlapping_copies_that_fit_no_receipt_are_left_alone(flow, ex):
    """两个时刻各有一行独有、一行共有：留哪个时刻都少一笔，全留又多一笔。没有哪种取法对得上，一行不剔除，照实报告。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 10, "0.6")
    ex.trade(T0 + 300, c, 0, "SELL", 20, "0.61", tx=tx)
    ex.relist(tx, T0 + 302)
    ex.trade(T0 + 302, c, 0, "SELL", 7, "0.62", tx=tx)
    for name in ("activity", "trades"):
        rows = getattr(ex, name)
        rows.remove(next(r for r in rows if r["transaction_hash"] == tx and r["timestamp"] == T0 + 302 and r["size"] == 10.0))
    flow.load()
    before = flow.fills()
    assert flow.verify() == 4
    assert flow.fills() == before and flow.dropped() == [] and flow.duplicates["unresolved_txs"] == 1
    assert flow.cash["status"] == "failed" and flow.integrity["status"] == "incomplete"
    assert any(p.startswith("1 " + WAITING) and "对照链上回执仍判断不了" in p for p in flow.integrity["problems"])


@pytest.mark.parametrize("differs", ["现金", "份额"])
def test_copies_that_do_not_match_the_receipt_are_left_alone(flow, ex, differs):
    """两个时刻的行一模一样，但与回执的净额都不同（现金少了半元，或份额多了一份）：样子像重复不算证据，凑不出回执就一行不剔除，照实报告。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6", chain_cash="17.5" if differs == "现金" else 18)
    if differs == "份额":
        for row in (ex.activity[-1], ex.trades[-1]):
            row.update(size=31.0, price=0.580645)
    ex.relist(tx, T0 + 302)
    flow.load()
    before = flow.fills()
    assert flow.verify() == 4 and flow.fills() == before and len(before) == 3
    assert flow.dropped() == [] and flow.duplicates["unresolved_txs"] == 1
    assert "都凑不出回执里本钱包的净额" in flow.duplicates["items"][0]["note"]


@pytest.mark.parametrize("cash", [0, "12.5"])
def test_a_conversion_listed_twice_is_booked_once(flow, ex, cash):
    """多结果市场的转换：接口的行没有代币、没有金额，份额和现金取自回执。被列两次时只入账一次，份额不能翻倍。"""
    c, other = small(ex), ex.market(2, "btc-updown-15m-1780001100")
    tx = ex.conversion(T0 + 500, cid(99), "some-event", {ex.tokens(c)[0]: -20, ex.tokens(other)[1]: 20}, cash=cash)
    ex.relist(tx, T0 + 502)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.one("SELECT COUNT(*) FROM fact_activity WHERE tx_hash = ?", tx) == 1 and len(flow.dropped()) == 1
    assert flow.integrity["complete"], flow.integrity["problems"]


def test_a_conversion_next_to_another_event_is_left_alone(flow, ex):
    """转换的行没有金额，单独拿出来总是“凑得出”：同一笔交易里列在另一个时刻的赎回是真的，不能因此剔除。分不清就不动，照实报告。"""
    c, other = small(ex), ex.market(2, "btc-updown-15m-1780001100")
    tx = ex.conversion(T0 + 500, cid(99), "some-event", {ex.tokens(c)[0]: -10, ex.tokens(other)[1]: 10})
    ex.redeem(T0 + 502, c, 0, 20, 20, tx=tx)
    flow.load()
    assert flow.verify() == 4 and flow.dropped() == [] and flow.duplicates["unresolved_txs"] == 1
    assert flow.rows("SELECT type, ts FROM fact_activity WHERE tx_hash = ? ORDER BY ts", tx) == [("CONVERSION", T0 + 500), ("REDEEM", T0 + 502)]
    assert "转换的行没有金额" in flow.duplicates["items"][0]["note"]


def test_a_conversion_still_waiting_for_its_verdict_does_not_double_the_shares(flow, ex):
    """节点说法不一、还没有结论时：转换的份额和现金也只能按回执入账一次。"""
    c, other = small(ex), ex.market(2, "btc-updown-15m-1780001100")
    tx = ex.conversion(T0 + 500, cid(99), "some-event", {ex.tokens(c)[0]: -20, ex.tokens(other)[1]: 20}, cash=3)
    ex.relist(tx, T0 + 502)
    real = ex._receipt(tx)
    ex.node_receipts[(NODES[1], tx)] = {**real, "blockNumber": hex(int(real["blockNumber"], 16) + 1)}
    flow.load()
    assert flow.verify() != 0 and flow.duplicates["pending_txs"] == 1
    assert flow.rows("SELECT token_id, SUM(token_amount) FROM chain_extra_events WHERE kind = 'CONVERSION_LEG' GROUP BY 1 "
                     "ORDER BY 1") == [(ex.tokens(c)[0], D(-20)), (ex.tokens(other)[1], D(20))]


def test_a_copy_too_small_for_the_cash_check_is_still_removed(flow, ex):
    """重复的一行只有 2 分钱，比现金余额核对的容差还小：照样按回执剔除，不靠余额才能发现。"""
    small(ex)
    tx = ex.reward(T0 + 400, "0.02")
    ex.relist(tx, T0 + 402)
    assert flow.load() == 4 and flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert len(flow.dropped()) == 1 and flow.integrity["status"] == "complete"


def test_rows_that_differ_by_less_than_a_cent_are_not_told_apart(flow, ex):
    """另一个时刻多出来的一行只有半分钱，留不留都与回执差不到一分、又都不是分毫不差：分不清就不动，照实报告。"""
    small(ex)
    tx = ex.deposit(T0 + 400, 100)
    ex._act(T0 + 402, "DEPOSIT", tx, size=0.005, usdc_size=0.005)
    ex.chain[tx]["cash"] += D("0.002")
    flow.load()
    assert flow.verify() == 4
    assert flow.dropped() == [] and flow.duplicates["unresolved_txs"] == 1
    assert "差额太小，分不出哪一行是多的" in flow.duplicates["items"][0]["note"]
    assert flow.integrity["status"] == "incomplete"


@pytest.mark.parametrize("copies", ["重复的", "真的"])
def test_a_buy_and_a_sell_that_cancel_out(flow, ex, copies):
    """一笔交易里一买一卖正好抵消，净额是 0，留一份、留两份都“凑得出”。再看成交日志：日志里只有一份才剔除；有两份时都是真的，
    分不清也不剔除。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 300, c, 0, "SELL", 10, "0.5", tx=tx)
    if copies == "真的":
        for side in ("BUY", "SELL"):
            ex.trade(T0 + 302, c, 0, side, 10, "0.5", tx=tx)
    else:
        ex.relist(tx, T0 + 302)
    flow.load()
    code = flow.verify()
    assert len(flow.dropped()) == (0 if copies == "真的" else 2)
    assert len(flow.fills()) == (5 if copies == "真的" else 3)
    assert (code, flow.integrity["status"]) == (0, "complete")
    flow.assert_ledger_is_the_chain()


def test_a_copy_of_a_sale_that_paid_an_app_in_the_same_transaction(flow, ex):
    """成交的同一笔交易里另付了第三方应用佣金（接口不列）：不妨碍认出重复的行，佣金照旧单独入账。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.side_transfer(tx, OTHER, "-0.18")
    ex.relist(tx, T0 + 302)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert len(flow.dropped()) == 1 and flow.integrity["status"] == "complete"
    assert flow.rows("SELECT kind, usdc_amount FROM chain_extra_events WHERE kind NOT LIKE 'API%'") == [("COMMISSION", D("0.18"))]


def test_the_verdict_no_longer_applies_when_the_api_changes_its_rows(flow, ex):
    """接口后来撤掉了其中一个时刻：旧的判断是对着当时那几行做的，不能再拿来剔除剩下的唯一一行。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, T0 + 302)
    flow.load()
    assert flow.verify() == 0 and len(flow.dropped()) == 1
    for name in ("activity", "trades"):
        setattr(ex, name, [r for r in getattr(ex, name) if not (r["transaction_hash"] == tx and r["timestamp"] == T0 + 300)])
    assert flow.load("--force") == 0
    assert flow.dropped() == [] and [f[0] for f in flow.fills()] == [T0 + 100, T0 + 302]
    flow.assert_ledger_is_the_chain()


def test_each_wallet_of_an_account_is_judged_on_its_own(flow, ex):
    """一个账户名下有两个钱包：各自按自己在回执里的净额判断。现金余额核对要分钱包做，本来就给不出结论，不受影响。"""
    c = small(ex)
    first = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    second = FakeExchange(wallet="0x" + "d7" * 20, tx_base=5000)
    second.markets = ex.markets
    buy = second.trade(T0 + 500, c, 1, "BUY", 25, "0.4")
    split_buy = second.trade(T0 + 600, c, 1, "BUY", 3, "0.4")
    second.trade(T0 + 600, c, 1, "BUY", 4, "0.4", tx=split_buy)
    second.listed_at(split_buy, T0 + 602, nth=1)
    ex.relist(first, T0 + 302)
    second.relist(buy, T0 + 502)
    ex.activity += second.activity
    ex.trades += second.trades
    ex.node_receipts.update({(host, tx): second._receipt(tx) for host in NODES for tx in second.chain})
    flow.load()
    assert flow.verify() == 3 and flow.cash["status"] == "unavailable"
    assert flow.rows("SELECT wallet, ts, token_amount FROM fact_trades ORDER BY ts, token_amount") == [
        (ex.wallet, T0 + 100, D(100)), (ex.wallet, T0 + 300, D(30)), (second.wallet, T0 + 500, D(25)),
        (second.wallet, T0 + 600, D(3)), (second.wallet, T0 + 602, D(4))]
    d = flow.duplicates
    assert (d["txs"], d["dropped_rows"], d["real_txs"], d["pending_txs"]) == (3, 2, 1, 0)


@pytest.mark.parametrize("place", ["开头", "中间一连几组", "最后", "列在两个时刻"])
def test_phantom_transactions_anywhere_in_the_history(flow, ex, place):
    """链上不存在的交易在最前面、中间一连几组、最后，或者自己又被列了两个时刻：前后两组之间的差额一样能证明它们不存在。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    if place == "开头":
        fake = [ex.deposit(T0 + 1, 50)]
    ex.deposit(T0 + 10, 1000)
    ex.trade(T0 + 100, c, 0, "BUY", 100, "0.5")
    if place == "中间一连几组":
        fake = [ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6"), ex.trade(T0 + 310, c, 0, "BUY", 7, "0.6")]
    elif place == "列在两个时刻":
        fake = [ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")]
        ex.relist(fake[0], T0 + 302)
    ex.redeem(T0 + 900, c, 0, 100, 100)
    if place == "最后":
        fake = [ex.withdraw(T0 + 1000, 44)]
    for tx in fake:
        ex.chain.pop(tx)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.cash["status"] == "explained" and {f["category"] for f in flow.cash["findings"]} == {"not_onchain"}
    assert {r[1] for r in flow.dropped("api_not_onchain")} == set(fake) and flow.integrity["complete"]
    assert flow.verify() == 0 and flow.cash["status"] == "passed"      # 再核对一次：结论还在，没有新的差额


@pytest.mark.parametrize("place", ["最前", "中间", "最后"])
def test_a_real_transaction_whose_receipt_no_node_has_any_more(flow, ex, place):
    """交易是真的，只是所有节点都不再给它的回执（例如清掉了旧回执）：链上余额里有它的钱，一行都不能剔除。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    txs = {"最前": ex.deposit(T0 + 10, 1000)}
    ex.trade(T0 + 100, c, 0, "BUY", 100, "0.5")
    txs["中间"] = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.redeem(T0 + 900, c, 0, 70, 70)
    txs["最后"] = ex.withdraw(T0 + 1000, 44)
    ex.node_receipts.update({(host, txs[place]): None for host in NODES})
    flow.load()
    assert flow.verify() == 0 and flow.dropped("api_not_onchain") == []
    flow.assert_ledger_is_the_chain()
    assert flow.cash["status"] == "passed" and "回执" in flow.cash["note"]


@pytest.mark.parametrize("how", ["日志看得到", "日志也查不到", "列出的时刻也不对"])
def test_a_real_sale_whose_proceeds_left_at_once_is_not_a_phantom(flow, ex, how):
    """卖出是真的，只是所有节点都不再给它的回执；卖出的钱随即原数转走，接口没有列出这次转出。差额正好等于卖出的现金，余额看上去也像
    没有这笔交易。要再看转账日志：里面有它，或者日志不全，都不能剔除。"""
    c = small(ex)
    sale = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    out = ex.hidden_transfer(T0 + 320, -18)
    ex.redeem(T0 + 900, c, 0, 70, 70)
    ex.node_receipts.update({(host, sale): None for host in NODES})
    if how != "日志看得到":
        ex.drop_logs = {host: {(sale, i) for i in range(9)} for host in NODES}
    if how == "列出的时刻也不对":                             # 列出的时刻前后什么也没有，但别处的余额变了、日志却没有
        ex.listed_at(sale, T0 + 600)
        ex.hidden_transfer(T0 + 310, 5)
        for host in NODES:
            ex.drop_logs[host] |= {(out, i) for i in range(9)}
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed"
    assert flow.dropped("api_not_onchain") == [] and len(flow.fills()) == 2


@pytest.mark.parametrize("off", [60, 200, 600, 1800])
@pytest.mark.parametrize("left", ["钱随即转走", "转走的那笔日志里没有", "钱还在"])
def test_a_real_sale_listed_minutes_early_is_never_taken_for_a_phantom(flow, ex, off, left):
    """卖出是真的，节点都不再给它的回执，接口给的时刻又比区块时间早几分钟到半小时：转账日志里看得到它，只是不在接口说的那个时刻附近。
    一行都不能剔除，也不能说数据完整。"""
    c = small(ex)
    sale = ex.trade(T0 + 2500, c, 0, "SELL", 30, "0.6")
    if left != "钱还在":
        out = ex.hidden_transfer(T0 + 2520, -18)
        if left == "转走的那笔日志里没有":
            ex.drop_logs = {host: {(out, i) for i in range(9)} for host in NODES}
    ex.redeem(T0 + 5000, c, 0, 70, 70)
    ex.listed_at(sale, T0 + 2500 - off)
    ex.node_receipts.update({(host, sale): None for host in NODES})
    flow.load()
    flow.verify()
    assert flow.dropped("api_not_onchain") == [] and sale in {r[0] for r in flow.rows("SELECT tx_hash FROM fact_trades")}
    assert flow.integrity["status"] != "complete" or left == "钱还在" and flow.cash["status"] in ("passed", "explained")


@pytest.mark.parametrize("off, stay", [(0, 20), (4, 20), (30, 20), (4, 300), (30, 300)])
def test_a_real_sale_and_its_payout_missing_from_every_node_are_not_a_phantom(flow, ex, off, stay):
    """卖出和随后转走的那一笔，回执和转账日志节点都给不出：日志与前后的余额看上去都像没有这笔卖出。可是中间那几个区块的余额高了 18 USDC，
    日志却说没有变：日志不全，不能剔除。"""
    c = small(ex)
    sale = ex.trade(T0 + 2500, c, 0, "SELL", 30, "0.6")
    out = ex.hidden_transfer(T0 + 2500 + stay, -18)
    ex.redeem(T0 + 5000, c, 0, 70, 70)
    ex.listed_at(sale, T0 + 2500 - off)
    ex.node_receipts.update({(host, tx): None for host in NODES for tx in (sale, out)})
    ex.drop_logs = {host: {(tx, i) for tx in (sale, out) for i in range(9)} for host in NODES}
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed" and flow.integrity["status"] != "complete"
    assert flow.dropped("api_not_onchain") == []


@pytest.mark.parametrize("logs", ["节点还有日志", "节点连已知交易的日志都没有"])
def test_a_phantom_far_from_everything_else(flow, ex, logs):
    """前后几天都没有别的活动的一笔，节点说没有、余额也没有它的钱：先看节点还有没有那个时候的日志（最近一笔已知的交易查不查得到），有才剔除。"""
    c = small(ex)
    fake = ex.trade(T0 + 3 * 86400, c, 0, "SELL", 30, "0.6")
    last = ex.redeem(T0 + 6 * 86400, c, 0, 100, 100)
    ex.chain.pop(fake)
    if logs != "节点还有日志":
        ex.drop_logs = {host: {(last, i) for i in range(9)} for host in NODES}
    flow.load()
    code = flow.verify()
    if logs == "节点还有日志":
        assert code == 0 and [r[1] for r in flow.dropped("api_not_onchain")] == [fake]
        flow.assert_ledger_is_the_chain()
    else:
        assert code == 4 and flow.dropped("api_not_onchain") == [] and flow.integrity["status"] != "complete"


@pytest.mark.parametrize("logs", ["日志看得到", "日志也查不到"])
def test_which_of_two_missing_transactions_is_the_phantom(flow, ex, logs):
    """两笔现金相同的卖出，节点都给不出回执，差额只有一笔的钱：转账日志里看得到其中一笔，另一笔才是不存在的；日志也查不到时
    分不清，一笔都不剔除。"""
    c = small(ex)
    real, fake = (ex.trade(ts, c, 0, "SELL", 30, "0.6") for ts in (T0 + 300, T0 + 400))
    ex.redeem(T0 + 900, c, 0, 70, 70)
    ex.node_receipts.update({(host, real): None for host in NODES})
    ex.chain.pop(fake)
    if logs == "日志也查不到":
        ex.drop_logs = {host: {(real, int(lg["logIndex"], 16)) for lg in ex._receipt(real)["logs"]} for host in NODES}
    flow.load()
    code = flow.verify()
    if logs == "日志看得到":
        assert code == 0 and [r[1] for r in flow.dropped("api_not_onchain")] == [fake]
        flow.assert_ledger_is_the_chain()
    else:
        assert code == 4 and flow.dropped("api_not_onchain") == [] and flow.cash["status"] == "failed"


@pytest.mark.parametrize("first", [False, True])
def test_phantom_transactions_in_a_time_window(flow, ex, first):
    """只取一段时间：中间那笔不存在的照样剔除；它是窗口里第一笔时没有基准可比，说节点查不到，不猜。"""
    c, at = small(ex), NOW - 10 * 86400
    if not first:
        ex.trade(at, c, 0, "BUY", 5, "0.5")
    fake = ex.trade(at + 300, c, 0, "SELL", 30, "0.6")
    ex.trade(at + 600, c, 0, "BUY", 2, "0.5")
    ex.chain.pop(fake)
    flow.load("--since", "30d")
    assert flow.verify() == (3 if first else 0)
    assert flow.cash["status"] == ("unavailable" if first else "explained")
    assert len(flow.dropped("api_not_onchain")) == (0 if first else 1)
    assert flow.integrity["status"] == "window"


@pytest.mark.parametrize("answered", [0, 3])
def test_empty_answers_for_everything_are_the_nodes_fault(flow, ex, answered):
    """节点对所有交易都回答“没有”，或只留着最近几笔的回执：不能推断成交易不存在，核对结果是节点不可用。"""
    c = small(ex)
    for i in range(30):
        ex.trade(T0 + 1000 + 100 * i, c, 0, "BUY", 1, "0.5")
    ex.node_receipts.update({(host, tx): None for host in NODES for tx in list(ex.chain)[:len(ex.chain) - answered]})
    flow.load()
    assert flow.verify() == 3 and flow.cash["status"] == "unavailable" and len(flow.fills()) == 31


def test_a_transaction_of_the_last_day_may_just_not_have_reached_the_nodes(flow, ex):
    """一天之内的交易，节点都说没有，可能只是还没同步到：不能当成链上不存在，核对结果是节点不可用；一天以后仍然没有，才剔除。"""
    c = small(ex)
    fake = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.trade(T0 + 400, c, 0, "BUY", 5, "0.5")
    ex.chain.pop(fake)
    flow.now = T0 + 7200
    flow.load()
    assert flow.verify() == 3 and flow.cash["status"] == "unavailable" and flow.dropped("api_not_onchain") == []
    flow.now = T0 + 2 * 86400
    assert flow.verify() == 0 and [r[1] for r in flow.dropped("api_not_onchain")] == [fake]
    flow.assert_ledger_is_the_chain()


def test_a_transaction_no_node_knows_is_removed_only_when_the_cash_proves_it(flow, ex):
    """账本里有一笔卖出，所有节点都明确回答没有这笔交易，差额又正好等于它的现金：剔除并留下记录，结论是找到了原因。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.redeem(T0 + 900, c, 0, 100, 100)
    ex.chain.pop(tx)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    cash, integ = flow.cash, flow.integrity
    assert cash["status"] == "explained" and [f["category"] for f in cash["findings"]] == ["not_onchain"]
    assert D(cash["findings"][0]["amount"]) == D(-18) and integ["complete"]
    assert [r[1:4] for r in flow.dropped("api_not_onchain")] == [(tx, D(18), "info")]
    assert flow.one("SELECT COUNT(*) FROM api_activity WHERE tx_hash = ?", tx) == 1
    assert flow.cmd("build", "--offline") == 0                 # 重新 build 之后结论还在
    flow.assert_ledger_is_the_chain()


def test_a_transaction_taken_for_a_phantom_comes_back_with_its_receipt(flow, ex):
    """以前按“链上不存在”剔除的一笔，后来有节点给得出它的回执、链上余额也有它的现金了：撤回以前的结论，用的仍是接口自己的那一行。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.redeem(T0 + 900, c, 0, 70, 70)
    seen_later = ex.chain.pop(tx)
    flow.load()
    assert flow.verify() == 0 and [r[1] for r in flow.dropped("api_not_onchain")] == [tx]
    ex.chain[tx] = seen_later
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.dropped("api_not_onchain") == [] and flow.integrity["status"] == "complete"
    assert flow.one("SELECT source FROM fact_trades WHERE tx_hash = ?", tx) == "data_api_v2"


def test_a_missing_receipt_that_does_not_match_the_cash_stays_a_gap(flow, ex):
    """节点都说没有这笔交易，但差额与它的现金对不上（链上那笔钱其实动过）：不剔除，照旧报告。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.redeem(T0 + 900, c, 0, 70, 70)
    ex.trade(T0 + 300, c, 0, "SELL", 5, "0.6", tx=tx, in_api=False)       # 链上这笔交易实际卖了 35 份
    for host in NODES:
        ex.node_receipts[(host, tx)] = None
    flow.load()
    assert flow.verify() == 4
    assert len(flow.fills()) == 2 and flow.dropped("api_not_onchain") == []
    assert flow.cash["status"] == "failed" and "api_gap" in [f["category"] for f in flow.cash["findings"]]


def test_a_phantom_is_kept_when_the_cash_does_not_match(flow, ex):
    """链上确实没有这笔交易，但差额与它的现金对不上（同时还有一笔查不到来历的钱）：不剔除，照旧报告。"""
    c = small(ex)
    fake = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.trade(T0 + 500, c, 0, "BUY", 5, "0.5")
    unseen = ex.hidden_transfer(T0 + 500, 5)                    # 与上一笔在同一个区块，日志里看不到
    ex.redeem(T0 + 900, c, 0, 105, 105)
    ex.chain.pop(fake)
    ex.drop_logs = {host: {(unseen, i) for i in range(9)} for host in NODES}
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed"
    assert flow.dropped("api_not_onchain") == [] and len(flow.fills()) == 3


# ======================================================================== 接口只列了一个时刻，但它不是区块时间
@pytest.mark.parametrize("listed", [-4, -2, 2, 4, 6])
@pytest.mark.parametrize("also_wrong", [False, True], ids=["别的都对", "同一区块里另有一笔漏掉的"])
def test_a_transaction_listed_at_the_wrong_time_is_neither_missing_nor_unexplained(flow, ex, listed, also_wrong):
    """重组之后接口有时只留下旧的那个时刻。余额核对按区块取余额，这笔交易就像是“账本里没有”：不能当成漏掉的成交再补一遍，也不能报
    无法归类。按区块时间重新排，差额就没有了；真有漏掉的，只补漏掉的那一笔。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 10, 1000)
    for i in range(6):
        ex.trade(T0 + 100 + 2 * i, c, 0, "BUY", 10 + i, "0.5")
    late = ex.trade(T0 + 106, c, 1, "BUY", 30, "0.4")                       # 与上面的第 4 笔在同一个区块
    if also_wrong:
        ex.trade(T0 + 106, c, 1, "BUY", 7, "0.4", in_api=False)
    ex.listed_at(late, T0 + 106 + listed)
    ex.withdraw(T0 + 400, 1)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.cash["status"] == ("explained" if also_wrong else "passed")
    assert [f["category"] for f in flow.cash["findings"]] == ["missed_fill"] * also_wrong
    assert flow.one("SELECT COUNT(*) FROM fact_trades WHERE tx_hash = ?", late) == 1
    assert flow.cash["time_shifts"] == [{"tx_hash": late, "listed_ts": T0 + 106 + listed, "block_ts": T0 + 106}]


def test_a_transaction_listed_days_away_is_not_called_missing(flow, ex):
    """接口把一笔成交列到了两天以后：账本里有它，不能说成接口漏掉的再补一遍；时刻差得太远，也不自动重排，照实报告差额。"""
    c = small(ex)
    sale = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.trade(T0 + 400, c, 0, "BUY", 5, "0.5")
    ex.listed_at(sale, T0 + 300 + 2 * 86400)
    ex.withdraw(T0 + 3 * 86400, 1)
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed"
    assert {f["category"] for f in flow.cash["findings"]} == {"unexplained"}
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events") == 0


def test_rows_recovered_from_the_chain_give_way_when_the_api_lists_them_later(flow, ex):
    """接口当时没有、从链上补回了；接口后来又补上了（例如官方补齐了空洞）：以接口为准，不能算两次。"""
    c = small(ex)
    fill = ex.trade(NOW - 3 * 86400, c, 0, "SELL", 30, "0.6")
    split = ex.split(NOW - 2 * 86400, c, 25)
    paid = ex.deposit(NOW - 86400, 77)
    ex.trade(NOW - 80000, c, 0, "BUY", 1, "0.5")
    late = {fill, split, paid}
    shown, traded = ex.activity, ex.trades
    ex.activity = [r for r in shown if r["transaction_hash"] not in late]
    ex.trades = [r for r in traded if r["transaction_hash"] not in late]
    flow.load()
    flow.verify()
    assert {r[0] for r in flow.rows("SELECT kind FROM chain_extra_events")} == {"FILL", "SPLIT", "ERC20_TRANSFER"}
    flow.assert_ledger_is_the_chain()
    ex.activity, ex.trades = shown, traded
    flow.load("--force")
    flow.assert_ledger_is_the_chain()
    assert flow.one("SELECT COUNT(*) FROM fact_trades WHERE tx_hash = ?", fill) == 1
    assert flow.rows("SELECT event_type, SUM(cash_delta) FROM ledger_full WHERE tx_hash IN (?, ?) GROUP BY 1 ORDER BY 1", split, paid) \
        == [("CTF_SPLIT", D(-25)), ("DEPOSIT", D(77))]
    assert flow.verify() == 0 and flow.cash["status"] == "passed" and flow.integrity["status"] == "complete"


def test_a_fill_booked_twice_by_an_earlier_version_is_booked_once_again(flow, ex):
    """早先的版本把时刻列错的成交当成漏掉的，又从链上补了一行存下来：重新构建之后只算一次，不用手工清理。"""
    c = small(ex)
    late = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.listed_at(late, T0 + 304)
    ex.trade(T0 + 302, c, 0, "BUY", 10, "0.5")
    flow.load()
    con = duckdb.connect(str(flow.data / "pm_data.duckdb"))
    con.execute("INSERT INTO chain_extra_events (wallet, kind, tx_hash, block_number, ts, log_index, token_id, side, role, token_amount, "
                "usdc_amount, price, fee_usdc, category, note, found_by) VALUES (?, 'FILL', ?, ?, ?, 2, ?, 'SELL', 'taker', 30, 18, 0.6, "
                "0, 'missed_fill', '接口空洞，从链上补回', 'cash_check')",
                [ex.wallet, late, ex.block(T0 + 300), T0 + 300, ex.tokens(c)[0]])
    con.close()
    assert flow.verify() == 0 and flow.cash["status"] == "passed"
    flow.assert_ledger_is_the_chain()
    assert flow.one("SELECT source FROM fact_trades WHERE tx_hash = ?", late) == "data_api_v2"


def test_money_that_was_there_before_the_first_activity_is_never_ignored(flow, ex):
    """第一组活动之前就有一笔接口没列的转入，节点又给不出那个区块的转账日志：全程差同一个数，不能因为它从不变化就算通过。"""
    hidden = ex.hidden_transfer(T0 - 4000, 55)
    small(ex)
    for host in NODES:
        ex.drop_logs[host] = {(hidden, 0)}
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed" and not flow.integrity["complete"]
    assert [(f["category"], D(f["amount"])) for f in flow.cash["findings"]] == [("unexplained", D(55))]


@pytest.mark.parametrize("how", ["同一个代币", "两个代币", "旧合约"])
def test_a_missing_transaction_that_both_buys_and_sells(flow, ex, how):
    """漏掉的一笔交易里既有买入又有卖出（例如同时卖出一侧、买入另一侧的挂单）：逐笔的份额和现金都要对，不能拿净额平摊。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    at, old = (CUT - 5000, {"exchange": EXCHANGE_V1}) if how == "旧合约" else (T0 + 300, {})
    ex.deposit(at - 200, 1000)
    ex.trade(at - 100, c, 0, "BUY", 100, "0.5", role="maker", **old)
    kept = {"in_api": False, **old}
    if how == "旧合约":                                    # 吃单：买入的手续费从份额里扣，卖出的从现金里扣（日志里的 fee 只是卖出的）
        tx = ex.trade(at, c, 1, "BUY", "29.7", "0.4", usdc=12, gross_size=30, **kept)
        ex.trade(at, c, 0, "SELL", 50, "0.6", chain_cash="29.5", v1_log_fee="0.5", tx=tx, **kept)
        want = [("BUY", D("29.7"), D(12), D("0.12")), ("SELL", D(50), D("29.5"), D("0.5"))]
    else:
        tx = ex.trade(at, c, 0 if how == "同一个代币" else 1, "BUY", 30, "0.4", usdc="12.1", **kept)
        ex.trade(at, c, 0, "SELL", 50, "0.6", usdc="29.8", tx=tx, **kept)
        want = [("BUY", D(30), D("12.1"), D("0.1")), ("SELL", D(50), D("29.8"), D("0.2"))]
    ex.trade(at + 100, c, 0, "SELL", 10, "0.7", role="maker", **old)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.rows("SELECT side, token_amount, usdc_amount, fee_usdc FROM fact_trades WHERE tx_hash = ? ORDER BY side", tx) == want
    assert flow.cash["status"] == "explained" and [f["category"] for f in flow.cash["findings"]] == ["missed_fill"]

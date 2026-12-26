"""几处容易被悄悄改坏、改坏了又只在少见的数据上才看得出来的规则：旧的判断什么时候作废、几个钱包共用一笔交易、佣金上限正好等于的那一笔、
核对要接着做几遍、没查清的时候报告怎么写。每条都从使用者看得到的结果去查：账本、报告、退出码。
钱包、市场和金额都是编造的。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from pm_data.verify_chain import ChainVerifier
from tests.conftest import run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V1, NOW, OTHER, T0, FakeExchange
from tests.fixtures.flow import Flow
from tests.test_integrity_r7 import lose, refreshed_at
from tests.test_screening import DAY
from tests.test_screening_numbers import A, with_transfer
from tests.test_screening_r3 import lines
from tests.test_screening_r7 import official_says
from tests.test_screening_review import pm  # noqa: F401
from tests.test_truth import NODES, WAITING, small
from tests.test_truth_fees import APP, SOLD_AT, booked, old_market, sell, transfers


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


def nodes_disagree(ex: FakeExchange, tx: str) -> None:
    """第二个节点把这笔交易说成在后一个区块里：没有可靠的回执，判断不了哪一行是重复的。"""
    rec = ex._receipt(tx)
    ex.node_receipts[(NODES[1], tx)] = {**rec, "blockNumber": hex(int(rec["blockNumber"], 16) + 1)}


# ======================================================================== 同一笔交易在接口里有两个时刻
@pytest.mark.parametrize("changed", ["只改了时刻", "只改了金额"])
def test_a_verdict_is_void_when_the_api_changes_only_the_time_or_only_the_amount(flow, ex, changed):
    """55 的一笔充值列在两个时刻，核对后剔除了晚的那一行。接口后来只改了多出来那一行的时刻，或者只改了两行的金额（原来都写着合计 55，
    改成了 30 和 25：其实是同一笔交易里的两次充值）。旧的判断是对着原来那两行下的，还照用的话，重新拉取之后报告说“完整”，充值却多记
    了 55，或者少记了 25。"""
    c = small(ex)
    tx = ex.deposit(T0 + 300, 55)
    ex.relist(tx, T0 + 302)
    ex.trade(T0 + 500, c, 0, "BUY", 5, "0.5")
    flow.load()
    assert flow.verify() == 0 and [r[0] for r in flow.dropped()] == [T0 + 302]
    first, second = (r for r in ex.activity if r["transaction_hash"] == tx)
    if changed == "只改了时刻":
        second["timestamp"] = T0 + 304
    else:
        first["usdc_size"], second["usdc_size"] = 30.0, 25.0                    # size 没有跟着改：不同的只有金额这一列
    assert flow.load("--force") == 4 and flow.integrity["status"] == "incomplete"
    assert any(p.startswith("1 " + WAITING) and "先执行 verify-chain" in p for p in flow.integrity["problems"]), flow.integrity["problems"]
    assert flow.dropped() == []
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    assert [r[0] for r in flow.dropped()] == ([T0 + 304] if changed == "只改了时刻" else [])
    flow.assert_ledger_is_the_chain()


def test_two_wallets_in_the_same_transaction_are_judged_separately(flow, ex):
    """一个账户名下的两个钱包在同一笔交易里各有一笔成交，接口把整笔交易列了两个时刻：两个钱包的重复行都要剔除。只按交易判断一次的话，
    另一个钱包的成交仍然算两次。"""
    c = small(ex)
    second = FakeExchange(wallet="0x" + "d7" * 20, tx_base=5000)
    second.markets = ex.markets
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    second.trade(T0 + 300, c, 1, "BUY", 25, "0.4", tx=tx)
    logs = [*ex._receipt(tx)["logs"], *second._receipt(tx)["logs"]]            # 链上是一份回执，两个钱包的日志都在里面
    both = {**ex._receipt(tx), "logs": [{**lg, "logIndex": hex(i)} for i, lg in enumerate(logs)]}
    ex.node_receipts.update({(host, tx): both for host in NODES})
    ex.activity += second.activity
    ex.trades += second.trades
    ex.relist(tx, T0 + 302)
    flow.load()
    assert flow.verify() == 3 and flow.cash["status"] == "unavailable"        # 现金余额核对不支持一个账户有几个钱包，与这里无关
    assert flow.rows("SELECT wallet, ts, side, token_amount FROM fact_trades WHERE tx_hash = ? ORDER BY wallet, ts", tx) == [
        (ex.wallet, T0 + 300, "SELL", D(30)), (second.wallet, T0 + 300, "BUY", D(25))]
    d = flow.duplicates
    assert (d["txs"], d["dropped_rows"], d["pending_txs"]) == (2, 2, 0)
    assert {(i["wallet"], i["status"], *i["dropped_ts"]) for i in d["items"]} == {
        (w, "duplicate", T0 + 302) for w in (ex.wallet, second.wallet)}
    assert not any(WAITING in p for p in flow.integrity["problems"]), flow.integrity["problems"]


def test_a_fee_worked_out_from_both_copies_does_not_outlive_the_copy(flow, ex):
    """手续费要靠回执倒推的一笔卖出（实收 1.5）被列了两次，节点说法又不一：还不知道有一行是重复的，倒推时拿两行去对一次的实收，
    每行算成了 29.25。之后剔除了重复的那一行，这个数要跟着作废、重新倒推；留着它的话，60 的卖出只剩 30.75，现金余额核对也过不了。"""
    c = old_market(ex, feeType="politics_fees")
    tx = sell(ex, SOLD_AT, c, 200, "0.3", charged="1.5")
    ex.trade(SOLD_AT, c, 1, "BUY", 10, "0.3", exchange=EXCHANGE_V1, tx=tx)     # 同一笔交易里还有买入：现金余额核对不替它改手续费
    ex.relist(tx, SOLD_AT + 2)
    nodes_disagree(ex, tx)
    flow.load()
    assert flow.verify() == 4 and flow.duplicates["pending_txs"] == 1
    assert [r[1:] for r in booked(flow)] == [(D("30.75"), D("29.25"), "chain")] * 2
    ex.node_receipts = {}
    code = flow.verify()
    assert [r[1:] for r in booked(flow)] == [(D("58.5"), D("1.5"), "chain")]
    assert code == 0 and flow.integrity["status"] == "complete"
    assert [f["category"] for f in flow.cash["findings"]] == ["api_duplicate"]
    flow.assert_ledger_is_the_chain()


def test_the_two_feeds_agree_once_the_extra_rows_are_left_out(flow, ex):
    """activity 里多列了两行、trades 里多列了一行，都已按回执剔除：完整性报告要写两个接口“一致”。拿原样的行数去比、或者只减去一边的，
    报告就在“完整”的结论下面写着两个接口“不一致”。"""
    c = small(ex)
    for i, feed in enumerate(("activity", "activity", "trades")):
        ex.relist(ex.trade(T0 + 300 + 100 * i, c, 0, "SELL", 10 + i, "0.6"), T0 + 302 + 100 * i, feeds=(feed,))
    assert flow.load() == 4 and flow.integrity["counts"]["feeds_agree"] is False
    assert flow.verify() == 0 and flow.integrity["status"] == "complete" and len(flow.dropped()) == 3
    counts, text = flow.integrity["counts"], flow.text("data_integrity_report.md")
    assert (counts["activity_trade_rows"], counts["trades_rows"]) == (6, 5)    # 接口原样的行没有删
    assert counts["feeds_agree"] is True and "两个接口一致" in text and "不一致" not in text
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("later", [False, True])
def test_a_located_gap_in_the_middle_is_a_gap_too(flow, ex, later):
    """接口漏了一笔、所有节点又给不出它的回执：是哪一笔、动了多少钱，转账日志里都有。后来还有没有别的成交，结论都一样是“补不回来的缺口”，
    照常给盈亏。以前后面再有一笔成交，就多出一条“找不到能解释差额的转账 −8”，整个钱包变成不完整。"""
    c = small(ex)
    ex.trade(T0 + 200, c, 1, "BUY", 5, "0.2")
    lost = lose(ex, ex.trade(T0 + 300, c, 1, "BUY", 40, "0.2"))
    if later:
        ex.trade(T0 + 600, c, 0, "BUY", 10, "0.5")
    refreshed_at(ex, NOW - 3600)
    ex.node_receipts.update({(node, lost): None for node in NODES})
    flow.load()
    assert flow.verify() == 0 and flow.cash["status"] == "api_gap", flow.cash
    assert [(f["category"], f["tx_hash"]) for f in flow.cash["findings"]] == [("api_gap", lost)]
    assert flow.integrity["status"] == "api_gap" and flow.cmd("export") == 0
    assert flow.rows("SELECT token_id, missing_shares FROM api_gaps") == [(ex.tokens(c)[1], D(40))]


def test_a_transaction_listed_twice_is_reported_with_the_time_that_is_wrong(flow, ex):
    """一笔返佣列了两个时刻，头一个就是区块时间；附近另有一笔查不清的差额。说“接口给的时刻不是区块时间”时，写不对的那个时刻，不能写成
    “接口 1780000500，区块 1780000500”。"""
    c = small(ex)
    lost = lose(ex, ex.trade(T0 + 450, c, 1, "BUY", 40, "0.2"))
    ex.node_receipts.update({(node, lost): None for node in NODES})
    for host in NODES:
        ex.drop_logs[host] = {(lost, i) for i in range(20)}
    tx = ex.reward(T0 + 500, "0.01")
    ex.relist(tx, T0 + 502)
    nodes_disagree(ex, tx)
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed"
    shifts = flow.cash.get("time_shifts") or []
    assert {"tx_hash": tx, "listed_ts": T0 + 502, "block_ts": T0 + 500} in shifts, shifts
    assert all(s["listed_ts"] != s["block_ts"] for s in shifts)


def test_a_located_gap_does_not_cover_transactions_not_yet_settled(flow, ex):
    """钱包有一笔成交已经定位、只是补不回来（照常给盈亏，写明缺了什么）；另有两笔返佣各列了两个时刻，节点说法不一，还没有查清。这时不能说
    “缺的部分已全部定位”，也不能放行导出；没查清的写成两笔，不是一笔（两笔的原因一样，说明只有一句）。节点恢复之后才放行。"""
    c = small(ex)
    ex.trade(T0 + 200, c, 1, "BUY", 5, "0.2")
    lost = lose(ex, ex.trade(T0 + 600, c, 1, "BUY", 40, "0.2"))                # 接口漏了这一笔，官方的笔数和持仓里有它
    refreshed_at(ex, NOW - 3600)
    ex.node_receipts.update({(node, lost): None for node in NODES})
    for at in (T0 + 300, T0 + 400):                                            # 每笔只有一分钱：现金余额核对看不出多算了
        tx = ex.reward(at, "0.01")
        ex.relist(tx, at + 2)
        nodes_disagree(ex, tx)
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "api_gap"
    integ = flow.integrity
    assert integ["status"] == "incomplete" and integ["api_gaps"] == 1 and not integ["complete"]
    assert integ["unclear_double_listings"] == 2
    assert [p[:2 + len(WAITING)] for p in integ["problems"] if WAITING in p] == ["2 " + WAITING], integ["problems"]
    assert flow.cmd("export") == 4
    ex.node_receipts = {k: v for k, v in ex.node_receipts.items() if k[1] == lost}
    assert flow.verify() == 0 and flow.integrity["status"] == "api_gap" and flow.integrity["unclear_double_listings"] == 0
    assert flow.cmd("export") == 0


# ======================================================================== 佣金上限、整个市场的手续费
def test_a_transfer_of_exactly_the_limit_is_an_app_commission(flow, ex):
    """25 USDC 是佣金的上限，正好 25 的也算。同一个应用收了 25、0.5、25，分两次核对才凑满三笔：三笔都是佣金，账本和核对结果里的叫法要相同。
    把正好 25 的当成主人自己转钱，佣金就少算，报告里也会一处写佣金、一处写直接转出。"""
    ex.deposit(T0 + 10, 50000)
    for i, a in enumerate(("25", "0.5")):
        ex.hidden_transfer(T0 + 1000 + 100 * i, -D(a), APP)
    ex.withdraw(T0 + 5000, 1)
    flow.load()
    assert flow.verify() == 0 and transfers(flow) == {"转出": [D(25), D("0.5")]}
    ex.hidden_transfer(T0 + 1200, -25, APP)
    assert flow.verify() == 0
    assert [(f["category"], D(f["amount"])) for f in flow.cash["findings"]] == [("third_party_commission", D(-25))]
    assert transfers(flow) == {"佣金": [D(25), D("0.5"), D(25)]}
    flow.assert_ledger_is_the_chain()


def test_a_withdrawal_row_of_exactly_the_limit_may_be_a_commission(env, ex):
    """接口有时把付给应用的佣金列成提现：正好 25 的也要按收款地址看一看，超过 25 的才一定是提现。漏看的话，这一笔佣金留在提现里。"""
    ex.deposit(T0 + 10, 1000)
    paid = ex.withdraw(T0 + 100, 25)
    ex.withdraw(T0 + 200, "25.01")
    run_pipeline(env, ex.wallet)
    out = ChainVerifier(env.cfg, env.storage, env.chain, ex.wallet).scan_commission_withdrawals([OTHER])
    assert (out["scanned"], out["commissions"], D(out["commission_usdc"])) == (1, 1, 25)
    assert env.storage.rows("SELECT tx_hash, usdc_amount FROM chain_extra_events WHERE kind = 'OVERRIDE'") == [(paid, D(25))]


def test_a_market_recorded_as_free_is_checked_as_a_whole(flow, ex):
    """市场标着不收费，链上每笔卖出却都收了。金额大的一笔由现金余额的差额找到；其余几笔各差一分钱，在核对的容差之内，自己露不出来：要跟着
    那一笔逐笔对照回执改过来。只看“按费率表估的”那些的话，这几笔的手续费一直记成 0，盈亏偏高，核对却写着已经解释清楚。"""
    c = old_market(ex, feesEnabled=False)
    sell(ex, SOLD_AT, c, 200, "0.88", charged="4.928")
    for i in range(3):
        sell(ex, SOLD_AT + 100 + 100 * i, c, 1, "0.5", charged="0.01")
    flow.load()
    assert {r[2:] for r in booked(flow)} == {(D(0), "none")}
    assert flow.verify() == 0 and flow.cash["status"] == "explained"
    assert [r[2:] for r in booked(flow)] == [(D("4.928"), "chain")] + [(D("0.01"), "chain")] * 3
    flow.assert_ledger_is_the_chain()


# ======================================================================== 补回之后接着核对，最多补四遍
@pytest.mark.parametrize("missing, booked_at_once", [(4, 4), (5, 4)])
def test_the_check_goes_on_until_nothing_is_missing_or_says_it_did_not_finish(flow, ex, missing, booked_at_once):
    """接口漏了几笔转出，每核对一遍只来得及定位一笔（这里把一遍的上限调成 1）：补回一笔就要接着核对、接着补，最多四遍。四笔正好补完，
    结论是已解释。五笔的话，最后一笔这次只是找到、没有入账：不能写“已解释”，要写没有通过、说明再执行一次，退出码 4；再执行一次才补完。"""
    flow.settings("chain: {cash_check: {max_locate_full: 1}}")
    ex.deposit(T0 + 10, 50000)
    amounts = [100 + i for i in range(missing)]
    for i, a in enumerate(amounts):
        ex.hidden_transfer(T0 + 1000 + 100 * i, -a)
        ex.withdraw(T0 + 1050 + 100 * i, 1)
    flow.load()
    code, cash = flow.verify(), flow.cash
    assert transfers(flow) == {"转出": amounts[:booked_at_once]}
    assert sorted(-D(f["amount"]) for f in cash["findings"] if f["category"] == "erc20_transfer") == amounts
    if missing == booked_at_once:
        assert (code, cash["status"], flow.integrity["status"]) == (0, "explained", "complete")
    else:
        assert (code, cash["status"], flow.integrity["status"]) == (4, "failed", "incomplete")
        assert "没有再入账" in cash["note"] and "再执行一次 verify-chain" in cash["note"]
        assert flow.verify() == 0 and flow.cash["status"] == "explained" and flow.integrity["status"] == "complete"
        assert transfers(flow) == {"转出": amounts}
    flow.assert_ledger_is_the_chain()


# ======================================================================== 筛选
def inner_keys(node, path: str = "") -> list[str]:
    """一份 JSON 里以下划线开头的键（程序内部用的），写出它在哪里。"""
    if isinstance(node, list):
        return [k for i, x in enumerate(node) for k in inner_keys(x, f"{path}[{i}]")]
    if not isinstance(node, dict):
        return []
    return [f"{path}.{k}" for k in node if k.startswith("_")] + [k for name, x in node.items() for k in inner_keys(x, f"{path}.{name}")]


def test_a_contradiction_is_still_told_when_the_cost_of_some_shares_is_unknown(pm):            # noqa: F811
    """官方说一共 9 笔成交、却有 27 个市场；钱包又赎回了 50,000 份从别处转入、不知道成本的份额，盈利够不够说不准，转人工。说明里两件事都要
    写：漏了前一句，复核的人不知道官方的数用不得。结果文件里也不留程序内部用的键。"""
    ex = with_transfer([400] * 25, 25000, 25000)
    ex.deposit(NOW - 200 * DAY, 1_000_000)
    res = pm(official_says(ex, trade_count=9), [A], "--preset", "crypto5m", overrides=lines(10, 20))
    r = res.results[A]
    assert (r["stage"], r["status"], r["reason_codes"]) == ("full", "needs_review", ["data_incomplete"]), r
    text = r["reason_detail"]
    assert "50000.00 份没有成本记录" in text and "不下结论" in text, text
    assert text.count("官方统计自相矛盾：成交 9 笔，市场却有 27 个") == 1, text
    assert inner_keys(res.doc) == []

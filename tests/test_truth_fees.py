"""旧合约上卖出的手续费，接口不显示，账本先按费率表估；估错时以链上回执为准，两个方向都要对。直接转出的钱，小额、多次、收款地址
相同才是第三方应用的佣金，大额的是主人在转钱。
数字取自真实交易，钱包和市场是编造的。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import json
from decimal import ROUND_DOWN, Decimal as D

import duckdb
import pytest

from pm_data import cli
from pm_data.build.trades import apply_fee_fixes
from pm_data.config import iso_unix
from pm_data.storage import Storage
from tests.fixtures.fakeapi import EXCHANGE_V1, OTHER, T0, FakeExchange
from tests.fixtures.flow import Flow

NODES = ("polygon.drpc.org", "polygon-bor-rpc.publicnode.com")
SOLD_AT = iso_unix("2026-04-19T23:11:10Z")           # 旧合约时期，费率表 = 份额 × 0.072 × p × (1 − p)
FEE_MODULE = "0x" + "fe" * 20                        # 撮合时调用的手续费合约：成交后把多收的退回来


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


def old_market(ex: FakeExchange, n: int = 1, **kw) -> str:
    """旧合约时期的一个市场，钱包挂单买了两侧各 2,000 份（挂单不收手续费）。"""
    c = ex.market(n, f"will-token-{n}-launch-by-april-30", **kw)
    ex.deposit(SOLD_AT - 90000 + 10 * n, 5000)
    for i in (0, 1):
        ex.trade(SOLD_AT - 80000 + 10 * n + 2 * i, c, i, "BUY", 2000, "0.1", role="maker", exchange=EXCHANGE_V1)
    return c


def sell(ex: FakeExchange, ts: int, c: str, size, price, charged=0, logged=None, outcome: int = 0, tx=None) -> str:
    """旧合约上的一笔吃单卖出。charged：链上实收的手续费；logged：成交日志里的 fee（默认与实收相同）。"""
    gross = D(str(size)) * D(str(price))
    return ex.trade(ts, c, outcome, "SELL", size, price, exchange=EXCHANGE_V1, chain_cash=gross - D(str(charged)),
                    v1_log_fee=D(str(charged if logged is None else logged)), tx=tx)


def booked(flow: Flow) -> list[tuple]:
    """账本用的卖出：(交易的末两位, 实收现金, 手续费, 手续费来源)。"""
    return flow.rows("SELECT right(tx_hash, 2), usdc_amount, fee_usdc, fee_basis FROM fact_trades WHERE side = 'SELL' "
                     "ORDER BY ts, tx_hash, fill_seq, token_id")


# ======================================================================== B. 手续费以回执为准
def test_a_fee_the_schedule_estimated_but_nobody_charged(flow, ex):
    """真实例子：260.8 × 0.18 = 46.944 的吃单卖出，费率表估了 2.771570（截到合约的 5 位小数），回执里日志的 fee 是 0，实收 46.944。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, "260.8", "0.18")
    flow.load()
    assert booked(flow) == [(tx[-2:], D("44.172430"), D("2.771570"), "schedule")]
    assert flow.verify() == 0
    assert booked(flow) == [(tx[-2:], D("46.944000"), D(0), "chain")]
    flow.assert_ledger_is_the_chain()
    cash = flow.cash
    assert cash["status"] == "explained" and [f["category"] for f in cash["findings"]] == ["fee_from_receipt"]
    f = cash["findings"][0]
    assert D(f["amount"]) == D("2.771570") and f["tx_hash"] == tx and "2.77157" in f["note"] and "实收 0 " in f["note"]
    assert flow.integrity["status"] == "complete"


@pytest.mark.parametrize("how", ["日志里就是实收的数", "日志是退还之前的数"])
def test_a_fee_that_was_charged_though_the_market_looks_free(flow, ex, how):
    """反过来：市场标着不收费，链上实收了 4.928。真实的旧合约按 10% 记进日志、在同一笔交易里退回多收的部分，两种写法都要认。"""
    c = old_market(ex, feesEnabled=False)
    if how == "日志里就是实收的数":
        tx = sell(ex, SOLD_AT, c, 200, "0.88", charged="4.928")
    else:
        tx = sell(ex, SOLD_AT, c, 200, "0.88", charged="17.6")
        ex.side_transfer(tx, FEE_MODULE, "12.672", called=True)
    flow.load()
    assert booked(flow) == [(tx[-2:], D("176.000000"), D(0), "none")]
    assert flow.verify() == 0
    assert booked(flow) == [(tx[-2:], D("171.072000"), D("4.928000"), "chain")]
    flow.assert_ledger_is_the_chain()
    assert [f["category"] for f in flow.cash["findings"]] == ["fee_from_receipt"]
    assert D(flow.cash["findings"][0]["amount"]) == D("-4.928")


def test_a_correct_estimate_is_left_as_it_is(flow, ex):
    """真实例子：不截位是 3.202696，实收 3.202690（日志记 5.346069，退回 2.143379）。这里只差尾数，不改，来源仍是费率表。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, "145.27", "0.368009", charged="5.346069")
    est = D("145.27") * D("0.072") * D("0.368009") * (1 - D("0.368009"))
    ex.side_transfer(tx, FEE_MODULE, D("5.346069") - est.quantize(D("0.000001")) + D("0.000006"), called=True)
    flow.load()
    assert flow.verify() == 0 and flow.cash["status"] == "passed"
    assert [r[2:] for r in booked(flow)] == [(est.quantize(D("0.00001"), rounding=ROUND_DOWN), "schedule")]


@pytest.mark.parametrize("logs", ["逐笔对得上", "两个代币", "对不上"])
def test_several_sells_in_one_transaction(flow, ex, logs):
    """一笔交易卖出几笔：日志逐笔写着 fee 时逐笔对应（一笔没收、一笔收了）；接口合成的行与日志对不上时按成交额分摊，合计不变。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, 100, "0.2")
    sell(ex, SOLD_AT, c, 100, "0.6", charged="1.2", outcome=1 if logs == "两个代币" else 0, tx=tx)
    if logs == "对不上":                                          # 链上其实分成了三次成交
        fills = ex.chain[tx]["fills"]
        a, b = ({**fills[1], "shares": D(n), "cash": D(n) * D("0.6"), "v1_log_fee": f} for n, f in ((70, D("0.84")), (30, D("0.36"))))
        ex.chain[tx]["fills"] = [fills[0], a, b]
    flow.load()
    assert {r[3] for r in booked(flow)} == {"schedule"}
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    want = [(D("19.7"), D("0.3")), (D("59.1"), D("0.9"))] if logs == "对不上" else [(D(20), D(0)), (D("58.8"), D("1.2"))]
    assert sorted((r[1], r[2]) for r in booked(flow)) == want and {r[3] for r in booked(flow)} == {"chain"}


@pytest.mark.parametrize("why", ["买卖混在一起", "日志说没收、现金却少了", "现金对得上、日志说收了", "份额与回执不同"])
def test_without_both_kinds_of_evidence_it_stays_unexplained(flow, ex, why):
    """日志的 fee 与少收的现金要对得上才算手续费。混有买入的、两样对不上的、卖了多少份都与回执不同的，一分不改，照旧报无法归类。"""
    c = old_market(ex)
    if why == "买卖混在一起":
        tx = sell(ex, SOLD_AT, c, "260.8", "0.18")
        ex.trade(SOLD_AT, c, 1, "BUY", 10, "0.3", exchange=EXCHANGE_V1, tx=tx)
    elif why == "日志说没收、现金却少了":
        sell(ex, SOLD_AT, c, "260.8", "0.18", charged=1, logged=0)
    elif why == "现金对得上、日志说收了":
        sell(ex, SOLD_AT, c, "260.8", "0.18", charged=0, logged=1)
    else:                                                       # 接口写成 130.4 × 0.36：成交额一样，份额只有一半
        sell(ex, SOLD_AT, c, "260.8", "0.18")
        for row in (ex.activity[-1], ex.trades[-1]):
            row.update(size=130.4, price=0.36)
    flow.load()
    before = booked(flow)
    assert flow.verify() == 4
    assert booked(flow) == before and before[0][3] == "schedule"
    assert flow.cash["status"] == "failed" and "unexplained" in [f["category"] for f in flow.cash["findings"]]
    assert flow.integrity["status"] == "incomplete"


def test_a_sale_on_the_new_contracts_is_not_a_wrong_estimate(flow, ex):
    """新合约上卖出的实收是接口直接给的，不是按费率表估的：它与回执不同时不当成手续费估错来改，照旧报无法归类。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 1000)
    ex.trade(T0 + 100, c, 0, "BUY", 100, "0.5")
    ex.trade(T0 + 300, c, 0, "SELL", 100, "0.5", usdc=48, chain_cash=50)
    flow.load()
    before = booked(flow)
    assert flow.verify() == 4 and booked(flow) == before and before[0][1] == D(48)
    assert [f["category"] for f in flow.cash["findings"]] == ["unexplained"]


@pytest.mark.parametrize("node", NODES)
def test_nodes_that_disagree_change_nothing(flow, ex, node):
    """两个节点给的回执不一样：不知道该信谁，手续费不改，照实报没有归类；节点一致之后再核对就改正。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, "260.8", "0.18")
    ex.chain[tx]["fills"][0]["v1_log_fee"] = D(1)
    other = ex._receipt(tx)
    ex.chain[tx]["fills"][0]["v1_log_fee"] = D(0)
    ex.node_receipts[(node, tx)] = other
    flow.load()
    before = booked(flow)
    assert flow.verify() == 4 and booked(flow) == before and flow.cash["status"] == "failed"
    ex.node_receipts.clear()
    con = duckdb.connect(str(flow.data / "pm_data.duckdb"))
    con.execute("DELETE FROM raw_rpc_receipts")                     # 先取到的那一份可能正是错的
    con.close()
    assert flow.verify() == 0 and booked(flow)[0][2:] == (D(0), "chain") and flow.integrity["status"] == "complete"


def test_building_again_does_not_move_the_amounts(flow, ex, cfg):
    """改正之后连着 build、再核对、在同一份表上重复套用：金额一分不变，也不再写新的行。"""
    c = old_market(ex)
    sell(ex, SOLD_AT, c, "260.8", "0.18")
    sell(ex, SOLD_AT + 50, c, 100, "0.5", charged="0.7")
    flow.load()
    assert flow.verify() == 0
    after, events = booked(flow), flow.rows("SELECT * FROM chain_extra_events ORDER BY ALL")
    assert [r[1:] for r in after] == [(D("46.944"), D(0), "chain"), (D("49.3"), D("0.7"), "chain")]
    for step in ("build", "build", "verify"):
        assert (flow.verify() if step == "verify" else flow.cmd("build", "--offline")) == 0
        assert booked(flow) == after and flow.rows("SELECT * FROM chain_extra_events ORDER BY ALL") == events
        flow.assert_ledger_is_the_chain()
    assert flow.cash["status"] == "passed"
    storage = Storage(cfg, flow.data / "pm_data.duckdb")
    for _ in range(2):
        assert apply_fee_fixes(storage, ex.wallet) == 0
    storage.close()
    assert booked(flow) == after


def test_a_correction_is_not_applied_to_another_fill(flow, ex):
    """改正是按“这笔交易的第几笔成交”存的：接口后来把合在一起的一行拆成了两行，第一笔已经不是原来那一笔，不能把旧的改正套上去；再核对
    一次就按回执重新定。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, 160, "0.3")
    sell(ex, SOLD_AT, c, 200, "0.3", charged="0.5", tx=tx)
    feeds = {name: list(getattr(ex, name)) for name in ("activity", "trades")}
    for name, rows in feeds.items():
        setattr(ex, name, [*rows[:-2], {**rows[-1], "size": 360.0, **({"usdc_size": 108.0} if name == "activity" else {})}])
    flow.load()
    assert flow.verify() == 0 and [r[1:] for r in booked(flow)] == [(D("107.5"), D("0.5"), "chain")]
    for name, rows in feeds.items():
        setattr(ex, name, rows)
    flow.load("--force")
    assert [r[3] for r in booked(flow)] == ["schedule", "schedule"]
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert sorted(r[1:] for r in booked(flow)) == [(D(48), D(0), "chain"), (D("59.5"), D("0.5"), "chain")]


def test_an_interrupted_run_is_finished_by_the_next_one(flow, ex, monkeypatch):
    """写下了改正、还没重新构建就中断了：下一次核对不能只说“已归类”，要重新构建，账本才真的改过来。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, "260.8", "0.18")
    ex.hidden_transfer(SOLD_AT + 500, 250)
    flow.load()
    with monkeypatch.context() as m:
        m.setattr(cli, "do_build", lambda *a, **k: (_ for _ in ()).throw(KeyboardInterrupt))
        assert flow.verify() == 130
    assert flow.rows("SELECT kind FROM chain_extra_events ORDER BY 1") == [("ERC20_TRANSFER",), ("FEE_FIX",)]
    assert booked(flow) == [(tx[-2:], D("44.172430"), D("2.771570"), "schedule")]
    assert flow.verify() == 0 and flow.cash["status"] == "explained"
    flow.assert_ledger_is_the_chain()
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events") == 2


def test_one_wrong_estimate_leads_to_the_whole_market(flow, ex):
    """整个市场都不收费、却按费率表估了：核对一次就全部改正，包括差额小到单独看不出来的；收费的那个市场估得对，不动。"""
    free, paid = old_market(ex), old_market(ex, 2)
    for i in range(40):
        sell(ex, SOLD_AT + 100 * i, free, 10 if i % 2 else 1, "0.3")          # 每笔估 0.15 或 0.015
        est = (D(20) * D("0.072") * D("0.24")).quantize(D("0.000001"))
        sell(ex, SOLD_AT + 100 * i + 40, paid, 20, "0.4", charged=est)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert flow.rows("SELECT condition_id, fee_basis, COUNT(*), SUM(fee_usdc) > 0 FROM fact_trades WHERE side = 'SELL' "
                     "GROUP BY ALL ORDER BY 1") == [(free, "chain", 40, False), (paid, "schedule", 40, True)]
    assert flow.cash["status"] == "explained" and flow.integrity["status"] == "complete"
    assert {f["category"] for f in flow.cash["findings"]} == {"fee_from_receipt"}
    assert flow.verify() == 0 and flow.cash["status"] == "passed" and D(flow.cash["last_diff"]) == 0


@pytest.mark.parametrize("why, left", [("取不到回执", 1), ("超过上限", 3)])
def test_the_rest_of_the_market_is_checked_as_far_as_possible(flow, ex, why, left):
    """同一个市场里其余的卖出，有的取不到回执、有的超过了笔数上限：能核对的都改正，没有核对的保持原样，并且写明还有几笔。"""
    flow.settings("chain: {cash_check: {points: 1}" + (", fee_fix_max_txs: 2}" if why == "超过上限" else "}"))
    c = old_market(ex)
    big = sell(ex, SOLD_AT, c, "260.8", "0.18")
    for i in range(12):                                             # 中间隔着的挂单买入，不收手续费
        ex.trade(SOLD_AT + 100 + 10 * i, c, 1, "BUY", 5, "0.4", role="maker", exchange=EXCHANGE_V1)
    small = [sell(ex, SOLD_AT + 144 + 10 * i, c, "0.5", "0.3") for i in range(5)]          # 每笔估了 0.00756
    if why == "取不到回执":
        ex.receipt_fail.add(small[2])
    flow.load()
    assert flow.verify() == 0 and flow.cash["status"] == "explained"
    basis = {r[0]: r[3] for r in booked(flow)}
    assert basis.pop(big[-2:]) == "chain" and sorted(basis.values()) == ["chain"] * (5 - left) + ["schedule"] * left
    if why == "取不到回执":
        assert basis[small[2][-2:]] == "schedule"
    assert any(f"{left} 笔{why}" in f["note"] for f in flow.cash["findings"])


@pytest.mark.parametrize("points", [20, 1])
def test_many_tiny_wrong_estimates_add_up(flow, ex, points):
    """每笔只估错三分钱，哪一笔都小于核对的容差，合起来却差了几毛：照样找出来、按回执改正。points=20：相邻两个抽查点之间都在容差之内；
    points=1：两个抽查点之间超过容差，对半往里找时两半又都在容差之内。"""
    flow.settings(f"chain: {{cash_check: {{points: {points}}}}}")
    c = old_market(ex)
    for i in range(12):
        sell(ex, SOLD_AT + 100 * i, c, 2, "0.3")
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert {r[2:] for r in booked(flow)} == {(D(0), "chain")} and flow.cash["status"] == "explained"


@pytest.mark.parametrize("points", [20, 1])
def test_many_tiny_differences_without_a_trace_are_reported(flow, ex, points):
    """每一处只少三分钱、节点又都给不出转账日志：单看哪一处都小于容差，合起来少了几毛，又找不到是哪几笔。照实报无法归类，不能算通过。"""
    flow.settings(f"chain: {{cash_check: {{points: {points}}}}}")
    c = old_market(ex)
    unseen = []
    for i in range(12):
        ex.trade(SOLD_AT + 100 * i, c, 0, "SELL", 2, "0.3", role="maker", exchange=EXCHANGE_V1)
        unseen.append(ex.hidden_transfer(SOLD_AT + 100 * i, "-0.03"))
    ex.drop_logs = {host: {(tx, i) for tx in unseen for i in range(9)} for host in NODES}
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed" and not flow.integrity["complete"]
    assert {f["category"] for f in flow.cash["findings"]} == {"unexplained"}
    assert sum(D(f["amount"]) for f in flow.cash["findings"]) <= D("-0.3")      # 对半往里找时，单独一处三分钱的零头不另列


@pytest.mark.parametrize("charged", ["2.771570", "1.5"])
def test_a_sale_whose_fee_was_charged_is_also_listed_twice(flow, ex, charged):
    """真收了手续费的一笔卖出（估得对的、估得不对的）列在两个时刻：实收比成交额少的是手续费，不妨碍认出多出来的那一行。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, "260.8", "0.18", charged=charged)
    ex.relist(tx, SOLD_AT + 2)
    flow.load()
    assert flow.verify() == 0
    assert [r[1:3] for r in booked(flow)] == [(D("46.944") - D(charged), D(charged))]
    assert len(flow.dropped()) == 1 and flow.integrity["status"] == "complete"


def test_a_wrong_estimate_that_is_also_listed_twice(flow, ex):
    """估错手续费的那笔卖出，接口又列了两个时刻：先剔除重复的行，再改手续费，一次核对做完。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, "260.8", "0.18")
    sell(ex, SOLD_AT + 2, c, 5, "0.18")                             # 假的那个时刻，恰好另有一笔真的
    ex.relist(tx, SOLD_AT + 2)
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert [r[1:] for r in booked(flow)] == [(D("46.944"), D(0), "chain"), (D("0.9"), D(0), "chain")]
    assert {f["category"] for f in flow.cash["findings"]} == {"api_duplicate", "fee_from_receipt"}
    assert len(flow.dropped()) == 1 and flow.integrity["status"] == "complete"


def test_a_wrong_estimate_and_an_app_commission_in_one_transaction(flow, ex):
    """估了没收的手续费，加上同一笔交易里另付给第三方应用的佣金：两样分开入账。"""
    c = old_market(ex)
    tx = sell(ex, SOLD_AT, c, "260.8", "0.18")
    ex.side_transfer(tx, OTHER, "-0.47")
    flow.load()
    assert flow.verify() == 0
    flow.assert_ledger_is_the_chain()
    assert booked(flow) == [(tx[-2:], D("46.944"), D(0), "chain")]
    assert sorted(f["category"] for f in flow.cash["findings"]) == ["fee_from_receipt", "third_party_commission"]
    assert flow.rows("SELECT kind, usdc_amount FROM chain_extra_events ORDER BY 1") == [("COMMISSION", D("0.47")), ("FEE_FIX", D(0))]


# ======================================================================== C. 大额转出不是第三方应用的佣金
APP = "0x" + "a9" * 20                               # 第三方应用收佣金的地址


def transfers(flow: Flow) -> dict[str, list]:
    """入账的直接转出，按类别：{类别: [金额…]}。"""
    out: dict[str, list] = {}
    for kind, amount in flow.rows("SELECT event_type, -cash_delta FROM ledger_full WHERE event_type IN ('ERC20_TRANSFER', 'FEE') "
                                  "ORDER BY ts, seq"):
        out.setdefault({"FEE": "佣金"}.get(kind, "转出"), []).append(amount)
    return out


def test_large_transfers_to_one_address_are_the_owner_moving_money(flow, ex):
    """真实例子：100 到 30,000 USDC 直接转出 7 次，只因收款地址相同就全归成了佣金（合计 47,200）。"""
    amounts = [100, 100, 1000, 3000, 3000, 10000, 30000]
    ex.deposit(T0 + 10, 50000)
    for i, a in enumerate(amounts):
        ex.hidden_transfer(T0 + 1000 + 100 * i, -a)
    ex.withdraw(T0 + 5000, 1)
    flow.load()
    assert flow.verify() == 0
    assert transfers(flow) == {"转出": amounts} and flow.cash["findings_by_category"] == {}
    assert [f["category"] for f in flow.cash["findings"]] == ["erc20_transfer"] * 7
    s = json.loads(flow.one("SELECT summary_json FROM wallet_summary"))
    assert (D(s["commission"]), D(s["transfers_out"])) == (0, 47200)
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("amounts, commissions", [
    (["0.5", "0.7", "0.6"], ["0.5", "0.7", "0.6"]),
    (["0.5", 300, "25", 26, "0.6"], ["0.5", "25", "0.6"]),              # 有大有小：小的满 3 笔是佣金，大的仍是转出
    (["0.5", 300, 400, 500, "0.6"], []),                                # 小的不满 3 笔：都是转出
])
def test_only_small_transfers_count_as_commissions(flow, ex, amounts, commissions):
    """同一个地址满 3 笔才是佣金，只数、只归不超过 chain.commission_scan.max_usdc（25）的。"""
    ex.deposit(T0 + 10, 50000)
    for i, a in enumerate(amounts):
        ex.hidden_transfer(T0 + 1000 + 100 * i, -D(a), APP)
    ex.withdraw(T0 + 5000, 1)
    flow.load()
    assert flow.verify() == 0
    got = transfers(flow)
    assert got.get("佣金", []) == [D(a) for a in commissions]
    assert got.get("转出", []) == [D(a) for a in amounts if a not in commissions]
    flow.assert_ledger_is_the_chain()


def test_the_verdict_does_not_depend_on_how_many_runs_it_took(flow, ex):
    """分两次核对找到的 3 笔小额转出，与一次找到的结论相同。"""
    ex.deposit(T0 + 10, 50000)
    for i in (0, 1):
        ex.hidden_transfer(T0 + 1000 + 100 * i, "-0.5", APP)
    ex.withdraw(T0 + 5000, 1)
    flow.load()
    assert flow.verify() == 0 and transfers(flow) == {"转出": [D("0.5")] * 2}
    ex.hidden_transfer(T0 + 1200, "-0.5", APP)
    assert flow.verify() == 0 and transfers(flow) == {"佣金": [D("0.5")] * 3}
    flow.assert_ledger_is_the_chain()


def test_transfers_an_older_version_called_commissions_are_put_right(flow, ex):
    """早先的版本已经把大额转出存成了佣金：现金对得上，核对不会再看它们一眼，所以要单独重分一遍。"""
    ex.deposit(T0 + 10, 50000)
    for i, a in enumerate((100, 1000, 30000, "0.5")):
        ex.hidden_transfer(T0 + 1000 + 100 * i, -D(a), APP)
    ex.withdraw(T0 + 5000, 1)
    flow.load()
    assert flow.verify() == 0
    con = duckdb.connect(str(flow.data / "pm_data.duckdb"))
    con.execute("UPDATE chain_extra_events SET kind = 'COMMISSION', category = 'third_party_commission', note = '第三方应用佣金'")
    con.close()
    assert flow.cmd("build", "--offline") == 0 and list(transfers(flow)) == ["佣金"]          # 旧版本留下的样子
    assert flow.verify() == 0
    assert transfers(flow) == {"转出": [100, 1000, 30000, D("0.5")]} and flow.cash["status"] == "passed"
    flow.assert_ledger_is_the_chain()


def test_a_commission_inside_the_trade_itself_has_no_limit(flow, ex):
    """在成交的同一笔交易里付给第三方的，证据是交易本身，不是金额大小：大额成交的佣金可以超过 25。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 10, 50000)
    tx = ex.trade(T0 + 1000, c, 0, "BUY", 10000, "0.5")
    ex.side_transfer(tx, APP, "-50")
    ex.withdraw(T0 + 5000, 1)
    flow.load()
    assert flow.verify() == 0 and transfers(flow) == {"佣金": [50]}
    flow.assert_ledger_is_the_chain()


def after_every_trade(ex: FakeExchange, n: int, cost) -> None:
    """n 笔成交，每笔之后 20 秒往同一个地址转出一笔；最后还有一笔小额提现也是转给它的（接口列成 WITHDRAWAL）。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 10, 100000)
    for i in range(n):
        ex.trade(T0 + 1000 + 100 * i, c, 0, "BUY", 10, "0.5")
        ex.hidden_transfer(T0 + 1020 + 100 * i, -D(cost(i)))
    ex.withdraw(T0 + 1000 + 100 * n, 5)


@pytest.mark.parametrize("cost, categories", [
    (lambda i: "0.5", {"third_party_commission": 20}),
    (lambda i: 40 if i % 4 == 3 else "0.5", {"third_party_commission": 15, "erc20_transfer": 5}),       # 个别佣金超过上限
], ids=["都是小额", "个别超过上限"])
def test_a_wallet_with_commissions_everywhere_keeps_its_result(flow, ex, cost, categories):
    """真正处处收佣金的钱包：抽样定位之后不再逐处定位，结果与以前相同（除了超过上限的那几笔的名字）。"""
    after_every_trade(ex, 60, cost)
    flow.load()
    assert flow.verify() == 0
    cash = flow.cash
    listed = "、".join(f"{k} {v} 处" for k, v in sorted(categories.items()))
    assert (cash["status"], cash["findings_by_category"], cash["commission_addresses"], cash["points"], cash["rpc_requests"]) == \
        ("not_applicable", categories, [OTHER], 44, 479)     # 这几个数取自改动之前的版本；请求多 4 次，是找截止时刻的区块
    assert cash["note"] == f"差额处处都有，抽 20 处定位，全部归得了类（{listed}）；不再逐处定位"
    assert flow.rows("SELECT kind, usdc_amount FROM chain_extra_events") == [("OVERRIDE", D(5))]
    assert flow.integrity["status"] == "complete"


def test_an_owner_who_often_moves_money_gets_every_transfer_booked(flow, ex):
    """往同一个地址转了几十次、每次都超过上限：不是佣金，也不能只抽样，要逐笔定位、全部入账。"""
    after_every_trade(ex, 60, lambda i: 30 + i)
    flow.load()
    assert flow.verify() == 0 and flow.cash["status"] == "explained"
    assert transfers(flow) == {"转出": [30 + i for i in range(60)]}
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("limit", [15, 25])
def test_too_many_large_transfers_to_locate_one_by_one(flow, ex, limit):
    """同一个地址的大额转出多到超过逐处定位的上限（例如成交额很大的钱包每笔都付佣金）：以前算“差额处处都有”、照常计算，现在不能因为
    没法全部定位就变成“无法归类”。limit=15：抽样时就估得出太多；limit=25：定位到一半才发现。"""
    flow.settings(f"chain: {{cash_check: {{max_locate_full: {limit}}}}}")
    after_every_trade(ex, 60, lambda i: 30 + i)
    flow.load()
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    cash = flow.cash
    assert (cash["status"], cash["findings_by_category"]) == ("not_applicable", {"erc20_transfer": 20})
    assert cash["note"] == "差额处处都有，抽 20 处定位，全部归得了类（erc20_transfer 20 处）；不再逐处定位"
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events") == 0

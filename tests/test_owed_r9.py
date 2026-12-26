"""现金余额核对欠下的，只有范围不比它小的核对有了着落才算还清；在哪一刻被打断，都不会变成“完整”。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import json
from decimal import Decimal as D

import duckdb
import pytest

from pm_data import cli, report
from pm_data.clean import iso
from pm_data.storage import Storage
from pm_data.verify_chain import ChainVerifier
from tests.fixtures.fakeapi import NOW, T0, FakeExchange
from tests.fixtures.flow import Flow
from tests.test_cash_open import fails_after, lost_and_unexplained, refused
from tests.test_integrity_r7 import Kill, lose, refreshed_at, sets_transferred_in
from tests.test_screening import DAY, tf_wallet, unknown_fee_fill
from tests.test_screening_review import pm  # noqa: F401
from tests.test_truth import NODES, small


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


def day(ts: int) -> str:
    return iso(ts)[:10]


def open_state(flow: Flow) -> tuple:
    return flow.rows("SELECT status, cash_open, cash_open_from FROM build_state")[0]


# ============================================================================ 只核对了时间窗口
def test_a_check_of_a_window_does_not_settle_a_difference_in_the_full_history(flow, ex):
    """全历史核对有 20 USDC 说不清。之后只看最近几天：窗口里都对得上，可以用，但报告要写明以前的差额还在；再拉回全历史，仍是不完整。
    原来窗口核对通过就把那笔差额清掉了，拉回全历史之后写“完整”、照常导出。"""
    sets_transferred_in(ex)
    c = ex.market(9, "btc-updown-15m-1780009000")
    ex.trade(NOW - 3 * DAY, c, 0, "BUY", 10, "0.5")
    ex.trade(NOW - 2 * DAY, c, 0, "SELL", 10, "0.6")
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed" and open_state(flow) == ("complete", "failed", 0)
    assert flow.load("--since", day(NOW - 5 * DAY), "--force") == 4                 # 窗口里还没有核对过
    assert flow.verify() == 0 and flow.cash["status"] == "passed" and flow.integrity["status"] == "window"
    said = [p for p in flow.integrity["problems"] if "归不了类的差额" in p]
    assert len(said) == 1 and "全部历史" in said[0] and "窗口" in said[0] and "--since all" in said[0], flow.integrity["problems"]
    assert flow.cmd("export") == 0 and open_state(flow)[1:] == ("failed", 0)
    assert flow.load("--since", "all", "--force") == 4 and not flow.integrity["complete"], flow.integrity["status_text"]
    assert flow.cmd("export") == 4 and flow.cmd("reconcile", "--offline") == 4
    assert flow.verify() == 4 and flow.cash["status"] == "failed"


def test_a_check_of_the_full_history_settles_what_a_window_left_open(flow, ex):
    """反过来：窗口的核对补回了一笔、没有核对完，之后全历史核对通过，就不欠什么了。更窄的窗口通过则不算。"""
    small(ex)
    c = ex.market(9, "btc-updown-15m-1780009000")
    ex.trade(NOW - 4 * DAY, c, 0, "BUY", 100, "0.5")
    lose(ex, ex.trade(NOW - 4 * DAY + 100, c, 0, "SELL", 40, "0.2"))
    ex.trade(NOW - DAY, c, 0, "SELL", 60, "0.6")
    refreshed_at(ex, NOW - 3600)
    wide, narrow = day(NOW - 5 * DAY), day(NOW - 2 * DAY)
    flow.load("--since", wide)
    ex.rpc_fail_hosts = set()
    kill_at_second_check(flow)
    start = flow.one("SELECT MAX(covered_from) FROM feed_state")
    assert open_state(flow)[1:] == ("recovered", start), open_state(flow)
    assert flow.load("--since", narrow, "--force") == 4
    assert flow.verify() == 0 and open_state(flow)[1:] == ("recovered", start)
    assert any(day(start) in p for p in flow.integrity["problems"]), flow.integrity["problems"]
    flow.load("--since", "all", "--force")
    assert flow.verify() == 0 and flow.integrity["complete"] and open_state(flow)[1:] == (None, None)
    assert not flow.integrity["problems"]


def kill_at_second_check(flow: Flow) -> None:
    """核对做到第二遍（补回成交之后）时被杀。"""
    real, seen = ChainVerifier.cash_check, []

    def check(self, *a, **kw):
        seen.append(1)
        if len(seen) == 2:
            raise KeyboardInterrupt
        return real(self, *a, **kw)
    ChainVerifier.cash_check = check
    try:
        flow.verify()
    finally:
        ChainVerifier.cash_check = real
    assert len(seen) == 2


def test_screening_again_after_looking_at_a_window(pm, tmp_path):                              # noqa: F811
    """筛选把钱包转给人工（现金有说不清的差额）→ 使用者用 run --since 看最近几天 → 几天后在同一个目录里再筛选：仍然转人工，
    不能因为那次窗口核对通过就入选。"""
    ex = lost_and_unexplained()
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    assert res.results[ex.wallet]["status"] == "needs_review"
    base = ["--config", str(tmp_path / "test.yaml"), "--data-dir", str(res.data), "-q"]
    assert cli.main([*base, "run", ex.wallet, "--since", day(NOW - 3 * DAY), "--sample", "0"]) == 0
    tf_wallet(ex, [6000] * 2, base=NOW // DAY * DAY + DAY, first_market=90)
    refreshed_at(ex, NOW + 4 * DAY - 3600)
    again = pm(ex, [ex.wallet], "--preset", "crypto5m", data=res.data, now=NOW + 4 * DAY).results[ex.wallet]
    assert again["status"] == "needs_review" and again["reason_codes"] == ["data_incomplete"], again


# ============================================================================ 补回已知空洞之后
def lost_in_a_known_gap(flow: Flow, ex: FakeExchange, unexplained: bool = True) -> None:
    """漏掉的一笔正好在已知的空洞里。unexplained：另有 20 USDC 说不清。"""
    sets_transferred_in(ex) if unexplained else small(ex)
    c = ex.market(3, "btc-updown-15m-1780002000")
    ex.trade(T0 + 2000, c, 0, "BUY", 100, "0.5")
    lose(ex, ex.trade(T0 + 2100, c, 0, "SELL", 40, "0.2"))
    ex.redeem(T0 + 2900, c, 0, 60, 60)
    ex.trade(T0 + 3500, ex.market(4, "btc-updown-15m-1780003000"), 0, "BUY", 10, "0.5")
    refreshed_at(ex, NOW - 3600)
    block, at = ex.block(T0 + 2100), T0 + 2100
    flow.settings(f"chain:\n  api_gaps:\n    - {{name: t, start: '{iso(at - 60)}', end: '{iso(at + 60)}', from_block: {block - 5}, "
                  f"to_block: {block + 5}, exchange: ctf_exchange_v2, topic: order_filled_v2}}\n")


@pytest.mark.parametrize("where", ["resolve_unknown_fees", "resolve_conversions", "relabel_transfers", "cash_check"])
def test_a_fill_restored_from_a_known_gap_is_not_enough(flow, ex, monkeypatch, where):
    """已知空洞里漏掉的一笔已经补回、写进库，接着逐笔取回执时被杀。再构建一次，笔数与官方相等，但现金余额还没有核对过。"""
    lost_in_a_known_gap(flow, ex)
    assert flow.load() == 4
    kill = Kill(monkeypatch, ChainVerifier, where)
    flow.verify()
    assert kill.done and flow.cmd("export") == 4
    assert flow.cmd("build", "--offline") == 4 and flow.integrity["counts"]["result"] == "equal"
    assert any("补回" in p and "还没有核对通过" in p for p in flow.integrity["problems"]), flow.integrity["problems"]
    refused(flow)
    assert flow.verify() == 4 and flow.cash["status"] == "failed"


def test_a_restored_fill_needs_the_balance_check(flow, ex):
    """补回了已知空洞里的成交，而节点查不到历史余额：没有核对成，不给盈亏（README 的状态表就是这样写的）。查得到之后通过，就好了。"""
    lost_in_a_known_gap(flow, ex, unexplained=False)
    asked = fails_after(ex, 0, ("eth_call",))
    assert flow.load() == 4 and flow.verify() in (3, 4)
    assert flow.cash["status"] == "unavailable" and flow.integrity["counts"]["result"] == "equal"
    refused(flow)
    assert flow.cmd("run", "--sample", "0") == 4
    ex.__dict__.pop("_rpc")
    assert asked and flow.verify() == 0 and flow.integrity["complete"] and flow.cmd("export") == 0


# ============================================================================ 结论已经写进库，文件还是上一次的
def a_withdrawal_nobody_lists(flow: Flow, ex: FakeExchange) -> None:
    """第一次核对通过；隔天转出 300，接口没有列出，节点也不给它的日志。拉取没有新行，账本和以前一样。"""
    small(ex)
    assert flow.load() == 0 and flow.verify() == 0
    flow.now = NOW + DAY
    tx, real = ex.hidden_transfer(NOW + 3600, -300), ex._get_logs

    def logs(host, q):
        got = real(host, q)
        return [x for x in got if x["transactionHash"] != tx] if isinstance(got, list) else got
    ex._get_logs = logs
    refreshed_at(ex, flow.now)
    flow.load()


@pytest.mark.parametrize("owner,name,nth,after", [
    (ChainVerifier, "cash_check", 1, True), (ChainVerifier, "settle_unresolved", 1, False), (ChainVerifier, "duplicates_report", 1, False),
    (report, "write_json", 1, False), (Storage, "save_build_state", 2, True), (Storage, "save_build_state", 4, True)])
def test_an_old_passed_check_does_not_outweigh_a_failed_one(flow, ex, monkeypatch, owner, name, nth, after):
    """第二次核对已经把“有说不清的差额”写进库，写文件之前被杀：磁盘上的结论还是上一次的“通过”，账本也没有变，但不能以它为准。"""
    a_withdrawal_nobody_lists(flow, ex)
    kill = Kill(monkeypatch, owner, name, nth, after=after)
    flow.verify()
    assert kill.done and open_state(flow)[1] == "failed"
    assert flow.cmd("export") == 4 and flow.cmd("reconcile", "--offline") == 4
    assert flow.cmd("build", "--offline") == 4 and not flow.integrity["complete"], flow.integrity["status_text"]
    refused(flow)
    assert flow.verify() == 4 and flow.cash["status"] == "failed"


def test_the_first_check_is_killed_right_after_it_failed(flow, ex, monkeypatch, capsys):
    """从没核对过、笔数相等的钱包：第一次核对写下“有说不清的差额”之后马上被杀，直接导出也不给，并说清楚接着做什么。"""
    small(ex)
    ex.hidden_transfer(T0 + 200, -300)
    real = ex._get_logs
    ex._get_logs = lambda host, q: [] if isinstance(real(host, q), list) else real(host, q)
    assert flow.load() == 0
    kill = Kill(monkeypatch, ChainVerifier, "cash_check", after=True)
    flow.verify()
    capsys.readouterr()
    assert kill.done and flow.cmd("export") == 4
    got = capsys.readouterr()
    assert "链上核对没有做完" in got.out + got.err and "pm-data verify-chain" in got.out + got.err


def test_nothing_is_owed_after_the_nodes_were_down_from_the_start(flow, ex):
    """核对一开始节点就不可用：什么都没有改过，原来能给的结果照给。"""
    small(ex)
    assert flow.load() == 0
    ex.rpc_fail_hosts = set(NODES)
    assert flow.verify() == 3 and open_state(flow)[1:] == (None, None)
    assert flow.integrity["complete"] and flow.cmd("export") == 0 and D(flow.one("SELECT COUNT(*) FROM fact_trades")) > 0


# ============================================================================ 1.0.0 的核对结论
@pytest.mark.parametrize("old", ["passed", "api_gap", "failed"])
def test_the_conclusion_of_the_old_version_is_never_used(flow, ex, old):
    """从 1.0.0 升级，那时的核对结论是“通过”或“缺口”，其实漏了最后一笔。原来第一次构建不沿用它，原样再构建一次又沿用了，照常导出错的盈亏。"""
    c = small(ex)
    lose(ex, ex.trade(T0 + 300, c, 0, "BUY", 400, "0.2"))
    refreshed_at(ex, NOW - 3600)
    flow.load()
    with duckdb.connect(str(flow.data / "pm_data.duckdb")) as con:
        n, cash = con.execute("SELECT COUNT(*), COALESCE(SUM(cash_delta), 0) FROM ledger_full").fetchall()[0]
        con.execute("DROP TABLE build_state")
        con.execute("INSERT INTO api_gaps (wallet, condition_id, token_id, missing_shares, detail) VALUES (?, ?, ?, 400, '')",
                    [ex.wallet, c, ex.tokens(c)[0]])
    (flow.data / "reports" / ex.wallet / "cash_check.json").write_text(json.dumps(
        {"status": old, "ledger_fingerprint": f"{n}:{cash}", "window": None, "points": 2, "findings": []}))
    for _ in range(3):
        assert flow.cmd("build", "--offline") == 4 and not flow.integrity["complete"], flow.integrity["status_text"]
        assert flow.cmd("export") == 4 and flow.cmd("reconcile", "--offline") == 4
        assert flow.integrity["cash_check"]["status"] == "not_run"
        assert open_state(flow)[1] == ("failed" if old == "failed" else None)
    assert flow.verify() == 0 and flow.cash["status"] == "explained" and flow.cmd("export") == 0
    assert open_state(flow)[1] is None


# ============================================================================ 差额处处都有的钱包：抽样
def with_an_app(ex: FakeExchange, k: int, paid: bool = False) -> tuple[str, str]:
    """每笔成交都给第三方应用付佣金，差额处处都有；第 k 笔旁边另有 20 USDC 说不清（paid：在第 k 笔里另付了 20 USDC）。返回 (市场, 第 k 笔)。"""
    ex.deposit(T0 + 10, 100_000)
    c, m = ex.market(5, "btc-updown-15m-1780005000"), ex.market(2, "btc-updown-15m-1780001100")
    for i in range(60):
        t = T0 + 5000 + 400 * i
        tx = ex.trade(t, c, 0, "BUY", 10, "0.5")
        ex.hidden_transfer(t + 20, D("-0.5"))
        if i == k and paid:
            ex.side_transfer(tx, "0x" + "f1" * 20, D(-20))
            odd = tx
        elif i == k:
            odd = tx
            ex.token_transfer_in(t + 100, m, 0, 20)
            ex.token_transfer_in(t + 102, m, 1, 20)
            ex.trade(t + 200, m, 0, "SELL", 20, "0.7")
            ex.trade(t + 210, m, 1, "SELL", 20, "0.35")
    refreshed_at(ex, NOW - 3600)
    return c, odd


@pytest.mark.parametrize("k", [2, 21])
def test_a_sample_does_not_settle_a_difference_it_did_not_look_at(flow, ex, k):
    """第一次抽到了说不清的 20 USDC，隔天有了新成交、抽样的位置变了，没有抽到它。原来因此写成“完整”、照常导出，那 20 USDC 始终没有着落。"""
    c, _ = with_an_app(ex, k)
    flow.load()
    failed = False
    for d in range(4):
        assert flow.verify() == (4 if failed or flow.cash["status"] == "failed" else 0), (d, flow.cash["status"], flow.integrity["status_text"])
        failed = failed or flow.cash["status"] == "failed"
        if failed:
            assert open_state(flow)[1] == "failed" and flow.cmd("export") == 4, (d, flow.integrity["status_text"])
        for i in range(17):
            t = flow.now + 1000 + 400 * i
            ex.trade(t, c, 0, "BUY", 10, "0.5")
            ex.hidden_transfer(t + 20, D("-0.5"))
        flow.now += DAY
        refreshed_at(ex, flow.now - 3600)
        flow.load()
    assert failed


def test_a_sample_that_looks_again_at_the_place_settles_it(flow, ex, monkeypatch):
    """上一次说不清的那一处，这一次单独又看过、归得了类（那时节点给不出对的回执）：就不欠什么了，不会永远停在“数据不完整”。"""
    c, tx = with_an_app(ex, 3, paid=True)
    flow.load()
    real, blur = ChainVerifier._classify_tx, [1]

    def classify(self, wallet, t, *a, **kw):
        found = real(self, wallet, t, *a, **kw)
        return [{**f, "category": "unexplained", "_rows": []} for f in found] if blur and t == tx else found
    monkeypatch.setattr(ChainVerifier, "_classify_tx", classify)
    assert flow.verify() == 4 and flow.cash["status"] == "failed" and open_state(flow)[1] == "failed"
    blur.clear()
    for i in range(17):                                                   # 又有了新成交，抽样的位置变了
        t = flow.now + 1000 + 400 * i
        ex.trade(t, c, 0, "BUY", 10, "0.5")
        ex.hidden_transfer(t + 20, D("-0.5"))
    flow.now += DAY
    refreshed_at(ex, flow.now - 3600)
    assert flow.load() == 4 and flow.verify() == 0, flow.integrity["problems"]
    assert flow.cash["status"] == "not_applicable" and open_state(flow)[1] is None and flow.integrity["complete"]
    assert any(f["tx_hash"] == tx for f in flow.cash["findings"]), "报告里要有那一处"


def app_wallet(ex: FakeExchange, n: int, c: str, start: int, fee: str = "-0.5", step: int = 400) -> None:
    """n 笔买入，每笔之后给第三方应用付一次佣金。"""
    for i in range(n):
        ex.trade(start + step * i, c, 0, "BUY", 10, "0.5")
        ex.hidden_transfer(start + step * i + 20, D(fee))


@pytest.mark.parametrize("told", [True, False])
def test_a_missed_last_sale_of_a_sampled_wallet_is_booked(flow, ex, monkeypatch, told):
    """差额处处都有（佣金）、只抽样的钱包，接口漏了最后一笔卖出，它又晚于官方统计的截止时刻：笔数和份额都看不出来，只有现金余额核对找得到。
    原来找到了却不入账，仍写“完整”、照常导出，盈亏多出一百多。told=False：第一次核对时归不了类。"""
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, 18, c, start)
    tx = lose(ex, ex.trade(start + 18 * 400 + 600, c, 0, "SELL", 180, "0.2"))
    refreshed_at(ex, start + 18 * 400)
    real, blur = ChainVerifier._classify_tx, [] if told else [1]

    def classify(self, wallet, t, *a, **kw):
        found = real(self, wallet, t, *a, **kw)
        return [{**f, "category": "unexplained", "_rows": []} for f in found] if blur and t == tx else found
    monkeypatch.setattr(ChainVerifier, "_classify_tx", classify)
    flow.load()
    if not told:
        assert flow.verify() == 4 and flow.cmd("export") == 4 and open_state(flow)[1] == "failed"
        blur.clear()
    assert flow.verify() == 0 and flow.cash["status"] == "not_applicable" and open_state(flow)[1] is None
    assert flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE tx_hash = ?", tx) == 36
    assert flow.one("SELECT SUM(total_pnl_fifo) FROM pnl_decomposition") == 36 - 90
    assert flow.integrity["complete"] and flow.cmd("export") == 0


def test_a_missed_fill_in_the_middle_of_a_sampled_wallet_is_booked(flow, ex):
    """中间漏了一笔，抽样抽到了：入账，再核对一遍。原来写着“从回执补回 1 行”，其实没有补，重复执行多少次都停在“数据不完整”。"""
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, 18, c, start)
    tx = lose(ex, ex.trade(start + 4030, c, 0, "BUY", 60, "0.5"))
    refreshed_at(ex, NOW - 3600)
    assert flow.load() == 4
    assert flow.verify() == 0 and flow.cash["status"] == "not_applicable" and flow.integrity["complete"], flow.integrity["problems"]
    assert flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE tx_hash = ?", tx) == -30
    seen = [f["tx_hash"] for f in flow.cash["findings"]]
    assert tx in seen and len(seen) == len(set(seen)), "同一处不重复列出"


def test_what_a_sample_found_but_did_not_book_is_not_settled(flow, ex, monkeypatch):
    """抽样每次都又找到漏掉的成交，补到次数上限还没有补完：不能写“完整”，也不能算还清；下一次接着补，补完就好了。"""
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, 18, c, start)
    late = [lose(ex, ex.trade(start + 18 * 400 + 600 + 100 * i, c, 0, "SELL", 20, "0.2")) for i in range(6)]
    refreshed_at(ex, start + 18 * 400)
    real = ChainVerifier._cash_pass

    def one_at_a_time(self, *a, **kw):                               # 每次核对只看得见最早的那一笔
        booked = self._in_ledger(late)
        self.hide = [t for t in late if t not in booked][1:]
        return real(self, *a, **kw)
    classify = ChainVerifier._classify_tx
    monkeypatch.setattr(ChainVerifier, "_cash_pass", one_at_a_time)
    monkeypatch.setattr(ChainVerifier, "_classify_tx", lambda self, w, t, *a, **kw: [] if t in self.hide else classify(self, w, t, *a, **kw))
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed" and open_state(flow)[1] == "failed"
    assert "再执行一次 verify-chain" in flow.cash["note"] and flow.cmd("export") == 4
    assert flow.one("SELECT cash_open_at FROM build_state"), "要记下是哪几处"
    assert flow.verify() == 0 and open_state(flow)[1] is None and flow.integrity["complete"]
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE kind = 'FILL'") == 6 and flow.cmd("export") == 0


def test_an_old_failed_check_that_names_no_place_can_be_settled(flow, ex):
    """1.0.0 的核对没有通过，说不出在哪里；现在什么都说得清，只是每笔都付佣金、多到看不完。原来升级之后永远停在 failed。"""
    flow.settings("chain:\n  cash_check: {max_locate_full: 30}\n")
    ex.deposit(T0 + 10, 100_000)
    app_wallet(ex, 45, ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000)
    refreshed_at(ex, NOW - 3600)
    flow.load()
    with duckdb.connect(str(flow.data / "pm_data.duckdb")) as con:
        con.execute("DROP TABLE build_state")
    (flow.data / "reports" / ex.wallet / "cash_check.json").write_text(json.dumps({"status": "failed", "window": None, "points": 2, "findings": [
        {"category": "unexplained", "amount": "5", "ts": None, "tx_hash": None, "note": "最后一组活动之后链上余额变了，但找不到对应的转账"}]}))
    assert flow.cmd("build", "--offline") == 4 and open_state(flow)[1] == "failed" and flow.cmd("export") == 4
    assert flow.verify() == 0, flow.cash["findings_by_category"]
    assert flow.cash["status"] == "not_applicable" and open_state(flow)[1] is None and flow.cmd("export") == 0


@pytest.mark.parametrize("fee", ["-0.5", "-0.03"])
def test_a_place_with_too_many_commissions_to_list_can_be_settled(flow, ex, fee):
    """钱包后来才用第三方应用，那时的核对没有做完，记下的是很长的一段；第二天佣金更多，改为抽样：那一段里佣金多到看不完、或者每处都很小，
    照样抽样看，不能把“没有全部定位”当成又一处说不清的。"""
    flow.settings("chain:\n  cash_check: {max_locate_full: 30}\n")
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, 90, c, start, fee, step=200)
    refreshed_at(ex, NOW - 3600)
    flow.load()
    with duckdb.connect(str(flow.data / "pm_data.duckdb")) as con:
        con.execute("UPDATE build_state SET cash_open = 'failed', cash_open_from = 0, cash_open_at = ?", [json.dumps([[start - 100, start + 200 * 80]])])
    assert flow.verify() == 0, (flow.cash["findings_by_category"], [f for f in flow.cash["findings"] if f["category"] == "unexplained"])
    assert flow.cash["status"] == "not_applicable" and open_state(flow)[1] is None and flow.cmd("export") == 0


def odd_transfer(ex: FakeExchange, t: int) -> None:
    """t 之后有 20 USDC 说不清：接口没有列出的代币转入，随后卖掉。"""
    m = ex.market(2, "btc-updown-15m-1780001100")
    ex.token_transfer_in(t + 100, m, 0, 20)
    ex.token_transfer_in(t + 102, m, 1, 20)
    ex.trade(t + 130, m, 0, "SELL", 20, "0.7")
    ex.trade(t + 136, m, 1, "SELL", 20, "0.35")


@pytest.mark.parametrize("k", [2, 21])
def test_a_new_place_is_noted_beside_an_old_failure_without_one(flow, ex, k):
    """1.0.0 的核对没有通过、说不出在哪里；升级之后抽样抽到了一处说不清的 20 USDC。那一处原来没有记下来：隔天抽样的位置变了，没有抽到
    它，就写成“完整”、照常导出。"""
    c, _ = with_an_app(ex, k)
    flow.load()
    with duckdb.connect(str(flow.data / "pm_data.duckdb")) as con:
        con.execute("DROP TABLE build_state")
    (flow.data / "reports" / ex.wallet / "cash_check.json").write_text(json.dumps({"status": "failed", "window": None, "points": 2, "findings": [
        {"category": "unexplained", "amount": "5", "ts": None, "tx_hash": None, "note": "差额超过 20 处，没有全部定位"}]}))
    assert flow.cmd("build", "--offline") == 4
    failed = False
    for d in range(5):
        code = flow.verify()
        failed = failed or flow.cash["status"] == "failed"
        if failed:
            assert code == 4 and open_state(flow)[1] == "failed" and flow.cmd("export") == 4, (d, flow.cash["status"], flow.integrity["status_text"])
            assert flow.one("SELECT cash_open_at FROM build_state"), "要记下是哪一处"
        for i in range(17):
            t = flow.now + 1000 + 400 * i
            ex.trade(t, c, 0, "BUY", 10, "0.5")
            ex.hidden_transfer(t + 20, D("-0.5"))
        flow.now += DAY
        refreshed_at(ex, flow.now - 3600)
        flow.load()
    assert failed


def test_a_long_place_does_not_hide_the_one_after_it(flow, ex):
    """记着两处：前面是很长的一段，佣金多到看不完；后面才是真正说不清的 20 USDC。原来几处合在一起看，前面那段用完了名额，后面那处没有
    看，却算看过、还清了。"""
    flow.settings("chain:\n  cash_check: {max_locate_full: 30}\n")
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, 90, c, start, step=200)
    odd_transfer(ex, start + 200 * 86)
    refreshed_at(ex, NOW - 3600)
    flow.load()
    with duckdb.connect(str(flow.data / "pm_data.duckdb")) as con:
        con.execute("UPDATE build_state SET cash_open = 'failed', cash_open_from = 0, cash_open_at = ?", [json.dumps(
            [[start - 100, start + 200 * 80], [start + 200 * 86, start + 200 * 86 + 130]])])
    assert flow.verify() == 4 and flow.cash["status"] == "failed" and open_state(flow)[1] == "failed" and flow.cmd("export") == 4


@pytest.mark.parametrize("n,after", [(18, 1), (60, 1), (60, 3), (200, 1)])
def test_what_the_official_count_does_not_cover_is_looked_at_one_by_one(flow, ex, n, after):
    """只抽样的钱包，官方统计截止之后漏了一笔卖出，后面还有列出的成交：笔数和份额都看不出来，抽样抽不到就写着“完整”，盈亏错几百。
    官方笔数管不到的这一段，要逐处看。"""
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, n, c, start)
    end = start + n * 400
    tx = lose(ex, ex.trade(end + 600, c, 0, "SELL", 10 * n, "0.2"))
    app_wallet(ex, after, c, end + 1000)
    refreshed_at(ex, end)
    flow.load()
    assert flow.verify() == 0 and flow.cash["status"] == "not_applicable", flow.integrity["problems"]
    assert flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE tx_hash = ?", tx) == 2 * n
    assert flow.one("SELECT SUM(total_pnl_fifo) FROM pnl_decomposition") == 2 * n - 5 * n + 5 * after       # 买入价 0.5，赢的一侧
    assert flow.integrity["status_text"] == "完整" and not flow.integrity["problems"] and flow.cmd("export") == 0


@pytest.mark.parametrize("n,i", [(60, 7), (60, 30), (60, 51), (120, 100)])
def test_a_missed_fill_is_looked_for_where_the_official_count_runs_ahead(flow, ex, n, i):
    """只抽样的钱包，中间漏了一笔买入而抽样没有抽到：每次抽的位置都一样，重复执行多少次都停在“数据不完整”。官方每日的累计笔数说得出
    是哪一天开始少的，就去那一天逐处看。"""
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, n, c, start)
    tx = lose(ex, ex.trade(start + 400 * i + 100, c, 0, "BUY", 60, "0.5"))
    refreshed_at(ex, NOW - 3600)
    assert flow.load() == 4
    assert flow.verify() == 0 and flow.cash["status"] == "not_applicable" and flow.integrity["complete"], flow.integrity["problems"]
    assert flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE tx_hash = ?", tx) == -30 and flow.cmd("export") == 0


@pytest.mark.parametrize("limit", [400, 30])
def test_a_window_has_no_count_to_rely_on(flow, ex, limit):
    """时间窗口没有官方笔数可比：佣金处处都有的钱包，也要逐处看。多到看不完的（limit），写明只抽了样、漏掉的不一定抽得到。"""
    flow.settings(f"chain:\n  cash_check: {{max_locate_full: {limit}}}\n")
    c = ex.market(5, "btc-updown-15m-1780005000")
    ex.deposit(T0 + 10, 100_000)
    start = NOW - 2 * DAY
    app_wallet(ex, 60, c, start)
    tx = lose(ex, ex.trade(start + 60 * 400 + 600, c, 0, "SELL", 600, "0.2"))
    app_wallet(ex, 2, c, start + 60 * 400 + 1000)
    refreshed_at(ex, NOW - 3600)
    flow.load("--since", day(NOW - 5 * DAY))
    assert flow.verify() == 0 and flow.integrity["status"] == "window"
    if limit == 400:
        assert flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE tx_hash = ?", tx) == 120
        assert flow.integrity["status_text"] == "仅时间窗口" and not flow.integrity["problems"]
    else:
        assert "抽样" in flow.integrity["status_text"] and any("只抽" in p for p in flow.integrity["problems"]), flow.integrity["problems"]


def test_what_is_looked_at_one_by_one_cannot_cancel_out(flow, ex):
    """官方统计截止之后漏了一笔卖出，得 10 USDC，正好等于前后 20 笔佣金的合计：对半找的时候两边抵消，那一半就不再往下看，仍写“完整”。
    这一段不长，每一组活动都要看。"""
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, 60, c, start)
    end = start + 60 * 400
    refreshed_at(ex, end + 50)
    app_wallet(ex, 40, c, end + 400)
    tx = lose(ex, ex.trade(end + 400 + 7 * 400 + 200, c, 0, "SELL", 100, "0.1"))
    flow.load()
    assert flow.verify() == 0 and flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE tx_hash = ?", tx) == 10
    assert flow.one("SELECT SUM(total_pnl_fifo) FROM pnl_decomposition") == 410


def test_places_with_few_commissions_each_are_counted_together(flow, ex):
    """记着三处“散在很多处”的小额差额，每处只找得到两笔佣金；付给的是同一个应用，三处合起来就认得出。分开看之后不能因此永远停在 failed。"""
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    for i in range(500):
        ex.trade(start + 400 * i, c, 0, "BUY", 2, "0.5")
        if i % 10 == 5:
            ex.hidden_transfer(start + 400 * i + 20, D("-0.012"))
    app_wallet(ex, 60, c, start + 400 * 500 + 1000)
    refreshed_at(ex, NOW - 3600)
    flow.load()
    with duckdb.connect(str(flow.data / "pm_data.duckdb")) as con:
        con.execute("UPDATE build_state SET cash_open = 'failed', cash_open_from = 0, cash_open_at = ?", [json.dumps(
            [[start + 400 * a, start + 400 * (a + 80)] for a in (0, 150, 300)])])
    assert flow.verify() == 0 and flow.cash["status"] == "not_applicable" and open_state(flow)[1] is None, flow.cash["findings_by_category"]


def test_a_sampled_wallet_says_when_the_end_was_only_sampled(flow, ex):
    """官方统计截止之后的佣金多到看不完：漏没漏说不准，结论里要写明。"""
    flow.settings("chain:\n  cash_check: {max_locate_full: 30}\n")
    ex.deposit(T0 + 10, 100_000)
    c, start = ex.market(5, "btc-updown-15m-1780005000"), T0 + 5000
    app_wallet(ex, 90, c, start)
    refreshed_at(ex, start + 400 * 20)
    flow.load()
    flow.verify()
    assert "抽样" in flow.integrity["status_text"] and any("只抽" in p for p in flow.integrity["problems"]), flow.integrity["problems"]


# ============================================================================ 时间窗口
def test_a_full_history_pass_is_not_a_check_of_the_window(flow, ex, monkeypatch):
    """全历史核对通过；隔天查出 300 USDC 说不清，写进库之后、写文件之前被杀；改看时间窗口，账本的内容没有变。原来把旧的“通过”当成窗口已经
    核对过，照常导出。"""
    small(ex)
    flow.load()
    assert flow.verify() == 0
    real = ChainVerifier._classify_tx
    ex.hidden_transfer(T0 + 5000, D(-300))
    with monkeypatch.context() as m:
        m.setattr(ChainVerifier, "_classify_tx", lambda self, *a, **kw: [
            {**f, "category": "unexplained", "_rows": []} for f in real(self, *a, **kw)])
        kill = Kill(monkeypatch, report, "write_json", 1)
        flow.verify()
        assert kill.done and flow.cash["status"] == "passed" and open_state(flow)[1:] == ("failed", 0)
        assert flow.load("--since", day(T0 - DAY), "--force") == 4 and not flow.integrity["complete"], flow.integrity["status_text"]
        assert flow.cmd("export") == 4


def test_a_check_broken_off_earlier_does_not_block_a_window(flow, ex, monkeypatch):
    """只用回执确定了手续费，核对开始之前被杀；之后只看最近几天，节点又给不出历史余额。从没见过说不清的差额：窗口的数据可以用。原来
    每次都说“还没有核对完，再执行一次”，怎么执行都一样。"""
    unknown_fee_fill(ex)
    ex.trade(NOW - 3 * DAY, ex.market(9, "btc-updown-15m-1780009000"), 0, "BUY", 10, "0.5")
    fails_after(ex, 0, ("eth_call",))
    flow.load()
    kill = Kill(monkeypatch, ChainVerifier, "cash_check")
    flow.verify()
    assert kill.done and open_state(flow)[1:] == ("checking", 0)
    flow.load("--since", day(NOW - 5 * DAY), "--force")
    flow.verify()
    assert flow.cash["status"] == "unavailable" and flow.integrity["status"] == "window", flow.integrity["problems"]
    assert flow.cmd("export") == 0 and open_state(flow)[1] is None


@pytest.mark.parametrize("then", ["all", "window"])
def test_fetching_another_range_means_building_again(flow, ex, then):
    """拉取的范围变了、忘了构建就导出。原来窗口的账会去掉“仅时间窗口”的标记，被当成全部历史（反过来也一样）；直接核对还会把窗口以前的活动
    都说成接口漏掉的。"""
    small(ex)
    c = ex.market(9, "btc-updown-15m-1780009000")
    ex.trade(NOW - 3 * DAY, c, 0, "BUY", 10, "0.5")
    ex.trade(NOW - 2 * DAY, c, 0, "SELL", 10, "0.6")
    first, second = (("--since", day(NOW - 5 * DAY)), ("--since", "all"))[::1 if then == "all" else -1]
    flow.load(*first)
    assert flow.verify() == 0 and flow.cmd("export") == 0
    scope = flow.data / "export" / ex.wallet / "SCOPE.txt"
    assert scope.exists() is (then == "all")
    assert flow.cmd("fetch", *second, "--force") == 0
    assert flow.cmd("export") == 4 and flow.cmd("reconcile", "--offline") == 4 and scope.exists() is (then == "all")
    assert flow.verify() == 0 and flow.cash["status"] == "passed", flow.cash["findings"]
    assert flow.cmd("export") == 0 and scope.exists() is (then == "window")


def test_another_start_of_the_window_is_named(flow, ex, capsys):
    """窗口换成另一个起点：提示里写出前后两个起点。原来写“按时间窗口构建的，改成了时间窗口”，看不出改了什么。"""
    small(ex)
    ex.trade(NOW - 2 * DAY, ex.market(9, "btc-updown-15m-1780009000"), 0, "BUY", 10, "0.5")
    was, now = day(NOW - 5 * DAY), day(NOW - 8 * DAY)
    flow.load("--since", was)
    flow.verify()
    assert flow.cmd("fetch", "--since", now, "--force") == 0
    capsys.readouterr()
    assert flow.cmd("export") == 4
    said = "".join(capsys.readouterr())
    assert f"从 {was}" in said and f"改成了从 {now}" in said, said


def test_new_data_is_built_before_it_is_checked(flow, ex):
    """拉来了新的成交、没有构建就核对：先构建。原来把接口已经列出的都报成“接口没有、从回执补回”。"""
    c = small(ex)
    flow.load()
    assert flow.verify() == 0
    flow.now = NOW + DAY
    for i in range(3):
        ex.trade(NOW + 1000 + 100 * i, c, 0, "SELL", 10, "0.6")
    refreshed_at(ex, flow.now - 3600)
    assert flow.cmd("fetch") == 0
    assert flow.verify() == 0 and flow.cash["status"] == "passed" and flow.cash["findings"] == []
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events") == 0


def test_two_wallets_are_judged_by_the_counts_alone(flow, ex):
    """名下有两个钱包的账户，这一版不做现金余额核对。漏掉的一笔在已知空洞里、已经补回，笔数和份额都与官方相等：与没有漏过的账户同一个
    标准，不能让它永远给不出盈亏。"""
    lost_in_a_known_gap(flow, ex, unexplained=False)
    m = ex.market(30, "btc-updown-15m-1780030000")
    ex.trade(T0 + 9000, m, 0, "BUY", 10, "0.5")
    for row in ex.activity + ex.trades:
        if row["condition_id"] == m:
            row["proxy_wallet"] = "0x" + "b2" * 20
    refreshed_at(ex, NOW - 3600)
    assert flow.load() == 4
    flow.verify()
    assert flow.integrity["complete"] and flow.integrity["counts"]["result"] == "equal", flow.integrity["problems"]
    assert open_state(flow)[1] is None and flow.cmd("export") == 0 and flow.integrity["cash_check"]["status"] == "unavailable"

"""现金余额核对的结论不会被“没有做成”冲掉。

核对过、结论是有说不清的差额的钱包，后来节点限流、隔天又有新成交、核对到一半断了——都没有把那笔差额说清楚，报告不能变成“完整”、
照常导出盈亏。只有再核对一次、真的有了着落，才算数。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import httpx
import pytest

from pm_data import cli
from pm_data.clean import iso
from tests.fixtures.fakeapi import NOW, T0, FakeExchange
from tests.fixtures.flow import Flow
from tests.test_integrity_r7 import lose, refreshed_at, sets_in_and_a_lost_sale
from tests.test_screening import BASE, DAY, tf_wallet, unknown_fee_fill
from tests.test_screening_review import pm  # noqa: F401
from tests.test_truth import NODES, small


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


def fails_after(ex: FakeExchange, n: int, methods: tuple[str, ...] = ()) -> list[str]:
    """节点答完 n 次请求之后开始限流，一直不恢复（methods：只有这几种请求）。返回答过的请求，用来数次数；清空它就恢复。"""
    real, asked = ex._rpc, []

    def rpc(host, body):
        if not methods or body["method"] in methods:
            asked.append(body["method"])
            if len(asked) > n:
                return httpx.Response(429, json={"error": "rate limited"})
        return real(host, body)
    ex._rpc = rpc
    return asked


def refused(flow: Flow) -> None:
    """读账本的命令都不给出结果，再构建一次也一样。"""
    assert not flow.integrity["complete"], flow.integrity["status_text"]
    for cmd in (("export",), ("reconcile", "--offline"), ("build", "--offline"), ("export",)):
        assert flow.cmd(*cmd) == 4, cmd
    assert not (flow.data / "export").exists()


@pytest.mark.parametrize("again", ["verify-chain", "run"])
def test_a_failed_check_is_not_forgotten_when_the_nodes_are_down(flow, ex, again):
    """第一次核对：补回漏掉的一笔，另有 20 USDC 说不清，不给盈亏。节点限流时再执行一次：这次没有核对成，那 20 USDC 还是说不清。
    笔数这时与官方相等，原来就写成了“完整”。"""
    sets_in_and_a_lost_sale(ex)
    assert flow.load() == 4 and flow.verify() == 4 and flow.cash["status"] == "failed"
    ex.rpc_fail_hosts = set(NODES)
    assert flow.cmd(again, "--sample", "0") in (3, 4)
    assert flow.cash["status"] == "unavailable" and flow.integrity["counts"]["result"] == "equal"
    assert any("上一次" in p and "差额" in p for p in flow.integrity["problems"]), flow.integrity["problems"]
    refused(flow)
    ex.rpc_fail_hosts = set()
    assert flow.verify() == 4 and flow.cash["status"] == "failed"


def test_a_failed_check_still_counts_after_new_trades_are_fetched(flow, ex):
    """核对没有通过，隔天钱包又做了一个回合：账本变了，旧的核对结论说明不了现在的账，但说不清的差额也没有因此消失。"""
    sets_in_and_a_lost_sale(ex)
    assert flow.load() == 4 and flow.verify() == 4
    c = ex.market(9, "btc-updown-15m-1780009000")
    flow.now = NOW + DAY
    ex.trade(NOW + 3600, c, 0, "BUY", 10, "0.5")
    refreshed_at(ex, flow.now)
    assert flow.load() == 4 and flow.integrity["counts"]["result"] == "equal"
    refused(flow)


def test_the_nodes_fail_after_the_missed_fill_was_restored(flow, ex):
    """第一遍核对找到漏掉的一笔、补进了账本，第二遍时节点开始限流：补回之后笔数相等，但还有没有别的差额，没有人看过。"""
    sets_in_and_a_lost_sale(ex)
    asked = fails_after(ex, 10 ** 9)
    assert flow.load() == 4 and flow.verify() == 4
    total = len(asked)
    seen = set()
    for n in range(total - 1, 0, -max(1, total // 12)):
        ex.__dict__.pop("_rpc", None)
        fails_after(ex, n)
        for path in ("pm_data.duckdb", "pm_data.duckdb.wal"):
            (flow.data / path).unlink(missing_ok=True)
        assert flow.load() == 4
        code = flow.verify()
        seen.add((flow.cash["status"], flow.integrity["counts"]["result"]))
        assert code in (3, 4) and not flow.integrity["complete"], (n, code, flow.integrity["status_text"])
    assert ("unavailable", "equal") in seen, seen                       # 确实遇到过“补回了、没核对完”的那一段
    refused(flow)


def test_once_everything_is_explained_nothing_is_owed(flow, ex):
    """只漏了一笔的钱包：核对途中节点限流，恢复之后再核对一次就通过，以后照常构建和导出，节点再不可用也不受影响。"""
    c = small(ex)
    lose(ex, ex.trade(T0 + 300, c, 0, "SELL", 40, "0.2"))
    asked = fails_after(ex, 10 ** 9)
    assert flow.load() == 4 and flow.verify() == 0
    assert flow.cmd("build", "--offline") == 0 and flow.cmd("export") == 0 and len(asked) > 0
    ex.rpc_fail_hosts = set(NODES)
    assert flow.verify() == 3 and flow.integrity["complete"] and flow.cmd("export") == 0


def test_a_fee_settled_by_receipt_owes_nothing_when_the_balance_cannot_be_read(flow, ex):
    """只缺手续费、已经用回执确定了的钱包，查不到历史余额（免费节点常见）时照常给出盈亏：笔数、份额、手续费都齐了，没有欠着什么。"""
    unknown_fee_fill(ex)
    fails_after(ex, 0, ("eth_call",))
    assert flow.load() == 4 and flow.verify() == 3
    assert flow.cash["status"] == "unavailable" and flow.integrity["complete"], flow.integrity["problems"]
    assert flow.cmd("build", "--offline") == 0


def test_a_wallet_the_official_count_is_behind_on_is_checked_again_after_new_data(flow, ex):
    """官方少记了成交的钱包，核对通过之后接口又漏了一笔：笔数照样“多于官方”，上一次的“通过”说明不了后来的这一段。"""
    c = small(ex)
    for i in range(8):
        ex.trade(T0 + 1000 + 100 * i, c, 0, "BUY", 5, "0.5")
    real, count = ex.user_stats, [5]

    def stats():
        st = real()
        st["all_time_pnl"]["trade_count"] = count[0]
        return st
    ex.user_stats = stats
    assert flow.load() == 4 and flow.verify() == 0 and flow.integrity["status"] == "official_undercount"
    assert flow.cmd("build", "--offline") == 0                          # 没有拉过新数据：照旧
    lost = lose(ex, ex.trade(NOW + 3600, c, 0, "SELL", 100, "0.1"))
    count[0], flow.now = 6, NOW + 6 * 3600
    assert flow.load() == 4 and flow.integrity["status"] == "pending_cash_check", flow.integrity["status_text"]
    refused(flow)
    assert flow.verify() == 0 and flow.one("SELECT COUNT(*) FROM ledger_full WHERE tx_hash = ?", lost) == 1


# ============================================================================ 筛选
def lost_and_unexplained() -> FakeExchange:
    """盈利达标的 5 分钟钱包：漏了一笔（补得回来），另有从别处成套转入的 20 份（现金有解释不了的差额）。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10)
    m = ex.market(70, f"btc-updown-5m-{BASE + DAY + 7200}")
    ex.trade(BASE + DAY + 7210, m, 0, "BUY", 100, "0.5")
    lose(ex, ex.trade(BASE + DAY + 7300, m, 0, "SELL", 100, "0.5"))
    m = ex.market(71, f"btc-updown-5m-{BASE + DAY + 9000}")
    for outcome in (0, 1):
        ex.token_transfer_in(BASE + DAY + 9010 + 2 * outcome, m, outcome, 20)
    ex.merge(BASE + DAY + 9100, m, 20)
    return ex


def test_screening_does_not_select_a_wallet_whose_check_broke_off(pm):                          # noqa: F811
    """节点正常时这个钱包转人工。核对做到不同的地方开始限流，都不能变成“入选、数据完整”；节点恢复后续跑，结论与没有出过错的一样。"""
    ex = lost_and_unexplained()
    asked = fails_after(ex, 10 ** 9)
    whole = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert whole["status"] == "needs_review" and whole["reason_codes"] == ["data_incomplete"], whole
    total = len(asked)
    for n in (total * 5 // 10, total * 7 // 10, total * 85 // 100, total - 2):
        ex = lost_and_unexplained()
        fails_after(ex, n)
        res = pm(ex, [ex.wallet], "--preset", "crypto5m")
        r = res.results[ex.wallet]
        assert r["status"] == "needs_review" and r["integrity_status"] != "complete", (n, total, r)
        again = pm(lost_and_unexplained(), [], "--resume", res.out_dir.name, "--redo-review", data=res.data).results[ex.wallet]
        assert (again["status"], again["reason_codes"]) == (whole["status"], whole["reason_codes"]), (n, again)


def test_screening_again_in_the_same_folder_remembers_the_open_difference(pm):                 # noqa: F811
    """隔天在同一个数据目录里重新筛（不是续跑）：上一次说不清的差额还在，要重新核对，不能因为笔数相等就入选。"""
    ex = lost_and_unexplained()
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    assert res.results[ex.wallet]["status"] == "needs_review"
    tf_wallet(ex, [6000] * 2, base=NOW // DAY * DAY + DAY // 2, first_market=90)
    again = pm(ex, [ex.wallet], "--preset", "crypto5m", data=res.data, now=NOW + DAY).results[ex.wallet]
    assert again["status"] == "needs_review" and again["reason_codes"] == ["data_incomplete"], again


def test_screening_judges_by_the_data_it_has_after_a_broken_check(pm):                          # noqa: F811
    """核对先剔除了重复列出的一行、重新构建，接着查日志时节点报错：判定和说明都要用剔除之后的完整性结论。原来用剔除之前的，说明里还写着
    “有两个出块时刻，还没有用链上回执判断”，而那一行已经不在账里了。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    made = tf_wallet(ex, [10000] * 10)
    sells = [r["transaction_hash"] for r in ex.trades if r["side"] == "SELL"]
    sold = sorted(set(sells), key=sells.index)
    lose(ex, sold[2])                                                    # 漏了一笔，正好在已知的空洞里
    at = next(r["timestamp"] for r in ex.trades if r["transaction_hash"] == sold[2])
    ex.relist(sold[3], next(r["timestamp"] for r in ex.trades if r["transaction_hash"] == sold[3]) + 2)
    real = ex.user_stats

    def stats():                                                         # 官方统计比数据流早：笔数能直接比；真实的成交是 50 笔
        st = real()
        st["all_time_pnl"].update(timestamp=NOW - 3600, source_block=ex.block(NOW - 3600), trade_count=50)
        return st
    ex.user_stats = stats
    block = ex.block(at)
    gap = (f"chain:\n  api_gaps:\n    - {{name: t, start: '{iso(at - 60)}', end: '{iso(at + 60)}', from_block: {block - 5}, "
           f"to_block: {block + 5}, exchange: ctf_exchange_v2, topic: order_filled_v2}}\n")
    fails_after(ex, 0, ("eth_getLogs",))
    r = pm(ex, [ex.wallet], "--preset", "crypto5m", overrides=gap).results[ex.wallet]
    assert made and r["status"] == "needs_review" and "chain_check_unavailable" in r["reason_codes"], r
    assert "还没有用链上回执判断" not in r["reason_detail"] and "链上核对改过账，之后还没有核对完" in r["reason_detail"], r


def test_an_account_with_two_wallets_is_not_told_the_nodes_are_down(pm):                       # noqa: F811
    """名下有两个钱包的账户，这一版不做现金余额核对，与节点无关：说清楚是为什么、怎样才能下结论，不要让人去换节点。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    markets = tf_wallet(ex, [6000] * 10)
    for row in ex.activity + ex.trades:                                  # 一个市场是用名下另一个钱包做的
        if row["condition_id"] == markets[0]:
            row["proxy_wallet"] = "0x" + "b2" * 20
    ex.trade(NOW - 300, markets[1], 0, "BUY", 1, "0.5")                  # 还在交易：官方的笔数比数据流新
    refreshed_at(ex, NOW - 60)
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["chain_check_unavailable"], r
    assert "名下有多个钱包" in r["reason_detail"] and "--resume" in r["reason_detail"] and "节点不可用" not in r["reason_detail"], r


def test_a_doubled_trade_that_is_not_on_chain_is_left_to_a_person(pm):                         # noqa: F811
    """一笔交易在接口里列在两个时刻，而链上根本没有：节点是好的，重算多少次都一样，不要叫人重算。"""
    from tests.test_screening import LARGE
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    markets = tf_wallet(ex, [6000] * 10)
    ex.stats_trade_count = LARGE
    row = next(r for r in ex.trades if r["condition_id"] == markets[3] and r["side"] == "BUY")
    ex.relist(row["transaction_hash"], row["timestamp"] + 2)
    ex.chain.pop(row["transaction_hash"])
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "needs_review" and r["stage"] == "window", r
    assert "要人工看" in r["reason_detail"] and "--redo-review" not in r["reason_detail"], r["reason_detail"]


def test_a_receipt_is_stored_together_with_its_transfers(flow, ex, monkeypatch):
    """回执存下之后不会再解码：正要存它的转账时被杀，不能只留下回执，否则那几行转账以后再也不会有。"""
    from pm_data.storage import Storage
    from tests.test_integrity_r7 import Kill
    c = small(ex)
    lose(ex, ex.trade(T0 + 300, c, 0, "SELL", 40, "0.2"))
    assert flow.load() == 4
    kill = Kill(monkeypatch, Storage, "insert_rows", when=lambda storage, table, *a: table == "chain_erc20_transfers")
    assert flow.verify() == 130 and kill.done
    assert flow.one("SELECT COUNT(*) FROM raw_rpc_receipts") == 0
    assert flow.verify() == 0
    orphans = "SELECT COUNT(*) FROM raw_rpc_receipts r WHERE NOT EXISTS (SELECT 1 FROM chain_erc20_transfers t WHERE t.tx_hash = r.tx_hash)"
    assert flow.one("SELECT COUNT(*) FROM raw_rpc_receipts") > 0 and flow.one(orphans) == 0


def test_a_config_key_that_does_nothing_is_mentioned(flow, ex, capsys):
    small(ex)
    flow.settings("sreen: {min_profit: 1}\n")
    capsys.readouterr()
    assert flow.cmd("fetch") == 0
    assert "sreen" in capsys.readouterr().out


def test_building_a_wallet_cleaned_up_after_screening_keeps_its_summary(pm, capsys):            # noqa: F811
    """筛选算完就清掉明细，只留汇总。这时执行 build 没有可以构建的，不能把汇总冲成 0。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10)
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    path = res.data / "reports" / ex.wallet / "wallet_summary.json"
    kept = path.read_bytes()
    for more in ([], ["--offline"]):
        capsys.readouterr()
        assert cli.main(["--data-dir", str(res.data), "-q", "build", ex.wallet, *more]) == 4
        assert f"pm-data run {ex.wallet}" in capsys.readouterr().out and path.read_bytes() == kept
    assert D("60000") == D(str(res.results[ex.wallet]["net_profit_realized_usdc"]))

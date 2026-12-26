"""链上核对和对账里“相等”“通过”“达标”这几个词的守门测试。

每一条都摆出一种真的不相等（或者根本没有核对）的情形，要求报告照实说。这里的判断少了一半，程序不会报错，用的人只会看到一个错误的“通过”。
SYNTHETIC TEST FIXTURE（钱包、节点和金额都是编造的）。"""
from __future__ import annotations

import json
from decimal import Decimal as D

import httpx
import pytest

from pm_data import chain_recover as cr
from pm_data import cli
from pm_data.build.ledger import build_ledger
from pm_data.build.trades import build_fact_trades
from pm_data.collectors.logscan import LogScanner
from pm_data.reconcile import reconcile_wallet
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import ETHERSCAN_KEY, NOW, T0, FakeExchange
from tests.test_chain_recover import check, cli_env, rc_cfg, recover, small_wallet
from tests.test_logscan import HOST_A, HOST_B, LO, NODE_A, NODE_B, Hooked, busy_wallet, expected, rpc_error, scan_cfg, stored
from tests.test_pnl_recon import items, markets, official_as_of, out_dir
from tests.test_recon_r3 import NOT_CHECKED, UNEXPLAINED, failing_positions, ledger_until, stats_over
from tests.test_recon_r4 import v1_wallet
from tests.test_recon_r7 import HUMAN, by_tx, fee_wallet
from tests.test_reconcile_reasons import CUT, busy_after_the_cutoff, pipeline

UNLISTED = {"chain.recover.reward_senders": {"0x" + "9" * 40: "REWARD"}}
SECOND = "0x" + "a2" * 20                                # 同一个账户名下的另一个钱包


def logs_of(ex: FakeExchange, tx: str) -> list[tuple[str, int]]:
    """这笔交易里提到钱包的日志。假交易所按“现金转账、份额转账、成交”的顺序写。"""
    return [(tx, int(lg["logIndex"], 16)) for lg in ex.wallet_logs() if lg["transactionHash"] == tx]


def second_wallet(ex: FakeExchange) -> str:
    """接口把同一个账户名下另一个钱包的充值也列了出来：那笔交易与正在核对的地址无关，它的链上记录里没有。"""
    tx = ex.deposit(T0 + 5, 30)
    ex.activity[-1]["proxy_wallet"] = SECOND
    del ex.chain[tx]
    return tx


def ledger_since(e, wallet: str, start: int) -> None:
    """接口账本只拉 start 之后的，再构建。"""
    e.data.fetch_wallet(wallet, start, end=NOW, parallel=1)
    e.gamma.markets_by_conditions(list(e.ex.markets))
    build_fact_trades(e.storage, e.cfg, wallet, "t1")
    build_ledger(e.storage, e.cfg, wallet, "t1")


# ------------------------------------------------------------------ 与接口账本逐交易对照
def test_a_trade_with_one_share_more_on_chain_is_not_equal(cfg, ex):
    """同一笔买入，两边都是付 2 USDC，链上到手 5 份，接口却只记了 4 份。只比现金的话，报告会写“现金和份额全部相等”，持仓少了 1 份没人知道。"""
    small_wallet(ex)
    m = ex.market(3, "sol-updown-5m-1780009000", prices=("1", "0"))
    tx = ex.trade(T0 + 3000, m, 0, "BUY", 5, "0.4", role="maker")
    for row in (r for feed in (ex.activity, ex.trades) for r in feed if r["transaction_hash"] == tx):
        row.update(size=4.0, price=0.5)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    api, row = check(res, "chain_vs_api"), by_tx(out_dir(e, ex))[tx]
    assert (row["cash_equal"], row["shares_equal"], row["max_share_diff"]) == ("true", "false", "1.000000"), row
    assert (api["status"], api["mismatch"], res["exit_code"]) == ("failed", 1, 4), api["detail"]
    assert e.storage.one("SELECT recon_status FROM fact_trades WHERE tx_hash = ?", [tx]) == "mismatch_amount"
    e.storage.close()


@pytest.mark.parametrize("kind", ["只有时间窗口", "几个钱包合在一起"])
def test_a_ledger_that_covers_something_else_is_not_compared(cfg, ex, kind):
    """账本只拉了一段时间，或者把账户名下几个钱包合在了一起：它与这一个地址的全部链上记录本来就对不齐。照样去比，就会把好好的交易说成
    “接口漏掉”“链上没有”，还会写进成交表的核对状态。没有对照过，差额也就不能写成已经找到原因。"""
    s = small_wallet(ex)
    if kind == "几个钱包合在一起":
        second_wallet(ex)
    e = make_env(rc_cfg(cfg, **UNLISTED), ex)
    if kind == "只有时间窗口":
        ledger_since(e, ex.wallet, T0 + 25)                   # 充值和两笔买入在窗口之前
    else:
        run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    api, d = check(res, "chain_vs_api"), out_dir(e, ex)
    assert api["status"] == "not_checked" and api["detail"].startswith("没有做"), api["detail"]
    assert ("时间窗口" if kind == "只有时间窗口" else "多个钱包") in api["detail"], api["detail"]
    assert by_tx(d) == {} and e.storage.count("chain_tx_checks", "query_wallet = ?", [ex.wallet]) == 0
    if kind == "几个钱包合在一起":                            # 链上把返佣记成了充值，账本记成返佣：没有逐笔对照，说不出原因
        row = items(d)["返佣和奖励"]
        assert row["status"] == UNEXPLAINED and "逐交易对照没有做" in row["reason"] and s["tx"]["reward"] in row["reason"], row
    e.storage.close()


def test_a_deposit_that_only_the_ledger_has_is_not_a_matter_of_labels(cfg, ex):
    """接口列了一笔 30 的充值，链上根本没有。充值合计差 30，不能写成“归类不同”：两边归类再怎么不同，钱也不会多出来。"""
    small_wallet(ex)
    tx = ex.deposit(T0 + 5, 30)
    del ex.chain[tx]
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["充值合计"]
    assert check(res, "chain_vs_api")["api_only"] == 1 and D(row["ledger"]) - D(row["chain"]) == 30, row
    assert row["status"] == UNEXPLAINED and "归类不同" not in row["reason"] and tx in row["reason"], row
    e.storage.close()


# ------------------------------------------------------------------ 两个来源逐交易比对（--source both）
@pytest.mark.parametrize("lost", ["份额", "现金", "整笔", "第二个节点"])
def test_two_sources_that_disagree_never_pass(monkeypatch, cfg, ex, lost):
    """日志扫描丢了一条份额转账、一条现金转账或者整笔充值，区块浏览器那边是全的：同一笔交易两边的净额不同，或者只有一边有，都是“未通过”。
    两个来源相同、第二个节点却比扫描少一条日志时，同样不能写通过。"""
    monkeypatch.setenv("ETHERSCAN_API_KEY", ETHERSCAN_KEY)
    s = small_wallet(ex)
    tx = s["tx"]["deposit" if lost == "整笔" else "buy"]
    gone = {logs_of(ex, tx)[1 if lost == "份额" else 0]}        # 充值只有一条日志：丢了它就是丢了整笔
    ex.drop_logs = {h: gone for h in ((HOST_B,) if lost == "第二个节点" else (HOST_A, HOST_B))}
    e = make_env(rc_cfg(cfg, **{"chain.etherscan.block_span": 2_000_000, "chain.logs_scan.cross_check_windows": 1000}), ex)
    res = recover(e, ex.wallet, source="both")
    cc = check(res, "cross_check")
    src = cc["sources"]
    seen = ([x["tx_hash"] for x in src["mismatch"]], [x["tx_hash"] for x in src["only_explorer_nonzero"]], src["only_scan_nonzero"])
    assert seen == {"整笔": ([], [tx], []), "第二个节点": ([], [], [])}.get(lost, ([tx], [], [])), cc["detail"]
    assert ("日志集合与扫描结果相同" in cc["detail"]) is (lost != "第二个节点"), cc["detail"]
    assert (cc["status"], cc["detail"][:3], res["exit_code"]) == ("failed", "未通过", 4), cc["detail"]
    e.storage.close()


# ------------------------------------------------------------------ 内容指纹
@pytest.mark.parametrize("more", [False, True])
@pytest.mark.parametrize("name", ["raw_chain_events.jsonl", "polymarket_trades_full.csv"])
def test_the_fingerprint_compares_both_files(cfg, ex, name, more):
    """重跑一次，两个输出文件各自都要与上一次相同：原始日志里多出一笔早先的授权，成交表一个字也不会变；配置里的交易所地址改错了，原始日志
    不变，成交表的手续费却全没了。只看其中一个，另一个变了也会写“完全相同”。more：链上又往后走了，只比上一次的那一段。"""
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    first = recover(e, ex.wallet, to_block=ex.block(T0 + 5000))
    assert check(first, "fingerprint")["compared_with_previous"] is False and first["exit_code"] == 0
    raw = name.startswith("raw")
    if raw:
        ex.approval(T0 + 100)
    else:
        e.cfg = rc_cfg(cfg, **{"chain.contracts.ctf_exchange_v2": "0x" + "d4" * 20})
    if more:
        ex.deposit(T0 + 6000, 7)
    res = recover(e, ex.wallet, to_block=ex.block(T0 + (9000 if more else 5000)), force=raw)
    fp = check(res, "fingerprint")
    assert fp["status"] == "failed" and f"，{name} 的内容与上一次不同" in fp["detail"], fp["detail"]      # 只点名变了的那一个
    assert fp["compared_with_previous"] is True and res["exit_code"] == 4
    e.storage.close()


# ------------------------------------------------------------------ 重建自检
@pytest.mark.parametrize("wrong", ["负持仓", "重复行"])
def test_the_self_check_names_what_is_wrong_with_the_rebuilt_table(monkeypatch, cfg, ex, wrong):
    """从钱包的中途开始扫，卖出的份额没有来源；或者成交表里同一笔交易的同一个代币写了两行。盈亏都是错的，自检不能写“没有重复行，没有负持仓”。"""
    small_wallet(ex)
    if wrong == "重复行":
        real = cr.build_rows
        monkeypatch.setattr(cr, "build_rows", lambda *a: (lambda rows: rows + [dict(rows[-1])])(real(*a)))
    e = make_env(rc_cfg(cfg), ex)
    own = check(recover(e, ex.wallet, from_block=ex.block(T0 + 25) if wrong == "负持仓" else None), "self_check")
    assert own["status"] == "failed" and len(own["problems"]) == 1, own
    assert ("多于账上的份额" if wrong == "负持仓" else "1 行重复") in own["detail"], own["detail"]
    e.storage.close()


# ------------------------------------------------------------------ 真实盈亏核对：原因要站得住
@pytest.mark.parametrize("compared", [True, False])
def test_rewards_that_do_not_match_have_no_reason_just_because_the_official_agrees_with_the_ledger(cfg, ex, compared):
    """官方截止之前的一笔返佣，链上收到 2，接口和官方都记 1.5；截止之后的一笔反过来少 0.5，算到最后两边的合计恰好相等。官方与接口账本一致，
    说明不了链上为什么多 0.5：那笔交易两边不相等（compared=False：账户名下还有别的钱包，根本没有逐笔对照过），不能写成已解释。"""
    s = small_wallet(ex)
    ex.chain[s["tx"]["reward"]]["cash"] = D(2)
    ex.chain[ex.reward(T0 + 6000, "1.5")]["cash"] = D(1)
    if not compared:
        second_wallet(ex)
    official_as_of(ex, T0 + 5000)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it, api = items(out_dir(e, ex)), check(res, "chain_vs_api")
    assert (api["status"], api["mismatch"]) == (("failed", 2) if compared else ("not_checked", 0)), api["detail"]
    row = it["返佣和奖励"]
    assert (D(row["chain"]), D(row["ledger"]), D(row["official_api"]), D(row["diff"])) == (3, 3, D("1.5"), D("0.5")), row
    assert row["status"] == UNEXPLAINED and "官方与接口账本一致" not in row["reason"], row
    assert it["其中吃单返佣"]["status"] == UNEXPLAINED and "已经核对" not in it["其中吃单返佣"]["reason"], it["其中吃单返佣"]
    assert res["exit_code"] == 4
    e.storage.close()


def test_without_a_ledger_an_official_fee_below_ours_is_not_an_old_contract_fee(cfg, ex):
    """没有接口账本，新合约上实付手续费 4，官方只有 1。旧合约的手续费只会让官方比链上多，不会让它少，这 3 USDC 没有原因。"""
    fee_wallet(ex, "-1")
    e = make_env(rc_cfg(cfg), ex)
    recover(e, ex.wallet)
    row = items(out_dir(e, ex))["手续费"]
    assert (D(row["chain"]), D(row["official_api"]), row["status"]) == (4, 1, UNEXPLAINED) and "没有找到原因" in row["reason"], row
    e.storage.close()


def test_a_late_deposit_does_not_cover_for_a_ledger_row_without_a_transaction(cfg, ex):
    """接口账本截止之后链上又充了 7；账本里另有一行 3 的充值没有交易哈希，链上也找不到。两边差 4，而说得出来的只有 7：对不上就是没有找到，
    不能拿那笔 7 当整个差额的原因。"""
    small_wallet(ex)
    ex._act(T0 + 5, "DEPOSIT", "", size=3.0, usdc_size=3.0)
    ex.deposit(T0 + 5000, 7)
    e = make_env(rc_cfg(cfg), ex)
    ledger_until(e, ex.wallet, T0 + 4000)
    recover(e, ex.wallet)
    row = items(out_dir(e, ex))["充值合计"]
    assert D(row["chain"]) - D(row["ledger"]) == 4, row
    assert row["status"] == UNEXPLAINED and "找不到造成这笔差额的交易" in row["reason"], row
    e.storage.close()


def test_a_tiny_profit_difference_is_not_put_down_to_decimals_while_a_transaction_differs(cfg, ex):
    """旧合约的一笔卖出，手续费与费率表差一个最小单位（0.0001），已实现盈亏跟着差 0.0001；同时有一笔充值两边差 5。报告不能写“逐交易对照里每一
    笔都算相等”。"""
    v1_wallet(ex, net="5.9137")
    ex.deposit(1770681600 + 2, 100, api_amount=95)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    api = check(recover(e, ex.wallet, from_block=80_000_000), "chain_vs_api")
    row = items(out_dir(e, ex))["已实现盈亏"]
    assert (api["mismatch"], api["fee_step"]) == (1, 1) and D(row["chain"]) - D(row["ledger"]) == D("0.0001"), row
    assert row["status"] == UNEXPLAINED and "每一笔都算相等" not in row["reason"], row
    e.storage.close()


def test_the_official_market_record_is_not_blamed_while_the_balance_does_not_add_up(cfg, ex):
    """两个节点都漏了提现那条日志，链上余额恒等式不成立；有个清仓的市场与官方差 0.5。自己的日志都不全，不能说是官方的逐市场记录不符。"""
    s = small_wallet(ex)
    gone = set(logs_of(ex, s["tx"]["withdraw"]))
    ex.drop_logs = {HOST_A: gone, HOST_B: gone}
    token = ex.tokens(s["m1"])[0]
    right = next(D(str(p["total_pnl"])) for p in ex.official_positions() if p["token_id"] == token)
    ex.official_overrides[token] = right + D("0.5")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    rows = markets(out_dir(e, ex))
    assert check(res, "balance_identity")["status"] == "failed" and len(rows) == 1 and D(rows[0]["diff"]) == D("-0.5"), rows
    assert rows[0]["status"] == UNEXPLAINED and "余额恒等式没有成立" in rows[0]["reason"], rows[0]
    e.storage.close()


def test_a_total_that_cannot_be_traced_to_markets_was_not_checked(cfg, ex):
    """官方的逐市场记录一条也没有取到，总盈亏差 0.5。逐市场对比没有做，报告不能写“逐市场相比……其余市场只有小数位的舍入”。"""
    small_wallet(ex)
    whole = ex.user_stats()["all_time_pnl"]
    stats_over(ex, **{k: whole[k] + 0.5 for k in ("position_pnl", "realized_pnl", "trade_pnl", "economic_pnl")})
    e = make_env(rc_cfg(cfg), ex)
    failing_positions(e, "OPEN", "CLOSED")
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["成交盈亏合计"]
    assert row["status"] == NOT_CHECKED and "差额定位不到市场" in row["reason"] and "其余市场" not in row["reason"], row
    assert res["exit_code"] == 3, res["reconciliation"]["summary"]                # 重新执行就能补上，不是要人复核的差异
    e.storage.close()


# ------------------------------------------------------------------ 成交笔数对官方
def test_a_trade_in_the_very_block_the_official_figures_end_at_is_counted(cfg, ex):
    """官方统计“算到区块 N”包含区块 N。最后一笔成交恰好就在那个区块里：少数它，对得上的笔数就成了“官方多记了一笔”。"""
    small_wallet(ex)
    official_as_of(ex, T0 + 50)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    tc = check(recover(e, ex.wallet), "trade_count")
    assert tc["official_source_block"] == ex.block(T0 + 50) and tc["official"] == 4
    assert (tc["status"], tc["own_order_fills_at_cutoff"]) == ("passed", 4), tc["detail"]
    e.storage.close()


def test_a_repeated_old_contract_row_carries_the_fee_that_was_paid(monkeypatch, capsys, tmp_path):
    """接口把旧合约上的一笔卖出列了两遍，官方也算了两遍，手续费多的是实付的 0.0864。日志里写的 0.1 是退还之前的数：拿它去比
    就差 0.0136，好好的原因变成“没有找到原因”。"""
    ex, ts = FakeExchange(), 1770681600
    v1_wallet(ex)
    tx = next(r["transaction_hash"] for r in ex.trades if r["side"] == "SELL")
    whole = ex.user_stats()["all_time_pnl"]
    ex.relist(tx, ts + 77)
    stats_over(ex, trade_count=3, volume=whole["volume"] + 10, volume_usdc=whole["volume_usdc"] + 6, fees_paid=-0.1728,
               trade_pnl=whole["trade_pnl"] + 0.0864)
    nodes = [{"url": NODE_A, "max_span": 10_000_000}, {"url": NODE_B, "max_span": 100}]
    base = cli_env(monkeypatch, tmp_path, ex, logs_scan={"nodes": nodes, "start_block": 80_000_000, "confirmations": 0})
    assert cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"]) == 4
    capsys.readouterr()
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    tc, row = check(json.loads((d / "chain_recovery.json").read_text(encoding="utf-8")), "trade_count"), items(d)["手续费"]
    assert (tc["known"], tc["repeats"]["fees"]) == ("official_counts_repeats", "0.086400"), tc
    assert row["status"] == HUMAN and "重复" in row["reason"] and "没有找到原因" not in row["reason"], row


# ------------------------------------------------------------------ 日志扫描与交叉核对
def test_an_empty_window_nobody_could_check_is_not_a_pass(cfg, ex):
    """抽了 6 个本地没有日志的窗口去问第二个节点，有一个它答不了。漏掉的日志恰恰会藏在这种窗口里：没查成就是“没有核对”，不是通过。"""
    busy_wallet(ex)
    hi, broken = ex.block(T0 + 12000), []

    def hook(host, body):
        if host == HOST_B and body["method"] == "eth_getLogs":
            f = body["params"][0]
            if [int(f["fromBlock"], 16), int(f["toBlock"], 16)] in broken:
                return rpc_error(-32601, "historical state is not available")
        return None
    e = make_env(scan_cfg(cfg), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    whole = sc.verify_coverage(ex.wallet, LO, hi)
    assert whole["status"] == "passed" and whole["empty_windows"] == 6
    broken.append(max(whole["checked_empty_windows"]))                       # 在最早一条日志之后，不影响那一项
    assert broken[0][0] > whole["first_log"]["local"]
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert res["windows"] == whole["windows"] and res["first_log"]["status"] == "passed" and res["empty_windows"] == 5
    assert (res["status"], res["unavailable"]) == ("not_checked", True) and "还有 1 个没有第二个可用的节点" in res["note"], res["note"]
    e.storage.close()


def test_a_log_undone_by_a_reorg_is_not_a_missing_log(cfg, ex):
    """链重组撤销了一条日志，两个节点都还列着它（标了 removed）。本地没有存是对的，交叉核对不能说“扫描漏了”，更不能为它把断点退回去。"""
    c = busy_wallet(ex)
    tx = ex.trade(T0 + 5000, c, 0, "BUY", 3, "0.5", role="maker")
    ex.removed_logs = {logs_of(ex, tx)[-1]}
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 1000}), ex)
    hi = ex.block(T0 + 12000)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex) - ex.removed_logs
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert (res["status"], res["diffs"], res["rolled_back_to"]) == ("passed", [], None), res["note"]
    e.storage.close()


def test_blocks_a_node_has_not_confirmed_yet_are_left_to_another_node(cfg, ex):
    """第一个节点刚出到终点，减去 64 个确认还差一截：没有确认的区块可能被重组撤销，不能向它要，更不能算“扫过了”。由已经走得更远的节点来扫。"""
    busy_wallet(ex)
    hi, asked = ex.block(T0 + 12000), []

    def hook(host, body):
        if body["method"] == "eth_blockNumber":
            head = hi + (10 if host == HOST_A else 1000)
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(head)})
        if body["method"] == "eth_getLogs" and host == HOST_A:
            asked.append(tuple(int(body["params"][0][k], 16) for k in ("fromBlock", "toBlock")))
            assert len(asked) < 50, "一直在问同一个还没有确认到终点的节点"
        return None
    e = make_env(scan_cfg(cfg, span_a=100, span_b=4000, **{"chain.logs_scan.confirmations": 64}), Hooked(ex, hook))
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, hi - 99, hi)
    assert asked == [] and res["hosts"] == [HOST_B], (asked, res)
    e.storage.close()


def test_a_start_beyond_a_gap_begins_a_new_range(cfg, ex):
    """扫过开头一小段之后，用的人把起点写到很后面：中间那一段没有扫过。不能接着上次的断点把它也扫一遍，也不能把两段记成连着的一整段。"""
    busy_wallet(ex)
    e = make_env(scan_cfg(cfg), ex)
    sc, far = LogScanner(e.cfg, e.chain, e.storage), LO + 4000
    sc.scan(ex.wallet, LO, LO + 500)
    ex.getlogs_calls.clear()
    res = sc.scan(ex.wallet, far, far + 500)
    assert {(lo, hi) for _, lo, hi, _ in ex.getlogs_calls} == {(far, far + 500)} and res["resumed"] is False, ex.getlogs_calls
    assert sc.covered(ex.wallet) == (far, far + 500)
    sc.scan(ex.wallet, LO, far + 500)                          # 之后要全部的：跳过的那一段补扫，一条不少
    assert stored(e, ex.wallet) == {(lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex.wallet_logs()
                                    if int(lg["blockNumber"], 16) <= far + 500}
    e.storage.close()


# ------------------------------------------------------------------ 与官方逐市场对账
def winners(ex: FakeExchange, n: int, off: dict[int, str]) -> None:
    """n 个市场各以 0.4 买 10 份、赢了，我方每个 +6；off：第几个市场，官方比我方多多少。"""
    ex.deposit(T0 + 1, 5000)
    for i in range(n):
        c = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", prices=("1", "0"))
        ex.trade(T0 + 300 + i, c, 0, "BUY", 10, "0.4")
        ex.official_overrides[ex.tokens(c)[0]] = D(6) + D(off.get(i, 0))


@pytest.mark.parametrize("off, passed", [({0: "0.5"}, True), ({0: "0.8", 1: "0.8"}, False)])
def test_a_small_wallet_is_judged_by_the_amount_not_the_percentage(cfg, ex, off, passed):
    """官方盈亏只有十几 USDC 的钱包，差 0.5 就是 4%：按百分比判会把几乎所有小钱包写成“未达标”。标准是相差不超过 1 USDC。"""
    winners(ex, 2, off)
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet)
    assert abs(rep["all"]["error_pct"]) > 1 and rep["by_reason"] == ({"ok": 1, "rounding": 1} if passed else {"rounding": 2}), rep
    assert (rep["verdict"], rep["passed"]) == (("达标", True) if passed else ("未达标", False)), rep["why_all"]
    assert passed or (len(rep["why_all"]) == 1 and "相差 ≤ 1 USDC" in rep["why_all"][0]), rep["why_all"]
    e.storage.close()


@pytest.mark.parametrize("off, limit", [({0: "3", 1: "-3", 2: "3", 3: "-3"}, "≤ 1 USDC"), ({0: "30", 1: "-30"}, "≤ 5 USDC")])
def test_offsetting_market_differences_do_not_make_a_match(cfg, ex, off, limit):
    """50 个市场，总额与官方分毫不差：其中 4 个各差 3，或者 2 个各差 30，正负恰好抵消。两条占比的标准各管一种，少了哪条都会写成“达标”。"""
    winners(ex, 50, off)
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet)
    assert rep["all"]["diff_total"] == 0 and rep["all"]["markets"] == 50 and rep["by_reason"]["unexplained"] == len(off)
    assert (rep["verdict"], rep["passed"]) == ("未达标", False)
    assert len(rep["why_all"]) == 1 and f"差额 {limit} 的市场占比" in rep["why_all"][0], rep["why_all"]
    e.storage.close()


def test_a_market_where_we_differ_from_the_chain_still_counts(cfg, ex):
    """两个市场都与官方差 6：一个是官方记错了，另一个是我方的账本与链上回执不同（接口记付了 4，链上付了 10）。我方自己的错不能与官方的错一起
    单独列出、不计入对账，否则结论会是“官方记录有误”、算通过。"""
    winners(ex, 1, {0: "-6"})
    ours = ex.market(2, "btc-updown-5m-1780000500", prices=("1", "0"))
    ex.trade(T0 + 320, ours, 0, "BUY", 10, "0.4", chain_cash=10)
    ex.official_overrides[ex.tokens(ours)[0]] = D(0)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    rows = {r["condition_id"]: r for r in e.storage.dicts("SELECT * FROM reconciliation")}
    assert rep["by_reason"] == {"official_error": 1, "ours_differs_from_chain": 1}, rows
    assert rows[ours]["in_scope"] and rep["in_scope"]["markets"] == 1 and "链上现金合计 -10" in rows[ours]["detail"], rows[ours]
    assert (rep["verdict"], rep["passed"]) == ("未达标", False), rep["why_in_scope"]
    e.storage.close()


def test_newer_official_records_are_not_all_called_official_errors(cfg, ex):
    """两个市场对不上：一个是官方真的记错了，另一个只是账本截止之后又有成交。结论写“官方记录有误”，就把后一个也怪到了官方头上。"""
    busy_after_the_cutoff(ex, 1, wrong=True)
    e = make_env(cfg, ex)
    v = pipeline(e, ex.wallet, CUT)
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    assert (rep["official_errors"], rep["official_newer"], rep["passed"]) == (1, 1, True), rep["by_reason"]
    assert rep["verdict"] == "达标（不计已单独列出的市场）"
    e.storage.close()

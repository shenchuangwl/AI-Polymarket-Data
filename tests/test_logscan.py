"""按钱包地址扫描日志（链上重建的 STEP 1，免密钥来源）：完整、分段、跨度减半、换节点、断点续传、交叉核对。
SYNTHETIC TEST FIXTURE（节点地址是编造的）。"""
from __future__ import annotations

import pytest

from pm_data.collectors.chain import NodeFailure, pad_topic
from pm_data.collectors.logscan import LogScanner
from tests.conftest import make_env
from tests.fixtures.fakeapi import BLOCK0, T0, FakeExchange

NODE_A, NODE_B = "https://node-a.invalid", "https://node-b.invalid"
HOST_A, HOST_B = "node-a.invalid", "node-b.invalid"
LO = BLOCK0 - 100


def scan_cfg(cfg, span_a: int = 4000, span_b: int = 100, **over):
    return cfg.with_overrides({"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": span_a},
                                                         {"url": NODE_B, "max_span": span_b}],
                               "chain.logs_scan.start_block": LO, **over})


def busy_wallet(ex: FakeExchange) -> str:
    """各种活动各来一点：充值、买、卖、挂单成交、拆分、合并、赎回、返佣、提现，以及接口看不到的几种交易。"""
    c = ex.market(1, "btc-updown-5m-1780000200")
    ex.approval(T0)
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.trade(T0 + 400, c, 1, "BUY", 4, "0.4", role="maker")
    ex.trade(T0 + 900, c, 0, "SELL", 4, "0.7", usdc="2.75")
    ex.split(T0 + 1500, c, 5)
    ex.merge(T0 + 2100, c, 2)
    ex.hidden_transfer(T0 + 2600, 30)
    ex.redeem(T0 + 9000, c, 0, 9, 9, burn_other=7)
    ex.redeem_nothing(T0 + 9100, c)
    ex.reward(T0 + 9500, 1.5)
    ex.withdraw(T0 + 9900, 50)
    return c


def stored(e, wallet: str) -> set[tuple[str, int]]:
    return {(r[0], r[1]) for r in e.storage.rows("SELECT tx_hash, log_index FROM chain_logs WHERE wallet = ?",
                                                 [wallet])}


def expected(ex: FakeExchange) -> set[tuple[str, int]]:
    return {(lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex.wallet_logs()}


def ok_ranges(ex: FakeExchange, pos: int, host: str | None = None) -> list[tuple[int, int]]:
    """某个主题位置上成功的查询范围（失败的请求不算）。"""
    out = []
    for h, lo, hi, topics in ex.getlogs_calls:
        if len(topics) == pos + 1 and (host is None or h == host):
            if not (h in ex.log_span_limit and hi - lo + 1 > ex.log_span_limit[h]) and h not in ex.getlogs_fail_hosts:
                out.append((lo, hi))
    return out


def test_three_topic_positions_collect_every_log_that_names_the_wallet(cfg, ex):
    busy_wallet(ex)
    e = make_env(scan_cfg(cfg), ex)
    hi = ex.block(T0 + 12000)
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex) and len(expected(ex)) >= 25
    assert res["logs"] == len(expected(ex)) and res["txs"] == len(ex.chain)
    # 筛选条件只有“这个位置等于钱包地址”：不限定合约，不限定事件
    filters = [p[0] for m, p in ex.rpc_calls if m == "eth_getLogs"]
    assert filters and all("address" not in f for f in filters)
    for f in filters:
        assert f["topics"][-1] == pad_topic(ex.wallet) and all(t is None for t in f["topics"][:-1])
    assert {len(f["topics"]) - 1 for f in filters} == {1, 2, 3}
    # 每个位置的查询范围首尾相接，正好盖住 [LO, hi]
    for pos in (1, 2, 3):
        rs = ok_ranges(ex, pos)
        assert rs[0][0] == LO and rs[-1][1] == hi and all(b[0] == a[1] + 1 for a, b in zip(rs, rs[1:]))
        assert max(b - a + 1 for a, b in rs) <= 4000 and len(rs) >= 2
    row = e.storage.dicts("SELECT * FROM chain_logs WHERE wallet = ? ORDER BY block_number, log_index LIMIT 1",
                          [ex.wallet])[0]
    assert row["source_host"] == HOST_A and row["block_ts"] == T0 and row["topic0"].startswith("0x")
    assert row["tx_index"] == 0 and row["removed"] is False
    e.storage.close()


def test_span_is_halved_when_the_node_rejects_the_range(cfg, ex):
    busy_wallet(ex)
    ex.log_span_limit = {HOST_A: 1000}                        # 配置写的是 4000，节点实际只接受 1000
    e = make_env(scan_cfg(cfg), ex)
    hi = ex.block(T0 + 12000)
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex)
    rejected = [(lo, b) for h, lo, b, _ in ex.getlogs_calls if b - lo + 1 > 1000]
    assert [b - a + 1 for a, b in rejected] == [4000, 2000]   # 减半两次之后不再试更大的跨度
    assert all(h == HOST_A for h, *_ in ex.getlogs_calls) and res["failed_requests"] == 2
    e.storage.close()


def test_next_node_takes_over_when_the_first_fails_even_for_one_block(cfg, ex):
    busy_wallet(ex)
    ex.getlogs_fail_hosts = {HOST_A}
    e = make_env(scan_cfg(cfg, span_a=4), ex)
    hi = LO + 700
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    want = {(lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex.wallet_logs()
            if LO <= int(lg["blockNumber"], 16) <= hi}
    assert stored(e, ex.wallet) == want and want
    tried_a = [b - lo + 1 for h, lo, b, _ in ex.getlogs_calls if h == HOST_A]
    assert tried_a == [4, 2, 1]                               # 减到 1 仍失败才换节点，之后不再回头试它
    assert {r[0] for r in e.storage.rows("SELECT DISTINCT source_host FROM chain_logs")} == {HOST_B}
    assert res["hosts"] == [HOST_B] and max(b - a + 1 for a, b in ok_ranges(ex, 1, HOST_B)) <= 100
    e.storage.close()


def test_all_nodes_failing_raises_and_keeps_progress_then_resumes_without_gaps_or_repeats(cfg, ex):
    busy_wallet(ex)
    e = make_env(scan_cfg(cfg, span_a=1500, span_b=100), ex)
    hi = ex.block(T0 + 12000)
    ex.getlogs_fail_after = 4                                 # 成功 4 段之后所有节点都报错
    with pytest.raises(NodeFailure):
        LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    state = dict(e.storage.rows("SELECT topic_pos, scanned_to_block FROM chain_scan_state WHERE wallet = ? AND "
                                "source = 'rpc-logs'", [ex.wallet]))
    assert state[1] == LO + 4 * 1500 - 1 and state.get(2) is None      # 进度保留在已经成功的那一段
    partial = stored(e, ex.wallet)
    assert partial and partial < expected(ex)
    first_run = list(ex.getlogs_calls)
    ex.getlogs_fail_after = None
    ex.getlogs_calls.clear()
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex)               # 不遗漏
    assert e.storage.count("chain_logs", "wallet = ?", [ex.wallet]) == len(expected(ex))      # 不重复
    assert min(lo for _, lo, _, t in ex.getlogs_calls if len(t) == 2) == LO + 4 * 1500        # 位置 1 接着扫
    assert res["resumed"] is True and len(first_run) > 4
    # 同样的范围再执行一次：一个请求都不用发；范围变大只扫新增的区块
    ex.getlogs_calls.clear()
    LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert ex.getlogs_calls == []
    LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi + 300)
    assert {(lo, b) for _, lo, b, _ in ex.getlogs_calls} == {(hi + 1, hi + 300)} and len(ex.getlogs_calls) == 3
    # --force：从头重扫
    ex.getlogs_calls.clear()
    LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi + 300, force=True)
    assert min(lo for _, lo, _, _ in ex.getlogs_calls) == LO and stored(e, ex.wallet) == expected(ex)
    e.storage.close()


def test_removed_logs_are_not_stored_and_foreign_logs_are_rejected(cfg, ex):
    busy_wallet(ex)
    gone = next(iter(sorted(expected(ex))))
    ex.removed_logs = {gone}
    e = make_env(scan_cfg(cfg), ex)
    LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, ex.block(T0 + 12000))
    assert stored(e, ex.wallet) == expected(ex) - {gone}
    e.storage.close()


def test_cross_check_passes_when_the_second_node_agrees(cfg, ex):
    busy_wallet(ex)
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 3}), ex)
    hi = ex.block(T0 + 12000)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    ex.getlogs_calls.clear()
    res = sc.cross_check(ex.wallet, LO, hi)
    assert res["status"] == "passed" and res["windows"] == 3 and res["node"] == HOST_B and not res["diffs"]
    assert all(h == HOST_B and b - lo + 1 <= 100 for h, lo, b, _ in ex.getlogs_calls) and len(ex.getlogs_calls) == 9
    again = sc.cross_check(ex.wallet, LO, hi)                 # 固定种子：每次抽到的窗口相同
    assert again["checked_windows"] == res["checked_windows"]
    e.storage.close()


def test_cross_check_fails_when_the_second_node_returns_one_log_fewer(cfg, ex):
    busy_wallet(ex)
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 1000}), ex)      # 有日志的区块全部核对
    hi = ex.block(T0 + 12000)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    victim = sorted(expected(ex))[5]
    ex.drop_logs = {HOST_B: {victim}}
    res = sc.cross_check(ex.wallet, LO, hi)
    assert res["status"] == "failed" and len(res["diffs"]) == 1
    d = res["diffs"][0]
    assert (d["tx_hash"], d["log_index"]) == victim and d["only_on"] == HOST_A
    e.storage.close()


def test_cross_check_is_not_done_without_a_second_working_node(cfg, ex):
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    e = make_env(scan_cfg(cfg), ex)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    ex.getlogs_fail_hosts = {HOST_B}
    res = sc.cross_check(ex.wallet, LO, hi)
    assert res["status"] == "not_checked" and res["unavailable"] and "没有交叉核对" in res["note"]
    e.storage.close()
    one = cfg.with_overrides({"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 4000}],
                              "chain.logs_scan.start_block": LO})
    ex2 = FakeExchange()
    busy_wallet(ex2)
    e2 = make_env(one, ex2)
    sc2 = LogScanner(e2.cfg, e2.chain, e2.storage)
    sc2.scan(ex2.wallet, LO, hi)
    res2 = sc2.cross_check(ex2.wallet, LO, hi)
    assert res2["status"] == "not_checked" and "只配置了一个" in res2["note"]
    e2.storage.close()


def test_scan_node_address_can_come_from_an_environment_variable(cfg, ex, monkeypatch):
    """自己的节点地址常带密钥，不写进配置文件：节点项写 env，地址从环境变量读；没设置这个变量就跳过这一项。"""
    nodes = [{"env": "POLYGON_RPC_URL", "max_span": 3000}, {"url": NODE_B, "max_span": 100}]
    c = cfg.with_overrides({"chain.logs_scan.nodes": nodes})
    e = make_env(c, ex)
    assert [n["host"] for n in LogScanner(c, e.chain, e.storage).nodes] == [HOST_B]
    monkeypatch.setenv("POLYGON_RPC_URL", "https://my-node.invalid/v2/" + "not-a-real-key")
    sc = LogScanner(c, e.chain, e.storage)
    assert [(n["host"], n["max_span"]) for n in sc.nodes] == [("my-node.invalid", 3000), (HOST_B, 100)]
    busy_wallet(ex)
    sc.scan(ex.wallet, LO, LO + 5000)
    assert {h for h, *_ in ex.getlogs_calls} == {"my-node.invalid"}
    assert {r[0] for r in e.storage.rows("SELECT DISTINCT source_host FROM chain_logs")} == {"my-node.invalid"}
    e.storage.close()


# ============================================================================ 瞬时失败与跨度；单个节点的空结果
import json as _json

import httpx as _httpx


class Hooked:
    """把假交易所包一层：hook(主机, JSON-RPC 请求体) 返回应答就用它，返回 None 就照常交给假交易所。"""

    def __init__(self, ex: FakeExchange, hook):
        self.ex, self.hook = ex, hook

    def handler(self, request):
        if request.method == "POST":
            got = self.hook(request.url.host, _json.loads(request.content))
            if got is not None:
                return got
        return self.ex.handler(request)


def rpc_error(code: int, message: str):
    return _httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": {"code": code, "message": message}})


def test_transient_errors_are_retried_at_the_same_span_and_do_not_shrink_it(cfg, ex):
    """429、5xx 与查询范围无关：按原跨度退避重试，不减半。修复前开头 3 次 429 就把跨度永久砍到八分之一，
    本来 3 次请求扫完的范围要发 30 次。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    width = hi - LO + 1
    left = {"rpc": 3, "http": 2}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            if left["rpc"] > 0:                                   # 节点用 JSON-RPC 的报错表示限流
                left["rpc"] -= 1
                return rpc_error(429, "rate limited, retry later")
            if left["http"] > 0:                                  # 或者直接回 HTTP 503（客户端自己重试一次仍然是 503）
                left["http"] -= 1
                return _httpx.Response(503, text="service unavailable")
        return None
    # 测试配置里 http.max_retries 是 2；这里连着失败 4 次，所以把瞬时失败的重试次数单独放宽
    e = make_env(scan_cfg(cfg, span_a=width, **{"chain.logs_scan.transient_retries": 5}), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex)
    assert sc._span == [width, 100]                               # 跨度没有变
    assert {p: v["segments"] for p, v in res["positions"].items()} == {1: 1, 2: 1, 3: 1}
    assert res["failed_requests"] == 4 and res["requests"] == 7   # 3 次 429、1 次 503（两次尝试算一次请求），成功 3 次
    assert all(b - a + 1 == width for h, a, b, _ in ex.getlogs_calls if h == HOST_A) and res["hosts"] == [HOST_A]
    e.storage.close()


def test_node_that_keeps_failing_transiently_is_abandoned_and_the_next_one_takes_over(cfg, ex):
    """一直限流的节点：按原跨度重试用完之后，减半只试一次，仍然不行就换下一个节点。"""
    busy_wallet(ex)
    tried = []

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            f = body["params"][0]
            tried.append(int(f["toBlock"], 16) - int(f["fromBlock"], 16) + 1)
            return rpc_error(-32005, "Too Many Requests")
        return None
    e = make_env(scan_cfg(cfg, span_a=400), Hooked(ex, hook))
    hi = LO + 700
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, hi)
    assert tried == [400] * (1 + sc.transient_retries) + [200]    # 原跨度的重试用完，减半只试了一次
    assert sc.transient_retries == e.cfg.get("http.max_retries") and res["hosts"] == [HOST_B] and sc._dead == {0}
    want = {(lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex.wallet_logs()
            if LO <= int(lg["blockNumber"], 16) <= hi}
    assert stored(e, ex.wallet) == want
    e.storage.close()


def test_span_grows_back_after_eight_successful_segments_up_to_the_configured_maximum(cfg, ex):
    """结果太多、查询超时造成的减半不是永久的：连续成功 8 段之后翻倍，最多回到配置的 max_span。"""
    busy_wallet(ex)
    left = {"n": 2}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs" and left["n"] > 0:
            left["n"] -= 1
            return rpc_error(-32005, "query returned more than 10000 results")
        return None
    e = make_env(scan_cfg(cfg, span_a=4000), Hooked(ex, hook))
    assert e.cfg.get("chain.logs_scan.span_grow_after") == 8
    hi = LO + 60000 - 1
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    widths = [b - a + 1 for h, a, b, t in ex.getlogs_calls if h == HOST_A and len(t) == 2]      # 主题位置 1（成功的）
    # 4000、2000 被拒之后用 1000；成功 8 段翻到 2000，再成功 8 段回到 4000，之后不超过 4000
    assert widths[:8] == [1000] * 8 and widths[8:16] == [2000] * 8 and set(widths[16:-1]) == {4000}
    assert sc._span[0] == 4000 and stored(e, ex.wallet) == expected(ex)
    e.storage.close()


def drop_before(ex: FakeExchange, host: str, cut: int):
    """这个节点对早于 cut 的区块不报错，只是不给日志（例如裁剪了历史回执的节点）。"""
    def hook(h, body):
        if h == host and body["method"] == "eth_getLogs":
            res = [lg for lg in ex._get_logs(h, body["params"][0]) if int(lg["blockNumber"], 16) >= cut]
            return _httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": res})
        return None
    return Hooked(ex, hook)


def test_first_log_check_catches_a_node_that_silently_returns_nothing_for_early_blocks(cfg, ex):
    """节点对早期区块只返回空列表。有日志的窗口两边一致，以前的交叉核对因此“通过”。
    现在另外比较两个节点上“提到钱包的最早一条日志”：第二个节点更早，就是本地漏了。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    cut = ex.block(T0 + 5000)
    e = make_env(scan_cfg(cfg), drop_before(ex, HOST_A, cut))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) < expected(ex)
    assert sc.cross_check(ex.wallet, LO, hi)["status"] == "passed"           # 只看有日志的窗口，发现不了
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert res["status"] == "failed" and res["first_log"]["status"] == "failed"
    assert res["first_log"]["local"] == ex.block(T0 + 9000) and res["first_log"]["other"] == ex.block(T0)
    assert all(d["only_on"] == HOST_B for d in res["diffs"]) and res["diffs"]
    # 出问题的这一段不留在“已扫过”的状态里：断点回退到第二个节点最早那条日志之前，下一次不带 --force 也会重扫
    assert res["rolled_back_to"] == ex.block(T0) - 1 and "回退" in res["note"] and "--force" not in res["note"]
    state = e.storage.rows("SELECT DISTINCT scanned_to_block FROM chain_scan_state WHERE wallet = ?", [ex.wallet])
    assert state == [(ex.block(T0) - 1,)]
    e.client.close()
    e2 = make_env(scan_cfg(cfg), ex, storage=e.storage)           # 节点恢复正常（或换了节点）之后再执行
    sc2 = LogScanner(e2.cfg, e2.chain, e2.storage)
    again = sc2.scan(ex.wallet, LO, hi)
    assert again["resumed"] is True and stored(e2, ex.wallet) == expected(ex)
    assert sc2.verify_coverage(ex.wallet, LO, hi)["status"] == "passed"
    e.storage.close()


def test_windows_without_local_logs_are_cross_checked_too(cfg, ex):
    """本地没有日志的窗口也抽一些去问第二个节点：它有而本地没有，就是扫描漏了。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    assert cfg.get("chain.logs_scan.cross_check_empty_windows") == 6
    victim = next(tx for tx, r in ex.chain.items() if r["block"] == ex.block(T0 + 2600))     # 这个窗口里只有它
    lost = {(lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex.wallet_logs()
            if lg["transactionHash"] == victim}
    ex.drop_logs = {HOST_A: lost}
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_empty_windows": 1000}), ex)      # 空窗口全部核对
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    assert sc.cross_check(ex.wallet, LO, hi)["status"] == "passed"
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert res["status"] == "failed" and {(d["tx_hash"], d["log_index"]) for d in res["diffs"]} == lost
    assert all(d["only_on"] == HOST_B for d in res["diffs"]) and res["empty_windows"] > 6
    assert res["rolled_back_to"] is not None and res["rolled_back_to"] < ex.block(T0 + 2600)
    e.storage.close()
    # 默认只抽 6 个：都落在没有任何日志的区块里，每个窗口 3 次请求（三个主题位置）
    ex2 = FakeExchange()
    busy_wallet(ex2)
    e2 = make_env(scan_cfg(cfg), ex2)
    sc2 = LogScanner(e2.cfg, e2.chain, e2.storage)
    sc2.scan(ex2.wallet, LO, hi)
    ex2.getlogs_calls.clear()
    ok = sc2.verify_coverage(ex2.wallet, LO, hi)
    assert ok["status"] == "passed" and ok["empty_windows"] == 6 and ok["rolled_back_to"] is None
    assert "本地没有日志的窗口" in ok["note"] and "最早" in ok["note"]
    assert all(h == HOST_B and b - a + 1 <= 100 for h, a, b, _ in ex2.getlogs_calls)
    blocks = {int(lg["blockNumber"], 16) for lg in ex2.wallet_logs()}
    empty = [(a, b) for a, b in ok["checked_empty_windows"]]
    assert len(empty) == 6 and all(not any(a <= x <= b for x in blocks) for a, b in empty)
    assert sc2.verify_coverage(ex2.wallet, LO, hi)["checked_empty_windows"] == ok["checked_empty_windows"]    # 固定种子
    e2.storage.close()


def test_first_log_check_says_so_when_the_second_node_cannot_answer(cfg, ex):
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 0,
                                  "chain.logs_scan.cross_check_empty_windows": 0}), ex)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    ex.getlogs_fail_hosts = {HOST_B}
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert res["status"] == "not_checked" and res["unavailable"] is True
    assert res["first_log"]["status"] == "not_checked" and "最早" in res["note"] and "没有核对" in res["note"]
    e.storage.close()


def test_error_texts_are_classified_by_what_they_say(cfg):
    from pm_data.collectors.logscan import classify_error
    for text, kind in (
            ('node: {"code": 429, "message": "rate limited, retry later"}', "transient"),
            ("node: HTTP 429 after 2 attempts", "transient"), ("node: HTTP 503 after 2 attempts", "transient"),
            ("node: transport error after 2 attempts: ConnectError: all connection attempts failed", "transient"),
            ("node: transport error after 2 attempts: ConnectTimeout: timed out", "transient"),
            ('node: {"code": -32005, "message": "daily request limit exceeded"}', "transient"),
            ('node: {"code": -32602, "message": "block range too large, max 1000"}', "range"),
            ('node: {"code": -32000, "message": "exceed maximum block range: 5000"}', "range"),
            ('node: {"code": -32005, "message": "query returned more than 10000 results"}', "heavy"),
            ('node: {"code": -32000, "message": "Log response size exceeded"}', "heavy"),
            ("node: transport error after 2 attempts: ReadTimeout: timed out", "heavy"),
            ('node: {"code": -32000, "message": "upstream timeout"}', "heavy"),
            ("node: HTTP 504 after 2 attempts", "heavy"),
            ("node: eth_getLogs 没有返回列表", "unknown"),
            ('node: {"code": -32601, "message": "eth_getLogs is not available on this node"}', "unknown")):
        assert classify_error(text) == kind, text


def test_cross_check_queries_survive_a_rate_limited_second_node(cfg, ex):
    """第二个节点偶尔限流：交叉核对的查询按同样的规矩退避重试，不因为一次 429 就把整项记成“没有核对”。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    hits = {"n": 0}

    def hook(host, body):
        if host == HOST_B and body["method"] == "eth_getLogs":
            hits["n"] += 1
            if hits["n"] % 3 == 1:                               # 每三次查询里有一次被限流
                return rpc_error(429, "rate limited, retry later")
        return None
    e = make_env(scan_cfg(cfg), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert res["status"] == "passed" and not res.get("unavailable") and res["empty_windows"] == 6
    assert res["first_log"]["status"] == "passed" and hits["n"] > 20
    e.storage.close()


def test_coverage_check_still_has_a_second_node_when_both_nodes_took_part_in_the_scan(cfg, ex):
    """第一个节点中途被放弃、第二个节点接着扫：两个节点都扫过一部分。空窗口和“最早一条日志”仍然要有节点可问
    （问扫得少的那个），不能因为“每个节点都扫过”就记成没有核对。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    ok = {"n": 0}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            ok["n"] += 1
            if ok["n"] > 4:                                      # 成功 4 段之后这个节点一直报错
                return rpc_error(-32601, "eth_getLogs is not available on this node")
        return None
    e = make_env(scan_cfg(cfg, span_a=1500), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, hi)
    assert res["hosts"] == [HOST_A, HOST_B] and stored(e, ex.wallet) == expected(ex)
    hosts = dict(e.storage.rows("SELECT source_host, COUNT(*) FROM chain_logs GROUP BY 1"))
    assert set(hosts) == {HOST_A, HOST_B}
    e.client.close()
    e2 = make_env(scan_cfg(cfg, span_a=1500), ex, storage=e.storage)       # 之后节点都正常
    sc2 = LogScanner(e2.cfg, e2.chain, e2.storage)
    main = max(hosts, key=hosts.get)
    assert [n["host"] for n in sc2._others(ex.wallet)] == [h for h in (HOST_A, HOST_B) if h != main]   # 只排除扫得最多的
    out = sc2.verify_coverage(ex.wallet, LO, hi)
    assert out["empty_windows"] == 6 and out["first_log"]["status"] == "passed", out["note"]
    assert not out["diffs"] and out["rolled_back_to"] is None
    e.storage.close()

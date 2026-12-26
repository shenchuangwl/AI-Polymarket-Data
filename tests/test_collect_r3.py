"""采集层的回归测试：不悄悄漏数据，不把出错当成“没有数据”；密钥不外泄。
SYNTHETIC TEST FIXTURE（节点地址、密钥、钱包都是编造的；两个公共节点的报错文字照真实应答写）。"""
from __future__ import annotations

import gzip
import json
import logging
import time
from datetime import timedelta
from decimal import Decimal as D

import httpx
import pytest

from pm_data.collectors.chain import NodeFailure
from pm_data.collectors.etherscan import ACTIONS, EtherscanCollector, EtherscanError
from pm_data.collectors.logscan import LogScanner, classify_error
from pm_data.http import ApiClient, HttpError, RawArchive
from pm_data.log import ConsoleFormatter, JsonFormatter
from tests.conftest import make_env
from tests.fixtures.fakeapi import (BLOCK0, DRPC_TOO_WIDE, NOW, T0, TENDERLY_END_ABOVE_HEAD,
                                    TENDERLY_RANGE_ABOVE_HEAD, TENDERLY_TOO_MANY, FakeExchange, PublicNodes, page_at,
                                    rpc_error_reply)
from tests.test_chain_recover import check, rc_cfg, recover, small_wallet
from tests.test_etherscan import calls, es_cfg, expected_rows, key, tokentx_hashes  # noqa: F401
from tests.test_logscan import (HOST_A, HOST_B, NODE_A, NODE_B, Hooked, busy_wallet, expected, rpc_error, scan_cfg,
                                stored)

LO = BLOCK0 - 100


class LogLines(logging.Handler):
    """收下 pm_data 的全部日志行，文件和终端两种格式各一份。"""

    def __init__(self):
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record):
        self.lines += [JsonFormatter().format(record), ConsoleFormatter().format(record)]


@pytest.fixture
def log_lines():
    h, root = LogLines(), logging.getLogger("pm_data")
    level = root.level
    root.addHandler(h)
    root.setLevel("DEBUG")
    yield h.lines
    root.removeHandler(h)
    root.setLevel(level)


# ============================================================================ 密钥：节点地址不进日志、说明、请求记录、归档
KEYED_HOST = "my-node.invalid"
NODE_KEY = "synthetic" + "-node-" + "key-0123456789"          # 编造的


def keyed_scan(cfg, ex, env: str, hook):
    c = cfg.with_overrides({"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 4000}, {"env": env, "max_span": 100}],
                            "chain.logs_scan.start_block": LO, "chain.logs_scan.cross_check_windows": 2,
                            "chain.logs_scan.cross_check_empty_windows": 1})
    return make_env(c, Hooked(ex, hook))


@pytest.mark.parametrize("env", ["POLYGON_RPC_URL", "SECOND_NODE_URL"])
@pytest.mark.parametrize("reply", ["403", "429", "echo", "down"])
def test_a_node_address_from_any_environment_variable_never_leaks(cfg, ex, monkeypatch, log_lines, tmp_path, env, reply):
    """节点地址常把密钥放在路径里，配置允许从任意名字的环境变量读。修复前只有固定几个变量名会被隐去：换个名字，
    地址原样进日志，并经失败文本进交叉核对的说明，再写进 chain_recovery.json 和 reconstruction_notes.md。"""
    monkeypatch.setenv(env, f"https://{KEYED_HOST}/v2/{NODE_KEY}")
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)

    def hook(host, body):
        if host != KEYED_HOST or body["method"] != "eth_getLogs":
            return None
        if reply == "down":
            raise httpx.ConnectError(f"cannot reach https://{KEYED_HOST}/v2/{NODE_KEY}")
        if reply == "echo":                                  # 对方把密钥单独写在报错里
            return rpc_error(-32600, f"project {NODE_KEY} is not allowed to do this")
        return httpx.Response(int(reply), text=f"rejected: /v2/{NODE_KEY}")
    e = keyed_scan(cfg, ex, env, hook)
    e.client.archive = RawArchive(tmp_path / "raw")
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    res = sc.verify_coverage(ex.wallet, LO, hi)              # 第二个节点（地址带密钥）答不出来
    assert res["status"] == "not_checked" and KEYED_HOST in res["note"]
    only = e.cfg.with_overrides({"chain.logs_scan.nodes": [{"env": env, "max_span": 4}]})
    with pytest.raises(NodeFailure) as info:
        LogScanner(only, e.chain, e.storage).scan(ex.wallet, LO, LO + 10, force=True)
    texts = {"note": json.dumps(res, ensure_ascii=False, default=str), "exception": str(info.value),
             "detail": getattr(info.value, "detail", ""), "logs": "\n".join(log_lines),
             "fetch_log": str(e.storage.rows("SELECT * FROM fetch_log")),
             "chain_logs": str(e.storage.rows("SELECT DISTINCT source_host FROM chain_logs"))}
    for f in (tmp_path / "raw").rglob("*.jsonl.gz"):
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            texts[f.name] = fh.read()
    assert log_lines and [k for k, v in texts.items() if NODE_KEY in v] == []
    e.client.close()
    e.storage.close()


def test_the_files_a_recovery_writes_never_contain_the_node_address(cfg, ex, monkeypatch):
    """失败文本进交叉核对的说明，再进 chain_recovery.json 和 reconstruction_notes.md：整条命令写出来的文件都查一遍。"""
    monkeypatch.setenv("SECOND_NODE_URL", f"https://{KEYED_HOST}/v2/{NODE_KEY}")
    small_wallet(ex)
    c = rc_cfg(cfg, **{"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 2000000},
                                                 {"env": "SECOND_NODE_URL", "max_span": 100}]})
    e = make_env(c, Hooked(ex, lambda host, body: httpx.Response(403, text=f"no access: {NODE_KEY}")
                           if host == KEYED_HOST else None))
    res = recover(e, ex.wallet)
    assert check(res, "cross_check")["status"] == "not_checked" and res["exit_code"] == 3
    files = [f for f in (e.cfg.data_dir / "chain_recovery").rglob("*") if f.is_file()]
    assert {"chain_recovery.json", "reconstruction_notes.md"} <= {f.name for f in files}
    assert KEYED_HOST in (files[0].parent / "reconstruction_notes.md").read_text(encoding="utf-8")
    assert [f.name for f in files if NODE_KEY.encode() in f.read_bytes()] == []
    e.client.close()
    e.storage.close()


def test_rpc_requests_are_logged_by_host_name_only(cfg, log_lines):
    """JSON-RPC 请求（POST）的日志、异常里只写主机名：地址写在配置文件里、程序不知道它带着密钥时也一样。"""
    url = f"https://{KEYED_HOST}/v2/{NODE_KEY}"
    replies = iter([httpx.Response(503, text="busy"), httpx.Response(200, text="<html>")])
    c = ApiClient(cfg, transport=httpx.MockTransport(lambda r: next(replies)), sleep=lambda s: None)
    with pytest.raises(HttpError) as info:                   # 先是一次 503（写一条重试日志），再是一次不是 JSON 的应答
        c.request("POST", url, json_body={"method": "eth_chainId"})
    assert KEYED_HOST in str(info.value) and info.value.url == KEYED_HOST
    down = ApiClient(cfg, transport=httpx.MockTransport(lambda r: httpx.Response(400, text="no")), sleep=lambda s: None)
    with pytest.raises(HttpError) as bad:
        down.request("POST", url, json_body={})
    assert str(bad.value) == f"HTTP 400 for {KEYED_HOST}"
    ok, status, err = down.probe(url, method="POST", json_body={})       # doctor 用的探测
    assert (ok, status) == (False, 400)
    assert any(KEYED_HOST in ln for ln in log_lines)
    assert not [t for t in (*log_lines, str(info.value), str(bad.value), err) if NODE_KEY in t]
    # REST 接口的地址是公开的，照旧写全，便于排查
    with pytest.raises(HttpError, match="https://api.example.invalid/v2/status"):
        down.request("GET", "https://api.example.invalid/v2/status")
    c.close()
    down.close()


# ============================================================================ 节点报错：先认限流，再认结果太多，再认范围超限
def test_real_answers_of_the_two_public_nodes_are_classified(cfg, ex):
    """真实应答原文：原因可能在 message 里，也可能在 data 里（Tenderly 的结果过多），还可能在 HTTP 400 的应答体里
    （drpc 的范围超限）。经过节点请求这一层之后仍然要认得出来。"""
    reply = {}
    e = make_env(scan_cfg(cfg), Hooked(ex, lambda host, body: reply["now"]))
    for error, status, kind in ((TENDERLY_TOO_MANY, 200, "heavy"), (TENDERLY_END_ABOVE_HEAD, 200, "range"),
                                (TENDERLY_RANGE_ABOVE_HEAD, 200, "range"), (DRPC_TOO_WIDE, 400, "range")):
        reply["now"] = rpc_error_reply(error, status)
        with pytest.raises(NodeFailure) as info:
            e.chain.rpc("eth_getLogs", [{}], urls=[NODE_A])
        assert (error.get("data") or error["message"]) in info.value.detail
        assert classify_error(info.value.detail) == kind, info.value.detail
    e.client.close()
    e.storage.close()


def test_what_a_node_error_says_is_judged_in_the_right_order():
    for text, kind in (
            # 限流：里面带着 “limited to a”“try again later” 也不是范围的问题
            ("requests are limited to a rate of 25 per second", "transient"),
            ("Your app has exceeded its compute units per second capacity", "transient"),
            ("service is busy, try again later", "transient"), ("monthly quota exceeded", "transient"),
            # 结果太多：后半句提到 block range 也不是范围超限
            ("query returned more than 10000 results. Try with this block range [0x5F5E100, 0x5F5E1FF].", "heavy"),
            ("Log response size exceeded. You can make eth_getLogs requests with up to a 2K block range and no limit "
             "on the response size, or you can request any block range with a cap of 10K logs in the response.", "heavy"),
            # 超时：带着 “稍后再试” 也按太重处理，先把范围改小
            ("query timeout exceeded, please try again later", "heavy"),
            ("request timed out, retry later", "heavy"),
            # 范围超限
            ("eth_getLogs is limited to a 10,000 range", "range"),
            ("eth_getLogs and eth_newFilter are limited to a 10,000 blocks range", "range"),
            ("Block range limit exceeded", "range"), ("block range too wide for your quota", "range"),
            ("cannot query more than 2000 blocks", "range")):
        assert classify_error(text) == kind, text


def spans_asked(sc: LogScanner) -> list[tuple[int, int, int]]:
    """记下扫描器发出的每次查询：(主题位置, 起, 止)，失败的也算。"""
    seen, ask = [], sc._query

    def spy(node, pos, wallet, lo, hi):
        seen.append((pos, lo, hi))
        return ask(node, pos, wallet, lo, hi)
    sc._query = spy
    return seen


def test_too_many_results_uses_the_suggested_range_and_the_span_recovers(cfg, ex):
    """结果太多时节点会给出放得下的范围：照它缩小，不用一次次减半去试；这种缩小之后允许恢复。修复前这段文字因为
    带着 block range 被当成“范围超限”，被拒过的跨度这次运行不再尝试。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    nodes = PublicNodes(ex, tenderly={HOST_A}, drpc={HOST_B}, cap=4)       # 位置 1 的 6 条日志在 0、0、5、200、750、4950
    e = make_env(scan_cfg(cfg, span_a=hi - LO + 1, **{"chain.logs_scan.span_grow_after": 1}), nodes)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    seen = spans_asked(sc)
    res = sc.scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex) and res["hosts"] == [HOST_A]
    assert seen[0] == (1, LO, hi) and seen[1] == (1, LO, BLOCK0 + 749)     # 正好是建议的终点：前 4 条在里面
    assert sc._refused[0] is None and sc._span[0] == hi - LO + 1           # 没有哪个跨度被记成“不再试”，又回到了原来的宽度
    assert nodes.above_head == []
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("advice", ["Try with this block range [0x1, 0x2].",            # 不是这次的起点
                                    "Try with this block range [{lo}, {wide}].",        # 不比这次窄
                                    ""])
def test_a_suggested_range_that_does_not_fit_is_ignored_and_the_span_is_halved(cfg, ex, advice):
    busy_wallet(ex)
    left = {"n": 1}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs" and left["n"]:
            left["n"] = 0
            text = advice.format(lo=body["params"][0]["fromBlock"], wide=hex(LO + 9000))
            return rpc_error_reply({**TENDERLY_TOO_MANY, "data": "Query returned more than 20000 results. " + text})
        return None
    e = make_env(scan_cfg(cfg, span_a=4000), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    seen = spans_asked(sc)
    sc.scan(ex.wallet, LO, LO + 5000)
    assert seen[:2] == [(1, LO, LO + 3999), (1, LO, LO + 1999)] and sc._refused[0] is None
    e.client.close()
    e.storage.close()


def test_a_span_refused_with_http_400_is_not_tried_again(cfg, ex):
    """drpc 免费档一次超过 100 块返回 HTTP 400，原因在应答体里：认成范围超限，缩小之后这次运行不再试那么宽。修复前应答体
    没有带出来，只看得到 “HTTP 400”，属于认不出的错误，每成功 8 段又去试一次、再被拒一次。"""
    busy_wallet(ex)
    nodes = PublicNodes(ex, drpc={HOST_A})
    e = make_env(scan_cfg(cfg, span_a=400, **{"chain.logs_scan.span_grow_after": 2}), nodes)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    seen = spans_asked(sc)
    res = sc.scan(ex.wallet, LO, LO + 1999)
    assert [b - a + 1 for _, a, b in seen[:3]] == [400, 200, 100] and sc._refused[0] == 200
    assert res["failed_requests"] == 2 and res["requests"] == 2 + 3 * 20
    e.client.close()
    e.storage.close()


def test_a_timeout_that_says_try_again_later_shrinks_the_range_instead_of_losing_the_node(cfg, ex):
    """“query timeout exceeded, please try again later” 是范围太大：修复前按瞬时错误原样重试，重试用完就放弃这个节点，
    剩下的全靠一次只能查 100 块的第二个节点。"""
    busy_wallet(ex)

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            f = body["params"][0]
            if int(f["toBlock"], 16) - int(f["fromBlock"], 16) + 1 > 1000:
                return rpc_error(-32000, "query timeout exceeded, please try again later")
        return None
    e = make_env(scan_cfg(cfg, span_a=4000), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, ex.block(T0 + 12000))
    assert res["hosts"] == [HOST_A] and not sc._dead and stored(e, ex.wallet) == expected(ex)
    assert res["requests"] < 40
    e.client.close()
    e.storage.close()


def test_rate_limit_wording_with_limited_to_a_does_not_shrink_the_span(cfg, ex):
    busy_wallet(ex)
    left = {"n": 2}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs" and left["n"]:
            left["n"] -= 1
            return rpc_error(-32016, "requests are limited to a rate of 25 per second")
        return None
    e = make_env(scan_cfg(cfg, span_a=4000), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, ex.block(T0 + 12000))
    assert sc._span[0] == 4000 and sc._refused[0] is None and res["failed_requests"] == 2
    assert res["requests"] == 8                              # 2 次限流，每个位置 2 段
    e.client.close()
    e.storage.close()


def test_a_node_is_tried_once_at_half_the_span_before_it_is_given_up(cfg, ex):
    """有的节点把“这一段太大”也报成 5xx。放弃之前先把跨度减半试一次：成了就继续用它，不必换到慢几千倍的节点。"""
    busy_wallet(ex)
    tried = []

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            f = body["params"][0]
            tried.append(int(f["toBlock"], 16) - int(f["fromBlock"], 16) + 1)
            if tried[-1] > 2000:
                return rpc_error(-32000, "service unavailable")
        return None
    e = make_env(scan_cfg(cfg, span_a=4000), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, ex.block(T0 + 12000))
    assert tried[:4] == [4000] * (1 + sc.transient_retries) + [2000]
    assert res["hosts"] == [HOST_A] and not sc._dead and stored(e, ex.wallet) == expected(ex)
    e.client.close()
    e.storage.close()


def scan_with_limit(cfg, ex, blocks: int, limit, **over):
    """用 max_span 4,000 的节点 A 扫 blocks 个区块（三个主题位置各一遍），连续成功 2 段就放宽（出厂是 8）。limit(起, 止, 前面问过的)
    说它这一次最多答得了多宽，更宽的报 503；返回一段文字就是照这段文字报错。起、止从 0 数。
    返回（扫描器, 统计, 依次问过的每一次 (主题位置, 起, 多宽, 答上了没有)）。全程只能用节点 A，日志一条不少。"""
    asked = []

    def hook(host, body):
        if body["method"] != "eth_getLogs":
            return None
        if host != HOST_A:
            pytest.fail("节点 A 被放弃了，剩下的全靠一次只能查 100 块的节点")
        lo, hi = (int(body["params"][0][k], 16) for k in ("fromBlock", "toBlock"))
        most = limit(lo - LO, hi - LO, asked)
        asked.append((len(body["params"][0]["topics"]) - 1, lo - LO, hi - lo + 1,
                      not isinstance(most, str) and hi - lo + 1 <= most))
        if isinstance(most, str):
            return rpc_error(-32005, most)
        return None if asked[-1][3] else httpx.Response(503, text="upstream request failed")
    busy_wallet(ex)
    e = make_env(scan_cfg(cfg, span_a=4000, **{"chain.logs_scan.span_grow_after": 2, **over}), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, LO + blocks - 1)
    assert res["hosts"] == [HOST_A] and not sc._dead and stored(e, ex.wallet) == expected(ex)
    e.client.close()
    e.storage.close()
    return sc, res, asked


def tries(asked: list[tuple], width: int) -> list[int]:
    """每一回问 width 这么宽而没答上之前，隔了几段成功的查询；同一处的重试只算一回。"""
    out, ok, last = [], 0, None
    for _, at, w, answered in asked:
        if answered:
            ok += 1
        elif w == width and last != (at, w):
            out.append(ok)
            ok = 0
        last = (at, w)
    return out


@pytest.mark.parametrize("since, segments", [(0, 20 + 20 + 20), (12_000, 17 + 20 + 20)])
def test_a_span_that_keeps_failing_is_tried_again_less_and_less_often(cfg, ex, log_lines, since, segments):
    """节点把“这一段太大”报成 5xx：减半救回来、恢复到同样宽又失败一整轮，分不清是这一小段太密，还是它一次答不了这么宽，就隔
    4 倍的段数再试。最早的写法每成功几段又翻倍回去，每次都重走一整轮退避，全链扫描要白等几个小时。since：从第几个区块起它才答
    不了这么宽（前面更宽的都答应过），一样处理。"""
    sc, res, asked = scan_with_limit(cfg, ex, 40_000, lambda lo, hi, asked: 2000 if lo >= since else 4000)
    assert tries(asked, 4000) == [since // 4000, 2, 8, 32] and sc._span[0] == 2000 and sc._refused[0] is None
    assert res["failed_requests"] == 4 * (1 + sc.transient_retries)
    assert res["requests"] == res["failed_requests"] + segments
    said = [json.loads(ln) for ln in log_lines if ln.startswith("{") and "retry_after" in ln]
    assert [(d["width"], d["retry_after"]) for d in said] == [(4000, 2), (4000, 8), (4000, 32), (4000, 128)]


def test_a_dense_stretch_slows_the_scan_down_only_while_it_lasts(cfg, ex):
    """一小段很密的区块上节点只答得了 500 块，别处 4,000 都行：过了那一段要回到 4,000，“隔几段再试”也回到出厂的数，所以三个主题
    位置各经过一次，每次都一样快。修复前恢复到的宽度失败过一轮就不再试，后面全程都用窄跨度，请求数是原来的好几倍。"""
    sc, res, asked = scan_with_limit(cfg, ex, 118_000,
                                     lambda lo, hi, asked: 500 if hi >= 23_000 and lo < 27_000 else 4000)
    assert sc._span[0] == 4000 and sc._refused[0] is None
    each = [[(at, w) for p, at, w, _ in asked if p == pos] for pos in (1, 2, 3)]
    assert each[0] == each[1] == each[2]
    assert {w for _, at, w, _ in asked if at >= 60_000} == {4000}


def test_dense_spots_do_not_make_a_node_retry_the_width_it_can_never_answer(cfg, ex):
    """节点一次最多答 2,000 块，另外每隔 30,000 块有一小段只答得了 500。经过那些地方时跨度降下去又升回来，按出厂的段数恢复到
    2,000；4,000 答不了是另一回事，每个宽度各记各的：窄处失败、窄处又成功，都不让它从头数起。只记一个数的写法，每过一小段
    就要再去试一次 4,000。"""
    def limit(lo, hi, asked):
        return 500 if hi % 30_000 >= 13_000 and lo % 30_000 < 15_000 else 2000
    sc, res, asked = scan_with_limit(cfg, ex, 120_000, limit)
    waits = tries(asked, 4000)
    assert len(waits) <= 4 and all(k >= n for k, n in zip(waits, (0, 2, 8, 32)))
    assert sc._span[0] == 2000 and res["requests"] < 2.5 * 3 * 60            # 一路都是 2,000 时是 3 × 60 次


def test_a_span_shrunk_for_too_many_results_grows_back_at_the_normal_pace(cfg, ex):
    """节点答不了 4,000，已经要隔很久才再试；这时某一段结果太多，照建议缩到 500：回到 2,000 仍然只要每 2 段翻一倍。"""
    def limit(lo, hi, asked):
        if hi - lo + 1 > 500 and lo == 30_000:
            fits = f"[{hex(LO + lo)}, {hex(LO + lo + 499)}]"
            return f"Query returned more than 20000 results. Try with this block range {fits}."
        return 2000
    sc, res, asked = scan_with_limit(cfg, ex, 40_000, limit)
    first = [w for p, at, w, _ in asked if p == 1 and at >= 30_000]
    assert first[:8] == [2000, 500, 500, 1000, 1000, 2000, 2000, 2000] and tries(asked, 4000)[:3] == [0, 2, 8]
    assert sc._refused[0] is None


def test_a_failure_that_passes_when_repeated_does_not_restart_the_count(cfg, ex):
    """前 40,000 块它只答得了 2,000，再试 4,000 已经要隔 32 段；另外每答上 6 次就偶尔失败一次，原样重试就成。这不能算“连续成功”断了：
    隔的段数一多就再也数不满，过了那一段也回不到 4,000。"""
    def limit(lo, hi, asked):
        stray = len(asked) >= 6 and all(ok for *_, ok in asked[-6:])
        return "service unavailable" if stray else 2000 if lo < 40_000 else 4000
    sc, res, asked = scan_with_limit(cfg, ex, 200_000, limit)
    assert sc._span[0] == 4000 and {w for p, at, w, ok in asked if ok and at >= 100_000} == {4000}


def test_one_stray_failure_after_stepping_back_does_not_cost_the_node(cfg, ex):
    """再试 4,000 又没成，退回一直答得上的 2,000，这时正好偶尔失败一次：照常重试。原来的规矩是“减半之后只试一次，还不行就放弃这个
    节点”，回去试的次数多了，偶尔失败的节点迟早会这样丢掉，剩下的全靠一次只能查 100 块的节点。"""
    strays = []

    def limit(lo, hi, asked):
        if hi - lo + 1 == 2000 and asked[-1][2] == 4000 and len(tries(asked, 4000)) > 1:
            strays.append(lo)
            return "service unavailable"
        return 2000
    sc, res, asked = scan_with_limit(cfg, ex, 40_000, limit)
    assert len(strays) == 3 and tries(asked, 4000) == [0, 2, 8, 32]


@pytest.mark.parametrize("shrunk", [False, True], ids=["at_the_full_span", "at_a_narrower_span"])
def test_a_node_saved_by_halving_before_survives_the_next_dense_stretch(cfg, ex, shrunk):
    """过了一段密的，跨度回到 4,000，还会碰上下一段。这一段正好从一次查询的开头就很密，又只答得了八分之一，减半一次不够：靠减半救回来过
    的节点要接着往下减，不能照头一回的规矩“只试一次就放弃”，不然密的地方一多，迟早丢掉它。
    shrunk：救回来的那一回，跨度已经因为结果太多缩小过，比后来失败的 4,000 窄，也算救回来过。"""
    def limit(lo, hi, asked):
        if shrunk and lo == 20_000 and hi - lo + 1 > 1000:
            return "query returned more than 10000 results"
        return 500 if hi >= 23_000 and lo < 27_000 or hi >= 74_000 and lo < 78_000 else 4000
    sc, res, asked = scan_with_limit(cfg, ex, 118_000, limit)
    second = [w for p, at, w, ok in asked if p == 1 and at == 74_000]
    assert list(dict.fromkeys(second)) == [4000, 2000, 1000, 500] and sc._span[0] == 4000


def test_a_node_saved_by_halving_before_is_still_given_up_when_it_dies(cfg, ex):
    """靠减半救回来过的节点后来真的坏了：每退回一半重新数一遍重试次数，但跨度一直在减，减到没有救回来过的宽度就照头一回的规矩放弃，
    剩下的交给下一个节点，日志一条不少。"""
    asked = []

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            lo, hi = (int(body["params"][0][k], 16) - LO for k in ("fromBlock", "toBlock"))
            if lo >= 50_000:
                asked.append(hi - lo + 1)
                return rpc_error(-32000, "service unavailable")
            if hi - lo + 1 > 500 and hi >= 23_000 and lo < 27_000:
                return httpx.Response(503, text="upstream request failed")
        return None
    busy_wallet(ex)
    e = make_env(scan_cfg(cfg, span_a=4000, span_b=4000, **{"chain.logs_scan.span_grow_after": 2}), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, LO + 80_000 - 1)
    each = 1 + sc.transient_retries
    assert asked == [4000] * each + [2000] * each + [1000] * each + [500] * each + [250] and sc._dead == {0}
    assert res["hosts"] == [HOST_A, HOST_B] and stored(e, ex.wallet) == expected(ex)
    e.client.close()
    e.storage.close()


def test_the_wait_before_the_next_try_has_a_ceiling_and_is_forgotten_once_the_span_works(cfg, ex):
    """隔的段数 8、32、128……到 8 × 4^6 为止不再增加；这么宽又成功过，就从 8 重新来。节点明说“范围太大”的仍然不再试。"""
    e = make_env(scan_cfg(cfg, span_a=4000), ex)
    sc = LogScanner(e.cfg, e.chain, e.storage)

    def fails(width, text="node-a.invalid: HTTP 503"):
        while sc._span[0] == width:
            sc._on_failure(0, LO, LO + width - 1, NodeFailure(text))

    def works(width):
        n = 0
        while sc._span[0] == width and n < 40_000:
            sc._on_success(0, width)
            n += 1
        return n
    seen = []
    for _ in range(8):
        fails(4000)
        seen.append(works(2000))
    assert seen == [8, 32, 128, 512, 2048, 8192, 32768, 32768]
    sc._on_success(0, 4000)                                   # 这么宽又成功过
    fails(4000)
    assert works(2000) == 8
    sc._widest_ok[0] = 2000
    fails(4000, "block range too large")
    assert sc._refused[0] == 4000 and works(2000) == 40_000 and sc._span[0] == 2000
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("second", [7, 5])
def test_two_separate_outages_are_not_taken_for_a_limit_of_the_span(cfg, ex, second):
    """两次都是一时的故障，不是跨度的问题，跨度照样恢复到配置的最大值。第二次从第 7 次查询开始时，同样宽的在中间又成功过；从第 5 次
    开始时，正在用一半的跨度，比上次失败的窄。"""
    busy_wallet(ex)
    asked = {"n": 0}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            asked["n"] += 1
            if asked["n"] in (1, 2, 3, second, second + 1, second + 2):
                return rpc_error(-32000, "service unavailable")
        return None
    e = make_env(scan_cfg(cfg, span_a=4000, **{"chain.logs_scan.span_grow_after": 2}), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, LO + 40_000 - 1)
    assert res["failed_requests"] == 6 and sc._refused[0] is None and sc._span[0] == 4000 and not sc._dead
    assert res["hosts"] == [HOST_A] and stored(e, ex.wallet) == expected(ex)
    e.client.close()
    e.storage.close()


def test_moving_to_a_much_slower_node_is_announced_with_the_number_of_requests(cfg, ex, log_lines):
    """第一个节点被放弃、换到一次只能查 100 块的节点：几分钟的扫描可能变成几天。换过去时在日志里写明预计要多少次请求。"""
    busy_wallet(ex)
    hi = LO + 1_000_000 - 1
    ok = {"n": 0}

    def hook(host, body):
        if body["method"] != "eth_getLogs":
            return None
        if host == HOST_A:
            return rpc_error(-32601, "eth_getLogs is not available on this node")
        ok["n"] += 1
        return rpc_error(-32601, "stop here") if ok["n"] > 3 else None       # 只看换节点那一刻，不真的扫完
    e = make_env(scan_cfg(cfg, span_a=500_000), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    with pytest.raises(NodeFailure):
        sc.scan(ex.wallet, LO, hi)
    said = [json.loads(ln) for ln in log_lines if ln.startswith("{") and "estimated_requests" in ln]
    assert len(said) == 1 and said[0]["level"] == "WARNING" and said[0]["host"] == HOST_B
    assert said[0]["estimated_requests"] == 3 * 10_000 and said[0]["blocks_left"] == 3_000_000     # 三个主题位置各 1 万次
    assert said[0]["estimated_hours"] >= 0
    e.client.close()
    e.storage.close()


# ============================================================================ 扫描节点自己的高度
def scanned_to(e, wallet: str) -> set[int]:
    return {r[0] for r in e.storage.rows("SELECT scanned_to_block FROM chain_scan_state WHERE wallet = ? AND "
                                         "source = 'rpc-logs'", [wallet])}


def test_the_tail_above_a_lagging_node_is_left_to_the_next_node(cfg, ex):
    """终点是用另一组节点的高度定的。扫描节点落后时，对超出自己高度的范围可能不报错、只答一个空列表（drpc 就是
    这样）：修复前尾部因此被记成“已经扫过”，以后的增量运行也不会再扫，交叉核对照样通过。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    head = ex.block(T0 + 9600)                                # 最后一笔提现（T0 + 9900）它还没看到
    nodes = PublicNodes(ex, drpc={HOST_A}, heads={HOST_A: head})
    e = make_env(scan_cfg(cfg, span_a=100, **{"chain.logs_scan.nodes": [
        {"url": NODE_A, "max_span": 100}, {"url": NODE_B, "max_span": 4000}]}), nodes)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex) and scanned_to(e, ex.wallet) == {hi}
    assert res["hosts"] == [HOST_A, HOST_B] and nodes.above_head == []
    limit = head - 64                                         # 高度还要减去确认数
    assert max(b for h, _, b, _ in ex.getlogs_calls if h == HOST_A) == limit
    assert {lo for h, lo, _, _ in ex.getlogs_calls if h == HOST_B} == {limit + 1}         # 只有尾部交给第二个节点
    assert res["node_heads"] == {HOST_A: head, HOST_B: ex.block(NOW)}
    e.client.close()
    e.storage.close()


def test_blocks_no_node_has_reached_are_not_recorded_as_scanned_and_are_picked_up_later(cfg, ex):
    """所有扫描节点都还没到终点：等一会儿再问，仍然不到就报节点不可用。断点停在扫到的地方，节点追上之后不带
    --force 再执行就能补齐。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    heads = {HOST_A: ex.block(T0 + 9600), HOST_B: ex.block(T0 + 9500)}
    nodes = PublicNodes(ex, tenderly={HOST_A}, drpc={HOST_B}, heads=heads)
    waits = []
    e = make_env(scan_cfg(cfg), nodes)
    e.client.sleep = waits.append
    with pytest.raises(NodeFailure) as info:
        LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    text, limit = str(info.value), heads[HOST_A] - 64
    assert "还没有到" in text and "重新执行会接着扫" in text and f"{limit:,}" in text and HOST_A in text
    states = dict(e.storage.rows("SELECT topic_pos, scanned_to_block FROM chain_scan_state WHERE wallet = ?", [ex.wallet]))
    assert states == {1: limit} and waits and nodes.above_head == []
    nodes.heads.clear()                                       # 节点追上了
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert res["resumed"] is True and stored(e, ex.wallet) == expected(ex) and scanned_to(e, ex.wallet) == {hi}
    e.client.close()
    e.storage.close()


def test_a_node_that_catches_up_while_waiting_goes_on_by_itself(cfg, ex):
    """落后几个区块很常见，几秒就追上：扫到它上次报的高度时再问一次，不必换节点，也不报错。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    asked = {"n": 0}

    def hook(host, body):
        if body["method"] == "eth_blockNumber":
            asked["n"] += 1
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(hi + 60 + 2 * asked["n"])})
        return None
    one = {"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 4000}]}
    e = make_env(scan_cfg(cfg, **one), Hooked(ex, hook))
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert res["hosts"] == [HOST_A] and stored(e, ex.wallet) == expected(ex) and scanned_to(e, ex.wallet) == {hi}
    assert asked["n"] == 2 == res["head_requests"]            # 第一次只确认到 hi - 2，再问一次就够了
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("second", [True, False])
def test_a_node_that_creeps_forward_is_not_followed_two_blocks_at_a_time(cfg, ex, second):
    """落后的节点每问一次只前进两个区块：跟着它一次扫两块、问一次高度，三百个区块的尾部要几百次请求。再问高度时要么能到
    终点、要么多出一大段才接着用它；否则交给下一个节点，没有下一个就等。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    asked = {"n": 0}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_blockNumber":
            asked["n"] += 1
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(hi + 64 - 300 + 2 * asked["n"])})
        return None
    nodes = [{"url": NODE_A, "max_span": 10_000}] + ([{"url": NODE_B, "max_span": 100}] if second else [])
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.nodes": nodes}), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    if second:
        res = sc.scan(ex.wallet, LO, hi)
        assert res["requests"] == 3 * (1 + 3) and res["head_requests"] <= 5              # 每个位置：前面一段加三段 100 块的尾部
        assert stored(e, ex.wallet) == expected(ex) and scanned_to(e, ex.wallet) == {hi}
    else:
        with pytest.raises(NodeFailure, match="还没有到"):
            sc.scan(ex.wallet, LO, hi)
        assert sc.requests == 1 and sc.head_requests == 1 + 1 + sc.transient_retries
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("answer", [TENDERLY_RANGE_ABOVE_HEAD, TENDERLY_END_ABOVE_HEAD])
def test_a_refused_tail_does_not_shrink_a_node_that_answered_wider_ranges(cfg, ex, answer):
    """公共网关后面有好几台机器：报高度的那台到了，答日志的那台还差一点，就会对很窄的尾部也说“区块范围”不对。更宽的它
    都答过，不是跨度的问题：等一会儿原样再试。当成范围超限的话，后面两个主题位置只能一次查几十块，要扫好几天。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    left = {"n": 2}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs" and int(body["params"][0]["toBlock"], 16) == hi and left["n"]:
            left["n"] -= 1
            return rpc_error_reply(answer)
        return None
    e = make_env(scan_cfg(cfg, span_a=1500), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    res = sc.scan(ex.wallet, LO, hi)
    assert res["hosts"] == [HOST_A] and sc._refused[0] is None and sc._span[0] == 1500
    assert res["requests"] == 3 * 5 + 2 and stored(e, ex.wallet) == expected(ex)
    e.client.close()
    e.storage.close()


def test_the_height_is_asked_once_and_not_at_all_when_there_is_nothing_to_scan(cfg, ex):
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    e = make_env(scan_cfg(cfg), ex)
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert [m for m, _ in ex.rpc_calls].count("eth_blockNumber") == 1 == res["head_requests"]
    assert res["requests"] == len(ex.getlogs_calls)           # “请求多少次”说的仍然是日志查询
    ex.rpc_calls.clear()
    again = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    assert ex.rpc_calls == [] and again["head_requests"] == 0
    e.client.close()
    e.storage.close()


def test_a_node_that_cannot_tell_its_height_is_not_used(cfg, ex):
    """问不出高度就不能相信它答的空列表：换下一个节点。"""
    busy_wallet(ex)

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_blockNumber":
            return rpc_error(-32601, "the method eth_blockNumber does not exist")
        return None
    e = make_env(scan_cfg(cfg), Hooked(ex, hook))
    res = LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, LO + 700)
    assert res["hosts"] == [HOST_B] and {h for h, *_ in ex.getlogs_calls} == {HOST_B}
    e.client.close()
    e.storage.close()


def test_the_checking_node_is_not_asked_about_blocks_above_its_own_height(cfg, ex):
    """交叉核对的第二个节点落后时，它对没到过的区块也只答空列表：修复前这会被当成“只有本地有”，报成未通过。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    nodes = PublicNodes(ex, tenderly={HOST_A}, drpc={HOST_B}, heads={HOST_B: ex.block(T0 + 4000)})
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 1000}), nodes)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    for res in (sc.cross_check(ex.wallet, LO, hi), sc.verify_coverage(ex.wallet, LO, hi)):
        assert res["status"] == "not_checked" and res["unavailable"] is True and res["diffs"] == [], res["note"]
        assert "高度" in res["note"] and 0 < res["windows"] < 1000                # 它答得了的窗口照样核对
    assert nodes.above_head == [] and scanned_to(e, ex.wallet) == {hi}           # 没有回退断点
    e.client.close()
    e.storage.close()


def test_a_whole_recovery_is_complete_although_the_first_scan_node_lags(cfg, ex):
    """整条命令：扫描节点落后于终点、又不报错时，修复前少一笔交易，余额恒等式失败，节点追上之后重跑也补不回来。"""
    s = small_wallet(ex)
    nodes = PublicNodes(ex, drpc={HOST_A, HOST_B}, heads={HOST_A: ex.chain[s["tx"]["withdraw"]]["block"] - 5})
    e = make_env(rc_cfg(cfg, **{"chain.logs_scan.nodes": [{"url": NODE_A, "max_span": 100},
                                                          {"url": NODE_B, "max_span": 100}]}), nodes)
    res = recover(e, ex.wallet, to_block=ex.block(T0 + 3000))
    assert res["step1"]["txs"] == len(ex.chain) and check(res, "balance_identity")["status"] == "passed"
    # 提现所在的窗口是第二个节点扫的，第一个节点还没到那里，没法对照：如实写没有核对，不是未通过
    assert res["failed_checks"] == [] and res["unavailable_checks"] == ["cross_check"]
    nodes.heads.clear()
    ex.getlogs_calls.clear()
    again = recover(e, ex.wallet, to_block=ex.block(T0 + 3000))
    assert again["exit_code"] == 0 and again["step1"]["rpc_logs"]["requests"] == 0
    e.client.close()
    e.storage.close()


# ============================================================================ 交叉核对：漏了就回退；不拿扫过这一段的节点核对它自己
def lose(ex: FakeExchange, host: str, tx: str, n: int | None = None) -> dict[tuple[str, int], int]:
    """让一个节点不给某笔交易的日志（n 给出时只丢前 n 条）。返回丢掉的日志 -> 区块号。"""
    lost = [((lg["transactionHash"], int(lg["logIndex"], 16)), int(lg["blockNumber"], 16)) for lg in ex.wallet_logs()
            if lg["transactionHash"] == tx][:n]
    ex.drop_logs.setdefault(host, set()).update(k for k, _ in lost)
    return dict(lost)


def tx_at(ex: FakeExchange, ts: int) -> str:
    return next(tx for tx, r in ex.chain.items() if r["ts"] == ts)


def test_a_log_missing_from_a_window_that_has_other_logs_rolls_the_scan_back(cfg, ex):
    """同一个窗口里其余日志都在、只少一条：修复前每次都报未通过，断点却不回退，节点恢复之后重跑一次请求都不发，
    永远补不上，也没有提示要用 --force。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    lost = lose(ex, HOST_A, tx_at(ex, T0 + 900), n=1)
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 1000}), ex)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    res = sc.verify_coverage(ex.wallet, LO, hi)
    back = min(lost.values()) - 1
    assert res["status"] == "failed" and res["rolled_back_to"] == back and scanned_to(e, ex.wallet) == {back}
    assert [(d["tx_hash"], d["log_index"]) for d in res["diffs"]] == list(lost) and res["diffs"][0]["only_on"] == HOST_B
    assert f"回退到区块 {back:,}" in res["note"]
    ex.drop_logs.clear()                                      # 节点恢复之后，不带 --force 也能补齐
    again = LogScanner(e.cfg, e.chain, e.storage)
    again.scan(ex.wallet, LO, hi)
    assert stored(e, ex.wallet) == expected(ex)
    assert again.verify_coverage(ex.wallet, LO, hi)["status"] == "passed"
    e.client.close()
    e.storage.close()


def test_logs_only_the_local_side_has_fail_the_check_but_do_not_roll_back(cfg, ex):
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    lose(ex, HOST_B, tx_at(ex, T0 + 900), n=1)
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.cross_check_windows": 1000}), ex)
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert res["status"] == "failed" and res["rolled_back_to"] is None and scanned_to(e, ex.wallet) == {hi}
    assert res["diffs"][0]["only_on"] == HOST_A and "只在本地有" in res["note"] and "回退" in res["note"]
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("good", [4, 7, 9, 12])
def test_each_window_is_checked_against_a_node_that_did_not_scan_it(cfg, ex, good):
    """第一个节点扫了几段后被放弃、第二个节点接着扫并在自己那一段漏了一笔。修复前空窗口问的是“存下日志较少的那个
    节点”，它可能正是漏掉这一笔的节点：自己核对自己，全部空窗口都问了也发现不了。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    lost = lose(ex, HOST_B, tx_at(ex, T0 + 9500))             # 它自己占一个窗口
    phase = {"scan": True, "n": 0}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs" and phase["scan"]:
            phase["n"] += 1
            if phase["n"] > good:
                return rpc_error(-32601, "eth_getLogs is not available on this node")
        return None
    e = make_env(scan_cfg(cfg, span_a=1500, **{"chain.logs_scan.cross_check_windows": 1000,
                                               "chain.logs_scan.cross_check_empty_windows": 1000}), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    phase["scan"] = False
    seen = e.storage.rows("SELECT topic_pos, from_block, to_block, host FROM chain_scan_segments WHERE wallet = ? "
                          "ORDER BY topic_pos, from_block", [ex.wallet])
    ex.getlogs_calls.clear()
    res = sc.verify_coverage(ex.wallet, LO, hi)
    missing = set(lost) - stored(e, ex.wallet)
    if missing:                                               # 漏掉的那一段由第二个节点扫：问第一个节点就能发现
        assert res["status"] == "failed" and res["rolled_back_to"] == min(lost.values()) - 1, res["note"]
        assert {(d["tx_hash"], d["log_index"]) for d in res["diffs"]} == missing
        assert {d["only_on"] for d in res["diffs"]} == {HOST_A}
    else:                                                     # 三个位置都由第一个节点扫过那里：只是第二个节点少一笔
        assert res["rolled_back_to"] is None
    for host, a, b, topics in ex.getlogs_calls:               # 哪一次都没有去问扫过这一段的节点
        assert not [r for r in seen if r[0] == len(topics) - 1 and r[3] == host and r[1] <= b and a <= r[2]]
    e.client.close()
    e.storage.close()


def test_who_scanned_each_block_is_recorded_and_follows_rollbacks(cfg, ex):
    busy_wallet(ex)
    hi = LO + 5999
    ok = {"n": 0}

    def hook(host, body):
        if host == HOST_A and body["method"] == "eth_getLogs":
            ok["n"] += 1
            if ok["n"] > 2:
                return rpc_error(-32601, "eth_getLogs is not available on this node")
        return None
    e = make_env(scan_cfg(cfg, span_a=1500), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)

    def segments() -> list[tuple]:
        return e.storage.rows("SELECT topic_pos, from_block, to_block, host FROM chain_scan_segments WHERE wallet = ? "
                              "ORDER BY topic_pos, from_block", [ex.wallet])
    # 首尾相接、同一个节点的段合成一行：第二个节点扫了 30 + 60 + 60 段，每个位置只有一行
    assert segments() == [(1, LO, LO + 2999, HOST_A), (1, LO + 3000, hi, HOST_B), (2, LO, hi, HOST_B),
                          (3, LO, hi, HOST_B)]
    sc.rollback(ex.wallet, LO + 1999)
    assert segments() == [(1, LO, LO + 1999, HOST_A), (2, LO, LO + 1999, HOST_B), (3, LO, LO + 1999, HOST_B)]
    e.client.close()
    e2 = make_env(scan_cfg(cfg, span_a=1500), ex, storage=e.storage)      # 重扫：这次第一个节点正常
    sc2 = LogScanner(e2.cfg, e2.chain, e2.storage)
    sc2.scan(ex.wallet, LO, hi)
    assert segments() == [(1, LO, hi, HOST_A), (2, LO, LO + 1999, HOST_B), (2, LO + 2000, hi, HOST_A),
                          (3, LO, LO + 1999, HOST_B), (3, LO + 2000, hi, HOST_A)]
    # 一个窗口跨在两段的交界上：两边各问另一个节点
    ex.getlogs_calls.clear()
    ok2 = sc2.verify_coverage(ex.wallet, LO, hi)
    assert ok2["status"] == "passed", ok2["note"]
    sc2.scan(ex.wallet, LO, hi, force=True)
    assert segments() == [(p, LO, hi, HOST_A) for p in (1, 2, 3)]
    e2.client.close()
    e.storage.close()


def test_a_database_scanned_before_segments_were_recorded_still_gets_checked(cfg, ex):
    """更早的版本扫过的库里没有“谁扫的”：按日志里记的节点来选，不报错，也不当成没有核对。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)
    e = make_env(scan_cfg(cfg), ex)
    LogScanner(e.cfg, e.chain, e.storage).scan(ex.wallet, LO, hi)
    e.storage.execute("DELETE FROM chain_scan_segments")
    ex.getlogs_calls.clear()
    res = LogScanner(e.cfg, e.chain, e.storage).verify_coverage(ex.wallet, LO, hi)
    assert res["status"] == "passed" and {h for h, *_ in ex.getlogs_calls} == {HOST_B}
    e.client.close()
    e.storage.close()


def empty_for_everything(host_empty: str):
    """这个节点对日志查询一律答空列表，也不报错。"""
    def hook(host, body):
        if host == host_empty and body["method"] == "eth_getLogs":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": []})
        return None
    return hook


def test_no_local_logs_is_not_a_pass_when_most_blocks_were_not_compared(cfg, ex):
    """本地一条日志都没有时，“第二个节点在起点后的 400 个区块里也没有”什么都说明不了：修复前记成通过。"""
    lo, hi = LO - 5_000_000, ex.block(T0 + 12000)
    busy_wallet(ex)
    nodes = PublicNodes(ex, drpc={HOST_B})                    # 第二个节点像 drpc 免费档：一次超过 100 块就拒绝
    e = make_env(scan_cfg(cfg, span_a=500_000), Hooked(nodes, empty_for_everything(HOST_A)))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    assert sc.scan(ex.wallet, lo, hi)["logs"] == 0
    res = sc.verify_coverage(ex.wallet, lo, hi)
    assert res["status"] == "not_checked" and res["unavailable"] is True and res["rolled_back_to"] is None
    assert "本地一条日志都没有" in res["note"] and f"{res['first_log']['blocks_not_checked']:,}" in res["note"]
    assert res["first_log"]["blocks_not_checked"] > 5_000_000
    assert sc.cross_check(ex.wallet, lo, hi)["status"] == "not_checked"       # 单独调用时同样不是通过
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("active", [True, False])
def test_no_local_logs_is_settled_when_the_second_node_can_answer_the_whole_range(cfg, ex, active):
    """答案应当是空的，所以先试着一次问完整个范围：第二个节点答得了，就能分清是钱包没有活动还是扫描节点什么都没给。"""
    lo, hi = LO - 5_000_000, ex.block(T0 + 12000)
    if active:
        busy_wallet(ex)
    e = make_env(scan_cfg(cfg, span_a=500_000), Hooked(ex, empty_for_everything(HOST_A)))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, lo, hi)
    ex.getlogs_calls.clear()
    res = sc.verify_coverage(ex.wallet, lo, hi)
    assert [(h, a, b) for h, a, b, _ in ex.getlogs_calls] == [(HOST_B, lo, hi)] * 3
    assert res["first_log"]["blocks_not_checked"] == 0 and res["first_log"]["blocks_checked"] == hi - lo + 1
    if active:
        assert res["status"] == "failed" and len(res["diffs"]) == len(expected(ex))
        assert res["first_log"]["other"] == BLOCK0 and res["rolled_back_to"] == BLOCK0 - 1
    else:
        assert res["status"] == "passed" and res["unavailable"] is False and res["diffs"] == []
        assert "整个范围都对照过了" in res["note"]
    e.client.close()
    e.storage.close()


def test_a_recovery_without_any_logs_is_unavailable_not_passed_when_the_second_node_is_drpc(cfg, ex):
    """整条命令，出厂配置那样的两个节点：没有任何日志时退出码是 3（没有核对），不是 0。"""
    e = make_env(rc_cfg(cfg), PublicNodes(ex, tenderly={HOST_A}, drpc={HOST_B}))
    res = recover(e, ex.wallet)
    assert res["exit_code"] == 3 and res["unavailable_checks"] == ["cross_check"] and res["failed_checks"] == []
    assert "本地一条日志都没有" in check(res, "cross_check")["detail"]
    e.client.close()
    e.storage.close()


def test_a_checking_node_that_keeps_failing_is_waited_for_only_once(cfg, ex):
    """对照的节点一直限流：重试用完一次就不再问它，不在每个窗口上都等一遍（出厂配置一遍约两分半钟，18 个窗口就是
    45 分钟）。"""
    busy_wallet(ex)
    hi = ex.block(T0 + 12000)

    def hook(host, body):
        return rpc_error(429, "rate limited") if host == HOST_B and body["method"] == "eth_getLogs" else None
    e = make_env(scan_cfg(cfg), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    sc.scan(ex.wallet, LO, hi)
    before = sc.requests
    res = sc.verify_coverage(ex.wallet, LO, hi)
    assert res["status"] == "not_checked" and res["unavailable"] is True and "没有交叉核对" in res["note"]
    assert sc.requests - before == 1 + sc.transient_retries
    e.client.close()
    e.storage.close()


def test_a_slow_third_node_is_not_asked_to_cover_huge_segments(cfg, ex):
    """三个节点：扫描用的是第三个，该问的第一个节点问不了，轮到一次只能查 100 块的第二个。“最早一条日志”的每一段是按
    第一个节点的跨度切的，不能拆成几千次 100 块去问。"""
    lo, hi = LO - 40_000, ex.block(T0 + 3000)
    busy_wallet(ex)
    third = "node-c.invalid"
    phase = {"scan": True}

    def hook(host, body):
        if body["method"] == "eth_getLogs" and (host == HOST_A or host == HOST_B and phase["scan"]):
            return rpc_error(-32601, "eth_getLogs is not available on this node")
        return None
    e = make_env(scan_cfg(cfg, **{"chain.logs_scan.nodes": [
        {"url": NODE_A, "max_span": 20_000}, {"url": NODE_B, "max_span": 100},
        {"url": f"https://{third}", "max_span": 20_000}]}), Hooked(ex, hook))
    sc = LogScanner(e.cfg, e.chain, e.storage)
    assert sc.scan(ex.wallet, lo, hi)["hosts"] == [third]
    phase["scan"] = False
    before = sc.requests
    res = sc.verify_coverage(ex.wallet, lo, hi)
    assert res["first_log"]["status"] == "not_checked" and "一次只能查 100 个区块" in res["note"]
    assert res["windows"] == len(res["checked_windows"]) > 0 and res["empty_windows"] == 6          # 100 块的窗口照样问它
    assert sc.requests - before < 150
    e.client.close()
    e.storage.close()


# ============================================================================ 持仓跨命令续传：结果必须与一次取完相同
def positions_wallet(n_open: int = 5, n_closed: int = 5) -> FakeExchange:
    """n_open 个没平的仓位（市值都是 50，接口按代币编号给），n_closed 个已平的（盈亏各不相同，接口按盈亏从高到低给）。"""
    ex = FakeExchange()
    for i in range(n_open):
        m = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", closed=False)
        ex.trade(T0 + 10 + i, m, 0, "BUY", 100, "0.5")
    for i in range(n_closed):
        m = ex.market(50 + i, f"eth-updown-5m-{1780000200 + 300 * i}", closed=True)
        ex.trade(T0 + 100 + i, m, 0, "BUY", 5, "0.5")
        ex.redeem(T0 + 2000 + i, m, 0, 5, 5 + i)
    return ex


def pos_cfg(cfg, size: int, smallest: int = 1):
    return cfg.with_overrides({"apis.data.positions_page_size": size, "apis.data.positions_min_page_size": smallest})


def pull(cfg, ex: FakeExchange, run_id: str, storage=None, fails: bool | type = False):
    """一条命令：新的采集器，拉一遍钱包。返回 (环境, 结果, 这条命令对持仓接口的请求)。fails：应当中断，也可以写明是哪种异常。"""
    e = make_env(cfg, ex, run_id=run_id, storage=storage)
    n, out = len(ex.calls), None
    if fails:
        with pytest.raises(HttpError if fails is True else fails):
            e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    else:
        out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    e.client.close()
    return e, out, [q for p, q in ex.calls[n:] if p == "/v2/positions"]


def pages(asked: list[dict], status: str) -> list[str | None]:
    """这一半依次从哪里取的：None 是第一页，"2:2" 是接着游标取（已经给过 2 行，每页 2 行）。"""
    return [page_at(q) for q in asked if q["status"] == status]


def redeem_an_open_one(ex: FakeExchange, i: int = 0) -> str:
    """第 i 个没平的市场结算了，钱包赎回，赚 50（在已平仓里盈亏最高，排第一）。这些活动的时间是编造的过去：向活动接口问
    最近的记录问不到它，相当于活动接口还没更新。返回条件编号。"""
    gone = list(ex.markets)[i]
    ex.markets[gone]["closed"] = True
    ex.redeem(T0 + 5100, gone, 0, 100, 100)
    return gone


ACTIVE = "wallet was active since the interrupted pull, reading positions from the start"
UNSURE = "cannot tell whether the wallet moved, reading positions from the start"
REFETCHED = "feeds were fetched again since the interrupted pull, reading positions from the start"
CHANGED = "open positions changed since the interrupted pull, reading closed ones from the start"
MISFIT = "resumed positions do not add up, reading them again from the first page"


def reread_because(log_lines: list[str]) -> list[str]:
    """持仓没有接着取、改成从头取的原因，按先后。"""
    said = [json.loads(ln) for ln in log_lines if ln.startswith("{")]
    return [d["msg"] for d in said if d["logger"] == "pm_data.data_api" and "reading" in d["msg"]]


def held(e, wallet: str) -> list[tuple]:
    """库里的持仓（重复的行也数出来）。"""
    return sorted((r[0], r[1], float(r[2]), float(r[3])) for r in e.storage.rows(
        "SELECT status_query, token_id, current_size, total_pnl FROM api_positions WHERE wallet = ?", [wallet]))


def official(ex: FakeExchange) -> list[tuple]:
    return sorted(("CLOSED" if p["status"] == "CLOSED" else "OPEN", p["token_id"], p["current_size"], p["total_pnl"])
                  for p in ex.official_positions())


def test_resume_after_the_wallet_traded_gives_the_same_rows_as_one_pull(cfg, log_lines):
    """上一条命令取完 OPEN、翻 CLOSED 时中断；两条命令之间钱包新开了一个仓位，又赎回了一个，活动接口还没更新。修复前第二条
    命令一次 OPEN 都不请求：新仓位没有、赎回了的仍按没平的旧行出现，它的 CLOSED 行排在续传的游标之前，也取不到。
    发现得了只靠“重新取的 OPEN 与上次不同”这一道。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]                # OPEN 3 页翻两遍（第 1–6 次请求），CLOSED 第 2 页一直失败
    e1, _, _ = pull(c, ex, "r1", fails=True)
    assert [r[0] for r in held(e1, ex.wallet)].count("OPEN") == 5
    new = ex.market(90, "sol-updown-5m-1780009900", closed=False)
    ex.trade(T0 + 5000, new, 0, "BUY", 7, "0.5")
    gone = redeem_an_open_one(ex)
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex)                # 与一次取完逐行相同，不多不少
    assert (out["positions_open"], out["positions_closed"]) == (5, 6) and out["positions_resumed"] is False
    assert [q["status"] for q in asked][:3] == ["OPEN"] * 3 and "cursor" not in asked[0]          # OPEN 重新取了
    assert reread_because(log_lines) == [CHANGED]
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades
    from pm_data.reconcile import reconcile_wallet
    e = make_env(c, ex, run_id="r2", storage=e1.storage)
    e.gamma.markets_by_conditions(list(ex.markets))
    build_fact_trades(e.storage, e.cfg, ex.wallet, "r2")
    build_ledger(e.storage, e.cfg, ex.wallet, "r2")
    reconcile_wallet(e.storage, e.cfg, ex.wallet)
    diffs = dict(e.storage.rows("SELECT condition_id, diff_usdc FROM reconciliation WHERE wallet = ?", [ex.wallet]))
    assert diffs[gone] == 0 and diffs[new] == 0               # 逐市场对账没有因为旧持仓而出现差额
    e.client.close()
    e1.storage.close()


def test_only_the_unfinished_half_goes_on_from_its_cursor(cfg):
    """钱包没有动过：OPEN 重新取一遍，CLOSED 从失败的那一页接着取。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]
    e1, _, _ = pull(c, ex, "r1", fails=True)
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert [(q["status"], page_at(q)) for q in asked] == [("OPEN", None), ("OPEN", "2:2"), ("OPEN", "4:2")] * 2 + [
        ("CLOSED", "2:2"), ("CLOSED", "4:2")]
    assert out["positions_resumed"] is True and held(e2, ex.wallet) == official(ex)
    assert e2.storage.rows("SELECT status FROM wallet_runs WHERE command = 'positions'") == [("complete",)]
    e1.storage.close()


def test_the_halved_page_size_is_kept_when_resuming(cfg):
    """CLOSED 减半过再中断：接着取时每页行数与断点一致。修复前总是从配置的行数开始，接的是减半之前那份“第 2 页出错”
    的断点，取到的只有尾部，却当成完整结果替换。"""
    ex = positions_wallet(n_open=3, n_closed=9)
    ex.positions_heavy = (4, 2)                               # 第 5 行起每页超过 2 行就 503
    # OPEN 1 页（第 1 次），CLOSED：4 行一页 1 次、第 2 页 503 三次（3–5），改成 2 行一页（6、7、8），第 4 页 500（9–11）
    ex.fail_plan["/v2/positions"] = [9, 10, 11]
    c = pos_cfg(cfg, 4)
    e1, _, first = pull(c, ex, "r1", fails=True)
    assert [q["limit"] for q in first if q["status"] == "CLOSED" and "cursor" not in q] == ["4", "2"]
    ex.positions_heavy = None                                 # 服务端恢复了：4 行一页也不再报 503
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert [(page_at(q), q["limit"]) for q in asked if q["status"] == "CLOSED"] == [("6:2", "2"), ("8:2", "2")]
    assert out["positions_resumed"] is True and held(e2, ex.wallet) == official(ex)
    e1.storage.close()


@pytest.mark.parametrize("heavy_later", [None, (8, 2), (4, 2)])
def test_a_finished_open_half_is_never_replaced_by_its_last_pages(cfg, heavy_later):
    """OPEN 减半过、已经取完，随后 CLOSED 中断。修复前第二条命令从减半之前的断点接着取 OPEN，用尾部几页覆盖掉已经
    取全的那一批：官方 10 行，库里只剩 6 行或 4 行，还记成取完了，不报错。"""
    ex = positions_wallet(n_open=10, n_closed=5)
    ex.positions_heavy = (4, 2)
    ex.fail_plan["/v2/positions"] = [15, 16, 17]    # OPEN：4 行一页 1 次、503 三次、2 行一页 5 次翻两遍；CLOSED 第 1 页失败
    c = pos_cfg(cfg, 4)
    e1, _, _ = pull(c, ex, "r1", fails=True)
    assert [r[0] for r in held(e1, ex.wallet)] == ["OPEN"] * 10
    ex.positions_heavy = heavy_later
    e2, out, _ = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex) and out["positions_open"] == 10
    e1.storage.close()


def test_the_same_snapshot_continues_the_latest_walk_not_an_older_one(cfg):
    """同一条命令里重试也一样：接的是最后一次翻页，不是减半之前留下的断点。"""
    ex = positions_wallet(n_open=0, n_closed=9)
    ex.positions_heavy = (4, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]                # 4 行一页 1 次、503 三次、2 行一页三次（5–7），第 4 页失败
    e = make_env(pos_cfg(cfg, 4), ex)
    with pytest.raises(HttpError):
        e.data.positions(ex.wallet, "CLOSED", snapshot="s1")
    ex.positions_heavy = None
    n = len(ex.calls)
    assert len(e.data.positions(ex.wallet, "CLOSED", snapshot="s1")) == 9
    assert [(page_at(q), q["limit"]) for _, q in ex.calls[n:]] == [("6:2", "2"), ("8:2", "2")]
    assert held(e, ex.wallet) == official(ex)
    n = len(ex.calls)
    assert len(e.data.positions(ex.wallet, "CLOSED", snapshot="s1")) == 9 and len(ex.calls) == n    # 取完了：不再请求
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("damage", ["DELETE FROM api_positions WHERE status_query LIKE '_staging%' AND page_no = 0",
                                    "DELETE FROM api_positions WHERE status_query LIKE '_staging%' AND token_id = (SELECT "
                                    "MIN(token_id) FROM api_positions WHERE status_query LIKE '_staging%')",
                                    "UPDATE api_positions SET page_no = NULL WHERE status_query LIKE '_staging%'"])
def test_incomplete_staging_is_never_taken_for_the_whole_list(cfg, damage):
    """替换旧行之前先确认暂存是从第一页开始、一行不少的；不是就从头取。"""
    ex = positions_wallet(n_open=1, n_closed=7)
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [4, 5, 6]                 # CLOSED 第 3 页失败
    e1, _, _ = pull(c, ex, "r1", fails=True)
    e1.storage.execute(damage)
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex) and out["positions_resumed"] is False
    assert "cursor" not in next(q for q in asked if q["status"] == "CLOSED")
    e1.storage.close()


def test_a_position_opened_and_closed_between_two_commands_is_not_missed(cfg, log_lines):
    """两条命令之间开了仓又平掉：OPEN 前后看不出变化，但 CLOSED 多了一行，可能排在游标之前，接着取不会重复也不会报错。
    续传之前先问一次活动接口：钱包动过，就从头取。发现得了只靠这一问。"""
    now = int(time.time())
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]
    e1, _, _ = pull(c, ex, "r1", fails=True)
    quick = ex.market(91, "xrp-updown-5m-1780009900", closed=True)
    ex.trade(now - 20, quick, 0, "BUY", 40, "0.5")
    ex.redeem(now - 10, quick, 0, 40, 60)                     # 盈亏最高：排在第一页
    e2, out, _ = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex) and out["positions_resumed"] is False
    assert reread_because(log_lines) == [ACTIVE]
    e1.storage.close()


@pytest.mark.parametrize("answer", ["fails", "has no list"])
def test_an_unanswered_activity_question_means_starting_over(cfg, monkeypatch, log_lines, answer):
    """问不出来（重试用完，或者应答里没有列表）：按“动过”处理，不让整条命令失败。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]
    e1, _, _ = pull(c, ex, "r1", fails=True)
    if answer == "fails":
        ex.fail_plan["/v2/activity"] = [1, 2, 3]
    else:
        real, left = ex.handler, {"n": 1}

        def handler(request):
            if request.url.path == "/v2/activity" and left["n"]:
                left["n"] = 0
                return httpx.Response(200, json={"message": "please retry"})
            return real(request)
        monkeypatch.setattr(ex, "handler", handler)
    e2, out, _ = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex) and out["positions_resumed"] is False
    assert reread_because(log_lines) == [UNSURE]
    e1.storage.close()


def test_feeds_fetched_again_after_the_interruption_mean_starting_over(cfg, log_lines):
    """中断之后其他数据流重拉过（钱包没有动过）：持仓要与它们是同一批，从头取。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]
    e1, _, _ = pull(c, ex, "r1", fails=True)
    e2 = make_env(c, ex, run_id="r2", storage=e1.storage)
    e2.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1, positions=False)
    e2.client.close()
    e3, out, asked = pull(c, ex, "r3", storage=e1.storage)
    assert pages(asked, "CLOSED") == [None, "2:2", "4:2"] and out["positions_resumed"] is False
    assert held(e3, ex.wallet) == official(ex) and reread_because(log_lines) == [REFETCHED]
    e1.storage.close()


def test_a_list_that_was_reordered_between_two_commands_is_read_again(cfg, log_lines):
    """两条命令之间已平仓的顺序变了（钱包没有动，官方重算了盈亏）：一行从断点之前掉到后面，一行从后面升到前面。接着取时前者会
    再出现一次，凭这个知道列表变过（后者不会再返回），从第一页重新取。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]                # CLOSED 第 2 页失败
    e1, _, _ = pull(c, ex, "r1", fails=True)
    order = [r[1] for r in sorted(official(ex), key=lambda r: -r[3]) if r[0] == "CLOSED"]
    ex.official_overrides.update({order[0]: D("-9"), order[-1]: D("9")})
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex) and out["positions_closed"] == 5 and out["positions_resumed"] is False
    assert pages(asked, "CLOSED") == ["2:2", "4:2", None, "2:2", "4:2"] and reread_because(log_lines) == [MISFIT]
    e1.storage.close()


def last_open(ex: FakeExchange) -> str:
    """接口给没平的仓位时排在最后的那个代币（这里市值都相同，按代币编号排）。"""
    return max(p["token_id"] for p in ex.official_positions() if p["status"] != "CLOSED")


@pytest.mark.parametrize("gap", ["price", "redeemed"])
def test_an_interrupted_open_half_is_read_from_the_first_page_by_the_next_command(cfg, gap):
    """停在 OPEN 中间：下一条命令从第一页重新取。OPEN 按市值排，价格一动顺序就变，而接口的游标是“从这一行之后接着取”：
    挪到它前面去的行不会再返回，不重复，也不报错。修复前接着旧游标取：一个还没取到的持仓涨价，就少一行；间隙里赎回了前
    一页里的一个（活动接口还没更新），就留下一行旧的。两种都照样记成取完。"""
    ex = positions_wallet(n_open=6, n_closed=3)
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [2, 3, 4]                 # OPEN 第 2 页失败
    e1, _, _ = pull(c, ex, "r1", fails=True)
    if gap == "price":
        ex.prices[last_open(ex)] = D("0.9")                   # 钱包什么都没做：排最后的一行涨价，现在排第一
    else:
        redeem_an_open_one(ex)
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex) and out["positions_resumed"] is False
    assert pages(asked, "OPEN") == [None, "2:2", "4:2"] * 2
    assert e2.storage.count("api_positions", "status_query LIKE '_staging%'") == 0
    e1.storage.close()


def test_an_open_half_is_never_continued_from_a_cursor_within_one_command_either(cfg):
    """同一条命令里也一样：重试整个钱包、用同一个快照编号再取一次，OPEN 都从第一页取；CLOSED 才接着游标取。"""
    ex = positions_wallet(n_open=6, n_closed=5)
    e = make_env(pos_cfg(cfg, 2), ex)
    ex.fail_plan["/v2/positions"] = [2, 3, 4]                 # OPEN 第 2 页失败
    with pytest.raises(HttpError):
        e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    ex.prices[last_open(ex)] = D("0.9")
    n = len(ex.calls)
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    asked = [q for p, q in ex.calls[n:] if p == "/v2/positions"]
    assert pages(asked, "OPEN") == [None, "2:2", "4:2"] * 2 and out["positions_open"] == 6
    assert held(e, ex.wallet) == official(ex)
    for status, again in (("OPEN", [None, "2:2", "4:2"] * 2), ("CLOSED", ["2:2", "4:2"])):
        ex.fail_plan["/v2/positions"] = [ex.hits["/v2/positions"] + k for k in (2, 3, 4)]
        with pytest.raises(HttpError):
            e.data.positions(ex.wallet, status, snapshot="s1")
        ex.prices[last_open(ex)] = D("0.95") if status == "OPEN" else D("0.5")
        n = len(ex.calls)
        e.data.positions(ex.wallet, status, snapshot="s1")
        assert [page_at(q) for _, q in ex.calls[n:]] == again
        assert [r for r in held(e, ex.wallet) if r[0] == status] == [r for r in official(ex) if r[0] == status]
    e.client.close()
    e.storage.close()


def test_smaller_pages_start_over_so_a_price_move_while_waiting_loses_nothing(cfg):
    """某一页一直 503：重试要等上一会儿，这期间价格会动。每页行数减半之后从第一页重新翻，不从旧游标接着取。"""
    ex = positions_wallet(n_open=8, n_closed=1)
    ex.positions_heavy = (4, 2)                               # 第 5 行起每页超过 2 行就 503

    class Moving:
        """第一次答 503 之后，排最后的那个没平的仓位涨价。"""

        def handler(self, request):
            resp = ex.handler(request)
            if resp.status_code == 503:
                ex.prices.setdefault(last_open(ex), D("0.9"))
            return resp
    e = make_env(pos_cfg(cfg, 4), Moving())
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    asked = [q for p, q in ex.calls if p == "/v2/positions"]
    assert pages(asked, "OPEN") == [None, "4:4", "4:4", "4:4"] + [None, "2:2", "4:2", "6:2"] * 2
    assert ex.prices and out["positions_open"] == 8 and held(e, ex.wallet) == official(ex)
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("where", ["asking for the first closed page", "right after the open rows were swapped",
                                   "the first closed page is staged but not recorded"])
def test_the_decision_to_read_closed_positions_again_survives_another_interruption(cfg, monkeypatch, where):
    """第二条命令发现没平的仓位变了、要从头取 CLOSED，这时又被打断。第三条命令拿已经换新的 OPEN 去比，看不出变化：不能再接着
    最早的断点取。修复前少一行已平仓的记录，照样记成取完，对账写成“官方没有这个市场的记录”。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]                # CLOSED 第 2 页失败：断点只有一页
    e1, _, asked = pull(c, ex, "r1", fails=True)
    assert pages(asked, "CLOSED") == [None, "2:2", "2:2", "2:2"]
    st = e1.storage
    redeem_an_open_one(ex)

    def stop(*args, **kw):
        raise KeyboardInterrupt
    with monkeypatch.context() as m:
        if where.startswith("asking"):
            answer = ex.handler
            m.setattr(ex, "handler", lambda r: stop() if r.url.params.get("status") == "CLOSED" else answer(r))
        elif where.startswith("right after"):
            run = st.execute

            def execute(sql, params=None):
                got = run(sql, params)
                if sql == "COMMIT":                           # 提交之后的下一次数据库操作就被打断
                    for name in ("execute", "rows", "dicts", "one"):
                        m.setattr(st, name, stop)
                return got
            m.setattr(st, "execute", execute)
        else:
            insert = st.insert_rows

            def insert_rows(table, rows, **kw):
                rows = list(rows)
                insert(table, rows, **kw)
                if table == "api_positions" and rows and rows[0]["status_query"] == "_staging_CLOSED":
                    stop()
            m.setattr(st, "insert_rows", insert_rows)
        pull(c, ex, "r2", storage=st, fails=KeyboardInterrupt)
    assert [r for r in held(e1, ex.wallet) if r[0] == "OPEN"] == [r for r in official(ex) if r[0] == "OPEN"]    # OPEN 换过了
    e3, out, asked = pull(c, ex, "r3", storage=st)
    assert held(e3, ex.wallet) == official(ex) and out["positions_resumed"] is False
    assert pages(asked, "CLOSED") == [None, "2:2", "4:2"]
    st.close()


def test_rows_staged_before_the_saved_cursor_was_rejected_are_dropped(cfg):
    """存下来的游标被服务端拒绝时从第一页重翻：之前暂存的几页属于上一次翻页，不能混进新的结果里。"""
    ex = positions_wallet(n_open=0, n_closed=5)
    ex.fail_plan["/v2/positions"] = [2, 3, 4]
    old = {"refuse": False}

    class Refusing:
        def handler(self, request):
            if old["refuse"] and request.url.path == "/v2/positions" and page_at(dict(request.url.params)) == "2:2":
                old["refuse"] = False
                return httpx.Response(400, json={"error": "cursor expired"})
            return ex.handler(request)
    e = make_env(pos_cfg(cfg, 2), Refusing())
    with pytest.raises(HttpError):
        e.data.positions(ex.wallet, "CLOSED", snapshot="s1")
    reopened = next(p for p in sorted(ex.official_positions(), key=lambda p: -p["total_pnl"]))
    ex.trade(T0 + 9000, reopened["condition_id"], 0, "BUY", 3, "0.5")        # 第一页里的一行不再是已平仓了
    old["refuse"] = True
    rows = e.data.positions(ex.wallet, "CLOSED", snapshot="s1")
    assert reopened["token_id"] not in {r["token_id"] for r in rows} and len(rows) == 4
    e.client.close()
    e.storage.close()


def test_a_finished_but_unconfirmed_pull_is_not_reused_by_the_next_command(cfg):
    """两半都取完了、还没记完成就中断：没有哪一半需要接着取，下一条命令从头取，不能拿旧的当成“这次取的”。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    e1, _, _ = pull(c, ex, "r1")
    e1.storage.execute("UPDATE wallet_runs SET status = 'running' WHERE command = 'positions'")
    e1.storage.execute("DELETE FROM feed_state")
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert out["positions_resumed"] is False and len(asked) == 3 * 2 + 3        # OPEN 3 页翻两遍，CLOSED 3 页
    assert {q["status"] for q in asked if "cursor" not in q} == {"OPEN", "CLOSED"} and held(e2, ex.wallet) == official(ex)
    e1.storage.close()


@pytest.mark.parametrize("minutes, resumed", [(9, True), (11, False)])
def test_the_resume_limit_is_as_long_as_the_feed_lag(cfg, minutes, resumed):
    """可以接着取的时限与 active_end_lag_seconds（10 分钟）相同：数据流只取到现在减 10 分钟，更早开始的那几页可能比
    数据流还旧。"""
    assert cfg.get("apis.data.positions_resume_max_age_seconds") == cfg.get("apis.data.active_end_lag_seconds") == 600
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    ex.fail_plan["/v2/positions"] = [8, 9, 10]
    e1, _, _ = pull(c, ex, "r1", fails=True)
    started = e1.storage.one("SELECT started_at_utc FROM wallet_runs WHERE command = 'positions'")
    e1.storage.execute("UPDATE wallet_runs SET started_at_utc = ? WHERE command = 'positions'",
                       [started - timedelta(minutes=minutes)])
    e2, out, _ = pull(c, ex, "r2", storage=e1.storage)
    assert out["positions_resumed"] is resumed and held(e2, ex.wallet) == official(ex)
    e1.storage.close()


def test_an_empty_last_page_or_no_positions_at_all_is_a_complete_answer(cfg):
    """行数正好是每页行数的整数倍时，有的接口会再给一页空的；一个仓位都没有时只有一页空的。都是取完了，不是缺页。"""
    class EmptyTail:
        """每一页满了就说还有下一页。"""

        def __init__(self, ex):
            self.ex = ex

        def handler(self, request):
            resp = self.ex.handler(request)
            if request.url.path != "/v2/positions":
                return resp
            doc = resp.json()
            pg, size = doc["pagination"], doc["pagination"]["limit"]
            if doc["data"] and len(doc["data"]) == size and not pg["has_more"]:
                last = doc["data"][-1]
                pg.update(has_more=True, next_cursor=f"{pg['offset'] + size}:{size}:{last['current_value']}:{last['token_id']}")
            return httpx.Response(200, json=doc)
    ex = positions_wallet(n_open=4, n_closed=0)
    e = make_env(pos_cfg(cfg, 2), EmptyTail(ex))
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert (out["positions_open"], out["positions_closed"]) == (4, 0) and held(e, ex.wallet) == official(ex)
    assert pages([q for p, q in ex.calls if p == "/v2/positions"], "OPEN") == [None, "2:2", "4:2"] * 2
    e.client.close()
    e.storage.close()


def test_the_swap_is_all_or_nothing(cfg, monkeypatch):
    """替换到一半出错或被中断：原来的那一批还在，不会剩下一张空表。"""
    ex = positions_wallet()
    e = make_env(pos_cfg(cfg, 2), ex)
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    before = held(e, ex.wallet)
    real = e.storage.insert_rows

    def broken(table, rows, **kw):
        rows = list(rows)
        if table == "api_positions" and rows and not str(rows[0]["status_query"]).startswith("_staging"):
            raise KeyboardInterrupt
        return real(table, rows, **kw)
    monkeypatch.setattr(e.storage, "insert_rows", broken)
    for snapshot in (None, "another"):
        with pytest.raises(KeyboardInterrupt):
            e.data.positions(ex.wallet, "OPEN", snapshot=snapshot)
        assert [r for r in held(e, ex.wallet) if not r[0].startswith("_staging")] == before
    e.client.close()
    e.storage.close()


def test_a_database_made_by_an_earlier_version_is_upgraded_in_place(cfg):
    """早期版本建的库没有 page_no 这一列和 chain_scan_segments 这张表：打开时补上；它中断时留下的暂存行不混进结果。"""
    ex = positions_wallet()
    c = pos_cfg(cfg, 2)
    e = make_env(c, ex)
    e.storage.insert_rows("api_positions", [{"wallet": ex.wallet, "status_query": "_staging_OPEN", "token_id": "1",
                                             "proxy_wallet": ex.wallet, "ingest_run_id": "older"}])
    e.storage.execute("ALTER TABLE api_positions DROP COLUMN page_no")
    e.storage.execute("DROP TABLE chain_scan_segments")
    e.client.close()
    e.storage.close()
    e = make_env(c, ex, run_id="r2")
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert held(e, ex.wallet) == official(ex) and e.storage.count("chain_scan_segments") == 0
    e.client.close()
    e.storage.close()


# ============================================================================ 没平的仓位分几页取：翻页途中价格变动，一行不漏
WAYS = {"fetch": {"snapshot": "s1"}, "chain-recover": {}, "screen": {"store": False}}       # 三种用法：带快照、不带快照、不入库
MOVING = "open positions changed while they were fetched, "      # 日志：后面写明是再翻一遍，还是翻够了、可能仍有缺的


def open_tokens(ex: FakeExchange) -> list[str]:
    """没平的仓位，按代币编号排：市值都相同时接口就按这个先后给。"""
    return sorted(p["token_id"] for p in ex.official_positions() if p["status"] != "CLOSED")


def lose_the_last_open_ones(ex: FakeExchange, n: int, blank: bool = False) -> None:
    """排在最后的 n 个没平的仓位输了：市场结算，市值变成 0，仍在没平的里面（真实归档里市值为 0 的都是这一种）。
    blank：接口对这些行干脆不给市值这一项。"""
    for m in [m for m in ex.markets.values() if not m["closed"]][-n:]:
        m.update(closed=True, outcomePrices=json.dumps(["0", "1"]))
    if blank:
        edit_positions(ex, lambda row: row["current_value"] or row.pop("current_value"))


def edit_positions(ex: FakeExchange, edit) -> None:
    """持仓接口的应答里，每一行先改过再给出去。"""
    answer = ex.handler

    def handler(request):
        resp = answer(request)
        if request.url.path != "/v2/positions" or resp.status_code != 200:
            return resp
        doc = resp.json()
        for row in doc["data"]:
            edit(row)
        return httpx.Response(200, json=doc)
    ex.handler = handler


def take_open_ones(e, ex: FakeExchange, way: str) -> list[str | None]:
    """取一遍没平的仓位：返回的行、库里的行都与接口现在给的逐行相同，不多不少，也没有重复。返回依次请求了哪几页。"""
    rows = e.data.positions(ex.wallet, "OPEN", **WAYS[way])
    got = sorted(("OPEN", r["token_id"], float(r["current_size"]), float(r["total_pnl"])) for r in rows)
    assert got == official(ex)
    assert held(e, ex.wallet) == ([] if way == "screen" else official(ex))
    return pages([q for p, q in ex.calls if p == "/v2/positions"], "OPEN")


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("retries", [2, 0])
def test_an_open_position_that_rises_past_the_cursor_between_two_pages_is_not_lost(cfg, way, retries):
    """接口按市值从高到低给，游标的意思是“从这一行之后接着取”：取第 2 页之前，一个还没取到的仓位涨到了前面，后面几页就不会再有它，
    不重复，也不报错。重试时等得久，更容易碰上；不重试时前后两页之间也有同样的口子。修复前两种都少一行，照样当成取完。"""
    ex = positions_wallet(n_open=6, n_closed=0)
    ex.fail_status, ex.fail_plan["/v2/positions"] = 503, [2, 3][:retries]
    ex.price_moves[2] = {last_open(ex): D("0.9")}             # 取第 2 页的请求到达时，排最后的一行已经涨到第一
    e = make_env(pos_cfg(cfg, 2), ex)
    # 第一遍 3 页，少一行；第二遍补上；第三遍没有新的，停
    assert take_open_ones(e, ex, way) == [None] + ["2:2"] * (1 + retries) + ["4:2"] + [None, "2:2", "4:2"] * 2
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("way", WAYS)
def test_an_open_position_that_falls_behind_the_cursor_is_not_counted_twice(cfg, way):
    """取过的一行跌价、排到了后面：接口会再给一次，结果里只留一行。"""
    ex = positions_wallet(n_open=5, n_closed=0)
    ex.price_moves[2] = {open_tokens(ex)[0]: D("0.1")}
    e = make_env(pos_cfg(cfg, 2), ex)
    assert take_open_ones(e, ex, way) == [None, "2:2", "4:2"] * 2
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("size, worthless, blank, opened", [(5, 0, False, [None]), (2, 4, False, [None, "2:2", "4:2"]),
                                                            (2, 4, True, [None, "2:2", "4:2"])])
def test_not_one_extra_request_when_nothing_can_have_been_missed(cfg, size, worthless, blank, opened):
    """只有一页，或者第一页最后一行的市值已经是 0（后面的都输了，不会再涨到前面来）：请求与以前完全一样。已平的从不多翻一遍，
    带一点市值的也一样（真实归档里有：剩下不到 0.01 份没赎回）。"""
    ex = positions_wallet(n_open=5, n_closed=3)
    if worthless:
        lose_the_last_open_ones(ex, worthless, blank)
    edit_positions(ex, lambda row: row.update(current_value="0.0082") if row["status"] == "CLOSED" else None)
    e, _, asked = pull(pos_cfg(cfg, size), ex, "r1")
    closed = [None] if size == 5 else [None, "2:2"]
    assert [(q["status"], page_at(q)) for q in asked] == [("OPEN", p) for p in opened] + [("CLOSED", p) for p in closed]
    assert held(e, ex.wallet) == official(ex)
    e.storage.close()


@pytest.mark.parametrize("blank", [False, True])
def test_a_later_walk_stops_at_the_first_page_that_ends_with_a_worthless_position(cfg, blank):
    """再翻的时候，翻到最后一行市值为 0（或接口没给市值）的那一页就停。“取完了没有”只看第一遍：同一批再要一次，不再请求。"""
    ex = positions_wallet(n_open=8, n_closed=0)
    lose_the_last_open_ones(ex, 5, blank)                     # 8 行分 4 页：有、有｜有、0｜0、0｜0、0
    e = make_env(pos_cfg(cfg, 2), ex)
    asked = [None, "2:2", "4:2", "6:2"] + [None, "2:2"]
    assert take_open_ones(e, ex, "fetch") == asked and take_open_ones(e, ex, "fetch") == asked
    e.client.close()
    e.storage.close()


def test_an_open_list_that_never_settles_is_walked_three_times_and_a_warning_is_logged(cfg, log_lines):
    """每一遍都有新的行冒出来：翻 3 遍就停，用合起来的结果，不报错，日志里写一条警告。"""
    ex = positions_wallet(n_open=6, n_closed=0)
    t5, t6 = open_tokens(ex)[-2:]
    # 第一遍（请求 1、2）：取第 2 页时 t5、t6 都已经涨到前面，两行都没有。第二遍（3–5）：t5 先跌到最后、取第 2 页时又涨回去，只补到
    # t6。第三遍（6–8）：补到 t5
    ex.price_moves.update({2: {t5: D("0.9"), t6: D("0.8")}, 3: {t5: D("0.1")}, 4: {t5: D("0.95")}})
    e = make_env(pos_cfg(cfg, 2), ex)
    assert take_open_ones(e, ex, "fetch") == [None, "2:2", None, "2:2", "4:2", None, "2:2", "4:2"]
    said = [json.loads(ln) for ln in log_lines if ln.startswith("{") and MOVING in ln]
    assert [(d["level"], d["msg"], d["wallet"], d["walks"], d["added"]) for d in said] == [
        ("INFO", MOVING + "walking the pages once more", ex.wallet, 2, 1),
        ("WARNING", MOVING + "some may still be missing", ex.wallet, 3, 1)]
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("others_move,walks", [(True, 3), (False, 2)])
def test_a_quiet_second_walk_is_not_trusted_while_prices_are_moving(cfg, others_move, walks):
    """同一个仓位在两遍里都恰好在取第 2 页之前涨到前面：第二遍没有新的行，它却还没取到。别的仓位的市值也在变，说明榜的顺序还在动，
    再翻第三遍就找到了；别的都没变时照旧翻两遍就停，不多发请求。"""
    ex = positions_wallet(n_open=6, n_closed=0)
    first, late = open_tokens(ex)[0], open_tokens(ex)[-1]
    # 第一遍是请求 1–3，第二遍是 4–6：每一遍的第一页之前 late 都在最后，取第 2 页之前又涨到最前
    ex.price_moves.update({2: {late: D("0.9")}, 4: {late: D("0.1"), **({first: D("0.6")} if others_move else {})},
                           5: {late: D("0.95")}})
    e = make_env(pos_cfg(cfg, 2), ex)
    rows = e.data.positions(ex.wallet, "OPEN", snapshot="s1")
    assert pages([q for p, q in ex.calls if p == "/v2/positions"], "OPEN") == [None, "2:2", "4:2"] * walks
    assert sorted(r["token_id"] for r in rows) == [t for t in open_tokens(ex) if others_move or t != late]
    e.client.close()
    e.storage.close()


def test_rows_found_on_a_later_walk_look_like_the_others_and_overwrite_nothing(cfg):
    """补进来的行与平常的一样写明快照、原始响应和读取时间，只是没有页码；已经有的行不用后一遍的值覆盖。补齐之后这一半就算取完了。"""
    ex = positions_wallet(n_open=6, n_closed=0)
    first, late = open_tokens(ex)[0], open_tokens(ex)[-1]
    ex.price_moves.update({2: {late: D("0.9")}, 4: {first: D("0.6")}})      # 第 4 次请求是第二遍的第一页
    e = make_env(pos_cfg(cfg, 2), ex)
    e.client.archive = RawArchive(cfg.data_dir / "raw")
    e.data.positions(ex.wallet, "OPEN", snapshot="s1")
    rows = {r["token_id"]: r for r in e.storage.dicts("SELECT * FROM api_positions")}
    assert [rows[t]["page_no"] for t in open_tokens(ex)] == [0, 0, 1, 1, 2, None]
    assert (rows[first]["current_price"], rows[late]["current_price"]) == (D("0.5"), D("0.9"))
    assert {(r["wallet"], r["status_query"], r["ingest_run_id"]) for r in rows.values()} == {(ex.wallet, "OPEN", "s1")}
    assert all(r["raw_ref"] and r["snapshot_at_utc"] for r in rows.values())
    n = len(ex.calls)
    assert len(e.data.positions(ex.wallet, "OPEN", snapshot="s1")) == 6 and len(ex.calls) == n      # 沿用，不再请求
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("smallest", [2, 4])
def test_a_page_too_heavy_on_a_later_walk_starts_over_with_smaller_pages(cfg, smallest):
    """第二遍里某一页重试用完仍是 503：和平常一样，每页行数减半、从第一页重新来；已经是下限就报错，不替换旧行。"""
    ex = positions_wallet(n_open=8, n_closed=0)
    ex.fail_status, ex.fail_plan["/v2/positions"] = 503, [4, 5, 6]                  # 第二遍的第 2 页
    ex.price_moves.update({2: {last_open(ex): D("0.9")}, 8: {open_tokens(ex)[-2]: D("0.95")}})
    e = make_env(pos_cfg(cfg, 4, smallest), ex)
    heavy = [None, "4:4", None, "4:4", "4:4", "4:4"]
    if smallest == 2:
        assert take_open_ones(e, ex, "fetch") == heavy + [None, "2:2", "4:2", "6:2"] * 3
    else:
        with pytest.raises(HttpError):
            e.data.positions(ex.wallet, "OPEN", snapshot="s1")
        assert e.storage.count("api_positions", "status_query = 'OPEN'") == 0
        assert pages([q for p, q in ex.calls if p == "/v2/positions"], "OPEN") == heavy
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("how", ["killed", "error"])
@pytest.mark.parametrize("closed_begun", [False, True])
def test_an_interrupted_later_walk_changes_nothing_for_the_next_command(cfg, how, closed_begun):
    """第二遍翻到一半被打断（第一遍正好少了一行）：不能当成取完了。下一条命令和平常一样，没平的从第一页取；上次停在已平的中间、
    钱包没有动过的，已平的仍然接着取。"""
    ex = positions_wallet()                                   # 没平的、已平的各 5 个，都是 3 页
    c, st, at = pos_cfg(cfg, 2), None, 4                      # 在第 4 次请求打断：第一遍少了一行、只有 2 页，这是第二遍的第 2 页
    if closed_begun:                                          # 先有一条命令取完了没平的（6 次请求），停在已平的第 2 页
        ex.fail_plan["/v2/positions"] = [8, 9, 10]
        st, at = pull(c, ex, "r0", fails=True)[0].storage, 14
    ex.price_moves[at - 2] = {last_open(ex): D("0.9")}        # 被打断的命令取第一遍的第 2 页时涨价
    if how == "error":
        ex.fail_plan["/v2/positions"] = [at, at + 1, at + 2]
    answer = ex.handler

    def handler(request):
        if how == "killed" and request.url.path == "/v2/positions" and ex.hits["/v2/positions"] == at - 1:
            ex.hits["/v2/positions"] += 1
            raise KeyboardInterrupt
        return answer(request)
    ex.handler = handler
    e1, _, asked = pull(c, ex, "r1", storage=st, fails=KeyboardInterrupt if how == "killed" else True)
    assert pages(asked, "OPEN")[:3] == [None, "2:2", None] and pages(asked, "CLOSED") == []
    e2, out, asked = pull(c, ex, "r2", storage=e1.storage)
    assert held(e2, ex.wallet) == official(ex) and out["positions_resumed"] is closed_begun
    assert pages(asked, "OPEN") == [None, "2:2", "4:2"] * 2
    assert pages(asked, "CLOSED") == (["2:2", "4:2"] if closed_begun else [None, "2:2", "4:2"])
    e1.storage.close()


# ============================================================================ 区块浏览器：确认请求有三种结果；缺字段就报错
class Explorer:
    """包在假交易所外面：reply(参数, 正常的应答体) 返回一个应答体就用它，返回 None 就照常。"""

    def __init__(self, ex: FakeExchange, reply):
        self.ex, self.reply = ex, reply

    def handler(self, request):
        resp = self.ex.handler(request)
        if request.url.path != "/v2/api":
            return resp
        body = self.reply(dict(request.url.params), resp.json())
        return resp if body is None else httpx.Response(200, json=body)


TOO_HEAVY = {"status": "0", "message": "NOTOK", "result": "Query Timeout occured. Please select a smaller result dataset"}
NOTHING = {"status": "0", "message": "No transactions found", "result": []}


def explorer_blocks(ex: FakeExchange, *counts: int) -> list[int]:
    """每个数是一个区块里的充值笔数（区块之间隔 20 个区块）。返回区块号。"""
    for i, n in enumerate(counts):
        for _ in range(n):
            ex.deposit(T0 + 10 + 40 * i, 1)
    return [ex.block(T0 + 10 + 40 * i) for i in range(len(counts))]


@pytest.mark.parametrize("which", [1, 2, 3])
def test_one_confirm_request_that_times_out_is_not_a_new_cap(cfg, ex, key, which):
    """确认请求偶尔超时：数据是完整的。修复前这一段的行数被记成新的服务端上限，之后行数相同的段一路拆到单个区块，
    以“单个区块就返回了 1 行，达到接口一次返回的上限 1”报错退出。"""
    busy_wallet(ex)
    seen = {"n": 0}

    def reply(q, body):
        if q["sort"] == "desc":
            seen["n"] += 1
            if seen["n"] == which:
                return TOO_HEAVY
        return None
    e = make_env(es_cfg(cfg, span=3000), Explorer(ex, reply))
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, ex.block(T0 + 12000))
    assert {a: st["actions"][a]["rows"] for a in ACTIONS} == {a: expected_rows(ex, a) for a in ACTIONS}
    assert es.row_caps == {1000, 10000} and st["splits"] == 1 == st["confirm_unanswered"]
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("answer", [TOO_HEAVY, NOTHING])
def test_confirm_requests_that_are_never_answered_split_but_trust_a_single_block(cfg, ex, key, answer):
    """倒序的查询一直超时，或者明明有行却答“没有交易”：只拆开重取，不记上限；拆到单个区块时相信取到的行。"""
    explorer_blocks(ex, 1, 2, 3)
    e = make_env(es_cfg(cfg, span=200), Explorer(ex, lambda q, body: answer if q["sort"] == "desc" else None))
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, ex.block(T0 + 400))
    got = tokentx_hashes(e, ex.wallet)
    assert len(got) == 6 == len(set(got)) and es.row_caps == {1000, 10000}
    assert st["confirm_unanswered"] > 0                       # 没有确认过的段数写在统计里
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("stable", [False, True])
@pytest.mark.parametrize("counts", [(2, 3), (2, 4), (1, 4, 1), (3, 1, 2), (4, 2), (1, 1, 1, 1, 1, 4)])
def test_a_cut_inside_or_right_after_the_last_block_is_found_whatever_the_order_within_a_block(cfg, key, counts, stable):
    """服务端的单次上限再次下调到未知的值（这里是 4）。截断点落在最后一个有行的区块中间时，只凭“最后一行在不在取到的
    行里”能不能发现，取决于接口倒序时同一区块内的先后——这一点没有文档保证。现在不依赖它。"""
    ex = FakeExchange()
    explorer_blocks(ex, *counts)
    ex.etherscan_max_rows, ex.etherscan_desc_keeps_block_order = 4, stable
    e = make_env(rc_cfg(cfg), ex)                             # 出厂配置：每段 50,000 个区块，这些行都在一段里
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    es.index(ex.wallet, LO, ex.block(T0 + 2000))
    got = tokentx_hashes(e, ex.wallet)
    assert sorted(got) == sorted(ex.chain) and 4 in es.row_caps
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("stable", [False, True])
def test_a_block_with_more_rows_than_an_unknown_cap_is_an_error(cfg, key, stable):
    ex = FakeExchange()
    explorer_blocks(ex, 2, 6)
    ex.etherscan_max_rows, ex.etherscan_desc_keeps_block_order = 4, stable
    e = make_env(rc_cfg(cfg), ex)
    with pytest.raises(EtherscanError, match="单个区块"):
        EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, ex.block(T0 + 2000))
    assert e.storage.count("chain_account_rows", "source_action = 'tokentx'") == 0      # 没有悄悄存下被截断的一段
    e.client.close()
    e.storage.close()


def test_rows_that_show_up_while_confirming_do_not_become_a_cap_that_fails_later_blocks(cfg, key):
    """靠近最新区块时，索引可能在两次请求之间多出一行：看上去像被截断。照样拆开重取；这个行数以后在单个区块里再出现
    时，先确认是不是真的还有更多行，不直接报错。"""
    ex = FakeExchange()
    explorer_blocks(ex, 1)
    late = {"added": False}

    def reply(q, body):
        if q["action"] == "tokentx" and q["offset"] != "1" and not late["added"]:
            late["added"] = True
            ex.deposit(T0 + 1800, 1)                          # 正序那一次取完之后才索引到的一行（对半拆开后在另一半里）
        return None
    e = make_env(rc_cfg(cfg, **{"chain.etherscan.probe_first_block": False}), Explorer(ex, reply))
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    es.index(ex.wallet, LO, ex.block(T0 + 2000))
    assert sorted(tokentx_hashes(e, ex.wallet)) == sorted(ex.chain) and len(ex.chain) == 2
    e.client.close()
    e.storage.close()


def test_the_confirm_request_stays_one_per_segment_and_names_the_row_after_the_last_block(cfg, ex, key):
    """问的是“倒数第 m + 1 行”，m 是取到的最大区块里的行数：不比原来多花请求。"""
    explorer_blocks(ex, 2, 3)
    e = make_env(rc_cfg(cfg), ex)
    st = EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, ex.block(T0 + 2000))
    asked = [(q["page"], q["offset"], q["sort"]) for q in calls(ex, "tokentx", probes=True)]
    assert asked == [("1", "1", "asc"), ("1", "1000", "asc"), ("4", "1", "desc")]
    assert st["confirm_requests"] == 1 and st["splits"] == 0 and st["confirm_unanswered"] == 0
    e.client.close()
    e.storage.close()


@pytest.mark.parametrize("probe", [True, False])
@pytest.mark.parametrize("damage", ["renamed block", "null block", "null hash", "one bad row"])
def test_rows_without_a_block_or_a_hash_stop_the_run_instead_of_vanishing(cfg, ex, key, probe, damage):
    """接口返回了行、但区块号或交易哈希读不出来：修复前探测把它当成“一行都没有”，整个范围记成取完；关掉探测时行以空
    区块号入库，合并出 0 笔交易。两种情况断点都推进到终点，修好之后不带 --force 也不会重取。"""
    busy_wallet(ex)

    def reply(q, body):
        rows = body["result"] if isinstance(body["result"], list) else []
        for r in rows[-1:] if damage == "one bad row" else rows:
            if damage == "renamed block":
                r["block_number"] = r.pop("blockNumber")
            else:
                r["blockNumber" if damage == "null block" else "hash"] = None
        return body
    e = make_env(es_cfg(cfg, **{"chain.etherscan.probe_first_block": probe}), Explorer(ex, reply))
    hi = ex.block(T0 + 12000)
    with pytest.raises(EtherscanError, match="缺少区块号或交易哈希"):
        EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, hi)
    assert e.storage.count("chain_account_rows") == 0
    assert all(r[0] < hi for r in e.storage.rows("SELECT scanned_to_block FROM chain_scan_state"))
    st = EtherscanCollector(e.cfg, make_env(e.cfg, ex, storage=e.storage).client, e.storage).index(ex.wallet, LO, hi)
    assert {a: st["actions"][a]["rows"] for a in ACTIONS} == {a: expected_rows(ex, a) for a in ACTIONS}      # 接口恢复后补齐
    e.client.close()
    e.storage.close()


# ============================================================================ 节点的应答：没有结果不等于结果是空的
def test_an_answer_without_a_result_is_a_node_failure_not_an_empty_answer(cfg, ex):
    """JSON-RPC 的应答要么有 result，要么有 error。两样都没有（网关自己的报错、别的格式）时，以前当成“明确返回空”：
    取不到的回执会被说成链上不存在，取不到的日志会被说成没有日志。"""
    broken = {"now": None}
    e = make_env(cfg, Hooked(ex, lambda host, body: httpx.Response(200, json=broken["now"])))
    for answer in ({"message": "ranges over 100 blocks are not supported on free plan", "code": 35}, [], "busy", {}):
        broken["now"] = answer
        with pytest.raises(NodeFailure):
            e.chain.receipt("0x" + "9" * 64)
        with pytest.raises(NodeFailure):
            e.chain.get_logs("0x" + "1" * 40, ["0x" + "2" * 64], 1, 50)
    broken["now"] = {"jsonrpc": "2.0", "id": 1, "result": None}
    assert e.chain.receipt("0x" + "9" * 64) is None           # 所有节点都明确返回空：这才是链上不存在
    with pytest.raises(NodeFailure, match="没有返回列表"):    # 日志查询没有结果时应当是空列表，null 不是
        e.chain.get_logs("0x" + "1" * 40, ["0x" + "2" * 64], 1, 50)
    broken["now"] = {"jsonrpc": "2.0", "id": 1, "result": []}
    assert e.chain.get_logs("0x" + "1" * 40, ["0x" + "2" * 64], 1, 50) == []
    e.client.close()
    e.storage.close()

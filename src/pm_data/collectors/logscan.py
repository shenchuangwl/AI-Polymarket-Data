"""链上重建的 STEP 1（免密钥来源）：按“钱包地址出现在日志的索引主题里”扫描全部区块。

对主题位置 1、2、3 各扫一遍，筛选条件只有“这个位置等于钱包地址”，不限定合约，不限定事件：
位置 1 命中 ERC-20 的 from；位置 2 命中 ERC-20 的 to、ERC-1155 的 from、OrderFilled 的 maker；
位置 3 命中 ERC-1155 的 to、OrderFilled 的 taker。

- 只扫节点自己到得了的区块。终点是用另一组节点的最新区块定的，扫描节点可能还没到那里，而有的节点对超出自己高度的
  范围不报错，只答一个空列表（2026-12-25 实测 drpc 就是这样，Tenderly 会报错）：照单全收，没扫到的尾部就成了
  “已经扫过”。所以开扫前、换到一个节点时先向它自己问一次 eth_blockNumber，只用它扫到“它的高度减去确认数”；
  扫到那里再问一次，还没到就把剩下的交给下一个节点。没放弃的节点都还没到就等一会儿再问，仍然没到抛
  NodeFailure（进度保留）。
- 节点按配置 `chain.logs_scan.nodes` 的顺序使用。节点报错时先看它说的是什么（classify_error；原因可能写在 message
  里，也可能写在 data 里，或在 HTTP 4xx 的应答体里，都看）：
  - 限流、5xx、连接错误与查询范围无关：按原跨度退避重试（退避参数用 http.* 的），成功后计数清零；
    连续失败超过 chain.logs_scan.transient_retries 次，先把跨度减半再试一次（有的节点把“这一段太大”也报成 5xx），
    还不行才放弃这个节点，这次运行不再回头试它。减半之后恢复到同样宽，又这样失败一轮：可能只是这一小段区块很密，也
    可能是它一次答不了这么宽，分不清，所以不当成上限，只是下一次再试这么宽之前，要连续成功的段数乘以 4（最多乘到
    4^6）；这么宽或更宽的又成功过，就恢复成原来的段数。每个宽度各记各的。靠减半救回来过的节点，在那么宽或更宽处再失败
    一轮，退回一半之后重试次数重新数，不是只试一次就放弃：过了一段密的又回到宽跨度，还会碰上下一段，不然迟早丢掉它。
  - 区块范围超限、结果太多、应答太大、查询超时，以及认不出的错误：把跨度减半重试，减到 1 个区块仍失败才
    换下一个节点。结果太多时节点给了建议的区块范围就照它缩小。减半不是永久的：连续成功
    chain.logs_scan.span_grow_after 段之后翻倍（原样重试就成了的失败不打断“连续”），最多回到配置的 max_span；节点
    明说“区块范围超限”而拒绝过的跨度不再试（更宽的它都答应过时不算：那是它的某台机器还没到这个高度，按瞬时失败
    等一会儿再试）。
  - 换到一次能查的区块少得多的节点时，日志里写明预计还要多少次请求（可能从几分钟变成几天）。
  全部节点都放弃了才抛 NodeFailure。
- 每段成功后才推进断点（表 chain_scan_state）：中断后重跑接着扫，不重复、不遗漏。
- `removed=true` 的日志不入库；节点返回了不符合筛选条件的日志，按节点出错处理（不能相信它的筛选）。
- 交叉核对（verify_coverage）分三部分，都是向另一个节点查同样的条件：
  1. 在有日志的区块里用固定种子抽若干个窗口，两边的（交易哈希, 日志序号）集合必须相同；
  2. 再抽若干个本地没有日志的窗口（一半取自最长的几段空白，一半在整个范围里随机取）：另一个节点有、
     本地没有，就是扫描漏了；
  3. 比较“提到钱包的最早一条日志”：在本地最早一条日志之前，另一个节点不应当有日志。另一个节点一次查不了
     那么大的范围时，只查起点之后和本地最早日志之前的若干段，并写明没有对照的区块数。
  单个节点对某一段只返回空列表（例如裁剪了历史的节点）时，1 发现不了，2、3 才发现得了。哪一部分发现另一个节点有、
  本地没有的日志，都把断点回退到漏掉的那条日志之前：这一段不留在“已扫过”的状态里，下一次不带 --force 也会重扫。
  只有本地多出来的日志（可能是另一个节点漏了）算未通过，不回退。
- “另一个节点”按每一段当初由谁扫的来选（表 chain_scan_segments）：前一个节点中途被放弃、后一个接着扫时，两段各问
  对方，不会自己核对自己。它同样先问高度，超出它高度的窗口不问，算没有对照。
- 本地一条日志都没有时，抽几个窗口什么都说明不了：先试着让另一个节点一次答完整个范围（答案应当是空的，只要 3 次
  请求），它答不了那么大的范围，就记“没有核对”，不算通过。

看不到的东西（写在 reconstruction_notes.md 里）：没有任何日志提到钱包的交易（例如执行失败的交易、
只转原生币的交易）。它们不动现金代币和份额，余额恒等式不受影响。
"""

from __future__ import annotations

import bisect
import json
import logging
import random
import re
from dataclasses import dataclass, field
from typing import Any

from pm_data.collectors.chain import ChainCollector, NodeFailure, _hex_int, host_of, pad_topic
from pm_data.config import Config
from pm_data.log import get_logger, log_event, register_secret_env
from pm_data.storage import Storage, utcnow_naive

log = get_logger("logscan")

SOURCE = "rpc-logs"
POSITIONS = (1, 2, 3)

# 节点报错的几种说法（都按小写比）。一段报错里常常同时出现几种字样，判断的先后很要紧，见 classify_error
_RATE = ("rate limit", "rate-limit", "ratelimit", "too many requests", "throttl", "request limit", "per second",
         "over capacity")
_CODE_429 = re.compile(r"(?<![0-9a-fx.])429(?![0-9])")
_RESULTS = re.compile(r"more than [\d,]+ (?:results|logs|events|records)|too many (?:results|logs)|response size"
                      r"|size exceeded|result set")
_RANGE = ("block range", "blocks range", "range too large", "range is too large", "range limit", "max range",
          "maximum range", "exceed maximum block", "exceeds maximum block")
_RANGE_RE = re.compile(r"limited to (?:an? )?[\d,.]*k? ?(?:block|range)|ranges? (?:over|above|greater than|larger than) "
                       r"[\d,]+|more than [\d,]+ blocks")
_HEAVY = ("timeout", "timed out", "time out", "deadline exceeded", "more than", "too large", "http 504", "http 408",
          "http 413")
_CONN = ("transport error", "connecterror", "connection", "remoteprotocolerror", "readerror", "writeerror",
         "service unavailable", "bad gateway", "temporarily unavailable", "overloaded", "http 5",
         "retry later", "try again later", "quota", "credits")
_SUGGESTED = re.compile(r"block range \[(0x[0-9a-f]+), ?(0x[0-9a-f]+)\]")
SLOWER = 10                # 换到的节点一次能查的区块不到原来的这么多分之一，而且还要至少 MANY_REQUESTS 次请求：写一条提示
MANY_REQUESTS = 1000
RECHECK = 20               # 还没到要扫的区块的节点，隔这么多段再问一次它的高度
WORTHWHILE = 100           # 再问高度时，至少多出这么多个区块（或者已经到终点）才接着用它，不跟着它一次扫一两块
MAX_STEPS = 100            # 交叉核对的一个窗口，在一个主题位置上最多分这么多次问一个节点


def classify_error(text: str) -> str:
    """节点的报错属于哪一种：'range'（节点明说区块范围超限）、'heavy'（结果太多、应答太大、查询超时）、
    'transient'（限流、5xx、连接错误：与查询范围无关）或 'unknown'。只有前两种说明“这一段太大了”。

    先认限流（“limited to a rate of 25 per second” 不是范围的问题），再认结果太多（“returned more than 20000
    results. Try with this block range […]” 后半句提到了 block range），再认范围超限；超时先于“稍后再试”
    （“query timeout exceeded, please try again later” 是这一段太重，原样重试没有用）。"""
    low = str(text).lower()
    if _CODE_429.search(low) or any(k in low for k in _RATE):
        return "transient"
    if _RESULTS.search(low):
        return "heavy"
    if any(k in low for k in _RANGE) or _RANGE_RE.search(low):
        return "range"
    if "connecttimeout" in low or "pooltimeout" in low:
        return "transient"
    if any(k in low for k in _HEAVY):
        return "heavy"
    if any(k in low for k in _CONN):
        return "transient"
    return "unknown"


def suggested_span(text: str, lo: int, hi: int) -> int | None:
    """“结果太多”的报错里建议的区块范围有多少个区块。只有它从同一个起点开始、又确实比 [lo, hi] 窄时才用，否则返回 None。"""
    m = _SUGGESTED.search(str(text).lower())
    if not m:
        return None
    a, b = int(m.group(1), 16), int(m.group(2), 16)
    return b - a + 1 if a == lo and lo <= b < hi else None


@dataclass
class _Reach:
    """一次扫描里各节点到得了哪里（按节点在配置里的序号）。"""
    heads: dict[int, int] = field(default_factory=dict)        # 最近一次报的高度
    usable: dict[int, int] = field(default_factory=dict)       # 可以用它扫到哪个区块（高度减去确认数）
    skip: dict[int, int] = field(default_factory=dict)         # 还没到的节点：再过多少段才重新问它


class LogScanner:
    def __init__(self, cfg: Config, chain: ChainCollector, storage: Storage):
        self.cfg, self.chain, self.storage = cfg, chain, storage
        ls = cfg.get("chain.logs_scan") or {}
        self.timeout = float(ls.get("timeout_seconds", 60))
        self.nodes = self._nodes(ls.get("nodes") or [])
        self._span = [n["max_span"] for n in self.nodes]       # 每个节点当前用的跨度：报“太大”时减半，连续成功后恢复
        self._refused = [None] * len(self.nodes)               # 节点明说超限的最小跨度：不再试
        # 瞬时失败的重试在多宽时用完过 -> 要连续成功多少段才再试这么宽。这么宽或更宽的又成功过就记成 0：段数按配置的算，
        # 但仍然知道它靠减半救回来过
        self._failed_at: list[dict[int, int]] = [{} for _ in self.nodes]
        self._ok_run = [0] * len(self.nodes)                   # 跨度上次变动以来成功的段数
        self._widest_ok = [0] * len(self.nodes)                # 成功过的最大跨度
        self._transient = [0] * len(self.nodes)                # 连续的瞬时失败次数（成功后清零）
        self._half_tried: set[int] = set()                     # 瞬时失败的重试用完、正在用一半的跨度试最后一次的节点
        self._dead: set[int] = set()                           # 这次运行里已经放弃的节点
        self._scan_hosts: set[str] = set()                     # 这次运行里扫描用过的节点（交叉核对要问别的节点）
        self.grow_after = max(1, int(ls.get("span_grow_after", 8)))
        retries = ls.get("transient_retries")
        self.transient_retries = int(cfg.get("http.max_retries", 6) if retries is None else retries)
        self.confirmations = max(0, int(ls.get("confirmations", 64)))
        self.requests = 0                                      # 日志查询（eth_getLogs）的次数
        self.failed_requests = 0
        self.head_requests = 0                                 # 问节点高度（eth_blockNumber）的次数

    def _nodes(self, items: list) -> list[dict]:
        out = []
        for it in items:
            if it.get("env"):                             # 自己的节点地址常带密钥：变量名是什么都登记进脱敏名单
                register_secret_env(str(it["env"]))
            url = it.get("url") or (self.cfg.env(str(it["env"])) if it.get("env") else None)
            if url:
                out.append({"url": str(url), "host": host_of(str(url)), "max_span": max(1, int(it.get("max_span", 100)))})
        return out

    # ------------------------------------------------------------------ 断点
    def _state(self, wallet: str, pos: int) -> dict | None:
        rows = self.storage.dicts("SELECT start_block, scanned_to_block FROM chain_scan_state WHERE wallet = ? AND "
                                  "source = ? AND stream = ?", [wallet, SOURCE, f"topic{pos}"])
        return rows[0] if rows else None

    def _save_state(self, wallet: str, pos: int, start: int, scanned_to: int) -> None:
        with self.storage.lock:
            self.storage.execute("DELETE FROM chain_scan_state WHERE wallet = ? AND source = ? AND stream = ?",
                                 [wallet, SOURCE, f"topic{pos}"])
            self.storage.insert_rows("chain_scan_state", [{
                "wallet": wallet, "source": SOURCE, "stream": f"topic{pos}", "topic_pos": pos, "start_block": start,
                "scanned_to_block": scanned_to, "updated_at_utc": utcnow_naive()}])

    def _mark_segment(self, wallet: str, pos: int, lo: int, hi: int, host: str) -> None:
        """记下 [lo, hi] 是哪个节点扫的；紧接着同一个节点的上一段时并进那一行。"""
        joins, key = "wallet = ? AND topic_pos = ? AND host = ? AND to_block = ?", [wallet, pos, host, lo - 1]
        with self.storage.lock:
            if self.storage.count("chain_scan_segments", joins, key):
                self.storage.execute(f"UPDATE chain_scan_segments SET to_block = ?, updated_at_utc = ? WHERE {joins}",
                                     [hi, utcnow_naive(), *key])
            else:
                self.storage.insert_rows("chain_scan_segments", [{
                    "wallet": wallet, "topic_pos": pos, "from_block": lo, "to_block": hi, "host": host,
                    "updated_at_utc": utcnow_naive()}])

    def _trim_segments(self, wallet: str, pos: int, to: int | None) -> None:
        """“谁扫的”只留到区块 to 为止（None：全部清掉）。断点回退、从头重扫时调用，与断点保持一致。"""
        with self.storage.lock:
            self.storage.execute("DELETE FROM chain_scan_segments WHERE wallet = ? AND topic_pos = ? AND from_block > ?",
                                 [wallet, pos, -1 if to is None else to])
            if to is not None:
                self.storage.execute("UPDATE chain_scan_segments SET to_block = ? WHERE wallet = ? AND topic_pos = ? "
                                     "AND to_block > ?", [to, wallet, pos, to])

    def covered(self, wallet: str) -> tuple[int, int] | None:
        """三个位置都已经连续扫到的范围 (起, 止)；还没扫过返回 None。"""
        st = [self._state(wallet, p) for p in POSITIONS]
        if any(s is None for s in st):
            return None
        return max(int(s["start_block"]) for s in st), min(int(s["scanned_to_block"]) for s in st)

    # ------------------------------------------------------------------ 单次查询
    def _query(self, node: dict, pos: int, wallet: str, lo: int, hi: int) -> list[dict]:
        """向一个节点查 [lo, hi] 里主题位置 pos 等于钱包地址的日志。出错抛 NodeFailure。"""
        want = pad_topic(wallet)
        flt = {"fromBlock": hex(lo), "toBlock": hex(hi), "topics": [None] * pos + [want]}
        self.requests += 1
        try:
            res = self.chain.rpc("eth_getLogs", [flt], urls=[node["url"]], rate_group="rpc_logs",
                                 timeout=self.timeout)
            if not isinstance(res, list):
                raise NodeFailure(f"{node['host']}: eth_getLogs 没有返回列表")
            for lg in res:
                topics = [str(t).lower() for t in lg.get("topics") or []]
                blk = _hex_int(lg.get("blockNumber"))
                if len(topics) <= pos or topics[pos] != want or blk is None or not (lo <= blk <= hi) \
                        or not lg.get("transactionHash") or _hex_int(lg.get("logIndex")) is None:
                    raise NodeFailure(f"{node['host']}: 返回了不符合筛选条件的日志")
        except NodeFailure:
            self.failed_requests += 1
            raise
        return res

    def _patiently(self, ask):
        """问高度和交叉核对用：限流、5xx、连接错误退避重试几次（与扫描同样的规矩），其余错误照常抛出。
        公共节点偶尔限流，不能因为一次 429 就把整项记成“没有核对”。"""
        n = 0
        while True:
            try:
                return ask()
            except NodeFailure as exc:
                if classify_error(exc.detail) != "transient" or n >= self.transient_retries:
                    raise
                client = self.chain.client
                client.sleep(client.backoff_delay(n))
                n += 1

    def _head(self, node: dict) -> int:
        """这个节点自己的最新区块。"""
        def ask() -> int:
            self.head_requests += 1
            head = _hex_int(self.chain.rpc("eth_blockNumber", [], urls=[node["url"]], rate_group="rpc_logs",
                                           timeout=self.timeout))
            if head is None:
                raise NodeFailure(f"{node['host']}: eth_blockNumber 没有返回区块号")
            return head
        return self._patiently(ask)

    def _rows(self, wallet: str, logs: list[dict], host: str) -> list[dict]:
        now = utcnow_naive()
        out: dict[tuple, dict] = {}
        for lg in logs:
            if lg.get("removed"):
                continue
            topics = [str(t).lower() for t in lg.get("topics") or []]
            tx, li = str(lg["transactionHash"]).lower(), int(_hex_int(lg["logIndex"]))
            out[(tx, li)] = {
                "wallet": wallet, "block_number": _hex_int(lg.get("blockNumber")), "log_index": li, "tx_hash": tx,
                "tx_index": _hex_int(lg.get("transactionIndex")), "address": str(lg.get("address") or "").lower(),
                "topic0": topics[0] if topics else None, "topics_json": json.dumps(topics),
                "data": str(lg.get("data") or "0x"), "block_ts": _hex_int(lg.get("blockTimestamp")),
                "removed": False, "source_host": host, "fetched_at_utc": now}
        return list(out.values())

    # ------------------------------------------------------------------ 扫描
    def _node_for(self, pos: int, lo: int, to_block: int, reach: "_Reach") -> int:
        """从区块 lo 起用哪个节点扫：按配置的顺序，第一个没有放弃、又到得了 lo 的。高度在第一次用到这个节点时、以及扫到
        它上次报的高度时才问，而且要到得了终点或多出 WORTHWHILE 个区块才用它；还没到的先跳过，隔 RECHECK 段再问。"""
        waits, enough = 0, min(to_block, lo + WORTHWHILE - 1)
        while True:
            for idx, node in enumerate(self.nodes):
                if idx in self._dead:
                    continue
                if reach.usable.get(idx, -1) >= lo:
                    return idx
                if reach.skip.get(idx, 0) > 0:
                    reach.skip[idx] -= 1
                    continue
                try:
                    head = reach.heads[idx] = self._head(node)
                except NodeFailure as exc:                    # 问不出高度，就不能相信它答的空列表
                    self._dead.add(idx)
                    log_event(log, "log scan node abandoned, it does not tell its latest block", host=node["host"],
                              err=exc.detail[:160])
                    continue
                if head - self.confirmations >= enough:
                    reach.usable[idx] = head - self.confirmations
                    return idx
                reach.skip[idx] = RECHECK
                log_event(log, "log scan node has not reached this block yet", host=node["host"], head=head,
                          confirmations=self.confirmations, block=enough)
            if len(self._dead) == len(self.nodes):
                raise NodeFailure(f"扫描日志的节点全部失败（主题位置 {pos}，区块 {lo}）。已完成的进度已保留，"
                                  f"重新执行会接着扫。")
            if waits >= self.transient_retries:
                got = "、".join(f"{self.nodes[i]['host']} 只到 {h - self.confirmations:,}"
                               for i, h in sorted(reach.heads.items()) if i not in self._dead)
                raise NodeFailure(f"扫描节点还没有到区块 {enough:,}（{got}，已减去 {self.confirmations} 个确认）。没扫到的区块"
                                  f"没有记成扫过，已完成的进度已保留，过一会儿重新执行会接着扫。")
            client = self.chain.client
            client.sleep(client.backoff_delay(waits))
            waits += 1
            reach.skip.clear()

    def scan(self, wallet: str, from_block: int, to_block: int, force: bool = False) -> dict[str, Any]:
        """把 [from_block, to_block] 里提到钱包的日志全部取回入库。返回统计。正常返回就说明三个主题位置都扫到了
        to_block；有区块扫不到（节点全部失败，或都还没到那里）时抛 NodeFailure。"""
        if not self.nodes:
            raise NodeFailure("没有可用来扫描日志的节点（配置 chain.logs_scan.nodes 是空的）")
        from_block, to_block = int(from_block), int(to_block)
        if force:
            self.storage.execute("DELETE FROM chain_logs WHERE wallet = ?", [wallet])
            self.storage.execute("DELETE FROM chain_scan_state WHERE wallet = ? AND source = ?", [wallet, SOURCE])
            self.storage.execute("DELETE FROM chain_scan_segments WHERE wallet = ?", [wallet])
        stats: dict[str, Any] = {"from_block": from_block, "to_block": to_block, "positions": {}, "resumed": False,
                                 "new_rows": 0}
        req0, fail0, head0 = self.requests, self.failed_requests, self.head_requests
        hosts: list[str] = []
        current = 0                                            # 正在用的节点：先当成配置里的第一个
        reach = _Reach()
        for pos in POSITIONS:
            st = self._state(wallet, pos)
            if st is None or from_block < int(st["start_block"]) or from_block > int(st["scanned_to_block"]) + 1:
                # 没扫过，或者这次的起点不在已经连续扫过的范围里：从这次的起点重新记
                start, lo = from_block, from_block
                self._save_state(wallet, pos, start, from_block - 1)
                self._trim_segments(wallet, pos, None)
            else:
                start, lo = int(st["start_block"]), int(st["scanned_to_block"]) + 1
                self._trim_segments(wallet, pos, lo - 1)       # 上一次中断在记“谁扫的”和记断点之间：以断点为准
                stats["resumed"] = stats["resumed"] or (lo > from_block and lo <= to_block)
            p_stat = {"segments": 0, "logs": 0, "first_block": lo}
            while lo <= to_block:
                idx = self._node_for(pos, lo, to_block, reach)
                node = self.nodes[idx]
                if idx != current:
                    self._announce_slower(current, idx, wallet, pos, lo, from_block, to_block)
                    current = idx
                hi = min(to_block, reach.usable[idx], lo + self._span[idx] - 1)
                try:
                    logs = self._query(node, pos, wallet, lo, hi)
                except NodeFailure as exc:
                    self._on_failure(idx, lo, hi, exc)
                    continue
                self._on_success(idx, hi - lo + 1)
                self._scan_hosts.add(node["host"])
                rows = self._rows(wallet, logs, node["host"])
                with self.storage.lock:
                    stats["new_rows"] += self.storage.insert_rows("chain_logs", rows, ignore_existing=True,
                                                                  key=("wallet", "tx_hash", "log_index"))
                self._mark_segment(wallet, pos, lo, hi, node["host"])
                self._save_state(wallet, pos, start, hi)
                if node["host"] not in hosts:
                    hosts.append(node["host"])
                p_stat["segments"] += 1
                p_stat["logs"] += len(rows)
                lo = hi + 1
            stats["positions"][pos] = p_stat
        self.storage.checkpoint()
        r = self.storage.rows("SELECT COUNT(*), COUNT(DISTINCT tx_hash) FROM chain_logs WHERE wallet = ? AND "
                              "block_number BETWEEN ? AND ?", [wallet, from_block, to_block])[0]
        stats.update(logs=int(r[0]), txs=int(r[1]), requests=self.requests - req0,
                     failed_requests=self.failed_requests - fail0, hosts=hosts,
                     head_requests=self.head_requests - head0,
                     node_heads={self.nodes[i]["host"]: h for i, h in sorted(reach.heads.items())})
        return stats

    def _announce_slower(self, before: int, idx: int, wallet: str, pos: int, lo: int, from_block: int,
                         to_block: int) -> None:
        """换到一次能查的区块少得多的节点：把预计还要多少次请求写进日志。没有这条提示，看起来只是“变慢了”。"""
        span = self._span[idx]
        if span * SLOWER > self.nodes[before]["max_span"]:
            return
        left = to_block - lo + 1
        for p in POSITIONS:
            if p > pos and before in self._dead:              # 原来的节点已经放弃：后面的主题位置也要靠这个节点
                st = self._state(wallet, p)
                at = int(st["scanned_to_block"]) + 1 if st and int(st["start_block"]) <= from_block else from_block
                left += max(0, to_block - max(at, from_block) + 1)
        need = -(-left // span)
        if need < MANY_REQUESTS:
            return
        per_second = float(self.cfg.get("rate_limits.rpc_logs.refill_per_second") or 1)
        log_event(log, "log scan moved to a node that answers far fewer blocks per request; interrupt and run it again "
                       "later to start from the first node (progress is kept)", level=logging.WARNING,
                  host=self.nodes[idx]["host"], before=self.nodes[before]["host"], span=span, blocks_left=left,
                  estimated_requests=need, estimated_hours=round(need / per_second / 3600, 1))

    def _on_failure(self, idx: int, lo: int, hi: int, exc: NodeFailure) -> None:
        """一次查询失败之后怎么办：瞬时失败按原跨度退避重试；“太大了”和认不出的错误把跨度缩小。"""
        node, width, err = self.nodes[idx], hi - lo + 1, exc.detail or str(exc)
        kind = classify_error(err)
        if kind == "range" and width <= self._widest_ok[idx]:
            # 更宽的它都答应过，不是跨度的问题：多半是网关后面答日志的那台机器还没到这个高度。等一会儿原样再试
            kind = "transient"
        if kind == "transient":
            n = self._transient[idx]
            again = n < self.transient_retries
            if not again and (idx in self._half_tried or width == 1):
                self._dead.add(idx)
                log_event(log, "log scan node abandoned after repeated transient failures", host=node["host"],
                          block=lo, failures=n + 1, err=err[:160])
                return
            what, note = "log scan transient failure, retrying at the same span", {}
            self._transient[idx] = n + 1
            if not again:
                # 恢复到同样宽（或更宽）又失败一整轮：分不清是这一小段太密，还是它一次答不了这么宽，就隔 4 倍的段数再试。不隔开
                # 的话，每成功几段就翻倍回来一次，每次都重走一整轮退避；记成上限不再试的话，过了密的那一小段也回不去，后面全程
                # 都用窄跨度
                waits = [k for w, k in self._failed_at[idx].items() if w <= width]
                after = min(max([self.grow_after, *(4 * k for k in waits)]), 4 ** 6 * self.grow_after)
                self._failed_at[idx][width], note = after, {"retry_after": after}
                self._span[idx], self._ok_run[idx] = width // 2, 0
                if waits:                                     # 靠减半救回来过，不像是坏了：退回一半，重试次数重新数
                    self._transient[idx] = 0
                    what = "log scan transient failures persist, going back to half the span"
                else:                                         # 头一回：放弃之前先减半试一次
                    self._half_tried.add(idx)
                    what = "log scan transient failures persist, trying once at half the span"
            client = self.chain.client
            delay = client.backoff_delay(n)
            log_event(log, what, host=node["host"], width=width, attempt=n, delay=round(delay, 2), err=err[:160],
                      **note)
            client.sleep(delay)
            return
        if width > 1:
            advised = suggested_span(err, lo, hi) if kind == "heavy" else None
            self._span[idx], self._ok_run[idx] = advised or width // 2, 0
            if kind == "range":
                self._refuse(idx, width)
            log_event(log, "log scan range rejected, using a smaller span", host=node["host"], width=width, kind=kind,
                      next_span=self._span[idx], advised=advised is not None, err=err[:160])
        else:
            self._dead.add(idx)
            log_event(log, "log scan node abandoned", host=node["host"], block=lo, err=err[:160])

    def _refuse(self, idx: int, width: int) -> None:
        """节点明说这么宽超限：这次运行里跨度只恢复到比它窄。"""
        self._refused[idx] = width if self._refused[idx] is None else min(self._refused[idx], width)

    def _on_success(self, idx: int, width: int) -> None:
        """成功一段：瞬时失败的计数清零；连续成功够多段就把减半过的跨度翻倍，最多回到配置的 max_span。要翻到的宽度上瞬时
        失败用完过重试的，要等的段数见 _failed_at；别的减半（结果太多、更窄处的失败）恢复起来不受它影响。"""
        self._widest_ok[idx] = max(self._widest_ok[idx], width)
        self._transient[idx] = 0
        self._half_tried.discard(idx)
        self._failed_at[idx] = {w: k if w > width else 0 for w, k in self._failed_at[idx].items()}
        self._ok_run[idx] += 1
        top = self.nodes[idx]["max_span"]
        wider = min(top, self._span[idx] * 2)
        after = max([self.grow_after, *(k for w, k in self._failed_at[idx].items() if w <= wider)])
        if self._ok_run[idx] < after or self._span[idx] >= top:
            return
        self._ok_run[idx] = 0
        if self._refused[idx] is not None and wider >= self._refused[idx]:
            return                                        # 这么宽它答不了
        log_event(log, "log scan span restored", host=self.nodes[idx]["host"], span=self._span[idx], next_span=wider)
        self._span[idx] = wider

    def rollback(self, wallet: str, block: int) -> int:
        """把三个主题位置的断点都回退到 block（不早于各自的起点之前）：block 之后的区块下次重扫。返回回退到的区块。"""
        low = None
        for pos in POSITIONS:
            st = self._state(wallet, pos)
            if st is None:
                continue
            to = max(int(st["start_block"]) - 1, min(int(st["scanned_to_block"]), int(block)))
            self._save_state(wallet, pos, int(st["start_block"]), to)
            self._trim_segments(wallet, pos, to)
            low = to if low is None else min(low, to)
        return int(block) if low is None else low

    # ------------------------------------------------------------------ 交叉核对
    def cross_check(self, wallet: str, from_block: int, to_block: int) -> dict[str, Any]:
        """抽若干个有日志的窗口向另一个节点查同样的条件。status：passed / failed / not_checked。"""
        return self._check_windows(wallet, from_block, to_block, _Peers(self, wallet))[0]

    def _check_windows(self, wallet: str, from_block: int, to_block: int,
                       peers: "_Peers") -> tuple[dict[str, Any], dict[tuple[str, int], int]]:
        """返回 (结果, 另一个节点有而本地没有的日志 -> 区块号)。"""
        ls = self.cfg.get("chain.logs_scan") or {}
        n_win, span = int(ls.get("cross_check_windows", 12)), max(1, int(ls.get("cross_check_span", 100)))
        out: dict[str, Any] = {"status": "not_checked", "windows": 0, "checked_windows": [], "diffs": [],
                               "node": None, "unavailable": False, "note": ""}
        missing: dict[tuple[str, int], int] = {}
        if len(self.nodes) < 2:
            out["note"] = "没有交叉核对：只配置了一个扫描节点（chain.logs_scan.nodes），没有第二个节点可以对照"
            out["unavailable"] = True
            return out, missing
        blocks = [r[0] for r in self.storage.rows(
            "SELECT DISTINCT block_number FROM chain_logs WHERE wallet = ? AND block_number BETWEEN ? AND ? ORDER BY 1",
            [wallet, from_block, to_block])]
        if not blocks:
            out["note"] = "本地没有日志，没有可核对的窗口"
            return out, missing
        if n_win <= 0:
            out.update(status="passed", note="配置为不抽窗口")
            return out, missing
        rng = random.Random(int(ls.get("cross_check_seed", 20261224)))
        picks = rng.sample(blocks, min(n_win, len(blocks)))
        windows = sorted({(max(from_block, b - b % span), min(to_block, b - b % span + span - 1)) for b in picks})
        only_here = 0
        for lo, hi in windows:
            mine = {(r[0], int(r[1])): (int(r[2]), r[3]) for r in self.storage.rows(
                "SELECT tx_hash, log_index, block_number, source_host FROM chain_logs WHERE wallet = ? AND "
                "block_number BETWEEN ? AND ?", [wallet, lo, hi])}
            theirs = peers.ask(lo, hi, {host for _, host in mine.values()})
            if theirs is None:
                continue
            out["checked_windows"].append([lo, hi])
            only_here += len(mine.keys() - theirs.keys())
            for side, other in ((mine, theirs), (theirs, mine)):
                for key in sorted(side.keys() - other.keys()):
                    out["diffs"].append(_diff(key, *side[key], [lo, hi]))
            missing.update({k: theirs[k][0] for k in theirs.keys() - mine.keys()})
        out["windows"] = len(out["checked_windows"])
        out["node"] = "、".join(peers.used) or None
        if out["diffs"]:
            out["status"] = "failed"
            out["note"] = f"两个节点的日志集合不同：{len(out['diffs'])} 条只在一边出现" + (
                f"（{only_here} 条只在本地有，可能是第二个节点漏了，不因此回退断点）" if only_here else "")
        elif out["windows"] < len(windows):
            out["unavailable"] = True
            out["note"] = (f"没有交叉核对：{len(windows) - out['windows']} 个窗口没有第二个可用的节点" + peers.why())
        else:
            out["status"] = "passed"
            out["note"] = f"{len(windows)} 个窗口（每个 {span} 个区块）在 {out['node']} 上的日志集合与扫描结果相同"
        return out, missing

    # ------------------------------------------------------------------ 本地没有日志的地方
    def _others(self, wallet: str) -> list[dict]:
        """没有“谁扫的”记录时（更早的版本扫的）可以拿来对照的节点：不是日志里记着的、也不是这次扫描用过的那些；
        都没有就认为是第一个节点扫的。每个节点都扫过一部分时，只排除存下日志最多的那个。"""
        counts = dict(self.storage.rows("SELECT source_host, COUNT(*) FROM chain_logs WHERE wallet = ? GROUP BY 1",
                                        [wallet]))
        used = set(counts) | self._scan_hosts
        if not used and self.nodes:
            used = {self.nodes[0]["host"]}
        others = [n for n in self.nodes if n["host"] not in used]
        if not others and len(self.nodes) > 1:
            main = max(self.nodes, key=lambda n: counts.get(n["host"], 0))["host"]
            others = [n for n in self.nodes if n["host"] != main]
        return others

    @staticmethod
    def _empty_windows(blocks: list[int], lo: int, hi: int, n: int, span: int, rng: random.Random) -> list[tuple]:
        """在没有本地日志的区块里取 n 个窗口（每个最多 span 个区块）。把每段空白切成小段：小段总数不超过 n 就全取；
        否则一半取自最长的几段空白（悄悄漏掉的一段会表现为一段异常长的空白），一半在全部小段里随机取。"""
        gaps, prev = [], lo - 1
        for b in blocks + [hi + 1]:
            if b - prev > 1:
                gaps.append((prev + 1, b - 1))
            prev = b
        if n <= 0 or not gaps:
            return []
        counts = [-(-(ge - gs + 1) // span) for gs, ge in gaps]
        cum, total = [], 0
        for c in counts:
            total += c
            cum.append(total)

        def piece(g: int, k: int) -> tuple[int, int]:
            gs, ge = gaps[g]
            return gs + k * span, min(ge, gs + (k + 1) * span - 1)
        if total <= n:
            return [piece(g, k) for g in range(len(gaps)) for k in range(counts[g])]
        picked: set[tuple[int, int]] = set()
        for g in sorted(range(len(gaps)), key=lambda i: (-(gaps[i][1] - gaps[i][0]), i))[:(n + 1) // 2]:
            picked.add(piece(g, rng.randrange(counts[g])))
        while len(picked) < n:
            i = rng.randrange(total)
            g = bisect.bisect_right(cum, i)
            picked.add(piece(g, i - (cum[g - 1] if g else 0)))
        return sorted(picked)

    def verify_coverage(self, wallet: str, from_block: int, to_block: int) -> dict[str, Any]:
        """完整的交叉核对：cross_check（有日志的窗口）之外，再查本地没有日志的窗口和“最早一条日志”。
        返回值的键与 cross_check 相同，另有 empty_windows、checked_empty_windows、first_log、rolled_back_to。
        第二个节点有、本地没有的日志一律算失败，并把断点回退到最早那条之前。"""
        ls = self.cfg.get("chain.logs_scan") or {}
        from_block, to_block = int(from_block), int(to_block)
        peers = _Peers(self, wallet)
        out, missing = self._check_windows(wallet, from_block, to_block, peers)
        out.update(empty_windows=0, checked_empty_windows=[], first_log={"status": "not_checked"},
                   rolled_back_to=None)
        if len(self.nodes) < 2:
            return out
        span = max(1, int(ls.get("cross_check_span", 100)))
        blocks = [int(r[0]) for r in self.storage.rows(
            "SELECT DISTINCT block_number FROM chain_logs WHERE wallet = ? AND block_number BETWEEN ? AND ? ORDER BY 1",
            [wallet, from_block, to_block])]

        def compare(lo: int, hi: int, whole: bool = False) -> dict | None:
            """本地在 [lo, hi] 里没有日志：第二个节点有的都是漏掉的。没有可问的节点返回 None。"""
            got = peers.ask(lo, hi, whole=whole)
            for key in sorted(got or {}):
                if key not in missing:
                    out["diffs"].append(_diff(key, *got[key], [lo, hi]))
                missing[key] = got[key][0]
            return got

        first = blocks[0] if blocks else None
        end = (first - 1) if first is not None else to_block
        total = max(0, end - from_block + 1)
        fl: dict[str, Any] = {"status": "passed", "local": first, "other": None, "blocks_checked": 0,
                              "blocks_not_checked": 0}
        out["first_log"] = fl
        whole = None if blocks else compare(from_block, to_block, whole=True)       # 本地一条都没有：先试着问完整个范围
        windows: list[tuple[int, int]] = []
        if whole is not None:
            fl["blocks_checked"] = total
        else:
            # ---- 2. 本地没有日志的窗口
            rng = random.Random(int(ls.get("cross_check_seed", 20261224)) + 1)
            windows = self._empty_windows(blocks, from_block, to_block, int(ls.get("cross_check_empty_windows", 6)),
                                          span, rng)
            out["checked_empty_windows"] = [[lo, hi] for lo, hi in windows if compare(lo, hi) is not None]
            # ---- 3. 最早一条日志：本地最早一条之前，第二个节点不应当有日志
            step = peers.span(from_block, end) if total else None
            if total and step is None:
                fl["status"] = "not_checked"
            elif total:
                k = max(1, int(ls.get("cross_check_first_log_segments", 4)))
                if total <= step * 2 * k:
                    segs = [(a, min(end, a + step - 1)) for a in range(from_block, end + 1, step)]
                else:                                     # 查不了这么大的范围：起点之后 k 段，本地最早日志之前 k 段
                    segs = [(from_block + i * step, from_block + (i + 1) * step - 1) for i in range(k)]
                    if first is not None:
                        segs += [(end - (i + 1) * step + 1, end - i * step) for i in reversed(range(k))]
                for lo, hi in segs:
                    if compare(lo, hi) is None:
                        fl["status"] = "not_checked"
                        break
                    fl["blocks_checked"] += hi - lo + 1
            fl["blocks_not_checked"] = total - fl["blocks_checked"]
        early = [blk for blk in missing.values() if from_block <= blk <= end]
        if early:
            fl.update(status="failed", other=min(early))
        out["empty_windows"] = len(out["checked_empty_windows"])
        out["node"] = "、".join(peers.used) or None
        empty_skipped = len(windows) - out["empty_windows"]

        # ---- 结论
        notes = [out["note"]] if out["note"] else []
        if windows:
            notes.append(f"另抽 {out['empty_windows']} 个本地没有日志的窗口"
                         + (f"（还有 {empty_skipped} 个没有第二个可用的节点）" if empty_skipped else "")
                         + ("，第二个节点上也没有日志" if not any(
                             d["window"] in out["checked_empty_windows"] for d in out["diffs"]) else
                            "，其中有窗口第二个节点上有日志、本地没有"))
        if fl["status"] == "failed":
            notes.append(f"第二个节点上提到钱包的最早一条日志在区块 {fl['other']:,}，早于本地最早的一条"
                         + (f"（区块 {first:,}）" if first is not None else "（本地一条都没有）"))
        elif fl["status"] == "not_checked":
            notes.append("“最早一条日志”没有核对：第二个节点查不了本地最早日志之前的区块" + peers.why(last=True))
        elif first is None:
            notes.append(f"第二个节点从起点起查了 {fl['blocks_checked']:,} 个区块，也没有日志"
                         + ("" if fl["blocks_not_checked"] else "（整个范围都对照过了）"))
        elif total:
            notes.append(
                f"本地最早的一条日志在区块 {first:,}，第二个节点在它之前查了 {fl['blocks_checked']:,} 个区块，没有更早的日志"
                + (f"（它一次只能查 {step:,} 个区块，只查了起点之后和本地最早日志之前的各几段，"
                   f"中间 {fl['blocks_not_checked']:,} 个区块没有对照）" if fl["blocks_not_checked"] else ""))
        if missing:
            # 本地漏了日志：这一段不能留在“已扫过”的状态里
            out["rolled_back_to"] = self.rollback(wallet, min(missing.values()) - 1)
            out["status"] = "failed"
            notes.insert(0, f"第二个节点有 {len(missing)} 条日志本地没有，扫描漏了这一段")
            notes.append(f"已把扫描断点回退到区块 {out['rolled_back_to']:,}，下一次执行会从那里重扫；"
                         f"同一个节点仍然漏的话，在 chain.logs_scan.nodes 里换一个节点")
        elif not blocks and fl["blocks_not_checked"]:
            out.update(status="not_checked", unavailable=True)
            notes.insert(0, f"没有核对：本地一条日志都没有，第二个节点只对照了 {fl['blocks_checked']:,} 个区块，还有 "
                            f"{fl['blocks_not_checked']:,} 个没有对照，分不清是钱包没有活动，还是扫描节点什么都没给")
        elif out["status"] != "failed":
            done = not out["unavailable"] and not empty_skipped and fl["status"] == "passed"
            out.update(status="passed" if done else "not_checked", unavailable=not done)
        out["note"] = "；".join(notes)
        return out


def _diff(key: tuple[str, int], block: int, host: str, window: list[int]) -> dict[str, Any]:
    return {"tx_hash": key[0], "log_index": key[1], "block_number": block, "only_on": host, "window": window}


class _Peers:
    """一次交叉核对里的“另一个节点”。每一段都问没有扫过它的节点；各节点的高度只问一次，超出它高度的不问（有的节点
    只会答一个空列表）；重试用完仍然失败的节点这一次不再问，不在每个窗口上都等一遍。"""

    def __init__(self, scanner: LogScanner, wallet: str):
        self.scanner, self.wallet = scanner, wallet
        self.heads: dict[str, int | None] = {}                 # 主机名 -> 高度；None：这一次不再问它
        self.used: list[str] = []
        self.failures: list[str] = []
        self.scanned: dict[int, list[tuple[int, int, str]]] = {}
        for pos, a, b, host in scanner.storage.rows(
                "SELECT topic_pos, from_block, to_block, host FROM chain_scan_segments WHERE wallet = ? ORDER BY 1, 2",
                [wallet]):
            self.scanned.setdefault(int(pos), []).append((int(a), int(b), host))

    def why(self, last: bool = False) -> str:
        """没有对照的原因，写在说明的括号里。"""
        reasons = list(dict.fromkeys(self.failures))
        return "（" + "；".join(reasons[-1:] if last else reasons[:2]) + "）" if reasons else ""

    def _pieces(self, pos: int, lo: int, hi: int) -> list[tuple[int, int, str | None]]:
        """[lo, hi] 按当初由谁扫的切成几段；没有记录的（更早的版本扫的）写 None。"""
        out, at = [], lo
        for a, b, host in self.scanned.get(pos, []):
            if b < at or a > hi:
                continue
            if a > at:
                out.append((at, a - 1, None))
            out.append((max(a, at), min(b, hi), host))
            at = min(b, hi) + 1
        return out + ([(at, hi, None)] if at <= hi else [])

    def _candidates(self, host: str | None, local_hosts) -> list[dict]:
        if host is not None:
            return [n for n in self.scanner.nodes if n["host"] != host]
        if local_hosts:                                        # 没有记录：看这个窗口里的日志是谁给的
            return [n for n in self.scanner.nodes if n["host"] not in local_hosts]
        return self.scanner._others(self.wallet)

    def span(self, lo: int, hi: int) -> int | None:
        """[lo, hi] 里要问的那些节点一次最多能查多少个区块（取最小的）；有哪一段没有可问的节点返回 None。"""
        nodes = [self._candidates(host, ()) for pos in POSITIONS for _, _, host in self._pieces(pos, lo, hi)]
        return min(c[0]["max_span"] for c in nodes) if all(nodes) else None

    def _query(self, node: dict, pos: int, lo: int, hi: int, whole: bool) -> list[dict] | None:
        sc, host = self.scanner, node["host"]
        try:
            if host not in self.heads:
                self.heads[host] = None
                self.heads[host] = sc._head(node)
            head = self.heads[host]
            if head is None:
                return None
            if hi > head:
                self.failures.append(f"{host}: 它的高度是 {head:,}，还没有到区块 {hi:,}")
                return None
            step = hi - lo + 1 if whole else node["max_span"]
            if hi - lo + 1 > step * MAX_STEPS:                 # 本来要问的节点问不了，换到了一次只能查很少区块的节点
                self.failures.append(f"{host}: 一次只能查 {step:,} 个区块，区块 {lo:,}–{hi:,} 太多了")
                return None
            return [lg for a in range(lo, hi + 1, step) for lg in sc._patiently(
                lambda a=a: sc._query(node, pos, self.wallet, a, min(hi, a + step - 1)))]
        except NodeFailure as exc:
            self.failures.append(f"{host}: {str(exc)[:120]}")
            if classify_error(exc.detail) == "transient":
                self.heads[host] = None
            return None

    def ask(self, lo: int, hi: int, local_hosts=(), whole: bool = False) -> dict[tuple[str, int], tuple[int, str]] | None:
        """另一个节点上 [lo, hi] 里提到钱包的日志：(交易哈希, 日志序号) -> (区块号, 问的是哪个节点)。
        有哪一段没有问成就返回 None：这个窗口没有对照。whole：不按节点的 max_span 切，一次问完。"""
        got: dict[tuple[str, int], tuple[int, str]] = {}
        for pos in POSITIONS:
            for a, b, scanned_by in self._pieces(pos, lo, hi):
                logs = None
                for node in self._candidates(scanned_by, local_hosts):
                    logs = self._query(node, pos, a, b, whole)
                    if logs is not None:
                        break
                if logs is None:
                    return None
                if node["host"] not in self.used:
                    self.used.append(node["host"])
                for lg in logs:
                    if not lg.get("removed"):
                        got[(str(lg["transactionHash"]).lower(), int(_hex_int(lg["logIndex"])))] = \
                            (int(_hex_int(lg["blockNumber"])), node["host"])
        return got

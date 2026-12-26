"""链上重建的 STEP 1（需要密钥的来源）：区块浏览器的账户接口（Etherscan V2，Polygon 是 chainid=137）。

txlist、txlistinternal、tokentx、token1155tx 四个接口按区块范围分段取，先问一次“最早的一行在哪个区块”，把“没有交易”当正常的
空结果。怎样保证不漏：

- 一段返回的行数达到接口一次返回的上限说明被截断：把这一段对半拆开重取，直到每段都不满；
  拆到单个区块仍然是满的就报错停下，不能当成取完。接口答复“查询超时、请缩小范围”时同样对半拆开。
  免费档每次请求最多返回 1,000 行（2026-07-01 起；此前是 10,000 行），所以每页默认取 1,000 行。
  再加一道保险：即使把 page_size 配得更大（付费档），返回的行数恰好等于已知的服务端上限
  （chain.etherscan.server_row_caps，默认 1,000 和 10,000）时也按“可能被截断”处理，继续拆分。
  代价是某一段恰好这么多行时多拆一次，无害。
  服务端的上限以后还可能再下调，到时返回的行数既没到每页行数、也不等于已知的上限。所以每个非空的段取完后
  再发一次确认请求（见 _confirm）：设取到的最大区块里有 m 行，问这一段倒数第 m + 1 行在哪个区块。在更早的区块里
  （或者没有这一行）才是取完了；在更晚的区块、或者仍在最大的这个区块里，就是还有没取到的行，照样对半拆开，并把
  这个行数记成新的上限。只看它在哪个区块，不依赖同一区块内各行的先后（接口没有保证；真实归档里倒序是正序的严格
  反转）。确认请求自己超时、或者答得自相矛盾，是“问不出来”：只拆开重取，不记上限；拆到单个区块仍然问不出来，
  就相信取到的行。
  还是发现不了的：接口正序、倒序都没有给的行（还没有索引到，或者索引里缺行）；行数没到上限却缺了中间的行；
  单个区块上确认请求也问不出来、而它又正好被截断。这几种靠余额恒等式和 --source both 的逐交易比对发现。
- “最早的一行在哪个区块”的探测请求遇到“查询超时”（交易极多的钱包）时，不靠它了，从起点一段一段取。
- 限速：免费档每秒 3 次、每天 100,000 次（见配置 rate_limits.etherscan）。
- `No transactions found` / `No records found` 是正常的空结果，不重试。
- 报错要分清：限速 -> 等一会儿重试；密钥无效或缺失 -> 参数错误（EtherscanKeyError）；其他 NOTOK -> 接口错误
  （EtherscanError）。哪一种都不能当成“没有交易”。
- 返回的行里有读不出区块号、或没有交易哈希的（字段改了名，或给了空值），同样是接口错误：不存，断点也不动。
- 断点：表 chain_scan_state 按（钱包、来源、接口名）记“已经取到哪个区块”，重跑从下一个区块接着取。
- 密钥只从环境变量 ETHERSCAN_API_KEY 读。日志里不带查询参数；异常信息经过 redact；原始归档里密钥写成 ***
  （见 log.mask_params、log.mask_url）。

账户接口不给日志序号，也不给 OrderFilled，所以它只用来得到交易哈希的清单；日志由调用方逐个取回执得到。

字段名集中放在 FIELDS 里。它们是按 Etherscan 的文档写的，已经用真实的免费档密钥在真实钱包上验证过
（四个接口的字段名、“没有交易”的空结果、与日志扫描来源逐交易比对都对得上）；接口以后改了字段名，只改这里。
"""

from __future__ import annotations

import json
from typing import Any

from pm_data.config import Config
from pm_data.http import ApiClient
from pm_data.log import get_logger, log_event, redact
from pm_data.storage import Storage, utcnow_naive

log = get_logger("etherscan")

SOURCE = "etherscan"
ACTIONS = ("txlist", "txlistinternal", "tokentx", "token1155tx")
# 四个接口都有的三个字段：区块号、时间（秒）、交易哈希。其余字段原样存在 row_json 里。
FIELDS = {"block": "blockNumber", "ts": "timeStamp", "hash": "hash"}
EMPTY_MESSAGES = ("no transactions found", "no records found")
# 确认请求的三种结果：取完了、还有没取到的行、问不出来
COMPLETE, TRUNCATED, UNANSWERED = "complete", "truncated", "unanswered"


class EtherscanError(Exception):
    """区块浏览器接口报错（不是“没有交易”）。命令行里退出码为 3。"""


class EtherscanKeyError(Exception):
    """没有密钥，或密钥不被接受。命令行里按参数错误处理，退出码为 2。"""


class EtherscanRangeTooHeavy(EtherscanError):
    """这一段的结果太多，接口处理不了（查询超时、结果窗口过大）：调用方把范围对半拆开重取。"""


def _int(v: Any) -> int | None:
    try:
        return int(str(v), 16) if str(v).lower().startswith("0x") else int(v)
    except (TypeError, ValueError):
        return None


class EtherscanCollector:
    def __init__(self, cfg: Config, client: ApiClient, storage: Storage):
        self.cfg, self.client, self.storage = cfg, client, storage
        es = cfg.get("chain.etherscan") or {}
        self.base_url = str(es.get("base_url", "https://api.etherscan.io/v2/api"))
        self.block_span = max(1, int(es.get("block_span", 50000)))
        self.page_size = max(1, int(es.get("page_size", 1000)))
        # 已知的服务端单次上限：返回恰好这么多行时不能相信“已经取完”
        self.row_caps = {int(x) for x in (es.get("server_row_caps") or [1000, 10000])}
        self.learned_caps: set[int] = set()                         # 其中这次运行里自己发现的
        self.probe = bool(es.get("probe_first_block", True))
        self.confirm = bool(es.get("confirm_last_row", True))       # 每个非空段取完后确认后面没有别的行
        self.chain_id = int(cfg.get("chain.chain_id", 137))
        self.max_rate_retries = int(cfg.get("http.max_retries", 6))
        self.requests = self.splits = self.rate_limited = self.probe_timeouts = 0
        self.confirms = self.unanswered = 0                         # 确认请求的次数；其中问不出来的

    # ------------------------------------------------------------------ 单次请求
    def call(self, action: str, wallet: str, start: int, end: int, offset: int | None = None,
             sort: str = "asc", page: int = 1) -> list[dict]:
        """一次账户接口请求。空结果返回 []；报错按种类抛出，绝不返回空列表。返回的每一行都有区块号和交易哈希。"""
        key = self.cfg.env("ETHERSCAN_API_KEY")
        if not key:
            raise EtherscanKeyError("没有区块浏览器的密钥：把 ETHERSCAN_API_KEY 写进当前目录的 .env（参考 .env.example），"
                                    "或者改用 --source rpc-logs（免密钥）")
        params = {"chainid": self.chain_id, "module": "account", "action": action, "address": wallet,
                  "startblock": int(start), "endblock": int(end), "page": int(page),
                  "offset": int(offset or self.page_size), "sort": sort, "apikey": key}
        attempt = 0
        while True:
            self.requests += 1
            res = self.client.request("GET", self.base_url, params=params, rate_group="etherscan", source=SOURCE,
                                      endpoint=action)
            body = res.payload
            if not isinstance(body, dict):
                raise EtherscanError(f"{action}：返回的不是 JSON 对象")
            status, message, result = str(body.get("status")), str(body.get("message") or ""), body.get("result")
            if status == "1" and isinstance(result, list):
                bad = sum(1 for r in result if not isinstance(r, dict) or _int(r.get(FIELDS["block"])) is None
                          or not str(r.get(FIELDS["hash"]) or "").strip())
                if bad:
                    raise EtherscanError(f"{action}（区块 {int(start):,}–{int(end):,}）：返回的 {len(result):,} 行里有 {bad:,} "
                                         f"行缺少区块号或交易哈希，接口可能改了字段名（见 collectors/etherscan.py 的 FIELDS）。"
                                         f"这一段没有入库，也没有记成取过")
                return result
            if status == "0" and message.strip().lower().startswith(EMPTY_MESSAGES):
                return []                               # 正常的空结果：不重试
            text = redact(result if isinstance(result, str) else message)[:200]
            low = text.lower()
            if "rate limit" in low:
                self.rate_limited += 1
                if attempt >= self.max_rate_retries:
                    raise EtherscanError(f"{action}：一直被限速（{text}）。稍后重新执行，会从断点继续")
                delay = self.client.backoff_delay(attempt)
                log_event(log, "explorer rate limited, waiting", action=action, attempt=attempt, delay=round(delay, 2))
                self.client.sleep(delay)
                attempt += 1
                continue
            if "invalid api key" in low or "missing api key" in low:
                raise EtherscanKeyError("区块浏览器不接受这个密钥（接口答复：" + text + "）。检查 .env 里的 "
                                        "ETHERSCAN_API_KEY，或者改用 --source rpc-logs（免密钥）")
            if "timeout" in low or "smaller result" in low or "result window is too large" in low:
                raise EtherscanRangeTooHeavy(f"{action}（区块 {int(start):,}–{int(end):,}）：{text}")
            raise EtherscanError(f"{action}（区块 {int(start):,}–{int(end):,}）：{text or '接口返回了无法识别的内容'}")

    def may_be_truncated(self, n_rows: int) -> bool:
        """这一次返回的行数是否可能被截断：达到每页行数，或恰好等于已知的服务端单次上限。"""
        return n_rows >= self.page_size or n_rows in self.row_caps

    def _confirm(self, action: str, wallet: str, start: int, end: int, rows: list[dict]) -> str:
        """取到的行是不是 [start, end] 的全部。设取到的最大区块里有 m 行，问倒数第 m + 1 行（sort=desc、offset=1、
        第 m + 1 页）：取完了的话，它在更早的区块里，或者根本没有这一行。它仍在最大的这个区块里时，再从这个区块起
        重取一次，以实际有多少行为准。返回 COMPLETE、TRUNCATED 或 UNANSWERED。"""
        blocks = [_int(r[FIELDS["block"]]) for r in rows]
        top = max(blocks)
        m = blocks.count(top)
        self.confirms += 1
        try:
            after = self.call(action, wallet, start, end, offset=1, sort="desc", page=m + 1)
            if not after:                                   # 更早的区块里明明还有行却答“没有”：自相矛盾
                return COMPLETE if m == len(rows) else UNANSWERED
            block = _int(after[0][FIELDS["block"]])
            if block < top:
                return COMPLETE
            if block > top or m == len(rows):
                return TRUNCATED
            n = len(self.call(action, wallet, top, end))
        except EtherscanRangeTooHeavy:
            return UNANSWERED
        return TRUNCATED if n > m else COMPLETE if n == m else UNANSWERED

    def fetch_range(self, action: str, wallet: str, start: int, end: int) -> list[dict]:
        """[start, end] 里的全部行。行数达到上限说明可能被截断：对半拆开重取；单个区块仍然满就报错。
        行数没到上限的非空段再确认一次（见 _confirm）：还有没取到的行，或者问不出来，同样拆开。"""
        try:
            rows = self.call(action, wallet, start, end)
        except EtherscanRangeTooHeavy:
            if start >= end:
                raise
            rows = None                                 # 接口说这一段太大：同样对半拆开
        full = rows is not None and self.may_be_truncated(len(rows))
        # 单个区块的行数正好等于这次运行里自己发现的上限：那个上限可能是误会（两次请求之间多索引到一行），先确认再说
        doubtful = full and start >= end and len(rows) in self.learned_caps
        if rows is not None and (not full or doubtful):
            state = self._confirm(action, wallet, start, end, rows) if rows and self.confirm else COMPLETE
            if state == COMPLETE:
                return rows
            if state == UNANSWERED:                     # 不知道取完没有：只拆开重取，不能据此认为有新的上限
                self.unanswered += 1
                log_event(log, "explorer did not confirm that a segment is complete", action=action, start=start,
                          end=end, rows=len(rows))
                if start >= end and not full:           # 拆不动了：相信取到的行
                    return rows
            elif not full:                              # 服务端的单次上限比已知的还低：记住这个行数，之后直接拆
                self.row_caps.add(len(rows))
                self.learned_caps.add(len(rows))
                log_event(log, "explorer returned fewer rows than exist, new server cap learned", action=action,
                          start=start, end=end, rows=len(rows))
        if start >= end:
            cap = min([c for c in self.row_caps | {self.page_size} if c >= len(rows)], default=self.page_size)
            raise EtherscanError(f"{action}：单个区块 {int(start):,} 就返回了 {len(rows):,} 行，达到接口一次返回的上限 "
                                 f"{cap:,}，后面的行取不到，不能当成取完")
        self.splits += 1
        mid = (int(start) + int(end)) // 2
        log_event(log, "explorer range too heavy, splitting", action=action, start=start, end=end,
                  rows=None if rows is None else len(rows))
        return self.fetch_range(action, wallet, start, mid) + self.fetch_range(action, wallet, mid + 1, end)

    def first_block(self, action: str, wallet: str, start: int, end: int) -> int | None:
        """[start, end] 里最早的一行所在的区块；一行都没有返回 None。"""
        rows = self.call(action, wallet, start, end, offset=1)
        return _int(rows[0][FIELDS["block"]]) if rows else None

    # ------------------------------------------------------------------ 断点
    def _state(self, wallet: str, action: str) -> dict | None:
        rows = self.storage.dicts("SELECT start_block, scanned_to_block FROM chain_scan_state WHERE wallet = ? AND "
                                  "source = ? AND stream = ?", [wallet, SOURCE, action])
        return rows[0] if rows else None

    def _save_state(self, wallet: str, action: str, start: int, scanned_to: int) -> None:
        with self.storage.lock:
            self.storage.execute("DELETE FROM chain_scan_state WHERE wallet = ? AND source = ? AND stream = ?",
                                 [wallet, SOURCE, action])
            self.storage.insert_rows("chain_scan_state", [{
                "wallet": wallet, "source": SOURCE, "stream": action, "topic_pos": None, "start_block": start,
                "scanned_to_block": scanned_to, "updated_at_utc": utcnow_naive()}])

    def _store(self, wallet: str, action: str, start: int, end: int, rows: list[dict]) -> None:
        now = utcnow_naive()
        out = [{"wallet": wallet, "source_action": action, "block_number": _int(r.get(FIELDS["block"])),
                "tx_hash": str(r.get(FIELDS["hash"]) or "").lower(), "ts": _int(r.get(FIELDS["ts"])),
                "row_json": json.dumps(r, ensure_ascii=False, sort_keys=True), "fetched_at_utc": now} for r in rows]
        with self.storage.lock:
            # 同一段重取时先删掉这一段原有的行（中断在“入库之后、记断点之前”时不会留下重复）
            self.storage.execute("DELETE FROM chain_account_rows WHERE wallet = ? AND source_action = ? AND "
                                 "block_number BETWEEN ? AND ?", [wallet, action, int(start), int(end)])
            self.storage.insert_rows("chain_account_rows", out)

    # ------------------------------------------------------------------ 整个范围
    def index(self, wallet: str, from_block: int, to_block: int, force: bool = False) -> dict[str, Any]:
        """四个接口各取一遍 [from_block, to_block]，行存进 chain_account_rows。返回统计。"""
        if not self.cfg.env("ETHERSCAN_API_KEY"):
            self.call(ACTIONS[0], wallet, from_block, to_block)          # 统一从这里报“没有密钥”
        from_block, to_block = int(from_block), int(to_block)
        if force:
            self.storage.execute("DELETE FROM chain_account_rows WHERE wallet = ?", [wallet])
            self.storage.execute("DELETE FROM chain_scan_state WHERE wallet = ? AND source = ?", [wallet, SOURCE])
        req0, split0, rate0 = self.requests, self.splits, self.rate_limited
        confirm0, probe0, unanswered0 = self.confirms, self.probe_timeouts, self.unanswered
        stats: dict[str, Any] = {"actions": {}, "resumed": False, "block_span": self.block_span,
                                 "page_size": self.page_size}
        for action in ACTIONS:
            st = self._state(wallet, action)
            a_stat: dict[str, Any] = {"segments": 0, "first_block": None}
            if st is None or from_block < int(st["start_block"]) or from_block > int(st["scanned_to_block"]) + 1:
                start, lo = from_block, from_block
                if self.probe:
                    try:
                        first = self.first_block(action, wallet, from_block, to_block)
                    except EtherscanRangeTooHeavy as exc:
                        # 交易极多的钱包，连这个探测都可能查到超时：不靠它了，从起点一段一段取
                        self.probe_timeouts += 1
                        a_stat["probe"] = "timeout"
                        log_event(log, "explorer first-block probe too heavy, walking from the start", action=action,
                                  err=str(exc)[:160])
                    else:
                        a_stat["first_block"] = first
                        # 最早的一行之前都是空的，直接跳过；一行都没有就整段记为取完
                        lo = to_block + 1 if first is None else max(from_block, first)
                self._save_state(wallet, action, start, lo - 1)
            else:
                start, lo = int(st["start_block"]), int(st["scanned_to_block"]) + 1
                stats["resumed"] = stats["resumed"] or (from_block < lo <= to_block)
            while lo <= to_block:
                hi = min(to_block, lo + self.block_span - 1)
                rows = self.fetch_range(action, wallet, lo, hi)
                self._store(wallet, action, lo, hi, rows)
                self._save_state(wallet, action, start, hi)
                a_stat["segments"] += 1
                lo = hi + 1
            a_stat["rows"] = self.storage.count("chain_account_rows", "wallet = ? AND source_action = ? AND "
                                                "block_number BETWEEN ? AND ?", [wallet, action, from_block, to_block])
            stats["actions"][action] = a_stat
        self.storage.checkpoint()
        stats.update(requests=self.requests - req0, splits=self.splits - split0,
                     rate_limited=self.rate_limited - rate0, confirm_requests=self.confirms - confirm0,
                     confirm_unanswered=self.unanswered - unanswered0,
                     probe_timeouts=self.probe_timeouts - probe0,
                     txs=len(self.transactions(wallet, from_block, to_block)))
        return stats

    def transactions(self, wallet: str, from_block: int, to_block: int) -> list[dict]:
        """四个接口的交易哈希合并去重：每笔一行，写明它出现在哪几个接口里。按区块排序。"""
        rows = self.storage.rows(
            "SELECT tx_hash, MIN(block_number), MIN(ts), list(DISTINCT source_action) FROM chain_account_rows "
            "WHERE wallet = ? AND block_number BETWEEN ? AND ? AND tx_hash <> '' GROUP BY 1 ORDER BY 2, 1",
            [wallet, int(from_block), int(to_block)])
        return [{"tx_hash": r[0], "block_number": r[1], "ts": r[2], "actions": sorted(r[3])} for r in rows]

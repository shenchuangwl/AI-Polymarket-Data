"""成交和活动数据流的增量、可续传拉取（按时间戳整组入库）。

移植自 polymarket_data_crypto 的 incremental.py，并改掉了三个会漏数据的问题：

1. 不带起始时间会少数据：`start` 缺省或为 0 时接口只返回最近三年。这里总是发送 `start >= 1`。
2. 完全相同的多笔成交会丢失：原代码只在单页内给相同的行编号，分到两页时第二页的被当成重复丢掉。
   这里按时间戳整组入库：每页最后一个时间戳的行先留着，等这个时间戳的行到齐后再一起编号入库。
3. 续传：断点记录“最后一个完整的时间戳”，续传时以它为新的时间边界重新查询，不用旧游标
   （旧游标续传时，上一页留着没入库的那组行会丢）。

成交很多的钱包，有些页会连续超时（503），一直重试同一页也不行。这时同样从已入库的边界重新查询，每换一次至少前进一页；
新查询的第一页用满重试次数仍然失败才报错。

`start` 和 `end` 都是闭区间：两次运行的窗口共用端点时，边界那一秒的行会被取两次，
靠（行键、出现序号）去重，只算一次。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from pm_data.http import ApiClient, Endpoint, HttpError, PaginationError
from pm_data.log import get_logger, log_event

log = get_logger("incremental")

PAGE_RETRIES = 4                 # 这次查询已经有行入库之后，一页最多重试几次；再失败就从入库的边界重新查询

_SINCE_RE = re.compile(r"^(\d+)([smhdw])$")
_UNIT_S = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 7 * 86400}


def now_unix() -> int:
    return int(datetime.now(timezone.utc).timestamp())


def resolve_since(spec: str | int | None, now: int) -> int:
    """'all' -> 1（不是 0：0 会被接口当成“最近三年”）；'90d' -> now - 90 天；'2026-06-01' -> 当天 0 点（UTC）；
    整数 -> 原样（至少为 1）。"""
    if spec is None or spec == "" or spec == "all":
        return 1
    if isinstance(spec, int):
        return max(spec, 1)
    s = str(spec).strip()
    if s.isdigit():
        return max(int(s), 1)
    m = _SINCE_RE.match(s)
    if m:
        return max(now - int(m.group(1)) * _UNIT_S[m.group(2)], 1)
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"看不懂的时间 {s!r}，要写 90d 这样的时长，或 2026-06-01 这样的日期") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return max(int(dt.timestamp()), 1)


def slices(start: int, end: int, size: int | None) -> list[tuple[int, int]]:
    """把闭区间 [start, end] 切成互不重叠的段，最新的在前。原代码相邻两段共用端点，边界上的行会取两次；
    这里后一段的 end 是前一段的 start - 1。"""
    start = max(int(start), 1)
    if not size or end - start < size:
        return [(start, end)]
    out, hi = [], int(end)
    while hi >= start:
        lo = max(start, hi - size + 1)
        out.append((lo, hi))
        hi = lo - 1
    return out


@dataclass
class FeedSpec:
    """一个按时间排序的数据流。"""

    name: str                                  # activity | trades_all | trades_taker
    endpoint: Endpoint
    params: dict                               # 每一页都要原样带上的过滤条件
    direction: str                             # ASC（旧的在前）或 DESC（新的在前）
    table: str
    normalize: Callable[[dict], dict]          # 接口的一行 -> 表的一行（含 ts、row_key，不含 dup_seq）
    key: tuple[str, ...]                       # 表的主键列
    fixed: dict = field(default_factory=dict)  # 写进每一行的固定列（如 variant）
    where: str = ""                            # 这个流在表里的范围（如 variant = 'all'）


@dataclass
class FeedResult:
    feed: str
    rows_returned: int = 0       # 接口返回的行数（含边界上再次取回的）
    rows_refetched: int = 0      # 其中已经入库过的（只算一次）
    rows_stored: int = 0         # 本次新增入库的行数
    pages: int = 0
    window: tuple[int, int] | None = None
    skipped: bool = False

    @property
    def consistent(self) -> bool:
        return self.rows_returned - self.rows_refetched == self.rows_stored


def number_repeats(rows: list[dict]) -> list[dict]:
    """给完全相同的行编出现序号 dup_seq（0、1、2…）。调用方保证同一个时间戳的行都在这一批里。"""
    seen: dict[str, int] = {}
    for r in rows:
        n = seen.get(r["row_key"], 0)
        seen[r["row_key"]] = n + 1
        r["dup_seq"] = n
    return rows


class FeedWalker:
    """拉取一个数据流的时间窗口：整组入库、断点续传、重复执行只补新增。"""

    def __init__(self, client: ApiClient, storage, run_id: str, page_size: int | None = None,
                 on_page: Callable[[str, int], None] | None = None):
        """on_page(数据流, 行数)：每取到一页调用一次；换成新的查询时，要重新取的那几行以负数减掉。"""
        self.client, self.storage, self.run_id = client, storage, run_id
        self.page_size = page_size
        self.on_page = on_page

    # ------------------------------------------------------------------ 窗口计划
    @staticmethod
    def plan(state: dict | None, since_ts: int, end_ts: int, mode: str) -> list[tuple[int, int, int | None]]:
        """返回要拉取的窗口列表 [(start, end, 断点)]。

        - 没有记录或 force：整个窗口。
        - 上次中断（running）：先接着做那个窗口，从断点之后继续。
        - 已完成：只补两头缺的部分（更早的历史、更新的数据），边界那一秒重叠取一次。"""
        if mode == "force" or not state:
            return [(since_ts, end_ts, None)]
        todo: list[tuple[int, int, int | None]] = []
        cov_from, cov_to = state.get("covered_from"), state.get("covered_to")
        if state.get("status") == "running":
            todo.append((int(state["window_start"]), int(state["window_end"]), state.get("boundary")))
            # 中断的窗口做完后覆盖范围会更新；其余部分下一轮再算
            return todo
        if cov_from is None or cov_to is None:
            return [(since_ts, end_ts, None)]
        if since_ts < int(cov_from):
            todo.append((since_ts, int(cov_from), None))
        if end_ts > int(cov_to):
            todo.append((int(cov_to), end_ts, None))
        return todo

    def fetch(self, wallet: str, spec: FeedSpec, since_ts: int, end_ts: int, mode: str = "resume") -> FeedResult:
        """mode：resume（接着做，已有的不重取）或 force（删掉这个流已入库的行，整个窗口重取）。"""
        since_ts = max(int(since_ts), 1)
        result = FeedResult(spec.name, window=(since_ts, end_ts))
        if mode == "force":
            where = f" AND {spec.where}" if spec.where else ""
            # 先删进度、后删明细：反过来，中间被杀就成了“已经取完、却一行都没有”，再执行也不会补
            self.storage.execute("DELETE FROM feed_state WHERE wallet = ? AND feed = ?", [wallet, spec.name])
            self.storage.execute(f"DELETE FROM {spec.table} WHERE wallet = ?{where}", [wallet])
        for _ in range(4):                      # 中断的窗口 -> 其余窗口，最多几轮
            state = self.storage.feed_state(wallet, spec.name)
            todo = self.plan(state, since_ts, end_ts, "resume")
            if not todo:
                break
            was_running = bool(state and state.get("status") == "running")
            for ws, we, boundary in todo:
                self._walk(wallet, spec, ws, we, boundary, result)
            if not was_running:
                break
        else:  # pragma: no cover - 防御
            raise RuntimeError(f"{spec.name}: 窗口计划没有收敛")
        result.skipped = result.pages == 0
        return result

    # ------------------------------------------------------------------ 单个窗口
    def _walk(self, wallet: str, spec: FeedSpec, ws: int, we: int, boundary: int | None,
              result: FeedResult) -> None:
        asc = spec.direction == "ASC"
        state = self.storage.feed_state(wallet, spec.name) or {}
        cov_from, cov_to = state.get("covered_from"), state.get("covered_to")
        self.storage.save_feed_state(wallet, spec.name, status="running", window_start=ws, window_end=we,
                                     boundary=boundary, run_id=self.run_id)
        few = min(PAGE_RETRIES, self.client.max_retries)
        while True:
            q_start, q_end = ws, we
            if boundary is not None:
                if asc:
                    q_start = int(boundary) + 1
                else:
                    q_end = int(boundary) - 1
            if q_start > q_end:
                break
            before, pending = boundary, []
            params = {**spec.params, "start": max(int(q_start), 1), "end": int(q_end)}
            if asc:
                params["sort_direction"] = "ASC"
            last_edge: int | None = None
            try:
                # 这次查询已经有行入库的，后面的页失败时少重试几次：可以换一个新的查询
                for page in self.client.paginate(spec.endpoint, params, page_size=self.page_size,
                                                 retries=lambda: few if boundary != before else None):
                    rows = [{**spec.normalize(it), **spec.fixed, "wallet": wallet} for it in page.items]
                    result.rows_returned += len(rows)
                    result.pages += 1
                    if self.on_page:
                        self.on_page(spec.name, len(rows))
                    for r in rows:
                        t = r["ts"]
                        if t is None:
                            raise PaginationError(f"{spec.endpoint.path}: 行缺少时间戳")
                        if last_edge is not None and ((asc and t < last_edge) or (not asc and t > last_edge)):
                            raise PaginationError(f"{spec.endpoint.path}: 返回的行没有按时间排序，无法整组入库")
                        last_edge = t
                    rows = pending + rows
                    if page.next_cursor is None:
                        complete, pending = rows, []
                    else:
                        edge = rows[-1]["ts"] if rows else None
                        complete = [r for r in rows if r["ts"] != edge]
                        pending = [r for r in rows if r["ts"] == edge]
                    if complete:
                        boundary = complete[-1]["ts"]
                        self._store(wallet, spec, complete, boundary, result)
            except HttpError as exc:
                # 客户端会重试的失败（连不上、限流、服务端出错）才换新的查询；它的第一页会用满重试次数，总共能等的时间不比原来短
                passing = exc.status_code is None or exc.status_code in self.client.retry_statuses
                wait = exc.retry_after or 0
                if boundary == before or not passing or wait > self.client.max_retry_after:
                    raise
                if wait:
                    self.client.sleep(wait)
                # 没有入库的那几行会重新取到，不重复计数
                result.rows_returned -= len(pending)
                if self.on_page and pending:
                    self.on_page(spec.name, -len(pending))
                log_event(log, "page failed, querying again from the stored boundary", wallet=wallet,
                          feed=spec.name, status=exc.status_code, boundary=boundary)
                continue
            if pending:   # 只有翻页被提前打断才会走到这里；正常结束时最后一页已全部入库
                raise PaginationError(f"{spec.endpoint.path}: 翻页提前结束，仍有未入库的行")
            break
        new_from = ws if cov_from is None else min(int(cov_from), ws)
        new_to = we if cov_to is None else max(int(cov_to), we)
        self.storage.save_feed_state(wallet, spec.name, status="complete", window_start=ws, window_end=we,
                                     boundary=None, covered_from=new_from, covered_to=new_to, run_id=self.run_id)
        log_event(log, "feed window complete", wallet=wallet, feed=spec.name, window=[ws, we],
                  returned=result.rows_returned, stored=result.rows_stored)

    def _store(self, wallet: str, spec: FeedSpec, rows: list[dict], boundary: int, result: FeedResult) -> None:
        number_repeats(rows)
        for r in rows:
            r["ingest_run_id"] = self.run_id
        with self.storage.lock:
            self.storage.execute("BEGIN TRANSACTION")
            try:
                new = self.storage.insert_rows(spec.table, rows, ignore_existing=True, key=spec.key)
                st = self.storage.feed_state(wallet, spec.name) or {}
                self.storage.save_feed_state(
                    wallet, spec.name, boundary=int(boundary),
                    rows_returned=int(st.get("rows_returned") or 0) + len(rows),
                    rows_stored=int(st.get("rows_stored") or 0) + new)
                self.storage.execute("COMMIT")
            except Exception:
                self.storage.execute("ROLLBACK")
                raise
        result.rows_stored += new
        result.rows_refetched += len(rows) - new


def feed_counts(storage, wallet: str, spec: FeedSpec) -> dict[str, Any]:
    """这个流已入库的行数和时间范围。"""
    where = f" AND {spec.where}" if spec.where else ""
    row = storage.rows(f"SELECT COUNT(*), MIN(ts), MAX(ts) FROM {spec.table} WHERE wallet = ?{where}", [wallet])[0]
    return {"rows": int(row[0] or 0), "min_ts": row[1], "max_ts": row[2]}

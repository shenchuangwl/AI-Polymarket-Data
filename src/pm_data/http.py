"""只读 HTTP 客户端（移植自 polymarket_data_crypto 的 http.py，并修正了断点记录的时机）。

- 按接口分组的令牌桶限速；429/5xx 按 Retry-After 或指数退避重试，不加大并发硬闯
- 通用 User-Agent，不带任何个人信息
- 游标翻页：**页面交给调用方存好之后**才记为完成（原代码先记后交，中断会永久丢一页）；
  出错后从失败那一页的游标继续，而不是从头开始
- 原始响应压缩归档（gzip JSONL），每个数字都能追溯到一次真实的响应
- 数字用 Decimal 解析，不经过双精度

REST 只用 GET；POST 只用于只读的 JSON-RPC，方法白名单在 collectors/chain.py。
"""

from __future__ import annotations

import gzip
import hashlib
import json
import random
import shutil
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Iterator, Protocol
from urllib.parse import urlsplit

import httpx

from pm_data.config import Config
from pm_data.log import get_logger, hide_address, log_event, mask_params, mask_url, redact, redact_env
from pm_data.progress import PROGRESS

log = get_logger("http")


# ----------------------------------------------------------------------------- 限速
class TokenBucket:
    """令牌桶。`acquire` 会（通过可注入的 sleep）等到有足够的令牌。"""

    def __init__(self, refill_per_second: float, capacity: float, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        if refill_per_second <= 0 or capacity <= 0:
            raise ValueError("refill_per_second and capacity must be positive")
        self.rate = float(refill_per_second)
        self.capacity = float(capacity)
        self.tokens = float(capacity)
        self.clock = clock
        self.sleep = sleep
        self._last = clock()
        self._lock = threading.Lock()

    def _refill(self) -> None:
        now = self.clock()
        elapsed = max(0.0, now - self._last)
        self._last = now
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)

    def acquire(self, n: float = 1.0) -> float:
        """取 n 个令牌，返回等待的总秒数。"""
        if n > self.capacity:
            raise ValueError("request larger than bucket capacity")
        waited = 0.0
        while True:
            with self._lock:
                self._refill()
                if self.tokens >= n:
                    self.tokens -= n
                    return waited
                wait = (n - self.tokens) / self.rate
            self.sleep(wait)
            waited += wait


class RateLimiters:
    def __init__(self, cfg: Config, clock=time.monotonic, sleep=time.sleep):
        self._cfg = cfg.get("rate_limits", {}) or {}
        self._buckets: dict[str, TokenBucket] = {}
        self._clock, self._sleep = clock, sleep
        self._lock = threading.Lock()

    def get(self, group: str) -> TokenBucket:
        with self._lock:
            if group not in self._buckets:
                spec = self._cfg.get(group) or self._cfg.get("default") or {"capacity": 1, "refill_per_second": 1}
                self._buckets[group] = TokenBucket(spec["refill_per_second"], spec["capacity"], self._clock,
                                                   self._sleep)
            return self._buckets[group]


# ----------------------------------------------------------------------------- 小工具
def parse_retry_after(value: str | None, now: float | None = None) -> float | None:
    """Retry-After 可以是秒数，也可以是 HTTP 日期。返回 >= 0 的秒数或 None。"""
    if value is None:
        return None
    value = value.strip()
    try:
        secs = float(value)
        return secs if secs >= 0 else None
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    now = time.time() if now is None else now
    return max(0.0, dt.timestamp() - now)


def shown_url(method: str, url: str) -> str:
    """日志、异常和归档里怎样写这个地址。JSON-RPC（POST）的节点地址常把密钥放在路径或查询串里：只写主机名。"""
    return (urlsplit(url).hostname or "rpc") if method == "POST" else url


def params_hash(endpoint: str, params: dict[str, Any] | None) -> str:
    blob = json.dumps({"endpoint": endpoint, "params": params or {}}, sort_keys=True, default=str)
    return hashlib.sha1(blob.encode()).hexdigest()[:16]


def loads(text: str) -> Any:
    """JSON -> Python，小数一律解析成 Decimal（金额和份额不经过双精度）。"""
    return json.loads(text, parse_float=Decimal)


class HttpError(Exception):
    def __init__(self, msg: str, status_code: int | None = None, url: str = "", body: str = "",
                 retry_after: float | None = None):
        super().__init__(redact(msg))
        self.status_code, self.url, self.body, self.retry_after = status_code, redact(url), redact(body), retry_after


class PaginationError(Exception):
    pass


class DiskSpaceError(Exception):
    """剩余磁盘空间低于配置的下限：停止写入。"""


def ensure_free_space(path: str | Path, min_free_gb: float) -> float:
    """检查 path 所在分区的剩余空间（GB）；不足时抛出 DiskSpaceError。"""
    p = Path(path)
    while not p.exists() and p != p.parent:
        p = p.parent
    free_gb = shutil.disk_usage(p).free / 1024 ** 3
    if min_free_gb and free_gb < float(min_free_gb):
        raise DiskSpaceError(f"磁盘剩余 {free_gb:.1f} GB，低于下限 {min_free_gb} GB，已停止写入")
    return free_gb


# ----------------------------------------------------------------------------- 归档与断点
class RawArchive:
    """只追加的 gzip JSONL 归档：raw/<来源>/<接口>/<日期>/part-<小时>.jsonl.gz。保存响应原文，后续步骤不修改。"""

    def __init__(self, root: str | Path, min_free_gb: float = 0.0):
        self.root = Path(root)
        self.min_free_gb = float(min_free_gb or 0)
        self._lock = threading.Lock()
        self._writes = 0

    def write(self, source: str, endpoint: str, url: str, params: Any, status: int, body: str) -> str:
        now = datetime.now(timezone.utc)
        safe_ep = endpoint.strip("/").replace("/", "_") or "root"
        d = self.root / (source or "unknown") / safe_ep / now.strftime("%Y-%m-%d")
        body = redact_env(body)                    # 响应把密钥原样带回来时也不存；其余内容一字不改
        digest = hashlib.sha256(body.encode()).hexdigest()
        rec = {"fetched_at_utc": now.isoformat(), "url": redact(mask_url(url)), "params": mask_params(params),
               "status": status, "sha256": digest, "body": body}
        with self._lock:
            if self._writes % 200 == 0:
                ensure_free_space(self.root, self.min_free_gb)
            self._writes += 1
            d.mkdir(parents=True, exist_ok=True)
            path = d / f"part-{now.strftime('%H')}.jsonl.gz"
            with gzip.open(path, "at", encoding="utf-8") as fh:
                fh.write(json.dumps(rec, default=str, ensure_ascii=False) + "\n")
        return f"{path.relative_to(self.root)}#sha256={digest[:16]}"


class FetchLog(Protocol):
    def record(self, *, source: str, endpoint: str, params_hash: str, params_json: str, page: int, cursor: str,
               rows: int, status: str, http_status: int | None = None, error: str | None = None,
               archive_path: str | None = None) -> None: ...

    def last_state(self, source: str, endpoint: str, params_hash: str) -> dict | None: ...


class MemoryFetchLog:
    """内存里的请求记录（测试用）。storage.DuckFetchLog 把同样的行存进数据库。"""

    def __init__(self):
        self.rows: list[dict] = []

    def record(self, **kw) -> None:
        kw.setdefault("fetched_at_utc", datetime.now(timezone.utc))
        self.rows.append(kw)

    def last_state(self, source: str, endpoint: str, params_hash: str) -> dict | None:
        for row in reversed(self.rows):
            if (row["source"], row["endpoint"], row["params_hash"]) == (source, endpoint, params_hash):
                return row
        return None


@dataclass(frozen=True)
class Endpoint:
    api: str
    base_url: str
    path: str
    rate_group: str = "default"

    def url(self) -> str:
        return self.base_url.rstrip("/") + self.path


@dataclass
class FetchResult:
    payload: Any
    status_code: int
    url: str
    params: Any
    archive_ref: str | None
    fetched_at_utc: datetime
    attempts: int = 1


@dataclass
class Page:
    items: list
    page_no: int
    cursor_used: str | None
    next_cursor: str | None
    archive_ref: str | None
    fetched_at_utc: datetime
    params: dict = field(default_factory=dict)
    payload: Any = None


# ----------------------------------------------------------------------------- 客户端
class ApiClient:
    def __init__(self, cfg: Config, transport: httpx.BaseTransport | None = None, archive: RawArchive | None = None,
                 fetch_log: FetchLog | None = None, sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic, rng: Callable[[], float] = random.random):
        self.cfg = cfg
        h = cfg.get("http", {}) or {}
        self.timeout = float(h.get("timeout_seconds", 30))
        self.max_retries = int(h.get("max_retries", 6))
        self.backoff_base = float(h.get("backoff_base_seconds", 0.5))
        self.backoff_max = float(h.get("backoff_max_seconds", 30))
        self.jitter = float(h.get("jitter_fraction", 0.25))
        self.retry_statuses = set(h.get("retry_statuses", [429, 500, 502, 503, 504]))
        self.honor_retry_after = bool(h.get("honor_retry_after", True))
        self.max_retry_after = float(h.get("max_retry_after_seconds", 120))
        self.sleep, self.rng = sleep, rng
        self.limiters = RateLimiters(cfg, clock=clock, sleep=sleep)
        self.archive = archive
        self.fetch_log = fetch_log or MemoryFetchLog()
        self.requests_made = 0
        headers = {"User-Agent": cfg.get("project.user_agent", "pm-data"), "Accept": "application/json",
                   "Accept-Encoding": "gzip"}
        self._headers, self._transport = headers, transport
        # trust_env=True：从环境变量读取 HTTP_PROXY / HTTPS_PROXY
        self.client = httpx.Client(timeout=self.timeout, headers=headers, transport=transport, trust_env=True,
                                   follow_redirects=True)

    def close(self) -> None:
        self.client.close()

    def endpoint(self, api: str, path: str, rate_group: str | None = None) -> Endpoint:
        return Endpoint(api, str(self.cfg.get(f"apis.{api}.base_url", "")), path, rate_group or api)

    def backoff_delay(self, attempt: int) -> float:
        base = min(self.backoff_max, self.backoff_base * (2 ** attempt))
        return base * (1 + self.jitter * (2 * self.rng() - 1))

    def request(self, method: str, url: str, *, params: Any = None, json_body: Any = None,
                rate_group: str = "default", source: str = "", endpoint: str = "",
                max_retries: int | None = None, timeout: float | None = None, archive: bool = True,
                headers: dict | None = None, raw: bool = False, stateless: bool = False) -> FetchResult:
        """限速、重试之后返回解析好的 JSON。raw=True 时不解析，payload 是响应的原文（取网页用）；
        headers 只作用于这一次请求（覆盖同名的默认请求头）。
        stateless=True：用一个单独的、用完就关的客户端发这次请求（取网页用）。它不带平时那个客户端里的 Cookie，
        对方设置的 Cookie 也不留下，之后的任何请求都不会带着它。"""
        if method not in ("GET", "POST"):
            raise ValueError("only GET (REST) and POST (read-only JSON-RPC) are allowed")
        if stateless:
            http = httpx.Client(timeout=self.timeout, headers=self._headers, transport=self._transport,
                                trust_env=True, follow_redirects=True)
            try:
                return self._request(http, method, url, params, json_body, rate_group, source, endpoint, max_retries,
                                     timeout, archive, headers, raw, forget_cookies=True)
            finally:
                http.close()
        return self._request(self.client, method, url, params, json_body, rate_group, source, endpoint, max_retries,
                             timeout, archive, headers, raw)

    def _request(self, http: httpx.Client, method: str, url: str, params: Any, json_body: Any, rate_group: str,
                 source: str, endpoint: str, max_retries: int | None, timeout: float | None, archive: bool,
                 headers: dict | None, raw: bool, forget_cookies: bool = False) -> FetchResult:
        retries = self.max_retries if max_retries is None else max_retries
        limiter = self.limiters.get(rate_group)
        shown = shown_url(method, url)
        attempt = 0
        while True:
            limiter.acquire()
            self.requests_made += 1
            if forget_cookies:
                http.cookies.clear()                  # 重试时也不带上一次应答设置的 Cookie
            try:
                resp = http.request(method, url, params=params, json=json_body, headers=headers,
                                    timeout=timeout if timeout is not None else self.timeout)
            except httpx.TransportError as exc:
                why = str(exc).replace(url, shown)
                if attempt >= retries:
                    raise HttpError(f"transport error after {attempt + 1} attempts: {type(exc).__name__}: {why}",
                                    url=shown) from exc
                delay = self.backoff_delay(attempt)
                log_event(log, "transport error, retrying", url=shown, attempt=attempt, delay=round(delay, 2),
                          err=why)
                self.sleep(delay)
                attempt += 1
                continue
            status = resp.status_code
            if status in self.retry_statuses:
                ra = parse_retry_after(resp.headers.get("retry-after")) if self.honor_retry_after else None
                if attempt >= retries:
                    raise HttpError(f"HTTP {status} after {attempt + 1} attempts", status, shown, resp.text[:300], ra)
                # 服务端给了 Retry-After 就至少等那么久；连续失败时再按指数退避加长，不硬闯
                delay = self.backoff_delay(attempt) if ra is None else max(ra, self.backoff_delay(attempt))
                if ra is not None and ra > self.max_retry_after:
                    raise HttpError(f"HTTP {status}: Retry-After {delay:.0f}s exceeds max", status, shown,
                                    resp.text[:300], ra)
                log_event(log, "retryable status", url=shown, status=status, attempt=attempt, delay=round(delay, 2))
                self.sleep(delay)
                attempt += 1
                continue
            if status >= 400:
                raise HttpError(f"HTTP {status} for {shown}", status, shown, resp.text[:300])
            text = resp.text
            if raw:
                payload = text
            else:
                try:
                    payload = loads(text)
                except ValueError as exc:
                    raise HttpError(f"non-JSON response from {shown}", status, shown, text[:300]) from exc
            ref, final = None, shown_url(method, str(resp.url))
            if archive and self.archive is not None:
                ref = self.archive.write(source, endpoint, final, _plain(params if method == "GET" else json_body),
                                         status, text)
            return FetchResult(payload, status, redact(final), params, ref, datetime.now(timezone.utc), attempt + 1)

    def get(self, ep: Endpoint, params: dict | None = None, **kw) -> FetchResult:
        return self.request("GET", ep.url(), params=query(params), rate_group=ep.rate_group, source=ep.api,
                            endpoint=ep.path, **kw)

    def probe(self, url: str, params: dict | None = None, timeout: float = 8.0, method: str = "GET",
              json_body: Any = None, chain_id: int | None = None) -> tuple[bool, int | None, str]:
        """只试一次，不重试，不归档。`doctor` 用。应答里要真的有结果：报错、网页也会用 HTTP 200 回答，问节点（JSON-RPC）时看有没有
        result，问别的接口时看是不是 JSON。给了 chain_id，结果（eth_chainId）还要正好是这条链。返回的说明里没有地址里的任何一段。"""
        ok, status, why = self._probe(url, params, timeout, method, json_body, chain_id)
        return ok, status, redact(hide_address(why, url))[:200]

    def _probe(self, url: str, params: dict | None, timeout: float, method: str, json_body: Any,
               chain_id: int | None) -> tuple[bool, int | None, str]:
        try:
            r = self.client.request(method, url, params=params, json=json_body, timeout=timeout)
            if r.status_code >= 400:
                return (False, r.status_code, r.text[:2000])
            try:
                doc = r.json()
            except ValueError:
                doc = None
            if not (isinstance(json_body, dict) and json_body.get("jsonrpc")):
                return (True, r.status_code, "") if doc is not None else (False, r.status_code, "应答不是 JSON（可能是网页）")
            doc = doc if isinstance(doc, dict) else {}
            err = doc.get("error")
            if err:
                return (False, r.status_code, "节点报错：" + str(err.get("message") if isinstance(err, dict) else err)[:2000])
            if not str(doc.get("result") or "").startswith("0x"):
                return (False, r.status_code, "应答不是 JSON-RPC 的结果")
            if chain_id is not None and int(doc["result"], 16) != chain_id:
                return (False, r.status_code, f"链号是 {int(doc['result'], 16)}，不是 {chain_id}")
            return (True, r.status_code, "")
        except Exception as exc:  # noqa: BLE001 - doctor 不能崩溃
            return (False, None, f"{type(exc).__name__}: {str(exc).replace(url, shown_url(method, url))}")

    # -- 游标翻页
    def _record(self, ep: Endpoint, key: dict, page: int, cursor: str, rows: int, status: str,
                res: FetchResult | None = None, error: str | None = None) -> None:
        self.fetch_log.record(source=ep.api, endpoint=ep.path, params_hash=params_hash(ep.path, key),
                              params_json=json.dumps(key, sort_keys=True, default=str), page=page,
                              cursor=cursor or "", rows=rows, status=status,
                              http_status=res.status_code if res else None, error=redact(error) if error else None,
                              archive_path=res.archive_ref if res else None)

    def _resume_state(self, ep: Endpoint, key: dict, resume: bool) -> tuple[str, Any, int]:
        """返回 (动作, 游标, 下一页页码)；动作为 start / continue / skip。"""
        if not resume:
            return "start", None, 0
        st = self.fetch_log.last_state(ep.api, ep.path, params_hash(ep.path, key))
        if not st:
            return "start", None, 0
        if st["status"] == "complete":
            return "skip", None, 0
        if st["status"] == "page" and st.get("cursor"):
            return "continue", st["cursor"], int(st.get("page", 0)) + 1
        if st["status"] == "error" and st.get("cursor"):          # 失败的那一页本身要重新请求
            return "continue", st["cursor"], int(st.get("page", 0))
        return "start", None, 0

    def paginate(self, ep: Endpoint, params: dict | None = None, *, page_size: int | None = None,
                 resume: bool = False, checkpoint: dict | None = None, max_pages: int | None = None,
                 items_field: str = "data", retries: Callable[[], int | None] | None = None) -> Iterator[Page]:
        """不透明游标翻页（Data API v2 的 {data, pagination} 结构）。

        resume=True 时用请求记录续传：已完成的不再取；中断的从记录的游标继续；出错的从失败那一页继续。
        checkpoint：只用来区分不同任务、不发给服务器的键（例如快照编号）。给出时，从头翻之前先记一笔，更早那次翻页留下的
        断点从这时起就作废：等第一页存好才作废的话，在那之前中断，下一次续传接的还是更早的游标。
        retries：每取一页之前问一次“这一页最多重试几次”（None：用 http.max_retries）。
        一页只有在调用方取下一页时才记为完成，所以调用方要在两次取页之间把这一页存好。"""
        params = query(params) or {}
        key = {**_plain(params), **(checkpoint or {})}
        size = int(page_size or self.cfg.get(f"apis.{ep.api}.page_size", 100))
        action, cursor, page_no = self._resume_state(ep, key, resume)
        if action == "skip":
            return
        if action == "start" and checkpoint:
            self._record(ep, key, 0, "", 0, "start")
        fetched = 0
        resumed = action == "continue"
        while True:
            q = dict(params)
            q["limit"] = size
            if cursor:
                q["cursor"] = cursor
            try:
                res = self.get(ep, q, max_retries=retries() if retries else None)
            except HttpError as exc:
                if resumed and fetched == 0 and exc.status_code is not None and 400 <= exc.status_code < 500:
                    # 存下来的游标被服务端拒绝了（过期或格式换了）：不能拿它反复重试，从第一页重新翻
                    log_event(log, "saved cursor rejected, restarting pagination", endpoint=ep.path,
                              status=exc.status_code)
                    self._record(ep, key, 0, "", 0, "restart", error=str(exc))
                    cursor, page_no, resumed = None, 0, False
                    continue
                self._record(ep, key, page_no, cursor or "", 0, "error", error=str(exc))
                raise
            payload = res.payload
            items = payload.get(items_field) if isinstance(payload, dict) else None
            if not isinstance(items, list):
                self._record(ep, key, page_no, cursor or "", 0, "error", res, "items field missing")
                raise PaginationError(f"{ep.path}: expected list at '{items_field}'")
            pg = payload.get("pagination") or {}
            next_cursor, has_more = pg.get("next_cursor"), bool(pg.get("has_more"))
            if has_more and not next_cursor:
                self._record(ep, key, page_no, cursor or "", len(items), "error", res, "has_more without cursor")
                raise PaginationError(f"{ep.path}: has_more=true but no next cursor (gap)")
            if next_cursor and next_cursor == cursor:
                self._record(ep, key, page_no, cursor or "", len(items), "error", res, "cursor did not advance")
                raise PaginationError(f"{ep.path}: cursor did not advance")
            done = not has_more or not next_cursor
            PROGRESS.page(ep.path, len(items))
            yield Page(items, page_no, cursor, None if done else next_cursor, res.archive_ref, res.fetched_at_utc,
                       q, payload)
            # 调用方来取下一页，说明这一页已经存好：现在才记断点
            self._record(ep, key, page_no, "" if done else next_cursor, len(items), "page", res)
            fetched += 1
            if done:
                self._record(ep, key, page_no, "", 0, "complete", res)
                return
            if max_pages is not None and fetched >= max_pages:
                return
            cursor, page_no = next_cursor, page_no + 1


class Repeated(list):
    """查询参数的值按“同名重复”发送（?k=a&k=b），不用逗号拼接：Gamma 的 condition_ids 只认这种写法，
    用逗号连成一个会返回空列表，状态码仍是 200。"""


def query(params: dict | None) -> list[tuple[str, Any]] | dict | None:
    """去掉 None；布尔转成 true/false；Repeated 展开成同名多值；普通列表用逗号拼接。"""
    if params is None:
        return None
    out: dict[str, Any] = {}
    for k, v in params.items():
        if v is None:
            continue
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, Repeated):
            if v:
                out[k] = Repeated(str(x) for x in v)
        elif isinstance(v, (list, tuple)):
            if v:
                out[k] = ",".join(str(x) for x in v)
        else:
            out[k] = v
    return out


def _plain(params: Any) -> Any:
    if isinstance(params, dict):
        return {k: (list(v) if isinstance(v, list) else v) for k, v in params.items()}
    return params

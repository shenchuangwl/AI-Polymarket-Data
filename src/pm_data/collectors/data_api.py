"""官方 Data API v2 采集器（只读）。移植自 polymarket_data_crypto，并按实测修正了默认参数的陷阱：

- `/v2/activity`、`/v2/trades`：`start` 缺省或为 0 只返回最近三年 -> 总是发送 `start >= 1`
- `/v2/trades` 默认 `taker_only=true`（只有吃单成交）-> 全部成交要显式传 `false`
- `/v2/trades` 默认 `filter_amount=0.01`（隐去更小的成交，传 0 也一样）-> 传一个很小的正数
- `/v2/activity` 默认去掉充值和提现 -> 显式传 `exclude_deposits_withdrawals=false`
- `/v2/activity` 的 TIP 默认不返回 -> 在 `type` 里写明全部类型
- `/v2/positions` 的 CLOSED 默认按盈亏从高到低排序 -> 必须读完所有页再计算
- 挂单/吃单：用 `taker_only=true` 与 `false` 两次结果做计数差集（见 build/trades.py）
"""

from __future__ import annotations

import json
import logging
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import timezone
from decimal import Decimal
from typing import Any, Iterator

from pm_data.clean import UNKNOWN_OUTCOME_INDEX, dec, is_combo, official_stats, row_key, stats_numbers, unix
from pm_data.config import Config
from pm_data.http import ApiClient, Endpoint, HttpError, Page, PaginationError
from pm_data.incremental import FeedResult, FeedSpec, FeedWalker, feed_counts, now_unix, resolve_since
from pm_data.log import get_logger, log_event
from pm_data.storage import Storage, to_json, utcnow_naive

log = get_logger("data_api")

SOURCE = "data_api_v2"
ACTIVITY_TYPES = ["TRADE", "SPLIT", "MERGE", "REDEEM", "CONVERSION", "MIGRATION", "REWARD", "YIELD", "MAKER_REBATE",
                  "TAKER_REBATE", "REFERRAL_REWARD", "DEPOSIT", "WITHDRAWAL", "DIRECTIONAL_SPLIT",
                  "DIRECTIONAL_MERGE", "THRESHOLD_COMPOSE", "THRESHOLD_DECOMPOSE", "TIP"]
OPEN_WALKS = 3             # 没平的仓位分几页取时，一次最多翻这么多遍（含第一遍），见 _add_missed


def _oi(v: Any) -> int | None:
    try:
        i = int(v)
    except (TypeError, ValueError):
        return None
    return i


def _s(v: Any) -> str:
    return "" if v is None else str(v)


def normalize_activity(a: dict) -> dict:
    ts = unix(a.get("timestamp"))
    wallet = _s(a.get("proxy_wallet")).lower()
    typ = _s(a.get("type")).upper()
    side = _s(a.get("side")).upper()
    token = _s(a.get("token_id"))
    cid = _s(a.get("condition_id"))
    oi = _oi(a.get("outcome_index"))
    size, usdc, price = dec(a.get("size")), dec(a.get("usdc_size")), dec(a.get("price"))
    tx = _s(a.get("transaction_hash")).lower()
    slug = _s(a.get("slug"))
    return {
        "proxy_wallet": wallet, "ts": ts,
        "row_key": row_key(wallet, ts, typ, side, token, cid, oi, size, usdc, price, tx),
        "type": typ, "side": side or None, "token_id": token or None, "condition_id": cid or None,
        "outcome": a.get("outcome") or None, "outcome_index": oi, "size": size, "usdc_size": usdc, "price": price,
        "tx_hash": tx or None, "slug": slug or None, "event_slug": a.get("event_slug") or None,
        "title": a.get("title") or None,
        "is_combo": bool(a.get("is_combo")) or is_combo(cid, slug), "source": SOURCE,
    }


def normalize_trade(t: dict) -> dict:
    ts = unix(t.get("timestamp"))
    wallet = _s(t.get("proxy_wallet")).lower()
    side = _s(t.get("side")).upper()
    token = _s(t.get("token_id"))
    cid = _s(t.get("condition_id"))
    size, price = dec(t.get("size")), dec(t.get("price"))
    tx = _s(t.get("transaction_hash")).lower()
    return {
        "proxy_wallet": wallet, "ts": ts,
        "row_key": row_key(wallet, ts, side, token, cid, size, price, tx),
        "side": side, "token_id": token, "condition_id": cid or None, "outcome": t.get("outcome") or None,
        "outcome_index": _oi(t.get("outcome_index")), "size": size, "price": price, "tx_hash": tx or None,
        "slug": t.get("slug") or None, "event_slug": t.get("event_slug") or None, "title": t.get("title") or None,
        "source": SOURCE,
    }


def normalize_position(p: dict, status_query: str) -> dict:
    meta = p.get("metadata") or {}
    return {
        "status_query": status_query, "proxy_wallet": _s(p.get("proxy_wallet")).lower(),
        "token_id": _s(p.get("token_id")), "condition_id": p.get("condition_id") or None,
        "status": p.get("status"), "current_size": dec(p.get("current_size")), "total_size": dec(p.get("total_size")),
        "avg_price": dec(p.get("avg_price")), "entry_cost_usdc": dec(p.get("entry_cost_usdc")),
        "entry_fees_usdc": dec(p.get("entry_fees_usdc")), "total_cost_usdc": dec(p.get("total_cost_usdc")),
        "current_price": dec(p.get("current_price")), "current_value": dec(p.get("current_value")),
        "realized_pnl": dec(p.get("realized_pnl")), "unrealized_pnl": dec(p.get("unrealized_pnl")),
        "total_pnl": dec(p.get("total_pnl")), "redeemable": p.get("redeemable"), "mergeable": p.get("mergeable"),
        "negative_risk": p.get("negative_risk"), "module": meta.get("module") if isinstance(meta, dict) else None,
        "slug": p.get("slug") or None, "event_slug": p.get("event_slug") or None,
        "event_id": _s(p.get("event_id")) or None, "title": p.get("title") or None,
        "outcome": p.get("outcome") or None, "outcome_index": _oi(p.get("outcome_index")),
        "opposite_token_id": _s(p.get("opposite_token_id")) or None, "end_date": p.get("end_date") or None,
        "first_entry_at": unix(p.get("first_entry_at")), "last_event_at": unix(p.get("last_event_at")),
    }


def _ends_with_value(rows: list[dict]) -> bool:
    """这一页（没平的仓位，按市值从大到小）最后一行还有市值：排在它后面的仓位还可能涨到前面来。"""
    return bool(rows) and (rows[-1]["current_value"] or 0) > 0


def dated_points(points: list) -> list[dict]:
    """官方每日曲线的点。空着的（null）不能丢掉了事：它要是第一个或最后一个，起点或终点就是没有给出，不能拿旁边一天的数顶替。所以按
    它在曲线里的位置（一天一个点）补上时间，别的字段都没有。一个有时间的点都没有的，返回空。"""
    out = [stats_numbers(p) if isinstance(p, dict) else None for p in points]
    known = [(i, t) for i, p in enumerate(out) if p is not None and (t := unix(p.get("timestamp"))) is not None]
    if not known:
        return [p for p in out if p is not None]
    for i, p in enumerate(out):
        if p is None:
            j, t = max((k for k in known if k[0] < i), default=known[0])
            out[i] = {"timestamp": t + 86400 * (i - j)}
    return out


class DataApiCollector:
    def __init__(self, cfg: Config, client: ApiClient, storage: Storage | None = None, run_id: str = ""):
        self.cfg, self.client, self.storage, self.run_id = cfg, client, storage, run_id
        # 持仓快照的编号。持仓没有时间戳：上一条命令取完的那批到这一条命令时可能已经过时，而数据流是这次
        # 重新拉到现在的，所以取完的不跨命令沿用。已平的那一半没取完时（编号和开始时间记在表 wallet_runs 里，
        # command = 'positions'），能确认钱包没有动过，才由下一条命令接着取，见 resume_snapshot。
        self.snapshot_id = f"{run_id}-{uuid.uuid4().hex[:8]}"
        self._snapshots: dict[str, str] = {}          # 这个采集器给各个钱包用过的快照编号
        self.base = str(cfg.get("apis.data.base_url"))
        self.page_size = int(cfg.get("apis.data.page_size", 1000))
        # 持仓页的查询耗时随每页行数增加；超大钱包每页 1000 行会超过服务端超时（实测 503），所以单独设小一些
        self.positions_page_size = int(cfg.get("apis.data.positions_page_size", 500))
        self.positions_min_page_size = max(1, int(cfg.get("apis.data.positions_min_page_size", 50)))
        self.filter_amount = str(cfg.get("apis.data.trade_filter_amount", "0.000001"))

    def ep(self, path: str, group: str = "data_other") -> Endpoint:
        return Endpoint("data", self.base, path, group)

    # ------------------------------------------------------------------ 数据流定义
    def feed_specs(self, wallet: str) -> dict[str, FeedSpec]:
        trade_params = {"user": wallet, "filter_type": "TOKENS", "filter_amount": self.filter_amount}
        return {
            "activity": FeedSpec(
                "activity", self.ep("/v2/activity", "data_activity"),
                {"user": wallet, "type": ACTIVITY_TYPES, "exclude_deposits_withdrawals": False}, "ASC",
                "api_activity", normalize_activity, ("wallet", "row_key", "dup_seq")),
            "trades_all": FeedSpec(
                "trades_all", self.ep("/v2/trades", "data_trades"), {**trade_params, "taker_only": False}, "DESC",
                "api_trades", normalize_trade, ("wallet", "variant", "row_key", "dup_seq"), {"variant": "all"},
                "variant = 'all'"),
            "trades_taker": FeedSpec(
                "trades_taker", self.ep("/v2/trades", "data_trades"), {**trade_params, "taker_only": True}, "DESC",
                "api_trades", normalize_trade, ("wallet", "variant", "row_key", "dup_seq"), {"variant": "taker"},
                "variant = 'taker'"),
        }

    # ------------------------------------------------------------------ 单次请求
    def user_stats(self, wallet: str, store: bool = True) -> dict:
        """/v2/user-stats：官方统计（每小时更新；all_time_pnl.timestamp 是统计的截止时刻）。查不到返回 {}。
        值不是数字的字段按没有给出处理（写进日志）；入库的 stats_json 是原文。"""
        res = self.client.get(self.ep("/v2/user-stats"), {"user": wallet})
        data = res.payload.get("data") if isinstance(res.payload, dict) else None
        if not data or not isinstance(data, dict):
            return {}
        stats = official_stats(data)
        atp, raw = stats.get("all_time_pnl") or {}, data.get("all_time_pnl")
        dropped = [k for a, b in ((data, stats), (raw if isinstance(raw, dict) else {}, atp)) for k, v in a.items()
                   if v is not None and b.get(k) is None]
        if dropped:
            log_event(log, "official statistics have fields that are not numbers, treated as missing", wallet=wallet, fields=dropped)
        if store and self.storage is not None:
            self.storage.insert_rows("api_user_stats", [{
                "wallet": wallet, "fetched_at_utc": utcnow_naive(), "as_of_ts": atp.get("timestamp"),
                "source_block": atp.get("source_block"), "stats_json": to_json(data), "ingest_run_id": self.run_id}])
        return stats

    def user_pnl(self, wallet: str, interval: str = "max", fidelity: str = "1d", store: bool = True) -> list[dict]:
        """/v2/user-pnl 的 data.points：每个点是累计值，实际只统计到它的 source_block。空着的点（null）只带时间，见 dated_points。"""
        res = self.client.get(self.ep("/v2/user-pnl"), {"user": wallet, "interval": interval, "fidelity": fidelity})
        data = res.payload.get("data") if isinstance(res.payload, dict) else None
        points = dated_points((data or {}).get("points") or [])
        if store and self.storage is not None and points:
            rows = [{"wallet": wallet, "ts": unix(p.get("timestamp")), "source_block": p.get("source_block"),
                     "trade_count": p.get("trade_count"), "realized_market_pnl": dec(p.get("realized_market_pnl")),
                     "position_pnl": dec(p.get("position_pnl")), "economic_pnl": dec(p.get("economic_pnl")),
                     "point_json": to_json(p), "fetched_at_utc": utcnow_naive()} for p in points if p.keys() != {"timestamp"}]
            last = {r["ts"]: r for r in rows if r["ts"] is not None}
            self.storage.replace_wallet("api_user_pnl", wallet, list(last.values()))
        return points

    def iter_pages(self, path: str, params: dict, group: str = "data_other", page_size: int | None = None,
                   resume: bool = False, checkpoint: dict | None = None, max_pages: int | None = None) -> Iterator:
        yield from self.client.paginate(self.ep(path, group), params, page_size=page_size or self.page_size,
                                        resume=resume, checkpoint=checkpoint, max_pages=max_pages)

    # ------------------------------------------------------------------ 持仓
    def positions(self, wallet: str, status: str, store: bool = True, snapshot: str | None = None) -> list[dict]:
        """/v2/positions 的全部页。status 取 OPEN 或 CLOSED。include_archived 不能与 CLOSED 同用（返回 400）。
        OPEN 分几页取时要多翻一两遍，补上翻页途中涨价而漏掉的行，见 _add_missed。

        snapshot 给出时每一页先进暂存，全部取完才整体替换旧行；同一个 snapshot 再调一次，取完了就沿用已入库的那批，
        没取完时 CLOSED 从断点接着取、OPEN 从第一页重新取（原因见 _resumable）。所以调用方不能把上一条命令取完的编号
        传进来：跨命令怎样续传由 fetch_wallet 决定（见 resume_snapshot）。

        某一页重试用完仍是 503/504（查询超过服务端超时）时，把每页行数减半、从第一页重新翻：游标里带着
        每页行数，带游标的请求改不了它。降到下限还不行就照常报错。"""
        return self._pull(wallet, status, store, snapshot)[0]

    def _pull(self, wallet: str, status: str, store: bool = True, snapshot: str | None = None,
              restart: bool = False) -> tuple[list[dict], bool]:
        """取一半持仓（OPEN 或 CLOSED）。返回 (行, 是不是从断点接着取的)。restart：不看断点，从第一页取。

        翻到一半出错时，请求层用同一个游标退避重试那一页，OPEN 也是。这属于正常翻页：接口不提供同一时刻的快照，不出错时
        前后几页也隔着时间，重试只是隔得久一些（按出厂配置一页最多退避大约两分半钟，服务端要求等更久时照它的），这期间漏掉
        的 OPEN 由 _add_missed 补上。重试用完仍是 503/504 就把每页行数减半、从第一页重新翻；别的错误抛出去，以后能不能接着
        取见 _resumable。"""
        walk = None
        if snapshot and store and self.storage is not None and not restart:
            walk = self._last_walk(wallet, status, snapshot)
            if walk and walk["done"]:              # 这个快照的这一半已经取完：确认入库的正是它，才沿用
                want = {snapshot} if any(walk["pages"].values()) else set()
                if self._stored_under(wallet, status) == want:
                    return self.stored_positions(wallet, status), False
            if not self._resumable(wallet, status, snapshot, walk):
                walk = None
        size = walk["size"] if walk else self.positions_page_size            # 每页行数与断点一致（减半过的也是）
        while True:
            try:
                got = self._walk(wallet, status, store, snapshot, size, walk)
            except HttpError as exc:
                smaller = max(self.positions_min_page_size, size // 2)
                if exc.status_code not in (503, 504) or smaller >= size:
                    raise
                log_event(log, "positions page too heavy, restarting with smaller pages", wallet=wallet,
                          status_query=status, http_status=exc.status_code, page_size=size, next_page_size=smaller)
                size, walk = smaller, None
                continue
            if got is not None:
                return got
            log_event(log, "resumed positions do not add up, reading them again from the first page", wallet=wallet,
                      status_query=status)
            size, walk = self.positions_page_size, None

    def _walk(self, wallet: str, status: str, store: bool, snapshot: str | None, size: int,
              walk: dict | None) -> tuple[list[dict], bool] | None:
        """翻一遍，取完后整体替换旧行；没平的可能漏了行时，替换之前先补上（见 _add_missed）。返回 (行, 是不是从断点接着
        取的)。walk 给出时从那个断点接着翻；接着翻的结果拼不成完整的一份时返回 None，由调用方从头取：暂存缺页、缺行，或者
        前后两次翻到了同一行——它从断点前面挪到了后面，说明列表变过，这时可能也有行挪到了断点前面，那些行接口不会再返回。"""
        staging = f"_staging_{status}"
        staged = bool(snapshot and store and self.storage is not None)
        params = {"user": wallet, "status": status}
        if status != "CLOSED":
            params["include_archived"] = True      # 已归档市场上的持仓也要（与 CLOSED 同用会返回 400）
        rows: list[dict] = []
        pages: dict[int, int] = dict(walk["pages"]) if walk else {}          # 这一次翻页：页码 -> 行数
        resumed, clean, missable = walk is not None, False, False
        # 断点按（快照、每页行数）分开记：换了行数之后不能接着用旧游标
        for page in self.iter_pages("/v2/positions", params, "data_positions", page_size=size, resume=resumed,
                                    checkpoint={"_snapshot": snapshot, "_limit": size} if staged else None):
            batch = self._page_rows(page, wallet, status, snapshot)
            if page.page_no == 0:                  # 不止一页、第一页最后一行还有市值：取后面几页时可能有行涨过游标
                missable = status != "CLOSED" and page.next_cursor is not None and _ends_with_value(batch)
            if not staged:
                rows.extend(batch)
                continue
            # 每页先进暂存；这一页存好之后翻页器才记断点，中断后从下一页（或失败的那一页）继续
            if page.page_no == 0:                  # 从第一页翻起（游标被拒绝时翻页器也会自己重翻）：旧的暂存都不算
                pages, resumed = {}, False
            if not clean or page.page_no == 0:     # 别的快照留下的、上次存进来却没来得及记断点的，都清掉
                self.storage.execute(
                    "DELETE FROM api_positions WHERE wallet = ? AND status_query = ? AND (ingest_run_id <> ? OR "
                    "page_no IS NULL OR page_no >= ?)", [wallet, staging, snapshot, page.page_no])
                clean = True
            self.storage.insert_rows("api_positions", [{**r, "status_query": staging} for r in batch])
            pages[page.page_no] = len(batch)
        if staged:
            if self._staged_pages(wallet, status, snapshot) != {p: n for p, n in pages.items() if n} \
                    or sorted(pages) != list(range(len(pages))):
                if walk is not None:
                    return None
                raise PaginationError(f"/v2/positions：{status} 的暂存与翻到的页对不上，没有替换已有的持仓")
            rows = self.storage.dicts("SELECT * FROM api_positions WHERE wallet = ? AND status_query = ? ORDER BY "
                                      "page_no", [wallet, staging])
            for r in rows:
                r["status_query"] = status
        uniq = {(r["proxy_wallet"], r["token_id"]): r for r in rows}
        if len(uniq) < len(rows):
            if resumed:
                return None
            log_event(log, "positions list changed while it was being read, repeated rows dropped", wallet=wallet,
                      status_query=status, repeated=len(rows) - len(uniq))
        if missable:
            self._add_missed(wallet, status, snapshot, size, params, uniq)
        rows = list(uniq.values())
        if not store or self.storage is None:
            return rows, False
        self._replace(wallet, status, rows)
        return (self.stored_positions(wallet, status) if staged else rows), resumed

    def _page_rows(self, page: Page, wallet: str, status: str, snapshot: str | None) -> list[dict]:
        """一页持仓，整理成要入库的行。"""
        rows = []
        for p in page.items:
            r = normalize_position(p, status)
            r.update(wallet=wallet, snapshot_at_utc=utcnow_naive(), ingest_run_id=snapshot or self.run_id,
                     raw_ref=page.archive_ref, page_no=page.page_no)
            rows.append(r)
        return rows

    def _add_missed(self, wallet: str, status: str, snapshot: str | None, size: int, params: dict,
                    rows: dict[tuple[str, str], dict]) -> None:
        """没平的仓位分几页取时，从第一页再翻一遍，把前面漏掉的行补进 rows；补到了就再翻，直到有一遍没有新的、已有的行市值也没有
        变过，一共最多 OPEN_WALKS 遍（含第一遍）。最后一遍还有新的就写一条警告，照样用合起来的结果。没有新的、市值却还在变，说明顺序
        还在动：漏掉的那个可能这一遍又恰好躲过去了，所以再翻一遍。

        接口按市值从大到小给，游标的意思是“从这一行之后接着取”：取后一页之前，一个还没取到的仓位涨到了游标前面，那一遍就
        不会再返回它，不重复也不报错。翻到最后一行市值为 0（或没有市值）的那一页就停：排在后面的都输了，不会再涨。

        已经有的行不改；补进来的没有页码。这几遍不传 checkpoint：断点、暂存和“取完了没有”只看第一遍，而替换旧行在这之后，所以
        翻到一半被打断时，库里还是原来那一批，下一次从第一页取。"""
        for n in range(2, OPEN_WALKS + 1):
            added, moved, last = 0, False, n == OPEN_WALKS
            for page in self.iter_pages("/v2/positions", params, "data_positions", page_size=size):
                batch = self._page_rows(page, wallet, status, snapshot)
                for r in batch:
                    known = rows.setdefault((r["proxy_wallet"], r["token_id"]), r)
                    if known is r:
                        r["page_no"] = None
                        added += 1
                    else:
                        moved = moved or known["current_value"] != r["current_value"]
                if not _ends_with_value(batch):
                    break
            if not added:
                if last or not moved:
                    return
                continue
            log_event(log, "open positions changed while they were fetched, some may still be missing" if last else
                      "open positions changed while they were fetched, walking the pages once more",
                      level=logging.WARNING if last else logging.INFO, wallet=wallet, walks=n, added=added)

    def _replace(self, wallet: str, status: str, rows: list[dict]) -> None:
        """整体替换一半持仓，暂存一起删掉。放在一个事务里：中断时要么是原来的那批，要么是新的，不会是一张空表。

        换上的 OPEN 与原来的不同，说明钱包开过仓或平过仓，没取完的 CLOSED 是变化之前取的：它的暂存在同一个事务里删掉，
        断点随之作废。不能等换完再删：在两步之间中断，下一条命令拿已经换新的 OPEN 去比，就看不出变化了。"""
        staging = f"_staging_{status}"
        with self.storage.lock:
            moved = status == "OPEN" and \
                self._open_state(rows) != self._open_state(self.stored_positions(wallet, "OPEN"))
            self.storage.execute("BEGIN TRANSACTION")
            try:
                self.storage.execute("DELETE FROM api_positions WHERE wallet = ? AND status_query IN (?, ?, ?)",
                                     [wallet, status, staging, "_staging_CLOSED" if moved else staging])
                self.storage.insert_rows("api_positions", rows)
                self.storage.execute("COMMIT")
            except BaseException:
                self.storage.execute("ROLLBACK")
                raise

    # ---- 断点：翻到哪里记在 fetch_log 里，已经取到的行在暂存里，两边要对得上
    def _last_walk(self, wallet: str, status: str, snapshot: str) -> dict | None:
        """这个快照的这一半最后一次翻页：{size 每页行数, pages {页码: 行数}, cursor 下一页的游标, done 翻完没有}。
        从第一页翻起、或换了每页行数，都算新的一次。一次都没有翻过返回 None。"""
        walk = None
        for text, state, page, cursor, n in self.storage.rows(
                "SELECT params_json, status, page, cursor, rows FROM fetch_log WHERE endpoint = '/v2/positions' AND "
                "contains(params_json, ?) ORDER BY seq", [json.dumps(snapshot)]):
            key = json.loads(text)
            if (key.get("_snapshot"), key.get("user"), key.get("status")) != (snapshot, wallet, status):
                continue
            size = int(key.get("_limit") or 0)
            if walk is None or size != walk["size"] or (page == 0 and state != "complete"):
                walk = {"size": size, "pages": {}}
            if state == "page":
                walk["pages"][int(page)] = int(n)
            walk.update(cursor=cursor or "", done=state == "complete")
        return walk

    def _staged_pages(self, wallet: str, status: str, snapshot: str) -> dict[int | None, int]:
        """暂存里这个快照的每一页有多少行（一行都没有的页不在里面）。"""
        return {r[0]: int(r[1]) for r in self.storage.rows(
            "SELECT page_no, COUNT(*) FROM api_positions WHERE wallet = ? AND status_query = ? AND ingest_run_id = ? "
            "GROUP BY 1", [wallet, f"_staging_{status}", snapshot])}

    def _stored_under(self, wallet: str, status: str) -> set[str]:
        """已入库的这一半持仓来自哪几个快照。"""
        return {r[0] for r in self.storage.rows("SELECT DISTINCT ingest_run_id FROM api_positions WHERE wallet = ? AND "
                                                "status_query = ?", [wallet, status])}

    def _resumable(self, wallet: str, status: str, snapshot: str, walk: dict | None) -> bool:
        """中断过的这次翻页能不能接着做。

        只有 CLOSED 可以，OPEN 一律从第一页重新取。接口的游标不是“第几行”，它带着上一页最后一行的排序值和代币编号，意思是
        “从这一行之后接着取”（与真实归档逐页核对过）：中断期间挪到它前面去的行不会再返回，也不会重复或报错。OPEN 按市值从
        大到小排，价格一动顺序就变；CLOSED 按已实现盈亏排，不随价格变。

        还要没有翻完、有下一页的游标、每页行数没有超过现在的配置，而且前面各页连续、在暂存里一行不少（多出来的一页是
        上次存进来却没来得及记断点的，接着取时会清掉）。"""
        if status != "CLOSED" or not walk or walk["done"] or not walk["cursor"] \
                or walk["size"] > self.positions_page_size:
            return False
        n, got = len(walk["pages"]), self._staged_pages(wallet, status, snapshot)
        return n > 0 and all(p in walk["pages"] and got.get(p, 0) == walk["pages"][p] for p in range(n))

    def resume_snapshot(self, wallet: str) -> tuple[str, set[str]]:
        """这次拉持仓用哪个快照编号，以及哪一半可以用这个编号下已有的进度：(编号, {'CLOSED'} 或空集)。

        持仓没有时间戳，新旧两批混在一起看不出来，所以只有能确认还是同一批时才接着取，其余一律换新编号从头取：
        - 上一次没取完（wallet_runs 里 command='positions' 的那一行还是 running），开始得不超过
          apis.data.positions_resume_max_age_seconds，这之后钱包没有动过，其他数据流也没有重拉过；
        - 能接着取的只有停在中间的 CLOSED，而且断点和暂存对得上。OPEN 总是从第一页重新取：上次停在 OPEN 中间的、
          两半都取完了只是没来得及记完成的，都是从头取。
        同一条命令里刚取完的那一批例外：两半都沿用（返回两个都在的集合），不重复请求。"""
        st = self.storage
        max_age = float(self.cfg.get("apis.data.positions_resume_max_age_seconds", 600))
        rows = st.rows("SELECT run_id, started_at_utc, status FROM wallet_runs WHERE wallet = ? AND command = "
                       "'positions' ORDER BY started_at_utc DESC LIMIT 1", [wallet])
        if rows and rows[0][1] is not None and 0 <= (utcnow_naive() - rows[0][1]).total_seconds() <= max_age:
            snap, started, state = rows[0]
            if state == "complete" and self._snapshots.get(wallet) == snap:
                return snap, {"OPEN", "CLOSED"}
            half = self._unfinished_half(wallet, snap) if state == "running" else None
            if half and not self._moved_since(wallet, started):
                self._snapshots[wallet] = snap
                return snap, {half}
        snap = self.snapshot_id if not self._snapshots else f"{self.run_id}-{uuid.uuid4().hex[:8]}"
        self._snapshots[wallet] = snap
        with st.lock:
            st.execute("DELETE FROM wallet_runs WHERE wallet = ? AND command = 'positions'", [wallet])
            st.insert_rows("wallet_runs", [{"run_id": snap, "wallet": wallet, "command": "positions",
                                            "started_at_utc": utcnow_naive(), "status": "running"}])
        return snap, set()

    def _unfinished_half(self, wallet: str, snapshot: str) -> str | None:
        """上一次停在中间、而且能接着取的那一半：只会是 CLOSED。先取 OPEN 再取 CLOSED，所以 CLOSED 翻过就说明 OPEN 取完过、
        已经入库；CLOSED 还没有翻过，就没有可以接着取的。"""
        walk = self._last_walk(wallet, "CLOSED", snapshot)
        ok = self._resumable(wallet, "CLOSED", snapshot, walk) and self._stored_under(wallet, "OPEN") <= {snapshot}
        return "CLOSED" if ok else None

    def _moved_since(self, wallet: str, started) -> bool:
        """上一次开始拉持仓之后，其他数据流重拉过，或者钱包有过活动（成交、赎回……，向活动接口问一行）。已经取到的
        那几页因此可能过时，也可能因为多了、少了几行而与后面的页接不上。活动接口更新得慢，往前多看一段；
        问不出来按“动过”算。是哪个原因写进日志。"""
        touched = self.storage.one("SELECT MAX(updated_at_utc) FROM feed_state WHERE wallet = ?", [wallet])
        if touched is not None and touched > started:
            log_event(log, "feeds were fetched again since the interrupted pull, reading positions from the start",
                      wallet=wallet)
            return True
        lag = int(self.cfg.get("apis.data.active_end_lag_seconds", 600))
        spec = self.feed_specs(wallet)["activity"]
        since = int(started.replace(tzinfo=timezone.utc).timestamp()) - lag
        try:
            res = self.client.get(spec.endpoint, {**spec.params, "start": max(1, since), "limit": 1}, max_retries=2)
        except HttpError as exc:
            log_event(log, "cannot tell whether the wallet moved, reading positions from the start", wallet=wallet,
                      err=str(exc)[:160])
            return True
        data = res.payload.get("data") if isinstance(res.payload, dict) else None
        if data == []:
            return False
        log_event(log, "wallet was active since the interrupted pull, reading positions from the start" if data else
                  "cannot tell whether the wallet moved, reading positions from the start", wallet=wallet)
        return True

    def _fetch_positions(self, wallet: str) -> tuple[int, int, bool]:
        """OPEN 和 CLOSED 各取一遍。返回 (OPEN 行数, CLOSED 行数, CLOSED 是不是接着上一次没取完的那一页取的)。"""
        begun = utcnow_naive()
        snap, reuse = self.resume_snapshot(wallet)
        opened, _ = self._pull(wallet, "OPEN", snapshot=snap, restart="OPEN" not in reuse)
        if reuse == {"CLOSED"} and not self._staged_pages(wallet, "CLOSED", snap):
            # 开了仓或平了仓：CLOSED 前几页是变化之前取的（刚平掉的仓位可能就该排在那几页里），也从头取。那几页在换掉
            # OPEN 时已经一起删了（见 _replace），所以这里再被打断，下一条命令也不会接着旧断点取
            log_event(log, "open positions changed since the interrupted pull, reading closed ones from the start",
                      wallet=wallet)
            reuse = set()
            self.storage.execute("UPDATE wallet_runs SET started_at_utc = ? WHERE wallet = ? AND command = 'positions' "
                                 "AND run_id = ?", [begun, wallet, snap])
        closed, resumed = self._pull(wallet, "CLOSED", snapshot=snap, restart="CLOSED" not in reuse)
        self.snapshot_done(wallet, snap)
        return len(opened), len(closed), resumed

    @staticmethod
    def _open_state(rows: list[dict]) -> set[tuple]:
        """没平的仓位里只随钱包的动作变、不随价格变的部分。"""
        return {(r["proxy_wallet"], r["token_id"], r["current_size"], r["total_size"], r["last_event_at"]) for r in rows}

    def snapshot_done(self, wallet: str, snapshot: str) -> None:
        self.storage.execute("UPDATE wallet_runs SET status = 'complete', finished_at_utc = ? WHERE wallet = ? AND "
                             "command = 'positions' AND run_id = ?", [utcnow_naive(), wallet, snapshot])

    def stored_positions(self, wallet: str, status: str | None = None) -> list[dict]:
        if self.storage is None:
            return []
        if status:
            return self.storage.dicts("SELECT * FROM api_positions WHERE wallet = ? AND status_query = ?",
                                      [wallet, status])
        return self.storage.dicts("SELECT * FROM api_positions WHERE wallet = ? AND status_query IN ('OPEN','CLOSED')",
                                  [wallet])

    def combo_activity(self, wallet: str, store: bool = True) -> list[dict]:
        """/v2/activity/combos：组合投注的生命周期和赎回（/v2/activity 会漏掉其中一部分赎回）。"""
        rows = []
        for page in self.iter_pages("/v2/activity/combos", {"user": wallet}, "data_activity"):
            for it in page.items:
                rows.append({"wallet": wallet, "proxy_wallet": _s(it.get("proxy_wallet")).lower(),
                             "ts": unix(it.get("timestamp")), "id": _s(it.get("id")), "type": it.get("type"),
                             "tx_hash": _s(it.get("transaction_hash")).lower(),
                             "combo_condition_id": it.get("combo_condition_id"),
                             "combo_position_id": _s(it.get("combo_position_id")),
                             "amount_usdc": dec(it.get("amount_usdc")), "payout_usdc": dec(it.get("payout_usdc")),
                             "block_number": it.get("block_number"), "raw_json": to_json(it),
                             "ingest_run_id": self.run_id})
        if store and self.storage is not None and rows:
            self.storage.insert_rows("api_combo_activity", rows, ignore_existing=True, key=("wallet", "id"))
        return rows

    def positions_snapshot(self, wallet: str, date: str, store: bool = True) -> list[dict]:
        """/v2/positions/snapshot：某个已结束 UTC 日的收盘持仓（0.1 份以下不返回；代币字段名是 asset）。"""
        rows = []
        for page in self.iter_pages("/v2/positions/snapshot", {"user": wallet, "date": date}, "data_snapshot"):
            for it in page.items:
                rows.append({"wallet": wallet, "date_utc": date, "token_id": _s(it.get("asset")),
                             "condition_id": it.get("condition_id"), "size": dec(it.get("size")),
                             "avg_price": dec(it.get("avg_price")), "cost_basis": dec(it.get("cost_basis")),
                             "price": dec(it.get("price")), "module": it.get("module"), "slug": it.get("slug"),
                             "fetched_at_utc": utcnow_naive()})
        if store and self.storage is not None:
            self.storage.execute("DELETE FROM api_position_snapshots WHERE wallet = ? AND date_utc = ?",
                                 [wallet, date])
            self.storage.insert_rows("api_position_snapshots", rows)
        return rows

    def later_moves(self, wallet: str, after_ts: int, until_ts: int | None = None) -> list[dict]:
        """after_ts 之后、until_ts 之前，这个钱包会改变盈亏的动作：成交、拆分、合并、转换（赎回不改变盈亏，不算），不分市场。
        对账时用来分清“官方有误”和“官方的记录比账本新”：要算它们影响多少，所以每一页都取。"""
        params = {"user": wallet, "type": "TRADE,SPLIT,MERGE,CONVERSION", "start": int(after_ts) + 1,
                  "end": None if until_ts is None else int(until_ts)}
        return [r for page in self.iter_pages("/v2/activity", params, "data_activity") for r in page.items]

    def tokens(self, token_ids: list[str] | None = None, condition: str | None = None) -> list[dict]:
        """/v2/tokens：代币 -> 条件编号、是否结算、结算价。"""
        out: list[dict] = []
        ids = list(token_ids or [])
        if condition:
            res = self.client.get(self.ep("/v2/tokens"), {"condition": condition})
            return list((res.payload or {}).get("data") or [])
        for i in range(0, len(ids), 20):
            res = self.client.get(self.ep("/v2/tokens"), {"token_id": ids[i:i + 20]})
            out.extend((res.payload or {}).get("data") or [])
        return out

    def leaderboard(self, category: str = "crypto", time_period: str = "month", sort_by: str = "PNL",
                    limit: int = 100) -> list[dict]:
        """/v2/leaderboard 的前 limit 名。不写 time_period 只返回当天的榜；参数名写错也不报错，所以三项都写明。"""
        rows: list[dict] = []
        params = {"category": category, "time_period": time_period, "sort_by": sort_by}
        for page in self.iter_pages("/v2/leaderboard", params, page_size=min(limit, self.page_size)):
            rows.extend(page.items)
            if len(rows) >= limit:
                break
        return rows[:limit]

    def leaderboard_user(self, wallet: str) -> dict:
        """/v2/leaderboard?user=…：这个钱包在总榜上的 pnl、volume（data 是一个对象，不是列表）。查不到返回 {}。
        这种查法的参数名是驼峰写法（timePeriod、orderBy），与翻榜单时的 time_period、sort_by 不同。"""
        res = self.client.get(self.ep("/v2/leaderboard"), {"user": wallet, "timePeriod": "all", "category": "overall",
                                                           "orderBy": "PNL"})
        data = res.payload.get("data") if isinstance(res.payload, dict) else None
        return data if isinstance(data, dict) else {}

    def market_trades(self, condition_id: str, max_pages: int | None = None) -> list[dict]:
        """指定市场的全部成交（挂单和吃单各一行）。只给 condition 时 start/end 会被忽略，最新的在前。"""
        rows: list[dict] = []
        params = {"condition": condition_id, "taker_only": False, "filter_type": "TOKENS",
                  "filter_amount": self.filter_amount}
        for page in self.iter_pages("/v2/trades", params, "data_trades", max_pages=max_pages):
            rows.extend(page.items)
        return rows

    def holders(self, condition_id: str, include_pnl: bool = True) -> list[dict]:
        """指定市场的持有者。带 include_pnl 时 limit 最大 100，一次只能查一个市场。"""
        limit = int(self.cfg.get("apis.data.holders_pnl_limit", 100)) if include_pnl else self.page_size
        res = self.client.get(self.ep("/v2/holders"), {"condition": condition_id, "include_pnl": include_pnl,
                                                       "limit": limit})
        return list((res.payload or {}).get("data") or [])

    def prices_history(self, token_id: str, start: int, end: int, bucket_seconds: int | None = None) -> list[dict]:
        """Data API 的 /v2/prices-history（CLOB 的同名接口已于 2026-12-11 停用）。"""
        rows: list[dict] = []
        params = {"token_id": token_id, "start": start, "end": end, "bucket_seconds": bucket_seconds}
        for page in self.iter_pages("/v2/prices-history", params, page_size=10000):
            rows.extend(page.items)
        return rows

    def status(self) -> dict:
        res = self.client.get(self.ep("/v2/status"), {}, max_retries=0)
        return res.payload if isinstance(res.payload, dict) else {"payload": res.payload}

    # ------------------------------------------------------------------ 整个钱包
    def fetch_wallet(self, wallet: str, since: str | int | None = "all", mode: str = "resume",
                     end: int | None = None, parallel: int | None = None, progress=None,
                     positions: bool = True) -> dict[str, Any]:
        """拉取一个钱包：官方统计 -> 持仓（OPEN、CLOSED）-> 成交与活动三个数据流 -> 每日盈亏曲线 -> 组合投注活动。

        顺序有讲究：先取官方统计和持仓，再拉成交，核对时只用不晚于统计截止时刻的成交去比。
        三个数据流共用同一个 end（默认是现在减 10 分钟），否则仍在交易的钱包最新几笔会配不上。
        positions=False：不读持仓（筛选的近期口径用：持仓接口没有时间过滤，超大钱包有几十万个持仓）。"""
        assert self.storage is not None
        now = now_unix()
        end_ts = int(end) if end else now - int(self.cfg.get("apis.data.active_end_lag_seconds", 600))
        since_ts = resolve_since(since, now)
        out: dict[str, Any] = {"wallet": wallet, "since_ts": since_ts, "end_ts": end_ts, "since": since}
        out["user_stats"] = self.user_stats(wallet)
        out["positions_open"] = out["positions_closed"] = out["positions_resumed"] = None
        if positions:
            out["positions_open"], out["positions_closed"], out["positions_resumed"] = self._fetch_positions(wallet)
        specs = self.feed_specs(wallet)
        walker = FeedWalker(self.client, self.storage, self.run_id, self.page_size, on_page=progress)
        results: dict[str, FeedResult] = {}
        n_par = int(parallel if parallel is not None else self.cfg.get("fetch.parallel_feeds", 3))
        errors: list[BaseException] = []

        def run(name: str) -> None:
            try:
                results[name] = walker.fetch(wallet, specs[name], since_ts, end_ts, mode)
            except BaseException as exc:  # noqa: BLE001 - 汇总后在主线程重新抛出
                errors.append(exc)

        if n_par > 1:
            with ThreadPoolExecutor(max_workers=n_par) as pool:
                list(pool.map(run, list(specs)))
        else:
            for name in specs:
                run(name)
        if errors:
            raise errors[0]
        out["feeds"] = results
        out["counts"] = {name: feed_counts(self.storage, wallet, spec) for name, spec in specs.items()}
        try:
            out["user_pnl_points"] = len(self.user_pnl(wallet))
        except Exception as exc:  # noqa: BLE001 - 曲线只用于定位缺口，取不到不影响主流程
            log_event(log, "user-pnl unavailable", wallet=wallet, err=str(exc))
            out["user_pnl_points"] = None
        n_combo = self.storage.count("api_activity", "wallet = ? AND is_combo", [wallet]) + \
            self.storage.count("api_trades", "wallet = ? AND slug IS NULL AND length(condition_id) = 64", [wallet])
        out["combo_rows"] = n_combo
        if n_combo:
            out["combo_activity"] = len(self.combo_activity(wallet))
        self.storage.checkpoint()
        return out

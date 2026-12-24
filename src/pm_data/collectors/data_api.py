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
import threading
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from typing import Any, Iterator

from pm_data.clean import UNKNOWN_OUTCOME_INDEX, dec, is_combo, row_key, unix
from pm_data.config import Config
from pm_data.http import ApiClient, Endpoint, HttpError
from pm_data.incremental import FeedResult, FeedSpec, FeedWalker, feed_counts, now_unix, resolve_since
from pm_data.log import get_logger, log_event
from pm_data.storage import Storage, to_json, utcnow_naive

log = get_logger("data_api")

SOURCE = "data_api_v2"
ACTIVITY_TYPES = ["TRADE", "SPLIT", "MERGE", "REDEEM", "CONVERSION", "MIGRATION", "REWARD", "YIELD", "MAKER_REBATE",
                  "TAKER_REBATE", "REFERRAL_REWARD", "DEPOSIT", "WITHDRAWAL", "DIRECTIONAL_SPLIT",
                  "DIRECTIONAL_MERGE", "THRESHOLD_COMPOSE", "THRESHOLD_DECOMPOSE", "TIP"]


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


class DataApiCollector:
    def __init__(self, cfg: Config, client: ApiClient, storage: Storage | None = None, run_id: str = ""):
        self.cfg, self.client, self.storage, self.run_id = cfg, client, storage, run_id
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
        """/v2/user-stats：官方统计（每小时更新；all_time_pnl.timestamp 是统计的截止时刻）。查不到返回 {}。"""
        res = self.client.get(self.ep("/v2/user-stats"), {"user": wallet})
        data = res.payload.get("data") if isinstance(res.payload, dict) else None
        if not data:
            return {}
        if store and self.storage is not None:
            atp = data.get("all_time_pnl") or {}
            self.storage.insert_rows("api_user_stats", [{
                "wallet": wallet, "fetched_at_utc": utcnow_naive(), "as_of_ts": unix(atp.get("timestamp")),
                "source_block": atp.get("source_block"), "stats_json": to_json(data), "ingest_run_id": self.run_id}])
        return data

    def user_pnl(self, wallet: str, interval: str = "max", fidelity: str = "1d", store: bool = True) -> list[dict]:
        """/v2/user-pnl 的 data.points：每个点是累计值，实际只统计到它的 source_block。"""
        res = self.client.get(self.ep("/v2/user-pnl"), {"user": wallet, "interval": interval, "fidelity": fidelity})
        data = res.payload.get("data") if isinstance(res.payload, dict) else None
        points = (data or {}).get("points") or []
        if store and self.storage is not None and points:
            rows = [{"wallet": wallet, "ts": unix(p.get("timestamp")), "source_block": p.get("source_block"),
                     "trade_count": p.get("trade_count"), "realized_market_pnl": dec(p.get("realized_market_pnl")),
                     "position_pnl": dec(p.get("position_pnl")), "economic_pnl": dec(p.get("economic_pnl")),
                     "point_json": to_json(p), "fetched_at_utc": utcnow_naive()} for p in points]
            last = {r["ts"]: r for r in rows if r["ts"] is not None}
            self.storage.replace_wallet("api_user_pnl", wallet, list(last.values()))
        return points

    def iter_pages(self, path: str, params: dict, group: str = "data_other", page_size: int | None = None,
                   resume: bool = False, checkpoint: dict | None = None, max_pages: int | None = None) -> Iterator:
        yield from self.client.paginate(self.ep(path, group), params, page_size=page_size or self.page_size,
                                        resume=resume, checkpoint=checkpoint, max_pages=max_pages)

    def positions(self, wallet: str, status: str, store: bool = True, snapshot: str | None = None) -> list[dict]:
        """/v2/positions 的全部页。status 取 OPEN 或 CLOSED。snapshot 给出时可从失败那一页的游标续传。
        include_archived 不能与 CLOSED 同用（返回 400）。

        某一页重试用完仍是 503/504（查询超过服务端超时）时，把每页行数减半、从第一页重新翻：游标里带着
        每页行数，带游标的请求改不了它。降到下限还不行就照常报错。"""
        size = self.positions_page_size
        while True:
            try:
                return self._positions(wallet, status, store, snapshot, size)
            except HttpError as exc:
                smaller = max(self.positions_min_page_size, size // 2)
                if exc.status_code not in (503, 504) or smaller >= size:
                    raise
                log_event(log, "positions page too heavy, restarting with smaller pages", wallet=wallet,
                          status_query=status, http_status=exc.status_code, page_size=size, next_page_size=smaller)
                size = smaller

    def _positions(self, wallet: str, status: str, store: bool, snapshot: str | None, size: int) -> list[dict]:
        staging = f"_staging_{status}"
        resume = bool(snapshot and store and self.storage is not None)
        if resume:   # 别的快照留下的暂存行不属于这一次
            self.storage.execute("DELETE FROM api_positions WHERE wallet = ? AND status_query = ? AND "
                                 "ingest_run_id <> ?", [wallet, staging, snapshot])
        rows, pages = [], 0
        params = {"user": wallet, "status": status}
        if status != "CLOSED":
            params["include_archived"] = True      # 已归档市场上的持仓也要（与 CLOSED 同用会返回 400）
        # 断点按（快照、每页行数）分开记：换了行数之后不能接着用旧游标
        for page in self.iter_pages("/v2/positions", params, "data_positions", page_size=size, resume=resume,
                                    checkpoint={"_snapshot": snapshot, "_limit": size} if resume else None):
            pages += 1
            batch = []
            for p in page.items:
                r = normalize_position(p, status)
                r.update(wallet=wallet, snapshot_at_utc=utcnow_naive(), ingest_run_id=snapshot or self.run_id,
                         raw_ref=page.archive_ref)
                batch.append(r)
            if resume:      # 每页先进暂存；这一页存好之后翻页器才记断点，中断后从下一页（或失败的那一页）继续
                self.storage.insert_rows("api_positions", [{**r, "status_query": staging} for r in batch])
            else:
                rows.extend(batch)
        if not store or self.storage is None:
            return rows
        with self.storage.lock:
            if resume:
                n_staged = self.storage.count("api_positions", "wallet = ? AND status_query = ?", [wallet, staging])
                if pages == 0 and n_staged == 0:
                    return self.stored_positions(wallet, status)       # 这个快照已经完成，沿用已入库的
                # 中断在“这一页进了暂存、断点还没记”之间时，续传会把这一页再存一遍：替换时按代币去重
                staged = self.storage.dicts("SELECT * FROM api_positions WHERE wallet = ? AND status_query = ?",
                                            [wallet, staging])
                uniq = {(r["proxy_wallet"], r["token_id"]): {**r, "status_query": status} for r in staged}
                self.storage.execute("DELETE FROM api_positions WHERE wallet = ? AND status_query IN (?, ?)",
                                     [wallet, status, staging])
                self.storage.insert_rows("api_positions", uniq.values())
                return self.stored_positions(wallet, status)
            self.storage.execute("DELETE FROM api_positions WHERE wallet = ? AND status_query = ?", [wallet, status])
            self.storage.insert_rows("api_positions", rows)
        return rows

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
                     end: int | None = None, parallel: int | None = None, progress=None) -> dict[str, Any]:
        """拉取一个钱包：官方统计 -> 持仓（OPEN、CLOSED）-> 成交与活动三个数据流 -> 每日盈亏曲线 -> 组合投注活动。

        顺序有讲究：先取官方统计和持仓，再拉成交，核对时只用不晚于统计截止时刻的成交去比。
        三个数据流共用同一个 end（默认是现在减 10 分钟），否则仍在交易的钱包最新几笔会配不上。"""
        assert self.storage is not None
        now = now_unix()
        end_ts = int(end) if end else now - int(self.cfg.get("apis.data.active_end_lag_seconds", 600))
        since_ts = resolve_since(since, now)
        out: dict[str, Any] = {"wallet": wallet, "since_ts": since_ts, "end_ts": end_ts, "since": since}
        out["user_stats"] = self.user_stats(wallet)
        snap = f"{self.run_id}"
        out["positions_open"] = len(self.positions(wallet, "OPEN", snapshot=snap))
        out["positions_closed"] = len(self.positions(wallet, "CLOSED", snapshot=snap))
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

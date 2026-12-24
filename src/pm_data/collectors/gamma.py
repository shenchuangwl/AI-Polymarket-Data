"""Gamma 市场元数据采集器（只读）。

实测的坑（移植时都处理了）：
- `condition_ids` 每个编号写一次参数（?condition_ids=0x…&condition_ids=0x…）；用逗号连成一个会返回空列表，
  状态码仍是 200。
- 要写明 `limit`：不写只返回 20 个，也不报错。每批 100 个会在翻页时因网址过长返回 414，所以每批 50 个。
- 带 `closed=true` 只返回已结束的市场，不带只返回未结束的，两种都要查。
- Gamma 不认识的参数不报错，只是被忽略：每个筛选条件都要核对返回内容，不能只看状态码。
- 最后核对每个市场都取到了；缺的要报出来，不能当作收费市场去套公式。
"""

from __future__ import annotations

from typing import Any

from pm_data.clean import TIMEFRAME_SECONDS, dec, is_combo, json_list, parse_updown_slug, ts_utc, unix
from pm_data.config import Config
from pm_data.http import ApiClient, Endpoint, Repeated
from pm_data.log import get_logger, log_event
from pm_data.storage import Storage, utcnow_naive

log = get_logger("gamma")


def _parse_time(v: Any):
    """'2026-10-21 12:06:20+00'、ISO 字符串 -> 不带时区的 UTC 时间。"""
    if not v:
        return None
    s = str(v).strip().replace(" ", "T", 1)
    if s.endswith("+00"):
        s += ":00"
    return ts_utc(unix(s))


def normalize_market(m: dict) -> tuple[dict, list[dict]]:
    """Gamma 的一个市场 -> (dim_markets 的一行, dim_tokens 的若干行)。"""
    cid = str(m.get("conditionId") or "").lower()
    events = m.get("events") or []
    ev = events[0] if events and isinstance(events[0], dict) else {}
    slug = m.get("slug") or None
    closed = bool(m.get("closed"))
    outcomes, prices, tokens = json_list(m.get("outcomes")), json_list(m.get("outcomePrices")), \
        json_list(m.get("clobTokenIds"))
    info = parse_updown_slug(slug) or {}
    bps = m.get("makerRebatesFeeShareBps")
    row = {
        "condition_id": cid, "market_id": str(m.get("id") or "") or None, "question": m.get("question"),
        "slug": slug, "event_id": str(ev.get("id") or "") or None, "event_slug": ev.get("slug"),
        "category": m.get("category") or ev.get("category"), "fee_type": m.get("feeType") or None,
        "fees_enabled": None if m.get("feesEnabled") is None else bool(m.get("feesEnabled")),
        "maker_rebates_fee_share_bps": None if bps in (None, "") else str(bps),
        "neg_risk": bool(m.get("negRisk")), "version": m.get("version"), "active": m.get("active"),
        "closed": closed, "closed_time": _parse_time(m.get("closedTime")), "end_date": _parse_time(m.get("endDate")),
        "start_date": _parse_time(m.get("eventStartTime") or m.get("startDate")),
        "outcomes_json": outcomes, "outcome_prices_json": [str(p) for p in prices],
        "clob_token_ids_json": [str(t) for t in tokens],
        "uma_resolution_status": m.get("umaResolutionStatus") or None,
        "timeframe": info.get("timeframe"), "coin": info.get("coin"), "window_start_ts": info.get("start"),
        "source": "gamma", "fetched_at_utc": utcnow_naive(),
    }
    toks = []
    decs = [dec(x) for x in prices]
    # 已结束、而且价格是干净的结算结果（多数是 1 和 0，偶尔是 0.5 和 0.5）才算已结算
    final = closed and len(decs) == len(tokens) > 0 and all(d in (dec(0), dec(1), dec("0.5")) for d in decs) \
        and sum(decs) == 1
    for i, t in enumerate(tokens):
        price = decs[i] if i < len(decs) else None
        toks.append({"token_id": str(t), "condition_id": cid, "outcome_index": i,
                     "outcome": outcomes[i] if i < len(outcomes) else None,
                     # 结算价只在市场已结束时取 outcomePrices；不靠 umaResolutionStatus（新一代合约的市场这个字段是空的）
                     "resolved": bool(final), "final_price": price if final else None,
                     "module": None, "neg_risk": bool(m.get("negRisk")), "source": "gamma",
                     "fetched_at_utc": utcnow_naive()})
    return row, toks


class GammaCollector:
    def __init__(self, cfg: Config, client: ApiClient, storage: Storage | None = None):
        self.cfg, self.client, self.storage = cfg, client, storage
        self.base = str(cfg.get("apis.gamma.base_url"))
        self.batch = int(cfg.get("apis.gamma.condition_batch", 50))

    def ep(self, path: str) -> Endpoint:
        return Endpoint("gamma", self.base, path, "gamma")

    def _get_list(self, path: str, params: dict) -> list[dict]:
        res = self.client.get(self.ep(path), params)
        return res.payload if isinstance(res.payload, list) else []

    def _store(self, markets: list[dict]) -> None:
        if self.storage is None or not markets:
            return
        rows, toks = [], []
        for m in markets:
            r, t = normalize_market(m)
            if r["condition_id"]:
                rows.append(r)
                toks.extend(t)
        with self.storage.lock:
            ids = [r["condition_id"] for r in rows]
            for i in range(0, len(ids), 500):
                chunk = ids[i:i + 500]
                marks = ",".join("?" * len(chunk))
                self.storage.execute(f"DELETE FROM dim_markets WHERE condition_id IN ({marks})", chunk)
                self.storage.execute(f"DELETE FROM dim_tokens WHERE condition_id IN ({marks})", chunk)
            self.storage.insert_rows("dim_markets", {r["condition_id"]: r for r in rows}.values())
            self.storage.insert_rows("dim_tokens", {t["token_id"]: t for t in toks}.values())

    def markets_by_conditions(self, condition_ids: list[str], refresh_open: bool = True) -> dict[str, Any]:
        """按条件编号补全市场元数据。已入库且已结束的不再取；未结束的每次都刷新（结算后价格会变）。
        返回 {'requested', 'fetched', 'missing': [...]}，缺的由调用方报告。"""
        ids = sorted({str(c).lower() for c in condition_ids if c})
        have: set[str] = set()
        if self.storage is not None and ids:
            known = self.storage.rows(
                "SELECT m.condition_id, m.closed AND NOT EXISTS (SELECT 1 FROM dim_tokens t WHERE t.condition_id = "
                "m.condition_id AND NOT COALESCE(t.resolved, FALSE)) FROM dim_markets m")
            have = {c for c, settled in known if settled or not refresh_open}
        todo = [c for c in ids if c not in have]
        got: set[str] = set()
        for i in range(0, len(todo), self.batch):
            chunk = todo[i:i + self.batch]
            found: list[dict] = []
            for closed in (True, None):       # 已结束的和未结束的要分两次查
                params = {"condition_ids": Repeated(chunk), "limit": self.batch}
                if closed:
                    params["closed"] = True
                found.extend(self._get_list("/markets", params))
            # 核对返回内容：只留下确实是所查编号的市场
            wanted = set(chunk)
            found = [m for m in found if str(m.get("conditionId") or "").lower() in wanted]
            got |= {str(m.get("conditionId")).lower() for m in found}
            self._store(found)
        missing = [c for c in todo if c not in got]
        if missing:
            log_event(log, "markets missing from Gamma", missing=len(missing), sample=missing[:3])
        return {"requested": len(ids), "fetched": len(got), "cached": len(ids) - len(todo), "missing": missing}

    def market_by_slug(self, slug: str) -> dict | None:
        """按 slug 取单个市场：先查已结束的，再查未结束的（slug_contains 参数会被忽略，不能用）。"""
        for closed in (True, None):
            params = {"slug": slug, "limit": 5}
            if closed:
                params["closed"] = True
            for m in self._get_list("/markets", params):
                if m.get("slug") == slug:
                    self._store([m])
                    return m
        return None

    def event_by_slug(self, slug: str) -> dict | None:
        """整个事件的全部市场和代币（多结果市场做 CONVERSION 核对时用）。"""
        res = self.client.get(self.ep("/events"), {"slug": slug, "limit": 5})
        for ev in res.payload if isinstance(res.payload, list) else []:
            if ev.get("slug") == slug:
                self._store([{**m, "events": [{"id": ev.get("id"), "slug": ev.get("slug")}]}
                             for m in ev.get("markets") or []])
                return ev
        return None

    def recent_closed_updown(self, timeframe: str, n: int, now: int, coins: list[str] | None = None,
                             max_lookups: int | None = None) -> list[dict]:
        """最近 n 个已结束的涨跌市场（按周期和币种由 slug 逐个取）。slug 为 <币种>-updown-<周期>-<开始秒>，
        开始时间是周期秒数的整数倍。"""
        step = TIMEFRAME_SECONDS[timeframe]
        coins = coins or ["btc", "eth", "sol", "xrp"]
        out: list[dict] = []
        start = (now // step) * step - 2 * step        # 最近一个肯定已结束的窗口
        lookups, limit = 0, max_lookups or n * 6
        while len(out) < n and lookups < limit:
            for coin in coins:
                if len(out) >= n:
                    break
                slug = f"{coin}-updown-{timeframe}-{start}"
                lookups += 1
                m = None
                for mm in self._get_list("/markets", {"slug": slug, "closed": True, "limit": 5}):
                    if mm.get("slug") == slug:
                        m = mm
                if m:
                    self._store([m])
                    out.append(m)
            start -= step
        return out


def is_combo_condition(condition_id: str | None, slug: str | None) -> bool:
    return is_combo(condition_id, slug)

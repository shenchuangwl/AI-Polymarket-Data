"""Gamma 市场元数据采集器（只读）。

实测的坑（移植时都处理了）：
- `condition_ids` 每个编号写一次参数（?condition_ids=0x…&condition_ids=0x…）；用逗号连成一个会返回空列表，
  状态码仍是 200。
- 要写明 `limit`：不写只返回 20 个，也不报错。每批 100 个会在翻页时因网址过长返回 414，所以每批 50 个。
- 带 `closed=true` 只返回已结束的市场，不带只返回未结束的：先查已结束的，没找到的再查未结束的。
- Gamma 不认识的参数不报错，只是被忽略：每个筛选条件都要核对返回内容，不能只看状态码。
- 最后核对每个市场都取到了；缺的要报出来，不能当作收费市场去套公式。
"""

from __future__ import annotations

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from pm_data.clean import TIMEFRAME_SECONDS, dec, is_combo, json_list, parse_updown_slug, ts_utc, unix
from pm_data.config import Config
from pm_data.http import ApiClient, Endpoint, HttpError, Repeated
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
        self.threads = max(1, int(cfg.get("apis.gamma.threads", 4)))

    def ep(self, path: str) -> Endpoint:
        return Endpoint("gamma", self.base, path, "gamma")

    def _get_list(self, path: str, params: dict) -> list[dict]:
        """取一个列表。HTTP 200 但内容不是列表，说明接口出了问题：报错，不能当成“没有这些市场”，否则它们的盈亏会被漏掉。"""
        ep = self.ep(path)
        payload = self.client.get(ep, params).payload
        if not isinstance(payload, list):
            raise HttpError(f"Gamma {path} 返回的不是列表，而是 {type(payload).__name__}", 200, ep.url())
        return payload

    def _store(self, markets: list[dict]) -> None:
        if self.storage is None or not markets:
            return
        rows, toks = [], []
        for m in markets:
            r, t = normalize_market(m)
            if r["condition_id"]:
                rows.append(r)
                toks.extend(t)
        # 市场和它的代币放在一个事务里：进程停在两条写入之间的话，会留下没有代币（也就没有结算结果）的市场
        with self.storage.lock:
            self.storage.execute("BEGIN TRANSACTION")
            try:
                ids = [r["condition_id"] for r in rows]
                for i in range(0, len(ids), 500):
                    chunk = ids[i:i + 500]
                    marks = ",".join("?" * len(chunk))
                    self.storage.execute(f"DELETE FROM dim_markets WHERE condition_id IN ({marks})", chunk)
                    self.storage.execute(f"DELETE FROM dim_tokens WHERE condition_id IN ({marks})", chunk)
                self.storage.insert_rows("dim_markets", {r["condition_id"]: r for r in rows}.values())
                self.storage.insert_rows("dim_tokens", {t["token_id"]: t for t in toks}.values())
                self.storage.execute("COMMIT")
            except BaseException:
                self.storage.execute("ROLLBACK")
                raise

    def _by_conditions(self, chunk: list[str]) -> dict[str, dict]:
        """取一批条件编号的市场：{条件编号: 市场}。成交里的市场绝大多数已经结束，先问已结束的，没找到的才问未结束的。
        两次之间刚好结束的，两次都不会返回它，所以还缺的再问一次已结束的。"""
        found: dict[str, dict] = {}
        for closed in (True, None, True):
            rest = [c for c in chunk if c not in found]
            if not rest:
                break
            params = {"condition_ids": Repeated(rest), "limit": self.batch}
            if closed:
                params["closed"] = True
            for m in self._get_list("/markets", params):
                cid = str(m.get("conditionId") or "").lower()
                if cid in rest:                   # 核对返回内容：只留下确实是所查编号的市场
                    found[cid] = m
        return found

    def markets_by_conditions(self, condition_ids: list[str], refresh_open: bool = True) -> dict[str, Any]:
        """按条件编号补全市场元数据。已入库且已结束的不再取；未结束的每次都刷新（结算后价格会变）；库里只有市场、没有代币的
        （旧版本写到一半被中断留下的）重新取。
        返回 {'requested', 'fetched', 'missing': [...]}，缺的由调用方报告。"""
        ids = sorted({str(c).lower() for c in condition_ids if c})
        have: set[str] = set()
        if self.storage is not None and ids:
            known = self.storage.rows(
                "SELECT m.condition_id, m.closed AND bool_and(COALESCE(t.resolved, FALSE)) FROM dim_markets m "
                "JOIN dim_tokens t USING (condition_id) GROUP BY m.condition_id, m.closed")
            have = {c for c, settled in known if settled or not refresh_open}
        todo = [c for c in ids if c not in have]
        got: set[str] = set()
        chunks = [todo[i:i + self.batch] for i in range(0, len(todo), self.batch)]
        pool = ThreadPoolExecutor(max_workers=self.threads)
        try:
            for i in range(0, len(chunks), self.threads * 4):     # 一组一组地取：取得比入库快时，应答不会堆在内存里
                for found in pool.map(self._by_conditions, chunks[i:i + self.threads * 4]):
                    got |= found.keys()
                    self._store(list(found.values()))
        finally:
            pool.shutdown(wait=True, cancel_futures=True)         # 中途出错或被中断：还没发的请求不再发
        missing = [c for c in todo if c not in got]
        if missing:
            log_event(log, "markets missing from Gamma", missing=len(missing), sample=missing[:3])
        return {"requested": len(ids), "fetched": len(got), "cached": len(ids) - len(todo), "missing": missing}

    def markets_by_tokens(self, token_ids: list[str]) -> dict[str, Any]:
        """按代币编号补全市场元数据（链上重建给代币贴标签用；链上只有代币编号，没有条件编号）。
        已入库的代币不再取。`clob_token_ids` 与 `condition_ids` 一样，每个编号写一次参数；代币编号有 77 位，
        每批 40 个（配置 apis.gamma.token_batch），免得网址过长。返回 {'requested', 'fetched', 'cached', 'missing'}。"""
        ids = sorted({str(t) for t in token_ids if t})
        have: set[str] = set()
        if self.storage is not None and ids:
            have = {r[0] for r in self.storage.rows("SELECT token_id FROM dim_tokens")} & set(ids)
        todo = [t for t in ids if t not in have]
        batch = int(self.cfg.get("apis.gamma.token_batch", 40))
        got: set[str] = set()
        while todo:
            chunk, todo = todo[:batch], todo[batch:]
            found: list[dict] = []
            for closed in (True, None):
                params = {"clob_token_ids": Repeated(chunk), "limit": batch}
                if closed:
                    params["closed"] = True
                found.extend(self._get_list("/markets", params))
            # 核对返回内容：只留下确实含有所查代币的市场（Gamma 不认识的参数会被忽略，返回一批无关的市场）
            wanted = set(chunk)
            found = [m for m in found if wanted & {str(t) for t in json_list(m.get("clobTokenIds"))}]
            self._store(found)
            covered = {str(t) for m in found for t in json_list(m.get("clobTokenIds"))}
            got |= covered & set(ids)
            todo = [t for t in todo if t not in covered]      # 同一个市场的另一个代币顺带取到了
        missing = [t for t in ids if t not in have and t not in got]
        if missing:
            log_event(log, "tokens missing from Gamma", missing=len(missing), sample=missing[:2])
        return {"requested": len(ids), "fetched": len(got), "cached": len(have), "missing": missing}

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

    def spread_closed_updown(self, timeframe: str, n: int, now: int, days: int = 30, coins: list[str] | None = None,
                             seed: int = 20261224, tries: int = 3) -> tuple[list[dict], dict]:
        """按 spread_plan 的计划逐个按 slug 取已结束的涨跌市场（slug = <币种>-updown-<周期>-<开始秒>）。
        取不到的（那个回合没有开市）换相邻的回合：下一个、上一个……每个计划最多试 tries 次，仍取不到就跳过并计数。
        返回 (市场列表, {'planned', 'found', 'replaced', 'skipped', 'lookups'})。"""
        step = TIMEFRAME_SECONDS[timeframe]
        plan = spread_plan(timeframe, n, now, days, coins, seed)
        offsets = [0]
        for k in range(1, tries):
            offsets.append(((k + 1) // 2) * step * (1 if k % 2 else -1))     # 0, +1, -1, +2, -2 …
        out: list[dict] = []
        seen: set[str] = set()
        info = {"planned": len(plan), "found": 0, "replaced": 0, "skipped": 0, "lookups": 0}
        for coin, start in plan:
            for off in offsets[:max(1, int(tries))]:
                slug = f"{coin}-updown-{timeframe}-{start + off}"
                if slug in seen:
                    continue
                info["lookups"] += 1
                m = next((mm for mm in self._get_list("/markets", {"slug": slug, "closed": True, "limit": 5})
                          if mm.get("slug") == slug), None)
                if m:
                    seen.add(slug)
                    self._store([m])
                    out.append(m)
                    info["found"] += 1
                    info["replaced"] += int(off != 0)
                    break
            else:
                info["skipped"] += 1
        return out, info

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


def spread_plan(timeframe: str, n: int, now: int, days: int = 30, coins: list[str] | None = None,
                seed: int = 20261224) -> list[tuple[str, int]]:
    """最近 days 天里均匀取 n 个回合开始时刻：把这段时间分成 n 等份，每一份里用固定种子取一个回合。
    范围的终点取今天 0 点（UTC），所以同一天里重复执行得到同样的回合。返回 [(币种, 开始秒)]，按时间从早到晚。

    币种一轮一轮地取，每一轮每个币种各一个；轮内谁先谁后，看哪个币种在这段钟点取得最少（一样多时用固定种子决定）。
    按固定的次序轮流不行：每天取的个数刚好是币种数的倍数时（30 天取 120 个、4 个币种），每个币种永远落在同一段钟点，
    别的时段的钱包就取不到了。"""
    import random
    step = TIMEFRAME_SECONDS[timeframe]
    coins = list(coins or ["btc", "eth", "sol", "xrp"])
    end = (int(now) // 86400) * 86400
    start = end - int(days) * 86400
    rounds = (end - start) // step
    n = max(0, min(int(n), rounds))
    key = f"{seed}:{timeframe}:{end}:{days}:{n}"
    rng, tie = random.Random(key), random.Random(f"{key}:coins")
    out: list[tuple[str, int]] = []
    turn: list[str] = []                                  # 这一轮还没取的币种
    taken: Counter = Counter()                            # 每个币种在每段 6 小时、每个钟点各取了几个
    for i in range(n):
        lo, hi = rounds * i // n, rounds * (i + 1) // n
        at = start + rng.randrange(lo, max(hi, lo + 1)) * step
        hour = at % 86400 // 3600
        turn = turn or list(coins)
        coin = min(turn, key=lambda c: (taken[c, "part", hour // 6], taken[c, "hour", hour], tie.random()))
        turn.remove(coin)
        taken.update([(coin, "part", hour // 6), (coin, "hour", hour)])
        out.append((coin, at))
    return out


def is_combo_condition(condition_id: str | None, slug: str | None) -> bool:
    return is_combo(condition_id, slug)

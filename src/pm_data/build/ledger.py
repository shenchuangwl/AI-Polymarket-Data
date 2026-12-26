"""阶段 C：由事实表生成完整账本、逐代币盈亏、平仓记录、每日序列和质检。

账本按市场分批计算，不把整个钱包一次读进内存（同一个多结果事件的市场放在同一批：转换会在它们之间转移成本）。
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import timezone
from decimal import Decimal
from typing import Any, Callable

from pm_data.build.trades import (API_VERDICTS, DUPLICATE, api_rows_of, api_verdicts, beside_api_rows, dropped_rows,
                                  name_events, proxy_wallets, rows_mark)
from pm_data.clean import D0, D1, day, dec, q6, ts_utc
from pm_data.config import Config
from pm_data.log import get_logger, log_event
from pm_data.pnl import INCOME_TYPES, Event, hold_bucket, run_ledger, value_holdings
from pm_data.storage import Storage, utcnow_naive

log = get_logger("build.ledger")

DERIVED = ("ledger_full", "positions_event_driven", "positions_event_driven_costed", "positions_snapshot_daily",
           "closings", "pnl_decomposition", "holding_period_breakdown", "wallet_pnl_timeseries_daily",
           "anomalies_full", "wallet_summary")
MarkFn = Callable[[str], "tuple[Decimal | None, str]"]
WINDOW_ANOMALY = "position_opened_before_window"
WINDOW_ANOMALY_NOTE = "只拉取了时间窗口：这些份额是窗口之前买入（或拆分、转入）的，窗口模式下是预期现象，不是数据缺口"
# chain_extra_events 里“对接口行的判断”不是事件：读补回的事件时一律跳过
VERDICTS = ", ".join(f"'{k}'" for k in API_VERDICTS)


class MarketMeta:
    """这个钱包涉及的市场和代币的元数据。"""

    def __init__(self, storage: Storage, query_wallet: str):
        # 有转换的事件：condition_id 是事件编号。转换得到的代币可能属于钱包从没交易过的市场，所以整个事件都读
        self.conv_event = {r[0]: r[1] for r in storage.rows(
            "SELECT DISTINCT condition_id, event_slug FROM fact_activity WHERE query_wallet = ? AND "
            "type = 'CONVERSION' AND condition_id IS NOT NULL", [query_wallet])}
        self.cond_tokens: dict[str, list[str]] = {}
        self.neg_risk: set[str] = set()
        self.info: dict[str, dict] = {}
        self.final: dict[str, Decimal] = {}
        self.final_source: dict[str, str] = {}
        self.token_info: dict[str, dict] = {}
        self.pos_price: dict[str, Decimal] = {}
        self.pos_as_of: dict[str, Any] = {}
        # 接口的成交和活动里的市场，加上只在补回的事件（拆分、赎回、转入）里出现过的
        mine = ("SELECT condition_id FROM fact_trades WHERE query_wallet = ? UNION SELECT condition_id FROM fact_activity WHERE "
                "query_wallet = ? UNION SELECT condition_id FROM chain_extra_events WHERE wallet IN (SELECT UNNEST(?))")
        params = [query_wallet, query_wallet, proxy_wallets(storage, query_wallet), query_wallet]
        for r in storage.dicts(
                "SELECT condition_id, slug, event_slug, neg_risk, closed, closed_time, end_date, clob_token_ids_json, "
                f"timeframe FROM dim_markets WHERE condition_id IN ({mine}) OR event_slug IN (SELECT DISTINCT event_slug FROM "
                "fact_activity WHERE query_wallet = ? AND type = 'CONVERSION')", params):
            cid = r["condition_id"]
            self.info[cid] = r
            self.cond_tokens[cid] = [str(t) for t in json.loads(r["clob_token_ids_json"] or "[]")]
            if r["neg_risk"]:
                self.neg_risk.add(cid)
        for r in storage.dicts(
                "SELECT t.token_id, t.condition_id, t.outcome_index, t.outcome, t.resolved, t.final_price "
                f"FROM dim_tokens t WHERE t.condition_id IN ({mine} UNION SELECT condition_id FROM dim_markets WHERE event_slug IN "
                "(SELECT DISTINCT event_slug FROM fact_activity WHERE query_wallet = ? AND type = 'CONVERSION'))", params):
            self.token_info[r["token_id"]] = r
            if r["resolved"] and r["final_price"] is not None:
                self.final[r["token_id"]] = r["final_price"]
                self.final_source[r["token_id"]] = "gamma_outcome_prices"
        # 官方持仓：未结算的给出当前价（分层取价的第一层）；REDEEMABLE 的 current_price 就是结算价（备用）
        for r in storage.dicts(
                "SELECT token_id, condition_id, status, redeemable, current_price, current_size, slug, event_slug, "
                "outcome, outcome_index, snapshot_at_utc FROM api_positions WHERE wallet = ? AND status_query = 'OPEN'",
                [query_wallet]):
            tok = r["token_id"]
            self.token_info.setdefault(tok, {"token_id": tok, "condition_id": r["condition_id"],
                                             "outcome_index": r["outcome_index"], "outcome": r["outcome"]})
            if r["current_price"] is None:
                continue
            if r["redeemable"] or r["status"] == "REDEEMABLE":
                if tok not in self.final:
                    self.final[tok] = r["current_price"]
                    self.final_source[tok] = "positions_redeemable"
            else:
                self.pos_price[tok] = r["current_price"]
                self.pos_as_of[tok] = r["snapshot_at_utc"]
        self.pos_slug = {r[0]: (r[1], r[2], r[3]) for r in storage.rows(
            "SELECT token_id, slug, event_slug, outcome FROM api_positions WHERE wallet = ?", [query_wallet])}
        # Gamma 查不到的市场：名字用成交和活动接口自己带的，与筛选认周期用的是同一个（screening.timeframe_markets）
        for cid, tok, slug, ev_slug, outcome in storage.rows(
                "SELECT x.condition_id, x.token_id, MIN(NULLIF(x.slug, '')), MIN(NULLIF(x.event_slug, '')), MIN(x.outcome) FROM ("
                "SELECT condition_id, token_id, slug, event_slug, outcome FROM fact_trades WHERE query_wallet = ? UNION ALL "
                "SELECT condition_id, token_id, slug, event_slug, NULL FROM fact_activity WHERE query_wallet = ? AND type <> 'CONVERSION'"
                ") x WHERE x.condition_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM dim_markets m WHERE m.condition_id = "
                "x.condition_id) GROUP BY 1, 2 ORDER BY 1, 2", [query_wallet, query_wallet]):
            name = self.info.setdefault(cid, {"slug": None, "event_slug": None})
            name["slug"], name["event_slug"] = name["slug"] or slug, name["event_slug"] or ev_slug
            if tok:       # 不写条件编号：链上补回、不知道是哪个市场的成交单独成一本账，不能因此挂到这个市场上
                self.token_info.setdefault(tok, {"token_id": tok, "outcome": outcome})

    def batch_key(self, cid: str | None) -> str:
        if not cid:
            return ""
        if cid in self.conv_event and self.conv_event[cid]:
            return "ev:" + str(self.conv_event[cid])       # 转换行与它所在事件的各个市场放在同一批
        if cid in self.neg_risk:
            return "ev:" + str((self.info.get(cid) or {}).get("event_slug") or cid)
        return cid

    def closed_ts(self, cid: str) -> int | None:
        r = self.info.get(cid) or {}
        t = r.get("closed_time") or r.get("end_date")
        return None if t is None else int(t.replace(tzinfo=timezone.utc).timestamp())

    def slug_of(self, tok: str, cid: str | None) -> tuple[str | None, str | None, str | None]:
        if tok in self.pos_slug:
            return self.pos_slug[tok]
        r = self.info.get(cid or "") or {}
        return r.get("slug"), r.get("event_slug"), (self.token_info.get(tok) or {}).get("outcome")


def _events_for(storage: Storage, query_wallet: str, wallet: str, cids: list[str] | None, meta: MarketMeta,
                overrides: dict[str, dict], conv_legs: dict[str, list], listed: set[tuple[str, str]],
                outdated: set[tuple[str, str, str]]) -> list[Event]:
    """读出一批市场（cids=None 表示没有市场的事件）的全部事件。listed：从链上补回之后，接口又列出来了的交易。outdated：接口的行后来
    变了、不再有效的调整。"""
    ev: list[Event] = []
    if cids is None:
        # 没有条件编号的行：充值、提现、奖励，以及从链上补回、但查不到所属市场的成交
        where_t = where_a = where_x = "(condition_id IS NULL OR condition_id = '')"
        params = []
    else:
        marks = ",".join("?" * len(cids))
        where_t = where_a = where_x = f"condition_id IN ({marks})"
        params = list(cids)
    for r in storage.dicts(
            f"SELECT ts, tx_hash, condition_id, token_id, side, price, token_amount, usdc_amount, fee_usdc, fee_basis, "
            f"fill_seq, source, is_combo FROM fact_trades WHERE query_wallet = ? AND wallet = ? AND {where_t}",
            [query_wallet, wallet] + params):
        ev.append(Event(ts=r["ts"], kind="BUY" if r["side"] == "BUY" else "SELL", tx=r["tx_hash"],
                        cid=r["condition_id"], token=r["token_id"], qty=r["token_amount"] or D0,
                        usdc=r["usdc_amount"] or D0, price=r["price"], fee=r["fee_usdc"],
                        subtype="TRADE", ref=f"fact_trades:{r['tx_hash']}:{r['fill_seq']}",
                        flags=",".join(x for x in ("fee_unknown" if r["fee_basis"] == "unknown" else "",
                                                   "combo" if r["is_combo"] else "",
                                                   "from_chain" if r["source"] == "chain" else "") if x),
                        seq=r["fill_seq"] or 0))
    for r in storage.dicts(
            f"SELECT ts, tx_hash, seq, type, condition_id, token_id, outcome_index, size, usdc_size, price, is_combo, "
            f"side FROM fact_activity WHERE query_wallet = ? AND wallet = ? AND {where_a}",
            [query_wallet, wallet] + params):
        typ = r["type"]
        size, usdc = r["size"] or D0, r["usdc_size"] or D0
        oi = r["outcome_index"] if r["outcome_index"] is not None and r["outcome_index"] < 999 else None
        base = dict(ts=r["ts"], tx=r["tx_hash"], cid=r["condition_id"] or None, token=r["token_id"] or None,
                    subtype=typ, ref=f"fact_activity:{r['tx_hash']}:{r['seq']}", seq=r["seq"] or 0)
        ov = overrides.get(r["tx_hash"] or "")
        if typ == "SPLIT":
            ev.append(Event(kind="CTF_SPLIT", qty=size or usdc, usdc=usdc or size, **{**base, "token": None}))
        elif typ == "MERGE":
            ev.append(Event(kind="CTF_MERGE", qty=size or usdc, usdc=usdc or size, **{**base, "token": None}))
        elif typ == "REDEEM":
            if r["is_combo"]:
                base["subtype"] = "COMBO_REDEEM"
            ev.append(Event(kind="CTF_REDEEM", qty=size, usdc=usdc, outcome_index=oi, **base))
        elif typ == "CONVERSION":
            legs = conv_legs.get(r["tx_hash"] or "")
            if legs is None:
                ev.append(Event(kind="UNKNOWN", usdc=usdc, flags="conversion_unresolved",
                                **{**base, "subtype": "CONVERSION:unresolved"}))
            elif legs:
                cash = legs[0]["cash"]
                ev.append(Event(kind="CONVERSION", usdc=abs(cash), sign=1 if cash >= 0 else -1,
                                legs=[(l["token_id"], l["shares"]) for l in legs if l["token_id"]], **base))
                conv_legs[r["tx_hash"]] = []        # 同一笔交易的多行只入账一次
        elif typ in ("DEPOSIT", "WITHDRAWAL"):
            if ov and ov.get("category") == "commission":
                ev.append(Event(kind="FEE", usdc=usdc, flags="third_party_commission", **base))
            else:
                ev.append(Event(kind=typ, usdc=usdc, flags=(ov or {}).get("category") or "", **base))
        elif typ in INCOME_TYPES:
            ev.append(Event(kind="REWARD", usdc=usdc or size, **base))
        elif typ == "TIP" and (r.get("side") or "").upper() in ("IN", "OUT"):
            # 用户之间的直接转账（接口默认不返回，要在 type 里写明才有）：资金进出，不算盈亏
            ev.append(Event(kind="ERC20_TRANSFER", usdc=usdc or size, sign=1 if r["side"].upper() == "IN" else -1,
                            **base))
        else:
            ev.append(Event(kind="UNKNOWN", usdc=usdc, **base))
    for r in storage.dicts(
            f"SELECT * FROM chain_extra_events WHERE wallet = ? AND kind NOT IN ('FILL', 'OVERRIDE', 'CONVERSION_LEG', "
            f"{VERDICTS}) AND {where_x}", [wallet] + params):
        if (wallet, r["tx_hash"]) in listed and not beside_api_rows(r["kind"], r["log_index"]):
            continue                                        # 接口的行已经入账，同一笔不能算两次
        if (wallet, r["tx_hash"], r["api_rows"]) in outdated:
            continue
        base = dict(ts=r["ts"], tx=r["tx_hash"], cid=r["condition_id"] or None, token=r["token_id"] or None,
                    subtype=f"{r['kind']}:chain", ref=f"chain:{r['tx_hash']}:{r['log_index']}",
                    flags="from_chain", seq=r["log_index"] or 0)
        amt, shares = r["usdc_amount"] or D0, r["token_amount"] or D0
        if r["kind"] == "ERC20_TRANSFER":
            ev.append(Event(kind="ERC20_TRANSFER", usdc=abs(amt), sign=1 if r["side"] == "IN" else -1, **base))
        elif r["kind"] == "COMMISSION":
            ev.append(Event(kind="FEE", usdc=abs(amt), **base))
        elif r["kind"] in ("SPLIT", "MERGE"):                # 有代币编号的：那时没有市场的元数据，两个代币各记一行，成本各一半
            ev.append(Event(kind="CTF_" + r["kind"], qty=shares, usdc=abs(amt), **base))
        elif r["kind"] == "REDEEM":
            ev.append(Event(kind="CTF_REDEEM", qty=shares, usdc=abs(amt), **base))
        elif r["kind"] == "ERC1155_TRANSFER":
            ev.append(Event(kind="ERC1155_TRANSFER", qty=abs(shares), sign=1 if r["side"] == "IN" else -1, **base))
    return ev


def _combo_extra_redeems(storage: Storage, query_wallet: str, wallet: str) -> list[Event]:
    """/v2/activity 漏掉的组合投注赎回：按交易哈希从 /v2/activity/combos 补上（金额在 payout_usdc）。"""
    rows = storage.dicts(
        "SELECT c.ts, c.tx_hash, c.combo_condition_id, c.payout_usdc, c.id FROM api_combo_activity c "
        "WHERE c.wallet = ? AND c.proxy_wallet = ? AND c.payout_usdc IS NOT NULL AND c.payout_usdc > 0 AND "
        "upper(c.type) LIKE '%REDEEM%' AND NOT EXISTS (SELECT 1 FROM api_activity a WHERE a.wallet = c.wallet AND "
        "a.tx_hash = c.tx_hash AND a.type = 'REDEEM')", [query_wallet, wallet])
    return [Event(ts=r["ts"], kind="CTF_REDEEM", tx=r["tx_hash"], cid=r["combo_condition_id"], qty=D0,
                  usdc=r["payout_usdc"], subtype="COMBO_REDEEM", ref=f"combo_activity:{r['id']}",
                  flags="from_combo_feed") for r in rows]


def _dropped_anomalies(storage: Storage, query_wallet: str) -> list[dict]:
    """按链上回执剔除的接口行，每行一条记录（级别 info）：不入账，但看得见剔除了什么、凭什么。"""
    return [{"wallet": query_wallet, "kind": "api_duplicate" if r["kind"] == DUPLICATE else "api_not_onchain",
             "severity": "info", "condition_id": r["condition_id"], "token_id": r["token_id"], "tx_hash": r["tx_hash"],
             "ts": r["ts"], "amount": r["usdc"],
             "detail": f"没有入账的一行：{r['side'] if r['type'] == 'TRADE' else r['type']} {r['size']} 份，{r['usdc']} USDC，"
                       f"接口给的时刻 {r['ts']}。{r['note']}"}
            for r in dropped_rows(api_verdicts(storage, query_wallet))]


def _outdated(storage: Storage, query_wallet: str) -> set[tuple[str, str, str]]:
    """差额调整和另付的佣金是对着接口当时那几行算的（指纹在 api_rows 里）：行后来变了的，(钱包, 交易, 指纹)。"""
    saved = storage.rows("SELECT DISTINCT wallet, tx_hash, api_rows FROM chain_extra_events WHERE api_rows IS NOT NULL AND wallet IN "
                         "(SELECT UNNEST(?))", [proxy_wallets(storage, query_wallet)])
    now = api_rows_of(storage, query_wallet, (tx for _, tx, _ in saved)) if saved else {}
    return {(w, tx, mark) for w, tx, mark in saved if rows_mark(now.get((w, tx), [])) != mark}


def build_ledger(storage: Storage, cfg: Config, query_wallet: str, run_id: str, mark_fn: MarkFn | None = None,
                 window_only: bool = False) -> dict[str, Any]:
    """重建账本和盈亏。mark_fn(token_id) -> (价格, 来源)：未结算持仓的第二、三层取价（可不提供）。
    返回汇总（同时写进 wallet_summary）。window_only=True 时只生成账本和持仓变化，不给出全历史盈亏。"""
    for tbl in DERIVED:
        storage.execute(f"DELETE FROM {tbl} WHERE wallet = ?", [query_wallet])
    name_events(storage, query_wallet)
    meta = MarketMeta(storage, query_wallet)
    dust = dec(cfg.get("pnl.dust_shares", "0.000001"))
    batch_n = int(cfg.get("storage.ledger_batch_markets", 500))
    overrides = {r["tx_hash"]: r for r in storage.dicts(
        "SELECT tx_hash, category, usdc_amount FROM chain_extra_events WHERE kind = 'OVERRIDE'")}
    conv: dict[str, list] = defaultdict(list)
    for r in storage.dicts("SELECT tx_hash, token_id, token_amount, usdc_amount FROM chain_extra_events "
                           "WHERE kind = 'CONVERSION_LEG' ORDER BY tx_hash, log_index"):
        conv[r["tx_hash"]].append({"token_id": r["token_id"], "shares": r["token_amount"] or D0,
                                   "cash": r["usdc_amount"] or D0})
    conv_legs: dict[str, list] = dict(conv)
    listed = set(storage.rows(
        "SELECT DISTINCT wallet, tx_hash FROM (SELECT wallet, tx_hash FROM fact_activity WHERE query_wallet = ? UNION ALL SELECT "
        "wallet, tx_hash FROM fact_trades WHERE query_wallet = ? AND source <> 'chain') WHERE tx_hash IN (SELECT tx_hash FROM "
        f"chain_extra_events WHERE kind NOT IN ('FILL', 'OVERRIDE', 'CONVERSION_LEG', 'FEE_FIX', {VERDICTS}))",
        [query_wallet, query_wallet]))
    outdated = _outdated(storage, query_wallet)
    api_gap = {r[0] for r in storage.rows("SELECT DISTINCT condition_id FROM api_gaps WHERE wallet = ?",
                                          [query_wallet])}

    summary: dict[str, Any] = {"wallet": query_wallet, "window_only": window_only, "wallets": []}
    tot: dict[str, Decimal] = defaultdict(lambda: D0)
    cnt: dict[str, int] = defaultdict(int)
    hold: dict[str, list] = defaultdict(lambda: [0, D0, D0])
    seq_base = 0
    mark_rows: list[dict] = []

    for wallet in proxy_wallets(storage, query_wallet):
        summary["wallets"].append(wallet)
        cids = [r[0] for r in storage.rows(
            "SELECT DISTINCT condition_id FROM (SELECT condition_id FROM fact_trades WHERE query_wallet = ? AND "
            "wallet = ? UNION SELECT condition_id FROM fact_activity WHERE query_wallet = ? AND wallet = ? UNION "
            "SELECT condition_id FROM chain_extra_events WHERE wallet = ? AND kind NOT IN ('OVERRIDE', "
            f"'CONVERSION_LEG', {VERDICTS})) WHERE condition_id IS NOT NULL AND condition_id <> ''",
            [query_wallet, wallet, query_wallet, wallet, wallet])]
        groups: dict[str, list[str]] = defaultdict(list)
        for c in cids:
            groups[meta.batch_key(c)].append(c)
        batches: list[list[str] | None] = [None]
        cur: list[str] = []
        for key in sorted(groups):
            cur.extend(groups[key])
            if len(cur) >= batch_n:
                batches.append(cur)
                cur = []
        if cur:
            batches.append(cur)
        combo_extra = _combo_extra_redeems(storage, query_wallet, wallet)
        known = set(cids)
        orphan = sorted({e.cid for e in combo_extra if e.cid and e.cid not in known})
        if orphan:                    # 只在组合投注接口里出现过的条件编号：单独一批，免得被漏掉
            batches.append(orphan)
        for bi, batch in enumerate(batches):
            events = _events_for(storage, query_wallet, wallet, batch, meta, overrides, conv_legs, listed, outdated)
            if batch is not None:
                bset = set(batch)
                events += [e for e in combo_extra if e.cid in bset]
            if not events:
                continue
            cond_tokens = {c: meta.cond_tokens.get(c) or [] for c in (batch or [])}
            # 没有元数据的市场（组合投注等）：用成交里出现过的代币
            seen: dict[str, list[str]] = defaultdict(list)
            for e in events:
                if e.cid and e.token and e.token not in seen[e.cid]:
                    seen[e.cid].append(e.token)
            for c in (batch or []):
                if not cond_tokens.get(c):
                    cond_tokens[c] = seen.get(c, [])
            # 只拉了时间窗口时不推断“未列出的拆分”：窗口之前取得的份额本来就不在账本里，不是接口漏了拆分
            res = run_ledger(events, cond_tokens, neg_risk=meta.neg_risk, dust=dust, infer_splits=not window_only,
                             final=meta.final)
            _write_batch(storage, query_wallet, wallet, res, meta, seq_base, dust, mark_fn, tot, cnt, hold,
                         mark_rows, api_gap, window_only)
            seq_base += len(res.rows) + 1
            for k, v in res.totals.items():
                tot[k] += v
            for k, v in res.counts.items():
                cnt[k] += v
    storage.insert_rows("anomalies_full", _dropped_anomalies(storage, query_wallet))
    _renumber(storage, query_wallet)
    if mark_rows:
        storage.execute("DELETE FROM mark_prices WHERE wallet = ?", [query_wallet])
        storage.insert_rows("mark_prices", mark_rows)
    storage.insert_rows("holding_period_breakdown", [
        {"wallet": query_wallet, "bucket": b, "lots": v[0], "qty": v[1], "pnl_fifo": q6(v[2])}
        for b, v in hold.items()])
    _daily_tables(storage, query_wallet, dust)
    summary.update(_summarize(storage, query_wallet, tot, cnt, window_only))
    storage.insert_rows("wallet_summary", [{"wallet": query_wallet, "summary_json": summary,
                                            "built_at_utc": utcnow_naive(), "run_id": run_id}])
    log_event(log, "ledger built", wallet=query_wallet, fills=summary.get("fills"),
              total_pnl_fifo=str(summary.get("total_pnl_fifo")))
    return summary


def _write_batch(storage: Storage, qw: str, wallet: str, res, meta: MarketMeta, seq_base: int, dust: Decimal,
                 mark_fn: MarkFn | None, tot, cnt, hold, mark_rows, api_gap: set, window_only: bool) -> None:
    rows = []
    for i, r in enumerate(res.rows):
        rows.append({**r, "wallet": qw, "seq": seq_base + i, "timestamp_utc": ts_utc(r["ts"]),
                     "cash_delta": q6(r["cash_delta"]), "share_delta": q6(r["share_delta"]),
                     "realized_fifo": q6(r["realized_fifo"]), "realized_avg": q6(r["realized_avg"])})
    storage.insert_rows("ledger_full", rows)
    pos_rows, cost_rows = [], []
    running_cost: dict[str, Decimal] = {}
    for r in rows:
        if r["token_id"] and r["share_delta"] != 0:
            pos_rows.append({"as_of_timestamp_utc": r["timestamp_utc"], "wallet": qw, "token_id": r["token_id"],
                             "condition_id": r["condition_id"], "delta_size": r["share_delta"],
                             "position_size": r["position_after"], "seq": r["seq"]})
    storage.insert_rows("positions_event_driven", pos_rows)
    for secs, qty, pnl in res.lots:
        h = hold[hold_bucket(int(secs))]
        h[0] += 1
        h[1] += qty
        h[2] += pnl
    closings = [{**c, "wallet": qw, "pnl_fifo": q6(c["pnl_fifo"]), "pnl_avg": q6(c["pnl_avg"]),
                 "slug": (meta.info.get(c["condition_id"] or "") or {}).get("slug")} for c in res.closings]
    anomalies = [{**a, "wallet": qw} for a in res.anomalies if not (a["kind"] == "negative_position"
                                                                   and a["condition_id"] in api_gap)]
    cnt["negative_position_in_scope"] += sum(1 for a in anomalies if a["kind"] == "negative_position")
    if window_only:
        # 只拉了时间窗口：卖出、赎回的份额账上没有，是因为它们在窗口之前买入。这是预期现象，不是数据缺口，
        # 所以类型和级别都换掉（全历史模式不变）。汇总里的 negative_positions 仍然照数，自检的判断也不变。
        for a in anomalies:
            if a["kind"] == "negative_position":
                a.update(kind=WINDOW_ANOMALY, severity="info",
                         detail=str(a["detail"]).split("（")[0] + "。" + WINDOW_ANOMALY_NOTE)
                cnt["position_opened_before_window"] += 1
    decomp = []
    settle: dict[str, dict] = {}
    for tok, book in res.books.items():
        st = res.stats.get(tok)
        if st is None:
            continue
        cid = res.token_cid.get(tok) or (meta.token_info.get(tok) or {}).get("condition_id")
        slug, ev_slug, outcome = meta.slug_of(tok, cid)
        q = book.qty
        final = meta.final.get(tok)
        mark, mark_src, mark_time = None, None, None
        flags = []
        val = {"status": "closed", "value": D0, "settled_fifo": D0, "settled_avg": D0, "unrealized_fifo": D0,
               "unrealized_avg": D0}
        if book.position < -dust:
            flags.append("negative_position")
        if q > dust:
            if final is None:
                if tok in meta.pos_price:
                    mark, mark_src, mark_time = meta.pos_price[tok], "data_api_positions", meta.pos_as_of.get(tok)
                elif mark_fn is not None:
                    mark, mark_src = mark_fn(tok)
                    mark_time = utcnow_naive() if mark is not None else None
                if mark is not None and not (D0 <= mark <= D1):
                    flags.append("price_out_of_range")
                    mark = None
                if mark is None:
                    flags.append("price_missing")
                    cnt["price_missing"] += 1
                    tot["price_missing_cost"] += book.fifo_cost
                else:
                    mark_rows.append({"token_id": tok, "price": mark, "source": mark_src, "as_of_utc": mark_time,
                                      "wallet": qw})
            else:
                mark, mark_src = final, meta.final_source.get(tok)
            val = value_holdings(book, final, None if final is not None else mark)
            if val["status"] == "resolved_unredeemed":
                s = settle.setdefault(cid or tok, {"pnl_fifo": D0, "pnl_avg": D0, "qty": D0, "proceeds": D0})
                s["pnl_fifo"] += val["settled_fifo"]
                s["pnl_avg"] += val["settled_avg"]
                s["qty"] += q
                s["proceeds"] += val["value"]
            tot["holdings_value"] += val["value"] if val["value"] is not None else book.fifo_cost
            tot["holdings_cost_fifo"] += book.fifo_cost
        total_f = st.realized_fifo + val["settled_fifo"] + val["unrealized_fifo"]
        total_a = st.realized_avg + val["settled_avg"] + val["unrealized_avg"]
        combo = cid is not None and len(cid) == 64 and cid.startswith("0x03") and not slug
        key = "combo_" if combo else ""
        tot[key + "realized_fifo"] += st.realized_fifo
        tot[key + "realized_avg"] += st.realized_avg
        tot[key + "settled_unredeemed_fifo"] += val["settled_fifo"]
        tot[key + "settled_unredeemed_avg"] += val["settled_avg"]
        tot[key + "unrealized_fifo"] += val["unrealized_fifo"]
        tot[key + "unrealized_avg"] += val["unrealized_avg"]
        if combo:
            flags.append("combo")
        decomp.append({
            "wallet": qw, "condition_id": cid, "token_id": tok, "slug": slug, "event_slug": ev_slug,
            "outcome": outcome, "bought_shares": st.bought, "sold_shares": st.sold, "split_shares": st.split,
            "merged_shares": st.merged, "redeemed_shares": st.redeemed, "transfer_in_shares": st.transfer_in,
            "transfer_out_shares": st.transfer_out, "net_position": q6(book.position),
            "buy_cost_usdc": q6(st.buy_cost), "sell_proceeds_usdc": q6(st.sell_proceeds),
            "redeem_proceeds_usdc": q6(st.redeem_proceeds), "merge_proceeds_usdc": q6(st.merge_proceeds),
            "split_cost_usdc": q6(st.split_cost), "fees_usdc": q6(st.fees), "realized_fifo": q6(st.realized_fifo),
            "realized_avg": q6(st.realized_avg), "settled_unredeemed_fifo": q6(val["settled_fifo"]),
            "settled_unredeemed_avg": q6(val["settled_avg"]), "unrealized_fifo": q6(val["unrealized_fifo"]),
            "unrealized_avg": q6(val["unrealized_avg"]), "total_pnl_fifo": q6(total_f), "total_pnl_avg": q6(total_a),
            "mark_price": mark, "mark_source": mark_src, "mark_time_utc": mark_time, "status": val["status"],
            "flags": ",".join(flags)})
    for cid, s in settle.items():
        # 已结算但没有赎回的持仓：在市场结算时按结算价记一次平仓（以后真的赎回时不会再出现在这里）
        ts = meta.closed_ts(cid)
        if ts is None:
            ts = max((st.last_ts or 0) for tok, st in res.stats.items() if res.token_cid.get(tok) == cid) or 0
        closings.append({"wallet": qw, "ts": ts, "tx_hash": None, "condition_id": cid, "kind": "SETTLE",
                         "pnl_fifo": q6(s["pnl_fifo"]), "pnl_avg": q6(s["pnl_avg"]), "qty": s["qty"],
                         "proceeds": q6(s["proceeds"]), "hold_seconds_wavg": None,
                         "slug": (meta.info.get(cid) or {}).get("slug")})
    storage.insert_rows("closings", closings)
    storage.insert_rows("anomalies_full", anomalies)
    storage.insert_rows("pnl_decomposition", decomp)


def _renumber(storage: Storage, qw: str) -> None:
    """生成带成本的持仓变化表。账本的 seq 是每一行的唯一编号（同一个市场内按事件先后递增）；
    整个钱包按时间排序用 (ts, seq)。不在这里给百万行重新编号：那需要整表重写，内存和时间都不值得。"""
    with storage.lock:
        # 带成本的持仓变化：累计的净买入成本（FIFO 口径的剩余成本 = 取得成本 - 已平掉部分的成本）。
        # 转换没有现金记在代币上：带走、带来的成本是 份额 × 这一行的 price（每份成本）
        cost = ("SUM(CASE WHEN event_type = 'CONVERSION' THEN share_delta * COALESCE(price, 0) "
                "WHEN share_delta > 0 THEN -cash_delta ELSE -(cash_delta - realized_fifo) END) OVER w")
        storage.execute(
            # 转换那一行的 condition_id 是事件编号：按代币查它自己的市场，查不到的才用账本里的
            "INSERT INTO positions_event_driven_costed SELECT timestamp_utc, wallet, token_id, COALESCE((SELECT d.condition_id FROM "
            "dim_tokens d WHERE d.token_id = ledger_full.token_id), condition_id), "
            f"share_delta, position_after, {cost}, CASE WHEN position_after > 0 THEN {cost} / position_after ELSE NULL "
            "END, realized_fifo, event_type, seq FROM ledger_full WHERE wallet = ? AND token_id IS NOT NULL AND "
            "share_delta <> 0 WINDOW w AS (PARTITION BY token_id ORDER BY ts, seq)", [qw])


def _daily_tables(storage: Storage, qw: str, dust: Decimal) -> None:
    with storage.lock:
        storage.execute(
            "INSERT INTO positions_snapshot_daily "
            # 不按 condition_id 分组：查不到市场的代币，转换那一行仍是事件编号，同一天会分成两行，取到哪一行不一定
            "WITH last AS (SELECT token_id, arg_max(condition_id, seq) AS condition_id, CAST(as_of_timestamp_utc AS DATE) AS d, "
            "  arg_max(position_size, seq) AS pos, arg_max(avg_cost_usdc, seq) AS avg_cost "
            "  FROM positions_event_driven_costed WHERE wallet = ? GROUP BY ALL), "
            "b AS (SELECT MIN(d) AS d0, MAX(d) AS d1 FROM last), "
            "days AS (SELECT CAST(x AS DATE) AS d FROM b, generate_series(b.d0, b.d1, INTERVAL 1 DAY) AS t(x)), "
            "iv AS (SELECT *, LEAD(d) OVER (PARTITION BY token_id ORDER BY d) AS nd FROM last) "
            "SELECT days.d, ?, iv.token_id, iv.condition_id, iv.pos, iv.avg_cost FROM iv JOIN days "
            "ON days.d >= iv.d AND (iv.nd IS NULL OR days.d < iv.nd) WHERE iv.pos > ?",
            [qw, qw, dust])
        storage.execute(
            "INSERT INTO wallet_pnl_timeseries_daily "
            "WITH c AS (SELECT CAST(to_timestamp(ts) AT TIME ZONE 'UTC' AS DATE) AS d, SUM(pnl_fifo) AS r, "
            "  COUNT(*) AS n FROM closings WHERE wallet = ? GROUP BY 1), "
            "i AS (SELECT CAST(timestamp_utc AS DATE) AS d, SUM(cash_delta) AS inc FROM ledger_full "
            "  WHERE wallet = ? AND category = 'income' GROUP BY 1), "
            "f AS (SELECT CAST(timestamp_utc AS DATE) AS d, SUM(COALESCE(fee_usdc, 0)) AS fees, COUNT(*) AS fills "
            "  FROM fact_trades WHERE query_wallet = ? GROUP BY 1), "
            "u AS (SELECT d FROM c UNION SELECT d FROM i UNION SELECT d FROM f) "
            "SELECT ?, u.d, COALESCE(c.r, 0), SUM(COALESCE(c.r, 0)) OVER (ORDER BY u.d), COALESCE(i.inc, 0), "
            "SUM(COALESCE(i.inc, 0)) OVER (ORDER BY u.d), COALESCE(f.fees, 0), COALESCE(c.n, 0), "
            "COALESCE(f.fills, 0) FROM u LEFT JOIN c USING (d) LEFT JOIN i USING (d) LEFT JOIN f USING (d)",
            [qw, qw, qw, qw])


def _summarize(storage: Storage, qw: str, tot, cnt, window_only: bool) -> dict[str, Any]:
    f = storage.rows(
        "SELECT COUNT(*), COUNT(DISTINCT CASE WHEN NOT is_combo THEN condition_id END), "
        "COALESCE(SUM(fee_usdc), 0), COUNT(*) FILTER (WHERE fee_basis = 'unknown'), MIN(ts), MAX(ts), "
        "COUNT(*) FILTER (WHERE source = 'chain'), COUNT(*) FILTER (WHERE role = 'taker'), "
        "COUNT(*) FILTER (WHERE role = 'maker'), COUNT(*) FILTER (WHERE is_combo) "
        "FROM fact_trades WHERE query_wallet = ?", [qw])[0]
    realized_f = tot["realized_fifo"] + tot["conversion_realized_fifo"]
    realized_a = tot["realized_avg"] + tot["conversion_realized_avg"]
    trading_f = realized_f + tot["settled_unredeemed_fifo"] + tot["unrealized_fifo"]
    trading_a = realized_a + tot["settled_unredeemed_avg"] + tot["unrealized_avg"]
    combo_f = tot["combo_realized_fifo"] + tot["combo_settled_unredeemed_fifo"] + tot["combo_unrealized_fifo"] \
        + tot["combo_untracked_redeem"]
    combo_a = tot["combo_realized_avg"] + tot["combo_settled_unredeemed_avg"] + tot["combo_unrealized_avg"] \
        + tot["combo_untracked_redeem"]
    trading_cash = D0
    r = storage.rows("SELECT COALESCE(SUM(cash_delta), 0) FROM ledger_full WHERE wallet = ? AND category IN "
                     "('trading', 'settlement')", [qw])
    trading_cash = r[0][0] if r else D0
    identity_diff = (trading_f + combo_f) - (trading_cash + tot["holdings_value"])
    series_end = storage.one("SELECT COALESCE(SUM(pnl_fifo), 0) FROM closings WHERE wallet = ? AND kind <> 'SETTLE'",
                             [qw]) or D0
    realized_all = realized_f + tot["combo_realized_fifo"] + tot["combo_untracked_redeem"] \
        - tot["conversion_realized_fifo"]
    checks = {
        "identity": abs(identity_diff) <= Decimal("0.01"),
        "no_negative_positions": cnt["negative_position_in_scope"] == 0,
        "fifo_equals_avg": abs((trading_f + combo_f) - (trading_a + combo_a)) <= Decimal("0.01"),
        "series_matches_total": abs(series_end - realized_all) <= Decimal("0.01"),
    }
    out = {
        "fills": int(f[0]), "markets": int(f[1]), "fees_usdc": f[2], "fee_unknown_fills": int(f[3]),
        "first_fill_ts": f[4], "last_fill_ts": f[5], "chain_fills": int(f[6]), "taker_fills": int(f[7]),
        "maker_fills": int(f[8]), "combo_fills": int(f[9]),
        "realized_fifo": q6(realized_f), "realized_avg": q6(realized_a),
        "settled_unredeemed_fifo": q6(tot["settled_unredeemed_fifo"]),
        "settled_unredeemed_avg": q6(tot["settled_unredeemed_avg"]),
        "unrealized_fifo": q6(tot["unrealized_fifo"]), "unrealized_avg": q6(tot["unrealized_avg"]),
        "total_pnl_fifo": q6(trading_f), "total_pnl_avg": q6(trading_a),
        "combo_pnl_fifo": q6(combo_f), "combo_pnl_avg": q6(combo_a),
        "income": q6(tot["income"]), "commission": q6(tot["commission"]),
        "total_with_income_fifo": q6(trading_f + combo_f + tot["income"]),
        "deposits": q6(tot["deposits"]), "withdrawals": q6(tot["withdrawals"]),
        "transfers_in": q6(tot["transfers_in"]), "transfers_out": q6(tot["transfers_out"]),
        "holdings_value": q6(tot["holdings_value"]), "holdings_cost_fifo": q6(tot["holdings_cost_fifo"]),
        "trading_cash": q6(trading_cash), "identity_diff": q6(identity_diff),
        "price_missing_positions": cnt["price_missing"], "price_missing_cost": q6(tot["price_missing_cost"]),
        "negative_positions": cnt["negative_position"], "negative_positions_in_scope":
            cnt["negative_position_in_scope"], "positions_opened_before_window": cnt["position_opened_before_window"],
        "unknown_events": cnt["unknown"],
        "conversions": cnt["conversions"], "redeems": cnt["redeems"],
        "inferred_splits": storage.count("anomalies_full", "wallet = ? AND kind = 'inferred_split'", [qw]),
        "self_checks": checks, "self_check_passed": all(checks.values()),
    }
    return out

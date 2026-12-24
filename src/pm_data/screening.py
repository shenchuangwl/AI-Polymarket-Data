"""阶段 A：筛选盈利钱包。

分两步：先用官方统计、每日盈亏曲线和 /v2/positions 的逐市场记录快速筛（只用能从官方数据准确得到的条件
淘汰：成交笔数、已实现盈利、最大回撤）；通过的再拉全量历史，按每次平仓计算精确指标。
胜率和利润集中度要按平仓次数算，只在第二步判定；第一步只列出按市场统计的数值作参考。
只做了第一步的钱包标 needs_review，不会标成 selected。
"""

from __future__ import annotations

import csv
import json
import shutil
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from pm_data.clean import D0, TIMEFRAME_SECONDS, day, dec, is_wallet, iso, parse_updown_slug, short, unix
from pm_data.collectors.data_api import normalize_position
from pm_data.http import HttpError
from pm_data.incremental import now_unix, resolve_since
from pm_data.log import get_logger, log_event
from pm_data.metrics import closing_metrics, daily_curve_drawdown
from pm_data.scoring import score_wallets

log = get_logger("screening")

PURGE_TABLES = {"api_activity": "wallet", "api_trades": "wallet", "fact_trades": "query_wallet",
                "fact_activity": "query_wallet", "ledger_full": "wallet", "positions_event_driven": "wallet",
                "positions_event_driven_costed": "wallet", "positions_snapshot_daily": "wallet"}


# ------------------------------------------------------------------ 候选
def load_candidates(path: str) -> list[tuple[str, str]]:
    """候选清单：每行一个地址的文本，或带 wallet 列的 CSV（Information 导出的 wallet_mentions.csv 可直接用）。"""
    p = Path(path)
    text = p.read_text(encoding="utf-8-sig")
    out, seen = [], set()
    first = text.splitlines()[0] if text.strip() else ""
    if "," in first and "wallet" in [c.strip().lower() for c in first.split(",")]:
        for row in csv.DictReader(text.splitlines()):
            w = (row.get("wallet") or row.get("Wallet") or "").strip().lower()
            if is_wallet(w) and w not in seen:
                seen.add(w)
                out.append((w, f"file:{p.name}"))
    else:
        for line in text.splitlines():
            w = line.split("#")[0].split(",")[0].strip().lower()
            if is_wallet(w) and w not in seen:
                seen.add(w)
                out.append((w, f"file:{p.name}"))
    return out


def candidates_from_markets(app, n_markets: int, timeframe: str, top: int) -> tuple[list[tuple[str, str]], dict]:
    """最近 n 个已结束的短周期市场的全部成交，按钱包汇总成交额，取前 top 个。"""
    markets = app.gamma.recent_closed_updown(timeframe, n_markets, now_unix(), list(app.cfg.get("screen.coins", [])))
    vol: dict[str, Decimal] = defaultdict(lambda: D0)
    fills = 0
    for m in markets:
        cid = str(m.get("conditionId") or "").lower()
        for t in app.data.market_trades(cid):
            w = str(t.get("proxy_wallet") or "").lower()
            if not is_wallet(w):
                continue
            vol[w] += (dec(t.get("size"), D0) or D0) * (dec(t.get("price"), D0) or D0)
            fills += 1
    ranked = sorted(vol.items(), key=lambda kv: (-kv[1], kv[0]))[:top]
    info = {"markets": len(markets), "market_slugs": [m.get("slug") for m in markets], "fills": fills,
            "wallets_seen": len(vol), "taken": len(ranked), "timeframe": timeframe}
    return [(w, f"markets:{timeframe}") for w, _ in ranked], info


def candidates_from_leaderboard(app, top: int) -> tuple[list[tuple[str, str]], dict]:
    """官方 crypto 排行榜：月榜和总榜各取前 top 名（不翻完整个榜）。"""
    out, info = [], {}
    for period in ("month", "all"):
        rows = app.data.leaderboard("crypto", period, "PNL", top)
        info[period] = len(rows)
        for r in rows:
            w = str(r.get("user_id") or "").lower()
            if is_wallet(w):
                out.append((w, f"leaderboard:{period}"))
    return out, info


# ------------------------------------------------------------------ 第一步：快速筛
def last_trade_ts(app, wallet: str) -> int | None:
    ep = app.data.ep("/v2/trades", "data_trades")
    res = app.client.get(ep, {"user": wallet, "limit": 1, "start": 1, "taker_only": False,
                              "filter_type": "TOKENS", "filter_amount": app.data.filter_amount})
    rows = (res.payload or {}).get("data") or []
    return unix(rows[0].get("timestamp")) if rows else None


def resolve_as_of(app, wallet: str, as_of: str | None) -> tuple[int, bool, int | None]:
    """(窗口终点, 是否已停止交易, 最后一次成交时间)。last-trade：最后一次成交那天的结束（UTC）。
    最后一次成交距今不少于 screen.stopped_after_days 天才算已停止交易；仍在交易的钱包不这样标。"""
    now = now_unix()
    if as_of == "last-trade":
        last = last_trade_ts(app, wallet)
        if last is None:
            return now, False, None
        idle_days = int(app.cfg.get("screen.stopped_after_days", 7))
        return (last // 86400 + 1) * 86400 - 1, now - last >= idle_days * 86400, last
    if as_of:
        return resolve_since(as_of, now) + 86399, False, None
    return now, False, None


def _positions(app, wallet: str) -> list[dict]:
    """官方逐代币记录（两种状态都取，读完所有页；CLOSED 默认按盈亏降序，没读完就计算会严重高估胜率）。"""
    seen: dict[tuple, dict] = {}
    for status in ("CLOSED", "OPEN"):       # 两边都有时留 OPEN 那一行
        for p in app.data.positions(wallet, status, store=False):
            seen[(p["proxy_wallet"], p["token_id"])] = p
    return list(seen.values())


def quick_screen(app, wallet: str, preset_name: str, preset: dict, as_of: str | None, window_days: int | None
                 ) -> dict[str, Any]:
    cfg = app.cfg
    min_peak = Decimal(str(cfg.get("screen.drawdown_min_peak", 1000)))
    out: dict[str, Any] = {"wallet": wallet, "status": "needs_review", "reason_codes": [], "stage": "quick"}
    stats = app.data.user_stats(wallet, store=False)
    atp = stats.get("all_time_pnl") or {}
    out["trade_count"] = int(atp.get("trade_count") or 0)
    out["official_markets"] = stats.get("trades")
    out["official_economic_pnl"] = dec(atp.get("economic_pnl"))
    out["official_position_pnl"] = dec(atp.get("position_pnl"))
    if not stats:
        out.update(status="rejected", reason_codes=["no_official_stats"])
        return out
    end, stopped, last = resolve_as_of(app, wallet, as_of)
    days = int(window_days or preset.get("window_days", 180))
    start = end - days * 86400
    out.update(as_of_ts=end, window_start_ts=start, window_days=days, stopped_trading=stopped, last_trade_ts=last)
    reasons: list[str] = []
    tf = preset.get("timeframe")
    too_large = out["trade_count"] > int(cfg.get("screen.max_fills_full", 500000))
    if tf and too_large:
        # 超过规模上限的钱包不拉全量，结论只能是转人工：不去翻它的全部持仓（大户有上百页，是很重的查询）
        out.update(status="needs_review", reason_codes=["too_large_for_full_history"])
        return out
    if tf and out["trade_count"] < int(preset.get("min_daily_trades", 10)):
        out.update(status="rejected", reason_codes=["too_few_trades"])
        return out
    # 逐市场记录只在按周期筛选时需要（按市场算窗口内的盈利）；v2、v1 用官方统计和每日曲线就够了，
    # 按市场统计的参考值在第二步由全量数据给出
    pos = _positions(app, wallet) if tf else []
    by_market: dict[str, dict] = {}
    for p in pos:
        m = by_market.setdefault(p["condition_id"] or p["token_id"], {"pnl": D0, "slug": p["slug"],
                                                                       "neg_zero": False})
        pnl = p["total_pnl"] or D0
        if p["module"] == "neg_risk" and (p["current_size"] or D0) > 0:
            pnl -= p["entry_fees_usdc"] or D0
        m["pnl"] += pnl
        if p["module"] == "neg_risk" and p["status"] == "CLOSED" and (p["total_pnl"] or D0) == 0:
            m["neg_zero"] = True
    out["positions_markets"] = len(by_market) if tf else None
    if any(m["neg_zero"] for m in by_market.values()):
        out["official_pnl_hint"] = "official_pnl_unreliable"      # 新一代合约上自行赎回的多结果市场，官方可能不记
    wins = [m["pnl"] for m in by_market.values() if m["pnl"] > 0]
    out["win_rate_by_market"] = (len(wins) / len(by_market)) if by_market else None
    out["concentration_by_market"] = float(max(wins) / sum(wins, D0)) if wins else None
    if tf:
        # 只看这个周期的涨跌市场；按 slug 里的开始时间归到每一天，逐天累计
        per_day: dict[int, Decimal] = defaultdict(lambda: D0)
        n_tf = 0
        for m in by_market.values():
            info = parse_updown_slug(m["slug"])
            if not info or info["timeframe"] != tf or not (start <= info["start"] <= end):
                continue
            n_tf += 1
            per_day[info["start"] // 86400 * 86400] += m["pnl"]
        cum, pts = D0, []
        for d in sorted(per_day):
            cum += per_day[d]
            pts.append((d, cum))
        dd = daily_curve_drawdown(pts, min_peak)
        out.update(window_profit=cum, tf_markets=n_tf, active_days=len(per_day),
                   daily_drawdown_pct=dd["max_drawdown_pct"])
        if out["trade_count"] < int(preset.get("min_daily_trades", 10)):
            reasons.append("too_few_trades")
        if cum < Decimal(str(preset.get("min_profit", 50000))):
            reasons.append("profit_below_min")
        if dd["max_drawdown_pct"] is not None and dd["max_drawdown_pct"] > float(preset.get("max_drawdown", 0.2)):
            reasons.append("drawdown_above_max")
    else:
        pts_raw = app.data.user_pnl(wallet, store=False)
        series = sorted((unix(p.get("timestamp")), dec(p.get("realized_market_pnl"), D0)) for p in pts_raw
                        if p.get("timestamp") is not None)
        base = D0
        for t, v in series:
            if t <= start:
                base = v
        inside = [(t, v - base) for t, v in series if start < t <= end + 86400]
        profit = inside[-1][1] if inside else D0
        dd = daily_curve_drawdown(inside, min_peak)
        out.update(window_profit=profit, daily_drawdown_pct=dd["max_drawdown_pct"], curve_points=len(inside))
        if preset_name == "v2":
            if out["trade_count"] < min(int(preset.get("min_trades", 200)), int(preset.get("min_sells", 80))):
                reasons.append("too_few_trades")
            if profit < Decimal(str(preset.get("min_realized_profit", 1000))):
                reasons.append("profit_below_min")
            if dd["max_drawdown_pct"] is not None and dd["max_drawdown_pct"] > float(preset.get("max_drawdown", 0.35)):
                reasons.append("drawdown_above_max")
        else:    # v1
            if out["trade_count"] < int(preset.get("min_trades", 30)):
                reasons.append("too_few_trades")
            if int(out.get("official_markets") or 0) < int(preset.get("min_markets", 3)):
                reasons.append("too_few_markets")
    if reasons:
        out.update(status="rejected", reason_codes=reasons)
    elif too_large:
        out.update(status="needs_review", reason_codes=["too_large_for_full_history"])
    else:
        out.update(status="passed_quick", reason_codes=[])
    if out.get("official_pnl_hint") and out["status"] != "rejected":
        out["reason_codes"] = out["reason_codes"] + ["official_pnl_unreliable"]
        if out["status"] == "passed_quick":
            out["status"] = "needs_review_full"       # 仍然拉全量，但结论转人工复核
    return out


# ------------------------------------------------------------------ 第二步：全量指标
def full_metrics(app, wallet: str, preset_name: str, preset: dict, q: dict) -> dict[str, Any]:
    """拉全量并按每次平仓计算指标。返回并入 q 的结果。"""
    from pm_data.cli import do_build, do_fetch, do_markets
    cfg = app.cfg
    min_peak = Decimal(str(cfg.get("screen.drawdown_min_peak", 1000)))
    do_fetch(app, wallet, "all")
    do_markets(app, wallet)
    res = do_build(app, wallet)
    out = dict(q)
    out["stage"] = "full"
    integ = res["integrity"]
    out["integrity_status"] = integ["status"]
    start, end, stopped = q["window_start_ts"], q["as_of_ts"], q.get("stopped_trading")
    tf = preset.get("timeframe")
    hi = 2 ** 62 if stopped else end          # 已停止交易：随后的结算和赎回也算进去
    rows = app.storage.dicts("SELECT ts, tx_hash, condition_id, kind, pnl_fifo, pnl_avg, qty, slug FROM closings "
                             "WHERE wallet = ? AND ts >= ? AND ts <= ? ORDER BY ts, tx_hash, condition_id, kind, "
                             "pnl_fifo, qty", [wallet, start, hi])
    if tf:
        rows = [r for r in rows if (parse_updown_slug(r["slug"]) or {}).get("timeframe") == tf]
    m = closing_metrics(rows, min_peak)
    f = app.storage.rows(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE side = 'SELL'), COUNT(DISTINCT CAST(timestamp_utc AS DATE)), "
        "COALESCE(SUM(usdc_amount) FILTER (WHERE side = 'BUY'), 0), slug FROM fact_trades WHERE query_wallet = ? "
        "AND ts >= ? AND ts <= ? GROUP BY slug", [wallet, start, end])
    if tf:
        f = [r for r in f if (parse_updown_slug(r[4]) or {}).get("timeframe") == tf]
    fills, sells = sum(r[0] for r in f), sum(r[1] for r in f)
    buy_cost = sum((r[3] for r in f), D0)
    days = app.storage.one(
        "SELECT COUNT(DISTINCT CAST(timestamp_utc AS DATE)) FROM fact_trades WHERE query_wallet = ? AND ts >= ? "
        "AND ts <= ?" + (" AND regexp_matches(slug, ?)" if tf else ""),
        [wallet, start, end] + ([f"-(updown|up-or-down)-{tf}-"] if tf else [])) or 0
    ext = app.storage.rows("SELECT COALESCE(SUM(cash_delta) FILTER (WHERE cash_delta > 0), 0) FROM ledger_full "
                           "WHERE wallet = ? AND category = 'external' AND ts >= ? AND ts <= ?", [wallet, start, end])
    inflow = ext[0][0] if ext else D0
    daily = app.storage.rows("SELECT realized_fifo_day FROM wallet_pnl_timeseries_daily WHERE wallet = ? AND "
                             "closings > 0", [wallet])
    pos_days = sum(1 for r in daily if r[0] > 0)
    out.update(
        fills_in_window=int(fills), sells_in_window=int(sells), active_days=int(days),
        net_profit_realized_usdc=m["net_realized"], win_rate=m["win_rate"], closings=m["closings"],
        max_drawdown_pct=m["max_drawdown_pct"], max_drawdown_usdc=m["max_drawdown_usdc"],
        max_drawdown_at=m["max_drawdown_at"], peak_at_max_drawdown=m["peak_at_max_drawdown"],
        profit_factor=m["profit_factor"], concentration=m["concentration"],
        win_rate_by_market_full=m["win_rate_by_market"], concentration_by_market_full=m["concentration_by_market"],
        markets_in_window=m["markets"], external_inflow=inflow,
        return_rate=float(m["net_realized"] / buy_cost) if buy_cost > 0 else None,
        stability=(pos_days / len(daily)) if daily else None,
        risk_inverse=None if m["max_drawdown_pct"] is None else max(0.0, 1 - m["max_drawdown_pct"]),
        capital_efficiency=float(m["net_realized"] / (buy_cost / max(1, int(days)))) if buy_cost > 0 else None,
        daily_trades=(fills / days) if days else None)
    reasons = [r for r in q.get("reason_codes", []) if r == "official_pnl_unreliable"]
    neg_zero = app.storage.count("api_positions", "wallet = ? AND module = 'neg_risk' AND status = 'CLOSED' AND "
                                 "total_pnl = 0", [wallet])
    if neg_zero and not reasons:
        # 新一代合约上由钱包自己赎回的多结果市场，官方的 total_pnl 可能不记这笔赎回：结论转人工复核
        reasons.append("official_pnl_unreliable")
    if not integ["complete"] and integ["status"] != "api_gap":
        out.update(status="needs_review", reason_codes=reasons + ["data_incomplete"])
        return out
    if tf:
        for n in preset.get("extra_windows", []):
            sub = [r for r in rows if r["ts"] >= end - int(n) * 86400]
            sm = closing_metrics(sub, min_peak)
            out[f"profit_{n}d"], out[f"win_rate_{n}d"] = sm["net_realized"], sm["win_rate"]
        if m["net_realized"] < Decimal(str(preset.get("min_profit", 50000))):
            reasons.append("profit_below_min")
        if (out["daily_trades"] or 0) < float(preset.get("min_daily_trades", 10)):
            reasons.append("daily_trades_below_min")
        if m["win_rate"] is None or m["win_rate"] < float(preset.get("min_win_rate", 0.6)):
            reasons.append("win_rate_below_min")
        if m["max_drawdown_pct"] is not None and m["max_drawdown_pct"] > float(preset.get("max_drawdown", 0.2)):
            reasons.append("drawdown_above_max")
    elif preset_name == "v2":
        if fills < int(preset.get("min_trades", 200)) and sells < int(preset.get("min_sells", 80)):
            reasons.append("too_few_trades")
        if m["net_realized"] < Decimal(str(preset.get("min_realized_profit", 1000))):
            reasons.append("profit_below_min")
        if m["win_rate"] is None or m["win_rate"] < float(preset.get("min_win_rate", 0.55)):
            reasons.append("win_rate_below_min")
        if m["max_drawdown_pct"] is not None and m["max_drawdown_pct"] > float(preset.get("max_drawdown", 0.35)):
            reasons.append("drawdown_above_max")
    else:
        if fills < int(preset.get("min_trades", 30)):
            reasons.append("too_few_trades")
        if days < int(preset.get("min_active_days", 20)):
            reasons.append("too_few_active_days")
        if m["markets"] < int(preset.get("min_markets", 3)):
            reasons.append("too_few_markets")
    hard = [r for r in reasons if r != "official_pnl_unreliable"]
    if hard:
        out.update(status="rejected", reason_codes=reasons)
    else:
        review = list(reasons)
        if preset_name == "v2" and inflow >= Decimal(str(preset.get("review_external_inflow", 5000))) and \
                inflow >= Decimal(str(preset.get("review_external_ratio", 0.5))) * max(m["net_realized"], D0):
            review.append("external_inflow_review")
        out.update(status="needs_review" if review else "selected", reason_codes=review)
    conc = m["concentration"]
    out["risk_level"] = "low" if (conc is not None and conc < float(
        (app.cfg.get("screen.presets.v2") or {}).get("low_risk_concentration", 0.25))) else "medium"
    return out


def purge_wallet(app, wallet: str, keep_raw: bool) -> None:
    """算完一个钱包：删掉它的原始响应和体积大的明细表（平仓记录、盈亏分解和汇总保留）。"""
    if keep_raw:
        return
    shutil.rmtree(app.storage.raw_dir / wallet, ignore_errors=True)
    for tbl, col in PURGE_TABLES.items():
        app.storage.execute(f'DELETE FROM {tbl} WHERE "{col}" = ?', [wallet])
    app.storage.execute("DELETE FROM feed_state WHERE wallet = ?", [wallet])
    app.storage.checkpoint()


def entity_txs(app, wallet: str, max_txs: int = 8) -> list[str]:
    """查“疑似同一人”要看的交易：这个钱包最早的几笔充值、提现。要在删掉它的明细表之前取出来。"""
    return [x[0] for x in app.storage.rows(
        "SELECT tx_hash FROM (SELECT tx_hash, MIN(ts) AS t FROM api_activity WHERE wallet = ? AND type IN "
        "('DEPOSIT', 'WITHDRAWAL') GROUP BY 1) ORDER BY t, tx_hash LIMIT ?", [wallet, max_txs])]


def entity_groups(app, results: list[dict], max_txs: int = 8) -> dict[str, str]:
    """疑似同一人的钱包：候选之间有互转，或共用同一个充值来源。发送方是零地址、交易所合约的不作为依据。
    返回 {钱包: 组号}。只检查已拉过全量的钱包的充值、提现交易；没有 ETHERSCAN_API_KEY 时不查全部代币互转。"""
    from pm_data.collectors.chain import ZERO_ADDR, NodeFailure, wallet_net
    cand = {r["wallet"] for r in results}
    skip = {ZERO_ADDR} | {str(v).lower() for v in (app.cfg.get("chain.contracts") or {}).values()}
    source: dict[str, set[str]] = defaultdict(set)
    link: dict[str, set[str]] = defaultdict(set)
    for r in results:
        if r.get("stage") != "full":
            continue
        w = r["wallet"]
        txs = r.get("_entity_txs")          # 第二步里在删明细表之前取好的；没有（例如 --keep-raw）就现查
        if txs is None:
            txs = entity_txs(app, w, max_txs)
        for tx in txs:
            try:
                rec = app.chain.receipt(tx)
            except NodeFailure:
                continue
            if not rec:
                continue
            for cp in wallet_net(rec, w, app.cfg)["counterparties"]:
                if cp in skip:
                    continue
                if cp in cand and cp != w:
                    link[w].add(cp)
                    link[cp].add(w)
                else:
                    source[cp].add(w)
    for cp, ws in source.items():
        if 2 <= len(ws) <= 3:           # 给很多钱包打款的地址多半是交易所或跨链桥，不作为依据
            for a in ws:
                link[a] |= ws - {a}
    groups, gid = {}, 0
    for w in sorted(link):
        if w in groups:
            continue
        gid += 1
        stack = [w]
        while stack:
            x = stack.pop()
            if x in groups:
                continue
            groups[x] = f"G{gid}"
            stack += list(link[x])
    return groups


# ------------------------------------------------------------------ 输出
PROFITABLE_COLS = ["wallet", "status", "risk_level", "reason_codes", "net_profit_realized_usdc", "win_rate",
                   "max_drawdown_pct", "trade_count", "screening_run_id", "data_version"]
PROFILE_COLS = ["wallet", "sources", "stage", "status", "reason_codes", "stopped_trading", "as_of_utc",
                "window_days", "trade_count", "official_markets", "official_position_pnl", "official_economic_pnl",
                "window_profit", "daily_drawdown_pct", "win_rate_by_market", "concentration_by_market",
                "fills_in_window", "sells_in_window", "active_days", "daily_trades", "closings",
                "net_profit_realized_usdc", "win_rate", "max_drawdown_pct", "max_drawdown_usdc", "max_drawdown_at",
                "peak_at_max_drawdown", "profit_factor", "concentration", "win_rate_by_market_full",
                "concentration_by_market_full", "external_inflow", "risk_level", "score", "entity_group",
                "integrity_status", "profit_180d", "win_rate_180d", "profit_90d", "win_rate_90d", "last_trade_utc"]


def _fmt(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:.6f}"
    if isinstance(v, (list, tuple)):
        return "|".join(str(x) for x in v)
    return str(v)


def write_outputs(app, run_id: str, preset_name: str, results: list[dict], info: dict) -> Path:
    from pm_data import __version__
    out_dir = app.cfg.data_dir / "screening" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    results = sorted(results, key=lambda r: (r["status"] != "selected", r["status"] == "rejected",
                                             -(r.get("net_profit_realized_usdc") or r.get("window_profit") or D0),
                                             r["wallet"]))
    for r in results:
        r["screening_run_id"], r["data_version"] = run_id, __version__
        r["as_of_utc"] = iso(r.get("as_of_ts"))
        r["last_trade_utc"] = iso(r.get("last_trade_ts"))
    with open(out_dir / "profitable_wallets.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(PROFITABLE_COLS)
        for r in results:
            w.writerow([_fmt(r.get(c)) for c in PROFITABLE_COLS])
    with open(out_dir / "wallet_profiles.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(PROFILE_COLS)
        for r in results:
            w.writerow([_fmt(r.get(c)) for c in PROFILE_COLS])
    with open(out_dir / "wallet_rejection_reasons.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["wallet", "status", "stage", "reason_code"])
        for r in results:
            for code in r.get("reason_codes") or []:
                w.writerow([r["wallet"], r["status"], r.get("stage"), code])
    by_status: dict[str, int] = defaultdict(int)
    by_reason: dict[str, int] = defaultdict(int)
    for r in results:
        by_status[r["status"]] += 1
        for c in r.get("reason_codes") or []:
            by_reason[f"{r.get('stage')}:{c}"] += 1

    def pc(v):
        return "—" if v is None else f"{v:.1%}"

    lines = [f"# 钱包筛选报告（预设 {preset_name}）", "", f"- 运行编号：`{run_id}`，生成时间 {iso(now_unix())} UTC",
             f"- 候选 {info.get('candidates', len(results))} 个（来源：{json.dumps(info.get('sources', {}), ensure_ascii=False)}）",
             f"- 结果：selected {by_status.get('selected', 0)}，needs_review {by_status.get('needs_review', 0)}，"
             f"rejected {by_status.get('rejected', 0)}",
             f"- 拉过全量的钱包 {sum(1 for r in results if r.get('stage') == 'full')} 个；"
             f"请求数 {info.get('requests', '—')}，用时 {info.get('seconds', '—')} 秒"]
    if info.get("markets"):
        lines.append(f"- 候选市场 {info['markets'].get('markets')} 个（{info['markets'].get('timeframe')}），"
                     f"成交 {info['markets'].get('fills'):,} 笔，出现过的钱包 {info['markets'].get('wallets_seen'):,} 个")
    if info.get("note"):
        lines.append(f"- {info['note']}")
    lines += ["", "## 各步淘汰原因", ""]
    lines += [f"- {k}：{v} 个" for k, v in sorted(by_reason.items())] or ["- 没有淘汰"]
    lines += ["", "## 结果（按每次平仓计算；括号里是按市场统计的参考值，不参与判定）", "",
              "| 钱包 | 状态 | 原因 | 阶段 | 窗口终点 | 已实现盈利 | 胜率 | 最大回撤 | 回撤金额/时间 | 成交 | 风险 |",
              "|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in results:
        profit = r.get("net_profit_realized_usdc") if r.get("stage") == "full" else r.get("window_profit")
        wr = pc(r.get("win_rate")) + (f"（{pc(r.get('win_rate_by_market_full'))}）" if r.get("stage") == "full"
                                      else f"（{pc(r.get('win_rate_by_market'))}）")
        dd = pc(r.get("max_drawdown_pct") if r.get("stage") == "full" else r.get("daily_drawdown_pct"))
        dd_note = f"{r.get('max_drawdown_usdc'):,.0f} / {r.get('max_drawdown_at') or ''}" if r.get("max_drawdown_usdc") \
            is not None else ""
        lines.append(f"| `{r['wallet']}` | {r['status']} | {_fmt(r.get('reason_codes'))} | {r.get('stage')} | "
                     f"{r.get('as_of_utc')}{'（已停止交易）' if r.get('stopped_trading') else ''} | "
                     f"{'—' if profit is None else f'{profit:,.2f}'} | {wr} | {dd} | {dd_note} | "
                     f"{r.get('fills_in_window') or r.get('trade_count') or 0:,} | {r.get('risk_level') or ''} |")
    lines += ["", "说明：只做了第一步的钱包标 needs_review 或 rejected，不会标成 selected。"
              "第一步的回撤按每日曲线计算，只会偏小，所以只用来淘汰。没有 ETHERSCAN_API_KEY 时没有查全部代币互转"
              "（token_transfers_unchecked）。本报告不是投资建议。"]
    (out_dir / "screening_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out_dir / "screening.json").write_text(json.dumps({"info": info, "results": results}, ensure_ascii=False,
                                                       indent=2, default=str), encoding="utf-8")
    return out_dir


# ------------------------------------------------------------------ 入口
def run_screen(app, args) -> int:
    import time
    from pm_data.cli import EXIT_OK, EXIT_USAGE, UsageError, say
    cfg = app.cfg
    presets = cfg.get("screen.presets") or {}
    if args.preset not in presets:
        raise UsageError(f"没有名为 {args.preset} 的预设（可用：{', '.join(sorted(presets))}）")
    preset = presets[args.preset]
    if args.preset == "v2" and args.window_days is not None and args.window_days < int(preset.get("min_window_days", 60)):
        raise UsageError(f"v2 的统计窗口不能少于 {preset.get('min_window_days', 60)} 天")
    t0 = time.time()
    cands: list[tuple[str, str]] = []
    info: dict[str, Any] = {"sources": {}}
    discovery = bool(args.from_markets or args.leaderboard)
    if args.candidates:
        got = load_candidates(args.candidates)
        info["sources"]["file"] = len(got)
        cands += got
    if args.from_markets:
        tf = args.timeframe or preset.get("timeframe") or "15m"
        if tf not in TIMEFRAME_SECONDS:
            raise UsageError(f"不支持的周期 {tf}（可用：{', '.join(TIMEFRAME_SECONDS)}）")
        got, minfo = candidates_from_markets(app, args.from_markets, tf,
                                             int(cfg.get("screen.from_markets_top_wallets", 200)))
        info["markets"], info["sources"]["markets"] = minfo, len(got)
        cands += got
    if args.leaderboard:
        got, linfo = candidates_from_leaderboard(app, int(cfg.get("screen.leaderboard_top", 100)))
        info["leaderboard"], info["sources"]["leaderboard"] = linfo, len(got)
        cands += got
    if not cands:
        raise UsageError("没有候选钱包：用 --candidates 文件、--from-markets N 或 --leaderboard 指定来源")
    sources: dict[str, list[str]] = defaultdict(list)
    for w, src in cands:
        if src not in sources[w]:
            sources[w].append(src)
    wallets = sorted(sources)
    info["candidates"] = len(wallets)
    say(f"候选钱包 {len(wallets)} 个（去重后），预设 {args.preset}。第一步：快速筛…")
    if app.client.archive is not None:
        app.client.archive.root = app.storage.raw_dir / "_screen" / app.run_id

    def quick(w: str) -> dict:
        try:
            r = quick_screen(app, w, args.preset, preset, args.as_of, args.window_days)
        except HttpError as exc:
            r = {"wallet": w, "status": "needs_review", "stage": "quick", "reason_codes": ["official_data_unavailable"],
                 "error": str(exc)[:200]}
        r["sources"] = sources[w]
        return r

    with ThreadPoolExecutor(max_workers=int(cfg.get("screen.threads", 4))) as pool:
        results = list(pool.map(quick, wallets))
    passed = [r for r in results if r["status"] in ("passed_quick", "needs_review_full")]
    say(f"  快速筛：通过 {len(passed)} 个，淘汰 {sum(1 for r in results if r['status'] == 'rejected')} 个，"
        f"转人工 {sum(1 for r in results if r['status'] == 'needs_review')} 个")
    passed.sort(key=lambda r: (-(r.get("window_profit") or D0), r["wallet"]))
    max_full = args.max_full if args.max_full is not None else (
        int(cfg.get("screen.full_history_max_wallets", 15)) if discovery else len(passed))
    target = int(cfg.get("screen.target_selected", 5)) if discovery else len(passed) + 1
    done, selected = 0, 0
    by_wallet = {r["wallet"]: r for r in results}
    for q in passed:
        if done >= max_full or selected >= target:
            break
        w = q["wallet"]
        say(f"第二步：拉全量 {short(w)}（官方 {q['trade_count']:,} 笔）…")
        try:
            r = full_metrics(app, w, args.preset, preset, q)
        except Exception as exc:  # noqa: BLE001 - 一个钱包失败不影响其他钱包
            log.exception("full screen failed")
            r = {**q, "status": "needs_review", "reason_codes": ["full_history_failed"], "error": str(exc)[:200]}
        r["sources"] = sources[w]
        by_wallet[w] = r
        done += 1
        selected += int(r["status"] == "selected")
        if r.get("stage") == "full":        # 算完一个就删掉它的原始响应和明细表，再拉下一个；失败的留着，重跑时续传
            r["_entity_txs"] = entity_txs(app, w)
            purge_wallet(app, w, args.keep_raw)
    results = list(by_wallet.values())
    for r in results:
        if r["status"] in ("passed_quick", "needs_review_full"):   # 通过了快速筛但没有轮到拉全量
            r["status"] = "needs_review"
            r["reason_codes"] = (r.get("reason_codes") or []) + ["full_history_not_run"]
    try:
        groups = entity_groups(app, results)
    except Exception as exc:  # noqa: BLE001
        log_event(log, "entity check failed", err=str(exc)[:200])
        groups = {}
    best: dict[str, list[dict]] = defaultdict(list)
    for r in results:
        r["entity_group"] = groups.get(r["wallet"])
        if r["entity_group"]:
            best[r["entity_group"]].append(r)
    for g, rs in best.items():
        rs.sort(key=lambda r: -(r.get("net_profit_realized_usdc") or r.get("window_profit") or D0))
        for r in rs[2:]:                    # 每组只保留盈利最高的 1–2 个
            if r["status"] == "selected":
                r["status"] = "needs_review"
            r["reason_codes"] = (r.get("reason_codes") or []) + ["same_entity_suspected"]
    if args.preset == "v1":
        full = [r for r in results if r.get("stage") == "full"]
        scored = {s["wallet"]: s["score"] for s in score_wallets(full, preset.get("weights") or {})}
        for r in results:
            r["score"] = scored.get(r["wallet"])
    if not cfg.env("ETHERSCAN_API_KEY"):
        info["note"] = "没有 ETHERSCAN_API_KEY：只核对了充值、提现交易的对手方，没有查全部代币互转（token_transfers_unchecked）"
    for r in results:
        r.pop("_entity_txs", None)
    if not args.keep_raw:
        shutil.rmtree(app.storage.raw_dir / "_screen" / app.run_id, ignore_errors=True)
    info["requests"] = app.client.requests_made
    info["seconds"] = round(time.time() - t0, 1)
    n_sel = sum(1 for r in results if r["status"] == "selected")
    if args.preset.startswith("crypto") and n_sel < 5:
        info["note"] = (info.get("note", "") + "；" if info.get("note") else "") + \
            f"合格的钱包 {n_sel} 个，不足 5 个：按实际数量给出，最接近的几个和各自没达到的条件见结果表"
    out_dir = write_outputs(app, app.run_id, args.preset, results, info)
    say(f"筛选完成：selected {n_sel}，needs_review {sum(1 for r in results if r['status'] == 'needs_review')}，"
        f"rejected {sum(1 for r in results if r['status'] == 'rejected')}；请求 {info['requests']} 次，"
        f"用时 {info['seconds']} 秒")
    from pm_data.cli import rel
    say(f"  输出目录：{rel(out_dir)}")
    return EXIT_OK

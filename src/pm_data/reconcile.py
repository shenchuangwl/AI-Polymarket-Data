"""与官方逐市场对账。

口径：
- 官方逐市场盈亏取 /v2/positions 的 `total_pnl`（不是 `realized_pnl`：它不含已结算未赎回的持仓）。
  CLOSED 和 OPEN 都取，按（proxy_wallet、token_id）去重后再相加，两边都有时留 OPEN 那一行。
- `metadata.module` 是 neg_risk、`current_size` 大于 0 的行，`total_pnl` 没有扣买入手续费，
  比较前先减去这一行的 `entry_fees_usdc`；其他行已经扣过，不再减。
- 总额对照 /v2/user-stats：成交盈亏对 `position_pnl`（先减去组合投注和做市池两部分）；加上返佣、奖励
  和收益后对 `economic_pnl`；手续费对 `fees_paid`；笔数对 `trade_count`。钱包仍在交易时 user-stats 最多
  滞后 1 小时，总额以逐市场 `total_pnl` 合计为准。
- 多结果（neg risk）事件里转换会在各市场之间转移成本，所以把整个事件合在一起比。
- 官方的逐市场盈亏也会错：差额最大的几个市场用链上回执重算，我方与链上一致时记为 official_error。
"""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
from typing import Any

from pm_data.clean import D0, dec, pct
from pm_data.config import Config
from pm_data.dq import latest_user_stats, official_positions
from pm_data.log import get_logger
from pm_data.storage import Storage

log = get_logger("reconcile")


def official_by_market(storage: Storage, wallet: str) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for p in official_positions(storage, wallet):
        pnl = p.get("total_pnl") or D0
        if p.get("module") == "neg_risk" and (p.get("current_size") or D0) > 0:
            pnl -= p.get("entry_fees_usdc") or D0
        neg = p.get("module") == "neg_risk" or bool(p.get("negative_risk"))
        key = ("ev:" + p["event_slug"]) if neg and p.get("event_slug") else (p.get("condition_id") or p["token_id"])
        o = out.setdefault(key, {"official": D0, "slug": p.get("slug"), "event_slug": p.get("event_slug"),
                                 "neg_risk": neg, "conditions": set(), "zero_closed_neg_risk": 0})
        o["official"] += pnl
        o["conditions"].add(p.get("condition_id"))
        if neg and p.get("status") == "CLOSED" and (p.get("total_pnl") or D0) == 0:
            o["zero_closed_neg_risk"] += 1
    return out


def ours_by_market(storage: Storage, wallet: str) -> dict[str, dict]:
    neg = {r[0]: r[1] for r in storage.rows("SELECT condition_id, event_slug FROM dim_markets WHERE neg_risk")}
    out: dict[str, dict] = {}
    for r in storage.dicts("SELECT condition_id, slug, event_slug, SUM(total_pnl_fifo) AS pnl, "
                           "bool_or(flags LIKE '%combo%') AS combo, bool_or(flags LIKE '%price_missing%') AS pm "
                           "FROM pnl_decomposition WHERE wallet = ? GROUP BY ALL", [wallet]):
        cid = r["condition_id"]
        if r["combo"]:
            continue                      # 组合投注不进入逐市场对账，盈亏单独列出
        key = ("ev:" + (neg[cid] or r["event_slug"])) if cid in neg and (neg[cid] or r["event_slug"]) else cid
        o = out.setdefault(key, {"ours": D0, "slug": r["slug"], "event_slug": r["event_slug"], "price_missing": False,
                                 "conditions": set()})
        o["ours"] += r["pnl"] or D0
        o["price_missing"] = o["price_missing"] or bool(r["pm"])
        o["conditions"].add(cid)
    return out


def reconcile_wallet(storage: Storage, cfg: Config, wallet: str, explain=None, explain_top: int | None = None,
                     cash_status: str | None = None) -> dict[str, Any]:
    """逐市场对账并给出是否达标。explain(market_key, conditions) -> {'verdict', 'detail'}：用链上回执判断哪边正确
    （可不提供）。返回汇总；逐市场结果写进 reconciliation 表。"""
    rc = cfg.get("reconcile") or {}
    off, mine = official_by_market(storage, wallet), ours_by_market(storage, wallet)
    gaps = {r[0] for r in storage.rows("SELECT DISTINCT condition_id FROM anomalies_full WHERE wallet = ? AND "
                                       "kind = 'api_gap'", [wallet])}
    rows = []
    for key in sorted(set(off) | set(mine)):
        o, m = off.get(key), mine.get(key)
        ours = m["ours"] if m else D0
        official = o["official"] if o else D0
        diff = ours - official
        conds = (m or o)["conditions"] | ((o or {}).get("conditions") or set())
        reason, detail, in_scope = "ok", "", True
        if abs(diff) > 1:
            reason = "unexplained"
            if conds & gaps:
                reason, detail, in_scope = "api_gap", "这个市场有补不回来的接口缺口，单独列出", False
            elif m and m["price_missing"]:
                reason, detail = "price_missing", "有未结算的持仓取不到价格"
            elif o is None:
                reason, detail = "only_ours", "官方没有这个市场的记录"
            elif m is None:
                reason, detail = "only_official", "我方没有这个市场的成交"
        elif abs(diff) > Decimal("0.005"):
            reason = "rounding"
        rows.append({"wallet": wallet, "condition_id": key, "event_slug": (m or o).get("event_slug"),
                     "slug": (m or o).get("slug"), "ours_usdc": ours, "official_usdc": official, "diff_usdc": diff,
                     "reason": reason, "detail": detail, "in_scope": in_scope,
                     "_conds": conds, "_neg": bool(o and o.get("neg_risk"))})
    # 差额最大的几个市场：用链上回执判断哪边正确
    top_n = int(explain_top if explain_top is not None else rc.get("explain_top", 10))
    explained = 0
    if explain is not None and top_n > 0:
        big = sorted((r for r in rows if r["reason"] == "unexplained"), key=lambda r: -abs(r["diff_usdc"]))[:top_n]
        for r in big:
            try:
                res = explain(r["condition_id"], sorted(c for c in r["_conds"] if c), r["_neg"])
            except Exception as exc:  # noqa: BLE001 - 节点失败不影响对账本身
                res = {"verdict": "unexplained", "detail": f"链上重算失败：{type(exc).__name__}: {str(exc)[:120]}"}
            explained += 1
            r["detail"] = res.get("detail", "")
            if res.get("verdict") == "official_error":
                r["reason"], r["in_scope"] = "official_error", False
            elif res.get("verdict") == "ours_error":
                r["reason"] = "ours_differs_from_chain"
    storage.execute("DELETE FROM reconciliation WHERE wallet = ?", [wallet])
    storage.insert_rows("reconciliation", [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows])

    def metrics(sel: list[dict]) -> dict[str, Any]:
        n = len(sel)
        le1 = sum(1 for r in sel if abs(r["diff_usdc"]) <= 1)
        le5 = sum(1 for r in sel if abs(r["diff_usdc"]) <= 5)
        ours_t = sum((r["ours_usdc"] for r in sel), D0)
        off_t = sum((r["official_usdc"] for r in sel), D0)
        return {"markets": n, "le_1": le1, "le_5": le5, "share_le_1": (le1 / n) if n else 1.0,
                "share_le_5": (le5 / n) if n else 1.0, "ours_total": ours_t, "official_total": off_t,
                "diff_total": ours_t - off_t, "error_pct": pct(ours_t, off_t),
                "max_abs_diff": max((abs(r["diff_usdc"]) for r in sel), default=D0)}

    all_m = metrics(rows)
    scope_m = metrics([r for r in rows if r["in_scope"]])
    stats = latest_user_stats(storage, wallet)
    atp = stats.get("all_time_pnl") or {}
    summ = storage.rows("SELECT summary_json FROM wallet_summary WHERE wallet = ?", [wallet])
    import json
    s = json.loads(summ[0][0]) if summ else {}
    position_pnl = dec(atp.get("position_pnl"))
    combo, lp = dec(atp.get("realized_combo_pnl"), D0), dec(atp.get("realized_lp_pnl"), D0)
    official_market_pnl = None if position_pnl is None else position_pnl - combo - lp
    ours_total = dec(s.get("total_pnl_fifo"), D0)
    income = dec(s.get("income"), D0)
    totals = {
        "ours_trading_pnl": ours_total, "official_position_pnl": position_pnl,
        "official_position_pnl_ex_combo_lp": official_market_pnl,
        "official_combo_pnl": combo, "official_lp_pnl": lp, "ours_combo_pnl": dec(s.get("combo_pnl_fifo"), D0),
        "position_pnl_error_pct": pct(ours_total, official_market_pnl),
        "position_pnl_diff": None if official_market_pnl is None else ours_total - official_market_pnl,
        "ours_economic_pnl": ours_total + dec(s.get("combo_pnl_fifo"), D0) + income,
        "official_economic_pnl": dec(atp.get("economic_pnl")),
        "ours_fees": dec(s.get("fees_usdc"), D0),
        "official_fees_paid": None if atp.get("fees_paid") is None else -dec(atp.get("fees_paid")),
        "ours_income": income, "official_wallet_income": dec(atp.get("wallet_income")),
        "ours_fills": s.get("fills"), "official_trade_count": atp.get("trade_count"),
        "ours_markets": s.get("markets"), "official_markets": stats.get("trades"),
    }
    totals["fees_error_pct"] = pct(totals["ours_fees"], totals["official_fees_paid"])

    def judge(m: dict[str, Any]) -> tuple[bool, list[str]]:
        why = []
        small = abs(m["official_total"]) < Decimal(str(rc.get("small_total_usdc", 100)))
        if small:
            if abs(m["diff_total"]) > Decimal(str(rc.get("small_abs_usdc", 1))):
                why.append(f"总额相差 {m['diff_total']:.2f} USDC（官方盈亏绝对值不到 100，标准是相差 ≤ 1 USDC）")
        elif m["error_pct"] is not None and abs(m["error_pct"]) > Decimal(str(rc.get("total_error_pct", 1))):
            why.append(f"总额误差 {m['error_pct']:.2f}% 超过 {rc.get('total_error_pct', 1)}%")
        if m["share_le_1"] < float(rc.get("share_le_1_min", 0.95)):
            why.append(f"差额 ≤ 1 USDC 的市场占比 {m['share_le_1']:.2%} 低于 {float(rc.get('share_le_1_min', 0.95)):.1%}")
        if m["share_le_5"] < float(rc.get("share_le_5_min", 0.999)):
            why.append(f"差额 ≤ 5 USDC 的市场占比 {m['share_le_5']:.2%} 低于 {float(rc.get('share_le_5_min', 0.999)):.1%}")
        return (not why), why

    ok_all, why_all = judge(all_m)
    ok_scope, why_scope = judge(scope_m)
    n_off_err = sum(1 for r in rows if r["reason"] == "official_error")
    n_gap = sum(1 for r in rows if r["reason"] == "api_gap")
    if ok_all:
        verdict, passed = "达标", True
    elif ok_scope and n_off_err and not n_gap:
        verdict, passed = "官方记录有误", True          # 只因为已经证实的官方错误而超标
    elif ok_scope and (n_off_err or n_gap):
        verdict, passed = "达标（不计已单独列出的市场）", True
    else:
        verdict, passed = "未达标", False
    by_reason: dict[str, int] = defaultdict(int)
    for r in rows:
        by_reason[r["reason"]] += 1
    worst = sorted(rows, key=lambda r: -abs(r["diff_usdc"]))[:10]
    return {"wallet": wallet, "verdict": verdict, "passed": passed, "all": all_m, "in_scope": scope_m,
            "why_all": why_all, "why_in_scope": why_scope, "totals": totals, "by_reason": dict(by_reason),
            "official_errors": n_off_err, "api_gap_markets": n_gap, "explained": explained,
            "cash_check": cash_status,
            "worst": [{k: v for k, v in r.items() if not k.startswith("_")} for r in worst]}


def reconcile_markdown(rep: dict[str, Any]) -> str:
    a, s, t = rep["all"], rep["in_scope"], rep["totals"]

    def f(v, places=2):
        return "—" if v is None else f"{Decimal(str(v)):,.{places}f}"

    lines = ["# 对账汇总", "", f"- 钱包：`{rep['wallet']}`", f"- 结论：**{rep['verdict']}**",
             f"- 现金余额核对：`{rep.get('cash_check') or 'not_run'}`", "",
             "| 口径 | 市场数 | ≤1 USDC | ≤5 USDC | 我方合计 | 官方合计 | 差额 | 误差 | 最大差额 |", "|---|---|---|---|---|---|---|---|---|"]
    for name, m in (("全部市场", a), ("不计单独列出的市场", s)):
        lines.append(f"| {name} | {m['markets']:,} | {m['share_le_1']:.2%} | {m['share_le_5']:.2%} | {f(m['ours_total'])} | "
                     f"{f(m['official_total'])} | {f(m['diff_total'])} | {f(m['error_pct'])}% | {f(m['max_abs_diff'])} |")
    lines += ["", "## 与 /v2/user-stats 对照", "", "| 项目 | 我方 | 官方 | 说明 |", "|---|---|---|---|",
              f"| 成交盈亏 | {f(t['ours_trading_pnl'])} | {f(t['official_position_pnl_ex_combo_lp'])} | 官方 position_pnl "
              f"{f(t['official_position_pnl'])} 减去组合投注 {f(t['official_combo_pnl'])} 和做市池 {f(t['official_lp_pnl'])}；"
              f"误差 {f(t['position_pnl_error_pct'])}% |",
              f"| 成交盈亏 + 返佣奖励 | {f(t['ours_economic_pnl'])} | {f(t['official_economic_pnl'])} | economic_pnl |",
              f"| 手续费 | {f(t['ours_fees'])} | {f(t['official_fees_paid'])} | fees_paid；误差 {f(t['fees_error_pct'])}% |",
              f"| 返佣、奖励和收益 | {f(t['ours_income'])} | {f(t['official_wallet_income'])} | wallet_income |",
              f"| 成交笔数 | {t['ours_fills']} | {t['official_trade_count']} | trade_count |",
              f"| 市场数 | {t['ours_markets']} | {t['official_markets']} | 官方会少计，只作参考 |"]
    if rep["why_all"]:
        lines += ["", "未达标的项目（全部市场）：", ""] + [f"- {w}" for w in rep["why_all"]]
    if rep["by_reason"]:
        lines += ["", "## 差额原因分布", ""] + [f"- {k}：{v} 个市场" for k, v in sorted(rep["by_reason"].items())]
    lines += ["", "## 差额最大的市场", "", "| 市场 | 我方 | 官方 | 差额 | 原因 | 说明 |", "|---|---|---|---|---|---|"]
    for r in rep["worst"]:
        lines.append(f"| {r.get('slug') or r['condition_id'][:18]} | {f(r['ours_usdc'])} | {f(r['official_usdc'])} | "
                     f"{f(r['diff_usdc'])} | {r['reason']} | {r.get('detail') or ''} |")
    return "\n".join(lines) + "\n"

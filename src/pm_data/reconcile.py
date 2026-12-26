"""与官方逐市场对账。

口径：
- 官方逐市场盈亏取 /v2/positions 的 `total_pnl`（不是 `realized_pnl`：它不含已结算未赎回的持仓）。
  CLOSED 和 OPEN 都取，按（proxy_wallet、token_id）去重后再相加，两边都有时留 OPEN 那一行。
- 还没结算的持仓（以及 `metadata.module` 是 neg_risk、已结算还没赎回的），`total_pnl` 没有扣买入手续费，
  比较前先减去这一行的 `entry_fees_usdc`；其他行已经扣过，不再减（见 dq.official_token_pnl）。
- 总额对照 /v2/user-stats：成交盈亏对 `position_pnl`（先减去组合投注和做市池两部分）；加上返佣、奖励
  和收益后对 `economic_pnl`；手续费对 `fees_paid`；笔数对 `trade_count`。钱包仍在交易时 user-stats 最多
  滞后 1 小时，总额以逐市场 `total_pnl` 合计为准。
- 多结果（neg risk）事件里转换会在各市场之间转移成本，所以把整个事件合在一起比。
- 官方的逐市场盈亏也会错：差额最大的几个市场用链上回执重算，我方与链上一致时记为 official_error。
- 还在交易的钱包，官方的持仓比成交晚读几分钟：账本截止之后又有成交、官方已经算进去的市场，以及官方读的时候还没有结算的市场，按同一刻的
  数比，对得上的记为 official_newer，不当成谁有误。
- 现金和份额都与链上一致、但卖出或赎回的份额没有来源（从别处转入）时记为 no_purchase_record：盈亏不能确定，仍算没有对上。
"""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
from typing import Any

from pm_data.clean import D0, dec, pct, ts_utc
from pm_data.config import Config
from pm_data.dq import latest_user_stats, official_positions, official_token_pnl
from pm_data.log import get_logger
from pm_data.storage import Storage

CENT = Decimal("0.01")

log = get_logger("reconcile")
NAMELESS = "token:"                     # 查不到属于哪个市场的代币，在逐市场对账里自己占一行，键是这个前缀加代币编号


def official_by_market(storage: Storage, wallet: str) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for p in official_positions(storage, wallet):
        neg = p.get("module") == "neg_risk" or bool(p.get("negative_risk"))
        key = ("ev:" + p["event_slug"]) if neg and p.get("event_slug") else (p.get("condition_id") or NAMELESS + p["token_id"])
        o = out.setdefault(key, {"official": D0, "slug": p.get("slug"), "event_slug": p.get("event_slug"),
                                 "neg_risk": neg, "conditions": set(), "zero_closed_neg_risk": 0, "last_event_at": 0,
                                 "tokens": set()})
        o["official"] += official_token_pnl(p)
        o["tokens"].add(p["token_id"])
        o["last_event_at"] = max(o["last_event_at"], int(p.get("last_event_at") or 0))
        o["conditions"].add(p.get("condition_id"))
        if neg and p.get("status") == "CLOSED" and (p.get("total_pnl") or D0) == 0:
            o["zero_closed_neg_risk"] += 1
    return out


def ours_by_market(storage: Storage, wallet: str) -> dict[str, dict]:
    neg = {r[0]: r[1] for r in storage.rows("SELECT condition_id, event_slug FROM dim_markets WHERE neg_risk")}
    out: dict[str, dict] = {}
    for r in storage.dicts("SELECT NULLIF(condition_id, '') AS cid, CASE WHEN cid IS NULL THEN token_id END AS nameless, slug, "
                           "event_slug, SUM(total_pnl_fifo) AS pnl, "
                           "bool_or(flags LIKE '%combo%') AS combo, bool_or(flags LIKE '%price_missing%') AS pm "
                           "FROM pnl_decomposition WHERE wallet = ? GROUP BY ALL", [wallet]):
        cid = r["cid"]
        if r["combo"]:
            continue                      # 组合投注不进入逐市场对账，盈亏单独列出
        key = ("ev:" + (neg[cid] or r["event_slug"])) if cid in neg and (neg[cid] or r["event_slug"]) else (
            cid or NAMELESS + str(r["nameless"]))
        o = out.setdefault(key, {"ours": D0, "slug": r["slug"], "event_slug": r["event_slug"], "price_missing": False,
                                 "conditions": set()})
        o["ours"] += r["pnl"] or D0
        o["price_missing"] = o["price_missing"] or bool(r["pm"])
        o["conditions"].add(cid)
    return out


def reconcile_wallet(storage: Storage, cfg: Config, wallet: str, explain=None, explain_top: int | None = None,
                     cash_status: str | None = None, newer=None) -> dict[str, Any]:
    """逐市场对账并给出是否达标。explain(market_key, conditions, neg_risk, 差额) -> {'verdict', 'detail'}：用链上回执判断哪边正确
    （可不提供）。newer(conditions, 差额) -> (结论, 说明)：差额是不是因为官方的记录与账本不是同一刻的（可不提供）；它不问节点，所以每个
    相差超过 1 USDC 的市场都看，不只差额最大的几个。返回汇总；逐市场结果写进 reconciliation 表。"""
    rc = cfg.get("reconcile") or {}
    off, mine = official_by_market(storage, wallet), ours_by_market(storage, wallet)
    gaps = {r[0] for r in storage.rows("SELECT DISTINCT condition_id FROM api_gaps WHERE wallet = ?", [wallet])}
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
        if key.startswith(NAMELESS):
            detail = "；".join(x for x in ("查不到这个代币属于哪个市场", detail) if x)
        rows.append({"wallet": wallet, "condition_id": key, "event_slug": (m or o).get("event_slug"),
                     "slug": (m or o).get("slug"), "ours_usdc": ours, "official_usdc": official, "diff_usdc": diff,
                     "reason": reason, "detail": detail, "in_scope": in_scope,
                     "_conds": conds, "_neg": bool(o and o.get("neg_risk"))})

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

    # 差额最大的几个市场：用链上回执判断哪边正确
    top_n = int(explain_top if explain_top is not None else rc.get("explain_top", 10))
    explained = 0
    unread = 0
    for r in rows if newer is not None else []:          # 只用接口数据，不受 explain_top 限制
        if r["reason"] not in ("unexplained", "only_ours", "only_official"):
            continue
        state, r["_note"] = newer(sorted(c for c in r["_conds"] if c), r["diff_usdc"])
        unread += state == "unknown"
        if state == "newer":
            r["reason"], r["detail"], r["in_scope"] = "official_newer", r["_note"], False
    if explain is not None and top_n > 0:
        # 只有官方有的市场：是账本截止之后才开始成交的，还是我方真的缺了成交
        for r in sorted((r for r in rows if r["reason"] == "only_official"), key=lambda r: -abs(r["diff_usdc"]))[:top_n]:
            try:
                res = explain(r["condition_id"], sorted(c for c in r["_conds"] if c), r["_neg"], r["diff_usdc"])
            except Exception as exc:  # noqa: BLE001 - 查不到就保持原样
                res = {"detail": f"我方没有这个市场的成交；查账本截止之后的成交失败：{type(exc).__name__}"}
            r["detail"] = res.get("detail") or r["detail"]
            if res.get("verdict") == "official_newer":
                r["reason"], r["in_scope"] = "official_newer", False
        big = sorted((r for r in rows if r["reason"] in ("unexplained", "only_ours")),
                     key=lambda r: -abs(r["diff_usdc"]))[:top_n]
        for r in big:
            try:
                res = explain(r["condition_id"], sorted(c for c in r["_conds"] if c), r["_neg"], r["diff_usdc"])
            except Exception as exc:  # noqa: BLE001 - 节点失败不影响对账本身
                res = {"verdict": "unexplained", "detail": f"链上重算失败：{type(exc).__name__}: {str(exc)[:120]}"}
            explained += 1
            r["detail"] = "；".join(x for x in (r["detail"], res.get("detail", "")) if x)
            if res.get("verdict") == "official_error":
                r["reason"], r["in_scope"] = "official_error", False
            elif res.get("verdict") == "official_newer":
                r["reason"], r["in_scope"] = "official_newer", False
            elif res.get("verdict") == "ours_error":
                r["reason"] = "ours_differs_from_chain"
            elif res.get("verdict") == "no_purchase_record":
                r["reason"] = "no_purchase_record"             # 仍算在范围里：盈亏确实没有对上
    if newer is not None and not judge(metrics([r for r in rows if r["in_scope"]]))[0]:
        for r in [r for r in rows if r["reason"] == "rounding"]:     # 每个都不到 1 USDC，合计却让总额超过标准：也看是不是官方更新
            state, note = newer(sorted(c for c in r["_conds"] if c), r["diff_usdc"])
            if state == "newer":
                r["reason"], r["detail"], r["in_scope"] = "official_newer", note, False
    for r in rows:                                       # 没有逐个取回执的市场，也写明官方的记录是不是更新、算进去还差多少
        if r.get("_note") and r["_note"] not in r["detail"] and r["reason"] in ("unexplained", "only_ours", "only_official"):
            r["detail"] = "；".join(x for x in (r["detail"], r["_note"]) if x)
    storage.execute("DELETE FROM reconciliation WHERE wallet = ?", [wallet])
    storage.insert_rows("reconciliation", [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows])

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
    totals["fee_note"] = _fee_note(storage, wallet, totals, atp.get("timestamp"))

    ok_all, why_all = judge(all_m)
    ok_scope, why_scope = judge(scope_m)
    n_off_err = sum(1 for r in rows if r["reason"] == "official_error")
    n_gap = sum(1 for r in rows if r["reason"] == "api_gap")
    n_newer = sum(1 for r in rows if r["reason"] == "official_newer")
    if ok_all:
        verdict, passed = "达标", True
    elif ok_scope and n_off_err and not n_gap and not n_newer:
        verdict, passed = "官方记录有误", True          # 只因为已经证实的官方错误而超标
    elif ok_scope and (n_off_err or n_gap or n_newer):
        verdict, passed = "达标（不计已单独列出的市场）", True
    else:
        verdict, passed = "未达标", False
    by_reason: dict[str, int] = defaultdict(int)
    for r in rows:
        by_reason[r["reason"]] += 1
    worst = sorted(rows, key=lambda r: -abs(r["diff_usdc"]))[:10]
    return {"wallet": wallet, "verdict": verdict, "passed": passed, "all": all_m, "in_scope": scope_m,
            "why_all": why_all, "why_in_scope": why_scope, "totals": totals, "by_reason": dict(by_reason),
            "official_errors": n_off_err, "official_newer": n_newer, "api_gap_markets": n_gap, "explained": explained,
            "unread_note": _unread_note(rows, newer is not None, unread),
            "cash_check": cash_status,
            "worst": [{k: v for k, v in r.items() if not k.startswith("_")} for r in worst]}


def _unread_note(rows: list[dict], asked: bool, unread: int) -> str:
    """还有说不清的差额、又没有查成官方的记录是不是比账本新时，要说一声：可能只是两边不是同一刻的数。"""
    left = sum(1 for r in rows if r["reason"] in ("unexplained", "only_ours", "only_official"))
    if left and not asked:
        return f"--offline 没有查账本截止之后的成交：下面 {left:,} 个说不清的市场，可能只是官方的记录比账本新；联网再对一次才知道"
    return f"{unread:,} 个市场没有判断出来：账本截止之后的成交没有查到，或者算不出影响多少，可能只是官方的记录比账本新；过一会儿再拉一次数据、再对一次" \
        if unread else ""


def _fee_note(storage: Storage, wallet: str, t: dict[str, Any], cutoff) -> str:
    """官方的手续费比我方少时的说明。它是逐笔累计的：还没有统计到最近的成交，或者漏记过成交，手续费就跟着少，不是我方多算。能说明多少有个
    上限——最近那几笔的手续费，加上手续费最大的那几笔（漏记几笔就是几笔）；超过了就照实说解释不了。笔数不少的不猜原因。"""
    ours_n, off_n, off_fees = t["ours_fills"], t["official_trade_count"], t["official_fees_paid"]
    if None in (ours_n, off_n, off_fees) or t["ours_fees"] - off_fees <= CENT:
        return ""
    end = int(cutoff) if cutoff else None
    fees = [(int(n), fee or D0) for n, fee in storage.rows(
        "SELECT COUNT(*), SUM(fee_usdc) FROM fact_trades WHERE query_wallet = ? AND ts > ?", [wallet, end])][0] if end else (0, D0)
    late, late_fees = fees
    missed, gap = ours_n - late - int(off_n), t["ours_fees"] - late_fees - off_fees
    note = "" if not late else (f"。官方只统计到 {ts_utc(end):%Y-%m-%d %H:%M:%S}（UTC），之后的 {late:,} 笔成交（手续费 {late_fees:,.2f} USDC）"
                                f"还没有算进去")
    if gap < -CENT:                                      # 最近那几笔的手续费比总差额还大：官方不可能一笔都没有算进去
        return (f"。官方只统计到 {ts_utc(end):%Y-%m-%d %H:%M:%S}（UTC），之后的 {late:,} 笔成交手续费 {late_fees:,.2f} USDC，比总的差额还多 "
                f"{-gap:,.2f}：官方已经算进去其中一部分，或者它在那之前就比我方多，没有查明是哪一种")
    if gap <= CENT:
        return note
    if missed <= 0:
        return note and f"{note}；其余 {gap:,.2f} USDC 的差额没有找到原因"
    most = storage.one("SELECT SUM(fee_usdc) FROM (SELECT fee_usdc FROM fact_trades WHERE query_wallet = ? AND ts <= ? AND fee_usdc IS NOT "
                       "NULL ORDER BY fee_usdc DESC LIMIT ?)", [wallet, end or 1 << 62, missed]) or D0
    few = f"{note}。官方的成交笔数比我方少 {missed:,} 笔，"
    return few + ("它累计的手续费可能因此跟着少（见 README“官方数据的已知缺口”）" if gap <= most + CENT else
                  f"但手续费最大的 {missed:,} 笔合计也只有 {most:,.2f} USDC，解释不了这 {gap:,.2f} USDC 的差额")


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
              f"| 手续费 | {f(t['ours_fees'])} | {f(t['official_fees_paid'])} | fees_paid；误差 "
              f"{f(t['fees_error_pct'])}%{t['fee_note']} |",
              f"| 返佣、奖励和收益 | {f(t['ours_income'])} | {f(t['official_wallet_income'])} | wallet_income |",
              f"| 成交笔数 | {t['ours_fills']} | {t['official_trade_count']} | trade_count |",
              f"| 市场数 | {t['ours_markets']} | {t['official_markets']} | 官方会少计，只作参考 |"]
    if rep.get("unread_note"):
        lines += ["", f"**{rep['unread_note']}。**"]
    if rep["why_all"]:
        lines += ["", "全部市场都算进去时超出标准的项目：" if rep["passed"] else "未达标的项目（全部市场）：", ""] + [f"- {w}" for w in rep["why_all"]]
    if rep["by_reason"]:
        lines += ["", "## 差额原因分布", ""] + [f"- {k}：{v} 个市场" for k, v in sorted(rep["by_reason"].items())]
    lines += ["", "## 差额最大的市场", "", "| 市场 | 我方 | 官方 | 差额 | 原因 | 说明 |", "|---|---|---|---|---|---|"]
    for r in rep["worst"]:
        lines.append(f"| {r.get('slug') or r['condition_id'][:18]} | {f(r['ours_usdc'])} | {f(r['official_usdc'])} | "
                     f"{f(r['diff_usdc'])} | {r['reason']} | {r.get('detail') or ''} |")
    return "\n".join(lines) + "\n"

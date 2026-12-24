"""完整性检查（每次拉取后都要做，不一致就报告，不能默默通过）。

1. 笔数：入库的成交笔数不少于官方笔数（只比不晚于官方统计截止时刻的成交）。少于官方才是没拿全；
   多于官方且份额核对里没有“官方比我方大”的代币时，记为“官方少计”。
2. 份额：每个代币“买入份额 + 拆分所得份额”与 /v2/positions 的 total_size 相差不超过 0.001。
   它能指出缺的是哪个市场，但只能发现缺少的买入和拆分。
3. 按日期定位：笔数少于官方时，用 /v2/user-pnl 每天的累计 trade_count 找出缺口出现在哪一天。
4. 现金余额核对：在 verify_chain.py（只依赖链上余额，最有说服力）。
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from pm_data.clean import D0, day, dec, iso
from pm_data.config import Config
from pm_data.storage import Storage

STATUS_TEXT = {"complete": "完整", "official_undercount": "完整（官方少计）", "incomplete": "数据不完整",
               "window": "仅时间窗口", "no_official": "没有官方统计可比", "api_gap": "有已定位但补不回来的缺口",
               "pending_cash_check": "笔数多于官方，要等现金余额核对通过才能确认（先执行 verify-chain）"}


def feeds_end(storage: Storage, wallet: str) -> int | None:
    """三个数据流共同的截止时刻（现在减 10 分钟那一刻）。官方统计和持仓是实时的，比它新的部分不能拿来比。"""
    v = storage.one("SELECT MIN(covered_to) FROM feed_state WHERE wallet = ?", [wallet])
    return None if v is None else int(v)


def latest_user_stats(storage: Storage, wallet: str) -> dict:
    import json
    rows = storage.rows("SELECT stats_json FROM api_user_stats WHERE wallet = ? ORDER BY fetched_at_utc DESC LIMIT 1",
                        [wallet])
    return json.loads(rows[0][0]) if rows else {}


def official_positions(storage: Storage, wallet: str) -> list[dict]:
    """官方逐代币记录：CLOSED 和 OPEN 都取，按（proxy_wallet、token_id）去重，两边都有时留 OPEN 那一行
    （CLOSED 那一行没有计入剩下的零头）。"""
    return storage.dicts(
        "SELECT * EXCLUDE (rn) FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY proxy_wallet, token_id ORDER BY "
        "CASE WHEN status_query = 'OPEN' THEN 0 ELSE 1 END) AS rn FROM api_positions WHERE wallet = ? AND "
        "status_query IN ('OPEN', 'CLOSED')) WHERE rn = 1", [wallet])


def count_check(storage: Storage, wallet: str, window: tuple[int, int] | None = None) -> dict[str, Any]:
    stats = latest_user_stats(storage, wallet)
    atp = stats.get("all_time_pnl") or {}
    official = atp.get("trade_count")
    cutoff = atp.get("timestamp")
    out: dict[str, Any] = {"official_trade_count": official, "official_markets": stats.get("trades"),
                           "official_cutoff_ts": cutoff}
    r = storage.rows("SELECT COUNT(*), COUNT(*) FILTER (WHERE source = 'chain'), "
                     "COUNT(DISTINCT CASE WHEN NOT is_combo THEN condition_id END) FROM fact_trades "
                     "WHERE query_wallet = ?", [wallet])[0]
    out.update(stored_fills=int(r[0]), chain_fills=int(r[1]), api_fills=int(r[0]) - int(r[1]), markets=int(r[2]))
    feeds = {f["feed"]: f for f in storage.dicts("SELECT * FROM feed_state WHERE wallet = ?", [wallet])}
    out["feed_rows"] = {k: {"returned": int(v["rows_returned"] or 0), "stored": int(v["rows_stored"] or 0),
                            "status": v["status"], "covered_from": v["covered_from"], "covered_to": v["covered_to"]}
                        for k, v in feeds.items()}
    n_act = storage.count("api_activity", "wallet = ? AND type = 'TRADE'", [wallet])
    n_all = storage.count("api_trades", "wallet = ? AND variant = 'all'", [wallet])
    out["activity_trade_rows"], out["trades_rows"] = n_act, n_all
    out["feeds_agree"] = n_act == n_all
    out["feeds_complete"] = bool(feeds) and all(v["status"] == "complete" for v in feeds.values())
    if window is not None:
        out["result"] = "window"
        return out
    if official is None:
        out["result"] = "no_official"
        return out
    at_cutoff = int(storage.one("SELECT COUNT(*) FROM fact_trades WHERE query_wallet = ? AND ts <= ?",
                                [wallet, int(cutoff)]) if cutoff else r[0])
    out["stored_fills_at_cutoff"] = at_cutoff
    out["diff_vs_official"] = at_cutoff - int(official)
    out["result"] = "equal" if at_cutoff == int(official) else ("more" if at_cutoff > int(official) else "less")
    end = feeds_end(storage, wallet)
    out["feeds_end_ts"] = end
    if out["result"] == "less" and cutoff and end is not None and int(cutoff) > end:
        # 官方统计的截止时刻比数据流的截止时刻还晚：多出来的可能就是这几分钟里的成交，不能据此说我方少
        out["result"] = "pending"
        out["note"] = "官方统计截止于数据流的截止时刻之后，笔数暂时无法比较（钱包仍在交易）"
    return out


def share_check(storage: Storage, cfg: Config, wallet: str, window: tuple[int, int] | None = None) -> dict[str, Any]:
    tol = dec(cfg.get("pnl.share_check_tolerance", "0.001"))
    ours = {r[0]: r for r in storage.rows(
        "SELECT token_id, bought_shares + split_shares, transfer_in_shares + transfer_out_shares, condition_id, slug, "
        "flags FROM pnl_decomposition WHERE wallet = ?", [wallet])}
    last_fill = {r[0]: r[1] for r in storage.rows(
        "SELECT token_id, MAX(ts) FROM fact_trades WHERE query_wallet = ? GROUP BY 1", [wallet])}
    off = official_positions(storage, wallet)
    end = feeds_end(storage, wallet)
    gaps = {r[0] for r in storage.rows("SELECT token_id FROM api_gaps WHERE wallet = ?", [wallet])}
    out: dict[str, Any] = {"tokens_official": len(off), "tokens_ours": len(ours), "compared": 0, "ok": 0,
                           "in_api_gap": 0,
                           "official_smaller": [], "ours_smaller": [], "stale": 0, "with_transfers": [],
                           "skipped_combo": 0, "only_official": [], "tolerance": str(tol)}
    seen = set()
    for p in off:
        tok = p["token_id"]
        seen.add(tok)
        if window is not None:
            fe = p.get("first_entry_at")
            if fe is None or not (window[0] <= int(fe) <= window[1]):
                continue
        # 这一行在数据流截止之后还有变动（钱包仍在交易）：官方这一行已经包含我方还没取的成交，不比
        if end is not None and max(int(p.get("last_event_at") or 0), int(p.get("first_entry_at") or 0)
                                   if ours.get(tok) is None else 0) > end:
            out["stale"] += 1
            continue
        if tok in gaps:
            out["in_api_gap"] += 1
            continue
        mine = ours.get(tok)
        if mine is None:
            if (p.get("total_size") or D0) > tol:
                out["only_official"].append({"token_id": tok, "slug": p.get("slug"),
                                             "official": str(p.get("total_size"))})
            continue
        if p.get("last_event_at") is not None and last_fill.get(tok) and last_fill[tok] > int(p["last_event_at"]):
            out["stale"] += 1          # 成交晚于这一行的 last_event_at：官方这一行还没更新，不比
            continue
        out["compared"] += 1
        diff = (mine[1] or D0) - (p.get("total_size") or D0)
        item = {"token_id": tok, "slug": p.get("slug") or mine[4], "condition_id": p.get("condition_id"),
                "ours": str(mine[1]), "official": str(p.get("total_size")), "diff": str(diff)}
        if (mine[2] or D0) != 0:
            out["with_transfers"].append(item)
        elif abs(diff) <= tol:
            out["ok"] += 1
        elif diff > 0:
            out["official_smaller"].append(item)      # 官方记录偏小，不是漏数据
        else:
            out["ours_smaller"].append(item)          # 我方买入份额少于官方：缺少买入或拆分
    for tok, mine in ours.items():
        if tok not in seen and "combo" in (mine[5] or ""):
            out["skipped_combo"] += 1
    out["passed"] = not out["ours_smaller"] and not out["only_official"]
    return out


def locate_by_date(storage: Storage, wallet: str, block_time=None) -> dict[str, Any]:
    """用每日累计 trade_count 找出我方笔数开始落后的那一天。block_time(区块号)->时间：每个点实际只统计到
    它的 source_block（可能比名义上的 00:00 早将近 1 小时）；不提供时按名义时间比较。"""
    pts = storage.dicts("SELECT ts, source_block, trade_count FROM api_user_pnl WHERE wallet = ? AND "
                        "trade_count IS NOT NULL ORDER BY ts", [wallet])
    first_gap, prev_diff, checked = None, 0, 0
    for p in pts:
        cut = p["ts"]
        if block_time is not None and p.get("source_block"):
            try:
                cut = block_time(int(p["source_block"])) or cut
            except Exception:  # noqa: BLE001 - 取不到区块时间就按名义时间
                cut = p["ts"]
        mine = int(storage.one("SELECT COUNT(*) FROM fact_trades WHERE query_wallet = ? AND ts <= ?",
                               [wallet, int(cut)]) or 0)
        diff = mine - int(p["trade_count"])
        checked += 1
        if diff < prev_diff and first_gap is None:
            first_gap = {"point_date": day(p["ts"]), "missing_before": day(p["ts"] - 86400), "cutoff_ts": int(cut),
                         "ours": mine, "official": int(p["trade_count"]), "diff": diff}
        prev_diff = min(prev_diff, diff)
    return {"points": len(pts), "checked": checked, "first_gap": first_gap}


def integrity(storage: Storage, cfg: Config, wallet: str, window: tuple[int, int] | None = None,
              pairing: dict | None = None, cash: dict | None = None, block_time=None) -> dict[str, Any]:
    """汇总完整性结论。status：complete / official_undercount / incomplete / window / no_official / api_gap。"""
    cnt = count_check(storage, wallet, window)
    shr = share_check(storage, cfg, wallet, window)
    out: dict[str, Any] = {"wallet": wallet, "window": list(window) if window else None, "counts": cnt,
                           "shares": shr, "pairing": pairing or {}, "cash_check": cash or {"status": "not_run"}}
    problems: list[str] = []
    unpaired = int((pairing or {}).get("unpaired_activity") or 0) + int((pairing or {}).get("unpaired_trades") or 0)
    if unpaired:
        problems.append(f"两个成交接口有 {unpaired} 笔配不上")
    if not cnt.get("feeds_complete"):
        problems.append("有数据流没有拉取完成")
    if shr["ours_smaller"]:
        problems.append(f"{len(shr['ours_smaller'])} 个代币的买入份额少于官方（缺少买入或拆分）")
    if shr["only_official"]:
        problems.append(f"{len(shr['only_official'])} 个官方有记录的代币在我方没有成交")
    gaps = storage.count("api_gaps", "wallet = ?", [wallet])
    out["api_gaps"] = gaps
    cash_status = (cash or {}).get("status")
    n_unknown_fee = storage.count("fact_trades", "query_wallet = ? AND fee_basis = 'unknown'", [wallet])
    out["fee_unknown_fills"] = n_unknown_fee
    if n_unknown_fee:
        # 旧合约上其他类别的吃单卖出：手续费两个接口都不显示，要以链上回执为准；没确定之前盈亏会偏高
        problems.append(f"{n_unknown_fee} 笔成交的手续费还没有用链上回执确定（先执行 verify-chain）")
    n_conv = storage.count("anomalies_full", "wallet = ? AND kind = 'conversion_unresolved'", [wallet])
    if n_conv:
        problems.append(f"{n_conv} 笔转换（CONVERSION）还没有用链上回执入账（先执行 verify-chain）")
    if window is not None:
        status = "incomplete" if problems else "window"
    elif cnt["result"] == "no_official":
        status = "incomplete" if problems else "no_official"
    elif cnt["result"] == "less":
        problems.append(f"成交笔数比官方少 {-cnt['diff_vs_official']} 笔")
        out["locate"] = locate_by_date(storage, wallet, block_time)
        status = "incomplete"
    elif problems:
        status = "incomplete"
    elif cnt["result"] == "more":
        # 多于官方：没有哪个代币是官方比我方大，并且现金余额核对是 passed 或 explained，才记为“官方少计”
        if cash_status in ("passed", "explained"):
            status = "official_undercount"
        elif cash_status in ("failed", "unavailable"):
            problems.append("成交笔数多于官方，且现金余额核对没有通过")
            status = "incomplete"
        else:
            problems.append("成交笔数多于官方：现金余额核对通过之前不能确认是官方少计")
            status = "pending_cash_check"
    else:
        status = "complete"
    if cash_status == "failed":
        problems.append("现金余额核对有无法归类的差额")
        status = "incomplete"
    if gaps and not unpaired and cash_status in ("api_gap", "passed", "explained") and \
            status in ("incomplete", "complete", "official_undercount") and not n_unknown_fee and not n_conv and \
            not shr["ours_smaller"] and not shr["only_official"] and cnt.get("feeds_complete"):
        status = "api_gap"          # 缺的部分已全部定位到市场：照常计算和对账，但所有输出都写明缺了什么
    out["status"], out["status_text"], out["problems"] = status, STATUS_TEXT[status], problems
    out["complete"] = status in ("complete", "official_undercount", "window", "no_official")
    return out


def integrity_markdown(rep: dict[str, Any], manifest_hint: str = "") -> str:
    c, s, cash = rep["counts"], rep["shares"], rep.get("cash_check") or {}
    cov = c.get("feed_rows", {})
    lines = [f"# 数据完整性报告", "", f"- 钱包：`{rep['wallet']}`",
             f"- 结论：**{rep['status_text']}**" + ("（" + "；".join(rep["problems"]) + "）" if rep["problems"] else ""),
             f"- 范围：{'仅时间窗口 ' + iso(rep['window'][0]) + ' 至 ' + iso(rep['window'][1]) + '（UTC）' if rep['window'] else '全部历史'}",
             "", "## 覆盖起止与行数", "", "| 数据流 | 状态 | 覆盖起（UTC） | 覆盖止（UTC） | 接口返回行数 | 入库行数 |", "|---|---|---|---|---|---|"]
    for name, v in sorted(cov.items()):
        start = "最早" if (v["covered_from"] or 0) <= 1 else iso(v["covered_from"])
        lines.append(f"| {name} | {v['status']} | {start} | {iso(v['covered_to'])} | {v['returned']:,} | {v['stored']:,} |")
    lines += ["", "## 笔数", "",
              f"- 入库成交 {c['stored_fills']:,} 笔（接口 {c['api_fills']:,} + 链上补回 {c['chain_fills']:,}），市场 {c['markets']:,} 个",
              f"- activity 的 TRADE 行 {c['activity_trade_rows']:,}，trades 行 {c['trades_rows']:,}，两个接口"
              f"{'一致' if c['feeds_agree'] else '**不一致**'}"]
    if c.get("official_trade_count") is not None:
        lines.append(f"- 官方笔数 {int(c['official_trade_count']):,}（统计截止 {iso(c.get('official_cutoff_ts'))} UTC），"
                     f"官方市场数 {c.get('official_markets')}；截止时刻我方 {c.get('stored_fills_at_cutoff', c['stored_fills']):,} 笔，"
                     f"差 {c.get('diff_vs_official', 0):+d}")
    if rep.get("locate", {}).get("first_gap"):
        g = rep["locate"]["first_gap"]
        lines.append(f"- 缺口定位：{g['point_date']} 的累计笔数开始落后（我方 {g['ours']:,}，官方 {g['official']:,}），缺的成交在 {g['missing_before']}")
    lines += ["", "## 份额核对（买入 + 拆分 对 官方 total_size）", "",
              f"- 比较 {s['compared']:,} 个代币，容差 {s['tolerance']}：一致 {s['ok']:,}；官方偏小 {len(s['official_smaller'])}；"
              f"我方偏小 {len(s['ours_smaller'])}；官方有而我方没有 {len(s['only_official'])}；"
              f"有转入或转换（单独列出）{len(s['with_transfers'])}；官方行未更新而跳过 {s['stale']}"]
    for label, key in (("我方偏小（缺少买入或拆分）", "ours_smaller"), ("官方偏小（不是漏数据）", "official_smaller"),
                       ("官方有而我方没有", "only_official")):
        if s[key]:
            lines += ["", f"{label}：", "", "| 市场 | 代币 | 我方 | 官方 | 差 |", "|---|---|---|---|---|"]
            for it in s[key][:30]:
                lines.append(f"| {it.get('slug') or ''} | {it['token_id'][:12]}… | {it.get('ours', '')} | {it['official']} | {it.get('diff', '')} |")
    lines += ["", "## 现金余额核对", "", f"- 结果：`{cash.get('status', 'not_run')}`"]
    if cash.get("points") is not None:
        lines.append(f"- 核对了 {cash.get('points')} 个时间点，最大差额 {cash.get('max_abs_diff', '0')} USDC，节点请求 {cash.get('rpc_requests', 0)} 次")
    for f in cash.get("findings") or []:
        lines.append(f"  - {f.get('category')}：{f.get('amount')} USDC，{iso(f.get('ts'))} UTC，交易 `{f.get('tx_hash')}`，{f.get('note', '')}")
    dup = rep.get("duplicates")
    lines += ["", "## 缺口、重复与异常", ""]
    for a in rep.get("anomaly_counts") or []:
        lines.append(f"- {a[0]}（{a[1]}）：{a[2]} 条")
    if not rep.get("anomaly_counts"):
        lines.append("- 没有异常记录")
    if manifest_hint:
        lines += ["", f"运行清单：{manifest_hint}"]
    return "\n".join(lines) + "\n"

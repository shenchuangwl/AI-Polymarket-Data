"""把核对结果写成文件：完整性报告、质检报告、对账表、异常清单。这些都是程序输出，留在本地数据目录里。"""

from __future__ import annotations

import csv
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

from pm_data.clean import iso
from pm_data.dq import integrity_markdown
from pm_data.reconcile import reconcile_markdown
from pm_data.storage import Storage


def reports_dir(storage: Storage, wallet: str) -> Path:
    d = storage.root / "reports" / wallet
    d.mkdir(parents=True, exist_ok=True)
    return d


def _jsonable(v: Any) -> Any:
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, set):
        return sorted(v)
    return str(v)


def write_json(path: Path, doc: Any) -> Path:
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2, default=_jsonable), encoding="utf-8")
    return path


def copy_csv(storage: Storage, sql: str, params: list, path: Path, quoted: tuple[str, ...] = ()) -> int:
    n = int(storage.one(f"SELECT COUNT(*) FROM ({sql})", params) or 0)
    fq = f", FORCE_QUOTE ({', '.join(quoted)})" if quoted else ""
    target = str(path).replace("'", "''")
    storage.execute(f"COPY ({sql}) TO '{target}' (FORMAT CSV, HEADER{fq})", params)
    return n


def write_integrity(storage: Storage, wallet: str, rep: dict[str, Any], manifest: str = "") -> Path:
    rep = dict(rep)
    rep["anomaly_counts"] = storage.rows("SELECT kind, severity, COUNT(*) FROM anomalies_full WHERE wallet = ? "
                                         "GROUP BY ALL ORDER BY 1", [wallet])
    d = reports_dir(storage, wallet)
    write_json(d / "data_integrity_report.json", rep)
    path = d / "data_integrity_report.md"
    path.write_text(integrity_markdown(rep, manifest), encoding="utf-8")
    copy_csv(storage, "SELECT * FROM anomalies_full WHERE wallet = ? ORDER BY ts", [wallet],
             d / "anomalies_full.csv", ("token_id", "condition_id", "tx_hash"))
    return path


def write_qc(storage: Storage, wallet: str, summary: dict[str, Any], window_only: bool = False,
             incomplete: list[str] | None = None) -> Path:
    """stage_c_qc_report.md：账本的自检结果和盈亏分解。window_only 或数据不完整时不给出盈亏。"""
    d = reports_dir(storage, wallet)
    checks = summary.get("self_checks") or {}
    names = {"identity": "现金流恒等式（总盈亏 = 非外部现金流合计 + 剩余持仓估值）", "no_negative_positions": "持仓不为负",
             "fifo_equals_avg": "FIFO 与平均成本的总盈亏一致", "series_matches_total": "每日序列末值等于总额"}
    lines = ["# 阶段 C 质检报告", "", f"- 钱包：`{wallet}`",
             f"- 自检：**{'全部通过' if summary.get('self_check_passed') else '有未通过的项目'}**", ""]
    for k, label in names.items():
        lines.append(f"  - {label}：{'通过' if checks.get(k) else '**未通过**'}")
    lines += ["", f"- 成交 {summary.get('fills'):,} 笔（吃单 {summary.get('taker_fills'):,}，挂单 {summary.get('maker_fills'):,}，"
              f"链上补回 {summary.get('chain_fills'):,}），市场 {summary.get('markets'):,} 个，"
              f"时间 {iso(summary.get('first_fill_ts'))} 至 {iso(summary.get('last_fill_ts'))}（UTC）",
              f"- 赎回 {summary.get('redeems')} 次，转换 {summary.get('conversions')} 次，无法识别的事件 {summary.get('unknown_events')} 个，"
              f"推断的拆分 {summary.get('inferred_splits')} 处，取不到价格的持仓 {summary.get('price_missing_positions')} 个，"
              f"手续费来源未知的成交 {summary.get('fee_unknown_fills')} 笔"]
    summary = {**summary, "data_incomplete": incomplete is not None, "incomplete_reasons": incomplete or []}
    if incomplete is not None:
        lines += ["", "**数据不完整**：" + "；".join(incomplete or ["见完整性报告"]) + "。不给出盈亏；"
                  "先执行 verify-chain 找出并补回缺的部分。", ""]
    elif window_only:
        lines += ["", "**仅时间窗口**：窗口之前取得的份额不在账本里，所以不给出全历史盈亏，下面的数字只说明窗口内的现金流。", ""]
    else:
        lines += ["", "## 盈亏分解（USDC）", "", "| 项目 | FIFO | 平均成本 |", "|---|---|---|",
                  f"| 已实现 | {summary.get('realized_fifo')} | {summary.get('realized_avg')} |",
                  f"| 已结算未赎回（按结算结果估值） | {summary.get('settled_unredeemed_fifo')} | {summary.get('settled_unredeemed_avg')} |",
                  f"| 未实现（未结算持仓按市价） | {summary.get('unrealized_fifo')} | {summary.get('unrealized_avg')} |",
                  f"| **成交盈亏合计** | **{summary.get('total_pnl_fifo')}** | **{summary.get('total_pnl_avg')}** |",
                  f"| 组合投注（单独列出） | {summary.get('combo_pnl_fifo')} | {summary.get('combo_pnl_avg')} |", ""]
    lines += [f"- 手续费合计 {summary.get('fees_usdc')}（已体现在成交的实际收付里，单独列示，不再扣第二次）",
              f"- 返佣、奖励和收益 {summary.get('income')}；第三方应用佣金 {summary.get('commission')}",
              f"- 充值 {summary.get('deposits')}，提现 {summary.get('withdrawals')}，接口未列出的转入 "
              f"{summary.get('transfers_in')}、转出 {summary.get('transfers_out')}（资金进出，不算盈亏）",
              f"- 恒等式差额 {summary.get('identity_diff')}；剩余持仓估值 {summary.get('holdings_value')}"]
    hp = storage.rows("SELECT bucket, lots, qty, pnl_fifo FROM holding_period_breakdown WHERE wallet = ? "
                      "ORDER BY CASE bucket WHEN '<1m' THEN 0 WHEN '1-5m' THEN 1 WHEN '5-15m' THEN 2 WHEN '15-60m' "
                      "THEN 3 WHEN '1-24h' THEN 4 ELSE 5 END", [wallet])
    if hp:
        lines += ["", "## 持仓周期分解", "", "| 持有时间 | 批次数 | 份额 | 盈亏（FIFO） |", "|---|---|---|---|"]
        lines += [f"| {r[0]} | {r[1]:,} | {r[2]} | {r[3]} |" for r in hp]
    path = d / "stage_c_qc_report.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    write_json(d / "wallet_summary.json", summary)
    return path


def write_recon(storage: Storage, wallet: str, rep: dict[str, Any]) -> Path:
    d = reports_dir(storage, wallet)
    copy_csv(storage, "SELECT condition_id AS market, slug, event_slug, ours_usdc, official_usdc, diff_usdc, reason, "
                      "detail, in_scope FROM reconciliation WHERE wallet = ? ORDER BY ABS(diff_usdc) DESC",
             [wallet], d / "reconciliation.csv", ("market",))
    with open(d / "recon_summary.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["wallet", "verdict", "scope", "markets", "share_le_1", "share_le_5", "ours_total",
                    "official_total", "diff_total", "error_pct", "max_abs_diff"])
        for scope in ("all", "in_scope"):
            m = rep[scope]
            w.writerow([wallet, rep["verdict"], scope, m["markets"], f"{m['share_le_1']:.6f}",
                        f"{m['share_le_5']:.6f}", m["ours_total"], m["official_total"], m["diff_total"],
                        "" if m["error_pct"] is None else f"{m['error_pct']:.4f}", m["max_abs_diff"]])
    write_json(d / "reconcile.json", rep)
    path = d / "reconcile_summary.md"
    path.write_text(reconcile_markdown(rep), encoding="utf-8")
    return path

"""pm-data 命令行：Polymarket 钱包数据的获取、校验、对账和筛选（只读，不交易）。

退出码：0 成功；1 运行错误；2 参数错误；3 接口不可用；4 数据质量或对账未达标。
数据没拿全时，后续命令明确提示“数据不完整”，不给出盈亏，退出码为 4。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from pm_data import __version__
from pm_data.clean import D0, dec, fmt_usd, is_combo, iso, norm_wallet, short
from pm_data.config import Config, load_config
from pm_data.http import ApiClient, DiskSpaceError, HttpError, PaginationError, RawArchive, ensure_free_space
from pm_data.log import get_logger, log_event, redact, setup_logging
from pm_data.progress import PROGRESS

log = get_logger("cli")

EXIT_OK, EXIT_ERROR, EXIT_USAGE, EXIT_UNAVAILABLE, EXIT_QUALITY = 0, 1, 2, 3, 4


class UsageError(Exception):
    pass


class App:
    """一次命令的上下文：配置、存储、HTTP 客户端和各采集器。"""

    def __init__(self, args: argparse.Namespace, need_storage: bool = True):
        self.cfg: Config = load_config(args.config, data_dir=args.data_dir)
        self.args = args
        self.run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        setup_logging(self.cfg.data_dir / "logs", level="WARNING" if args.quiet else "INFO")
        self.storage = None
        archive = None
        fetch_log = None
        if need_storage:
            from pm_data.storage import DuckFetchLog, Storage
            self.storage = Storage(self.cfg)
            if self.cfg.get("storage.raw_archive", True):
                archive = RawArchive(self.storage.raw_dir, float(self.cfg.get("storage.min_free_gb", 0) or 0))
            fetch_log = DuckFetchLog(self.storage)
        self.client = ApiClient(self.cfg, archive=archive, fetch_log=fetch_log)
        self._data = self._gamma = self._chain = self._clob = None

    @property
    def data(self):
        if self._data is None:
            from pm_data.collectors.data_api import DataApiCollector
            self._data = DataApiCollector(self.cfg, self.client, self.storage, self.run_id)
        return self._data

    @property
    def gamma(self):
        if self._gamma is None:
            from pm_data.collectors.gamma import GammaCollector
            self._gamma = GammaCollector(self.cfg, self.client, self.storage)
        return self._gamma

    @property
    def chain(self):
        if self._chain is None:
            from pm_data.collectors.chain import ChainCollector
            self._chain = ChainCollector(self.cfg, self.client, self.storage)
        return self._chain

    @property
    def clob(self):
        if self._clob is None:
            from pm_data.collectors.clob import ClobCollector
            self._clob = ClobCollector(self.cfg, self.client)
        return self._clob

    def close(self) -> None:
        self.client.close()
        if self.storage is not None:
            self.storage.close()


def say(msg: str = "") -> None:
    print(redact(msg), flush=True)


def rel(path: Any) -> str:
    """当前目录下的路径显示成相对路径（输出更短，也不带出本机的目录结构）。"""
    try:
        return os.path.relpath(str(path)) if Path(str(path)).resolve().is_relative_to(Path.cwd().resolve()) \
            else str(path)
    except (OSError, ValueError):
        return str(path)


# ============================================================================ 各步骤
def wallet_window(app: App, wallet: str) -> tuple[int, int] | None:
    """这个钱包已拉取的范围：从最早开始就返回 None（全历史），否则返回 (起, 止)。"""
    rows = app.storage.rows("SELECT MAX(covered_from), MIN(covered_to) FROM feed_state WHERE wallet = ?", [wallet])
    if not rows or rows[0][0] is None:
        return None
    start, end = int(rows[0][0]), int(rows[0][1])
    return None if start <= 1 else (start, end)


def fetch_run_id(app: App, wallet: str) -> str:
    """上一次拉取被中断时沿用它的编号：持仓等没有时间戳的接口靠它从失败那一页的游标继续。"""
    rows = app.storage.rows("SELECT run_id FROM wallet_runs WHERE wallet = ? AND command = 'fetch' AND "
                            "status = 'running' ORDER BY started_at_utc DESC LIMIT 1", [wallet])
    return rows[0][0] if rows else app.run_id


def do_fetch(app: App, wallet: str, since: str = "all", mode: str = "resume", end: int | None = None) -> dict:
    from pm_data.storage import utcnow_naive
    rid = fetch_run_id(app, wallet)
    resumed = rid != app.run_id
    if app.client.archive is not None:          # 原始响应按钱包分目录存放，验收完可以单独删掉
        app.client.archive.root = app.storage.raw_dir / wallet
    app.data.run_id = rid
    if not resumed:
        app.storage.insert_rows("wallet_runs", [{"run_id": rid, "wallet": wallet, "command": "fetch",
                                                 "args_json": {"since": since, "mode": mode}, "since": str(since),
                                                 "started_at_utc": utcnow_naive(), "status": "running"}])
    counts = {"pages": 0, "rows": 0}

    def on_page(feed: str, n: int) -> None:
        counts["pages"] += 1
        counts["rows"] += n

    t0 = time.time()
    out = app.data.fetch_wallet(wallet, since, mode, end=end, progress=on_page)
    app.storage.execute("UPDATE wallet_runs SET status = 'complete', finished_at_utc = ?, window_start = ?, "
                        "window_end = ? WHERE run_id = ? AND wallet = ? AND command = 'fetch'",
                        [utcnow_naive(), out["since_ts"], out["end_ts"], rid, wallet])
    out["seconds"] = round(time.time() - t0, 1)
    out["resumed"] = resumed
    feeds = out["feeds"]
    say(f"拉取完成 {short(wallet)}：" + "；".join(
        f"{name} 返回 {r.rows_returned:,} 行、新增 {r.rows_stored:,} 行" for name, r in sorted(feeds.items()))
        + f"；持仓 OPEN {out['positions_open']:,}、CLOSED {out['positions_closed']:,}；用时 {out['seconds']} 秒"
        + ("（接着上次中断的位置继续）" if resumed else ""))
    c = out["counts"]
    say(f"  已入库：activity {c['activity']['rows']:,} 行，trades {c['trades_all']['rows']:,} 行"
        f"（其中吃单 {c['trades_taker']['rows']:,} 行）")
    return out


def needed_conditions(app: App, wallet: str) -> list[str]:
    """要补全元数据的条件编号。组合投注和 CONVERSION 行里的事件编号本来就查不到，不算。"""
    rows = app.storage.rows(
        "SELECT DISTINCT condition_id, slug FROM api_trades WHERE wallet = ? UNION SELECT DISTINCT condition_id, "
        "slug FROM api_activity WHERE wallet = ? AND type IN ('TRADE', 'SPLIT', 'MERGE', 'REDEEM')",
        [wallet, wallet])
    return sorted({c for c, slug in rows if c and not is_combo(c, slug) and len(c) == 66})


def do_markets(app: App, wallet: str) -> dict:
    res = app.gamma.markets_by_conditions(needed_conditions(app, wallet))
    say(f"市场元数据 {short(wallet)}：需要 {res['requested']:,} 个，本次取回 {res['fetched']:,} 个，"
        f"已有 {res['cached']:,} 个，缺 {len(res['missing'])} 个")
    if res["missing"]:
        say("  缺少元数据的市场（不能当作收费市场去套公式）：" + ", ".join(res["missing"][:5])
            + (" …" if len(res["missing"]) > 5 else ""))
    return res


def make_mark_fn(app: App):
    """未结算持仓的第二、三层取价：CLOB 盘口中间价或最近成交价 -> 历史价格。都取不到返回 (None, 'none')。"""
    from pm_data.collectors.price_history import last_price_before
    from pm_data.incremental import now_unix

    def mark(token_id: str):
        try:
            price, src = app.clob.mark(token_id)
            if price is not None:
                return price, src
            price, _ = last_price_before(app.data, token_id, now_unix())
            if price is not None:
                return price, "data_api_prices_history"
        except HttpError:
            pass
        return None, "none"

    return mark


def do_build(app: App, wallet: str, online: bool = True, pairing_only: bool = False) -> dict:
    """生成阶段 B 和阶段 C 的表，并做完整性检查（笔数、份额）。返回 {'pairing', 'summary', 'integrity'}。"""
    from pm_data import dq, report
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades
    window = wallet_window(app, wallet)
    pairing = build_fact_trades(app.storage, app.cfg, wallet, app.run_id, __version__)
    summary = build_ledger(app.storage, app.cfg, wallet, app.run_id, make_mark_fn(app) if online else None,
                           window_only=window is not None)
    cash = load_json(report.reports_dir(app.storage, wallet) / "cash_check.json")
    if cash and cash.get("ledger_fingerprint") != ledger_fingerprint(app, wallet):
        # 账本在那次核对之后变了（补回了数据或重新计算）：旧结论不再适用，要重做
        cash = {"status": "not_run", "note": "账本已变化，上一次现金余额核对的结论不再适用"}
    integ = dq.integrity(app.storage, app.cfg, wallet, window, pairing, cash,
                         block_time=app.chain.block_timestamp if online else None)
    report.write_integrity(app.storage, wallet, integ)
    report.write_qc(app.storage, wallet, summary, window_only=window is not None,
                    incomplete=None if usable(integ) else integ["problems"])
    return {"pairing": pairing, "summary": summary, "integrity": integ, "window": window}


def usable(integ: dict) -> bool:
    """这份数据能不能给出盈亏：完整，或者缺的部分已全部定位到市场（api_gap）。"""
    return bool(integ.get("complete")) or integ.get("status") == "api_gap"


def ledger_fingerprint(app: App, wallet: str) -> str:
    """账本的指纹（行数和现金合计）：用来判断一次现金余额核对的结论是否还适用于当前账本。"""
    r = app.storage.rows("SELECT COUNT(*), COALESCE(SUM(cash_delta), 0) FROM ledger_full WHERE wallet = ?", [wallet])
    return f"{r[0][0]}:{r[0][1]}"


def load_json(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def print_build(wallet: str, res: dict) -> None:
    s, integ = res["summary"], res["integrity"]
    say(f"构建完成 {short(wallet)}：成交 {s['fills']:,} 笔（吃单 {s['taker_fills']:,}、挂单 {s['maker_fills']:,}、"
        f"链上补回 {s['chain_fills']:,}），市场 {s['markets']:,} 个，手续费 {fmt_usd(s['fees_usdc'], 6)}")
    say(f"  完整性：{integ['status_text']}" + ("（" + "；".join(integ["problems"]) + "）" if integ["problems"] else ""))
    c = integ["counts"]
    if c.get("official_trade_count") is not None:
        say(f"  官方笔数 {int(c['official_trade_count']):,}，官方市场数 {c.get('official_markets')}")
    if res["window"]:
        say(f"  仅时间窗口 {iso(res['window'][0])} 至 {iso(res['window'][1])}（UTC）：不给出全历史盈亏")
    elif not usable(integ):
        say("  数据不完整：不给出盈亏。先执行 verify-chain 找出并补回漏掉的成交。")
    else:
        say(f"  成交盈亏（FIFO）{fmt_usd(s['total_pnl_fifo'])}：已实现 {fmt_usd(s['realized_fifo'])}，"
            f"已结算未赎回 {fmt_usd(s['settled_unredeemed_fifo'])}，未实现 {fmt_usd(s['unrealized_fifo'])}；"
            f"返佣奖励 {fmt_usd(s['income'])}；自检{'通过' if s['self_check_passed'] else '未通过'}")


def do_verify(app: App, wallet: str, sample: int | None = None, seed: int | None = None,
              skip_gaps: bool = False, gaps: list | None = None) -> dict:
    """先补已知空洞并做现金余额核对（找到漏掉的成交就补回并重新 build），再抽样与链上回执核对。"""
    from pm_data import report
    from pm_data.verify_chain import ChainVerifier
    v = ChainVerifier(app.cfg, app.storage, app.chain, wallet, app.run_id)
    window = wallet_window(app, wallet)
    out: dict[str, Any] = {"wallet": wallet}
    out["gaps"] = {"checked": [], "recovered": 0} if skip_gaps else v.fill_known_gaps(gaps)
    out["fee_fix"] = v.resolve_unknown_fees()
    out["conversions"] = v.resolve_conversions(app.gamma.event_by_slug)
    if out["gaps"]["recovered"] or out["fee_fix"]["resolved"] or out["conversions"]["resolved"]:
        if out["gaps"]["recovered"]:
            say(f"  从链上补回已知空洞里的成交 {out['gaps']['recovered']} 笔，重新构建")
        if out["fee_fix"]["resolved"]:
            say(f"  用回执确定了 {out['fee_fix']['resolved']} 笔成交的手续费，重新构建")
        if out["conversions"]["resolved"]:
            say(f"  用回执入账了 {out['conversions']['resolved']} 笔转换，重新构建")
        do_build(app, wallet)
    cash = v.cash_check(window=window)
    passes = [cash]
    rounds = 0
    while cash.get("recovered_rows") and rounds < 3:       # 补回之后重新构建，再核对一次
        rounds += 1
        do_build(app, wallet)
        v = ChainVerifier(app.cfg, app.storage, app.chain, wallet, app.run_id)
        again = v.cash_check(window=window)
        passes.append(again)
        if not again.get("recovered_rows"):
            first = passes[0]
            if again["status"] == "passed":
                # 第一轮的差额都已归类并入账，再核对没有差额
                cash = {**again, "status": "explained" if first["findings"] else "passed",
                        "findings": [f for p in passes[:-1] for f in p["findings"]],
                        "rpc_requests": sum(p.get("rpc_requests", 0) for p in passes)}
            else:
                cash = {**again, "findings": [f for p in passes for f in p["findings"]]}
            break
        cash = again
    if cash.get("commission_addresses"):
        # 第三方应用的佣金：把接口记成小额提现的那部分也按收款地址归为佣金，然后重新构建
        out["commission_scan"] = v.scan_commission_withdrawals(cash["commission_addresses"])
        if out["commission_scan"].get("commissions"):
            do_build(app, wallet)
    cash["ledger_fingerprint"] = ledger_fingerprint(app, wallet)
    out["cash_check"] = cash
    d = report.reports_dir(app.storage, wallet)
    report.write_json(d / "cash_check.json", cash)
    n = int(sample if sample is not None else app.cfg.get("chain.sample", 60))
    out["sample"] = v.sample_check(n, seed) if n > 0 else None
    report.write_json(d / "chain_sample.json", out["sample"])
    report.write_json(d / "verify_chain.json", out)
    res = do_build_integrity_only(app, wallet, cash)
    if cash["status"] == "api_gap" and res["shares"]["ours_smaller"]:
        # 已经定位、但补不回来的缺口：把市场、代币、缺少的份额记下来，对账时单独列出
        from pm_data.storage import utcnow_naive
        app.storage.execute("DELETE FROM api_gaps WHERE wallet = ?", [wallet])
        app.storage.insert_rows("api_gaps", [
            {"wallet": wallet, "condition_id": it.get("condition_id"), "token_id": it["token_id"],
             "missing_shares": -dec(it["diff"]), "detail": cash.get("note"), "found_at_utc": utcnow_naive()}
            for it in res["shares"]["ours_smaller"]])
        res = do_build_integrity_only(app, wallet, cash)
    out["integrity"] = res
    return out


def do_build_integrity_only(app: App, wallet: str, cash: dict | None) -> dict:
    from pm_data import dq, report
    window = wallet_window(app, wallet)
    pairing = {"unpaired_activity": 0, "unpaired_trades": 0}
    old = load_json(report.reports_dir(app.storage, wallet) / "data_integrity_report.json") or {}
    pairing = old.get("pairing") or pairing
    integ = dq.integrity(app.storage, app.cfg, wallet, window, pairing, cash, block_time=app.chain.block_timestamp)
    report.write_integrity(app.storage, wallet, integ)
    summ = app.storage.rows("SELECT summary_json FROM wallet_summary WHERE wallet = ?", [wallet])
    if summ:
        report.write_qc(app.storage, wallet, json.loads(summ[0][0]), window_only=window is not None,
                        incomplete=None if usable(integ) else integ["problems"])
    return integ


def print_verify(wallet: str, out: dict) -> None:
    cash, smp = out["cash_check"], out.get("sample")
    say(f"链上核对 {short(wallet)}：现金余额核对 {cash['status']}（{cash.get('points', 0)} 个时间点，"
        f"最大差额 {cash.get('max_abs_diff')} USDC，节点请求 {cash.get('rpc_requests', 0)} 次）")
    if cash.get("note"):
        say(f"  {cash['note']}")
    cs = out.get("commission_scan")
    if cs and cs.get("scanned"):
        say(f"  第三方应用佣金：核对了 {cs['scanned']} 条小额提现的收款地址，其中 {cs['commissions']} 条是佣金，"
            f"合计 {cs.get('commission_usdc')} USDC（单独列示，不算提现）")
    elif cs and cs.get("skipped"):
        say(f"  第三方应用佣金：{cs['skipped']}")
    for f in cash.get("findings") or []:
        say(f"  差额 {f.get('amount')} USDC：{f.get('category')}，{iso(f.get('ts'))} UTC，{f.get('note')}，交易 {f.get('tx_hash')}")
    integ = out.get("integrity")
    if integ is not None and not usable(integ):
        say(f"  完整性：{integ['status_text']}（{'；'.join(integ['problems'])}）")
    if smp:
        share = "—" if smp["ok_share"] is None else f"{smp['ok_share']:.1%}"
        say(f"  抽样 {smp['sampled']} 笔（成交 {smp['trade_txs']}、其他 {smp['other_txs']}）：一致 {smp['ok']}（{share}），"
            f"不一致 {len(smp['mismatch'])}，节点失败 {smp['node_failed']}，链上不存在 {smp['missing_onchain']}；"
            f"角色核对 {smp['role_ok']}/{smp['role_checked']}")
        for m in smp["mismatch"][:10]:
            say(f"    不一致 {m['tx_hash']}：{m['detail']}")


def require_complete(app: App, wallet: str) -> dict:
    """后续命令的前提：数据完整（或缺口已全部定位）。否则提示并以退出码 4 结束。"""
    from pm_data import report
    integ = load_json(report.reports_dir(app.storage, wallet) / "data_integrity_report.json")
    if integ is None:
        raise UsageError(f"还没有 {wallet} 的构建结果：先执行 pm-data fetch、markets、build（或直接 pm-data run）")
    return integ


def do_reconcile(app: App, wallet: str, explain_top: int | None = None, online: bool = True,
                 snapshot_dates: list[str] | None = None) -> dict:
    from pm_data import report
    from pm_data.reconcile import reconcile_wallet
    from pm_data.verify_chain import ChainVerifier
    cash = load_json(report.reports_dir(app.storage, wallet) / "cash_check.json") or {}
    explain = None
    if online:
        v = ChainVerifier(app.cfg, app.storage, app.chain, wallet, app.run_id)
        v.tokens_fn = lambda condition: app.data.tokens(condition=condition)
        explain = v.explain_market
    rep = reconcile_wallet(app.storage, app.cfg, wallet, explain, explain_top, cash.get("status"))
    if snapshot_dates:
        rep["snapshots"] = [compare_snapshot(app, wallet, d) for d in snapshot_dates]
    report.write_recon(app.storage, wallet, rep)
    return rep


def compare_snapshot(app: App, wallet: str, date: str) -> dict:
    """某个已结束 UTC 日的收盘持仓：由成交推出的持仓 对 官方快照（0.1 份以下的持仓官方不返回，不参与比较）。"""
    official = {r["token_id"]: r["size"] for r in app.data.positions_snapshot(wallet, date)}
    mine = {r[0]: r[1] for r in app.storage.rows(
        "SELECT token_id, position_size FROM positions_snapshot_daily WHERE wallet = ? AND date_utc = ? AND "
        "position_size >= 0.1", [wallet, date])}
    diffs = []
    for tok in set(official) | set(mine):
        a, b = mine.get(tok, D0), official.get(tok, D0) or D0
        if abs(a - b) > Decimal("0.0001") and (a >= Decimal("0.1") or b >= Decimal("0.1")):
            diffs.append({"token_id": tok, "ours": str(a), "official": str(b)})
    return {"date": date, "official": len(official), "ours": len(mine), "mismatch": len(diffs), "diffs": diffs[:20]}


def print_reconcile(wallet: str, rep: dict) -> None:
    a, t = rep["all"], rep["totals"]
    if abs(dec(a["official_total"], D0)) < 100:
        err = f"相差 {fmt_usd(a['diff_total'])} USDC（官方盈亏绝对值不到 100 USDC，按相差 ≤ 1 USDC 判定）"
    else:
        err = "误差 " + ("—" if a["error_pct"] is None else f"{a['error_pct']:.2f}%")
    say(f"对账 {short(wallet)}：{rep['verdict']}。市场 {a['markets']:,} 个，差额 ≤1 USDC {a['share_le_1']:.2%}、"
        f"≤5 USDC {a['share_le_5']:.2%}，最大差额 {fmt_usd(a['max_abs_diff'])}；"
        f"我方 {fmt_usd(a['ours_total'])}，官方逐市场合计 {fmt_usd(a['official_total'])}，{err}")
    say(f"  user-stats：position_pnl {fmt_usd(t['official_position_pnl'])}（我方 {fmt_usd(t['ours_trading_pnl'])}），"
        f"economic_pnl {fmt_usd(t['official_economic_pnl'])}（我方 {fmt_usd(t['ours_economic_pnl'])}），"
        f"fees_paid {fmt_usd(t['official_fees_paid'])}（我方 {fmt_usd(t['ours_fees'])}）")
    if rep["official_errors"] or rep["api_gap_markets"]:
        s = rep["in_scope"]
        es = "—" if s["error_pct"] is None else f"{s['error_pct']:.2f}%"
        say(f"  单独列出：官方记录有误 {rep['official_errors']} 个市场，接口缺口 {rep['api_gap_markets']} 个市场；"
            f"不计它们时误差 {es}，≤1 USDC {s['share_le_1']:.2%}")
    for w in rep["why_all"]:
        say(f"  未达标：{w}")
    for s in rep.get("snapshots") or []:
        say(f"  收盘持仓 {s['date']}：官方 {s['official']} 个，我方 {s['ours']} 个，不一致 {s['mismatch']} 个")


def do_export(app: App, wallet: str, formats: list[str] | None = None) -> dict:
    from pm_data.export import export_wallet
    out = export_wallet(app.storage, wallet, app.cfg.data_dir / "export" / wallet,
                        formats or list(app.cfg.get("export.formats", ["csv", "parquet"])))
    window = wallet_window(app, wallet)
    scope = Path(out["dir"]) / "SCOPE.txt"
    if window is not None:
        # 只拉了时间窗口：在导出目录里写明范围，免得这些文件被当成全部历史
        scope.write_text(f"仅时间窗口：{iso(window[0])} 至 {iso(window[1])}（UTC）。窗口之前取得的份额不在这些文件里，"
                         f"不能据此计算全历史盈亏。\n", encoding="utf-8")
    elif scope.exists():
        scope.unlink()
    say(f"导出 {short(wallet)} -> {rel(out['dir'])}" + ("（仅时间窗口，见 SCOPE.txt）" if window is not None else ""))
    for name, info in sorted(out["files"].items()):
        say(f"  {name}: {info['rows']:,} 行，{info['bytes']:,} 字节")
    return out


# ============================================================================ 命令
def cmd_doctor(args: argparse.Namespace) -> int:
    """检查各接口、节点、磁盘空间和配置，给出明确结论和退出码。"""
    app = App(args, need_storage=False)
    cfg = app.cfg
    checks: list[tuple[str, bool, str, bool]] = []       # (名称, 是否正常, 说明, 是否必需)

    def probe(name: str, url: str, required: bool = True, **kw) -> None:
        ok, status, err = app.client.probe(url, **kw)
        checks.append((name, ok, f"HTTP {status}" if status else err, required))

    probe("Data API v2", cfg.get("apis.data.base_url") + "/v2/status")
    probe("Gamma", cfg.get("apis.gamma.base_url") + "/markets", params={"limit": 1})
    probe("CLOB", cfg.get("apis.clob.base_url") + "/time", required=False)
    body = {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []}
    rpc_ok = 0
    for i, url in enumerate(cfg.rpc_urls()):
        from pm_data.collectors.chain import host_of
        ok, status, err = app.client.probe(url, method="POST", json_body=body)
        rpc_ok += int(ok)
        checks.append((f"Polygon 节点 {host_of(url)}", ok, f"HTTP {status}" if status else err, False))
    checks.append(("至少一个 Polygon 节点可用", rpc_ok > 0, f"{rpc_ok} 个可用", True))
    try:
        free = ensure_free_space(cfg.data_dir, float(cfg.get("storage.min_free_gb", 0) or 0))
        checks.append(("磁盘空间", True, f"数据目录所在分区剩余 {free:.1f} GB", True))
        disk_ok = True
    except DiskSpaceError as exc:
        checks.append(("磁盘空间", False, str(exc), True))
        disk_ok = False
    try:
        import duckdb  # noqa: F401
        con = duckdb.connect(":memory:")
        con.execute("SELECT 1").fetchall()
        checks.append(("DuckDB", True, f"版本 {duckdb.__version__}", True))
    except Exception as exc:  # noqa: BLE001
        checks.append(("DuckDB", False, str(exc)[:100], True))
    checks.append(("配置", True, f"{'默认配置' if cfg.path is None else rel(cfg.path)}；数据目录 {rel(cfg.data_dir)}",
                   True))
    for key in ("POLYGON_RPC_URL", "ETHERSCAN_API_KEY"):
        checks.append((f"环境变量 {key}", True, "已设置（可选）" if cfg.env(key) else "未设置（可选，不影响必做功能）", False))
    say(f"pm-data {__version__} 自检")
    for name, ok, note, required in checks:
        say(f"  [{'正常' if ok else ('失败' if required else '不可用')}] {name}：{note}")
    app.close()
    net_fail = [c for c in checks if c[3] and not c[1] and c[0] not in ("磁盘空间", "DuckDB")]
    if net_fail:
        say("结论：必需的接口不可用（" + "、".join(c[0] for c in net_fail) + "）。检查网络或代理设置后重试。")
        return EXIT_UNAVAILABLE
    if not disk_ok or any(c[3] and not c[1] for c in checks):
        say("结论：本机环境有问题，见上面的失败项。")
        return EXIT_ERROR
    say("结论：一切正常，可以开始使用。")
    return EXIT_OK


def wallets_arg(values: list[str]) -> list[str]:
    try:
        return [norm_wallet(v) for v in values]
    except ValueError as exc:
        raise UsageError(str(exc)) from exc


def cmd_fetch(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        for w in wallets_arg(args.wallets):
            do_fetch(app, w, args.since, "force" if args.force else "resume")
        return EXIT_OK
    finally:
        app.close()


def cmd_markets(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        missing = 0
        for w in wallets_arg(args.wallets):
            missing += len(do_markets(app, w)["missing"])
        return EXIT_QUALITY if missing else EXIT_OK
    finally:
        app.close()


def cmd_build(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        code = EXIT_OK
        for w in wallets_arg(args.wallets):
            res = do_build(app, w, online=not args.offline)
            print_build(w, res)
            if not usable(res["integrity"]):
                code = EXIT_QUALITY
            elif not res["summary"]["self_check_passed"] and res["window"] is None:
                code = EXIT_QUALITY
        return code
    finally:
        app.close()


def cmd_verify_chain(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        w = wallets_arg([args.wallet])[0]
        require_complete(app, w)
        out = do_verify(app, w, args.sample, args.seed, skip_gaps=args.no_known_gaps)
        print_verify(w, out)
        return verify_exit(out)
    finally:
        app.close()


def verify_exit(out: dict) -> int:
    cash, smp = out["cash_check"], out.get("sample")
    if cash["status"] == "unavailable":
        return EXIT_UNAVAILABLE
    if cash["status"] == "failed":
        return EXIT_QUALITY
    if out.get("integrity") is not None and not usable(out["integrity"]):
        return EXIT_QUALITY
    if smp and smp["checked"] and smp["ok_share"] is not None and smp["ok_share"] < 0.98:
        return EXIT_QUALITY
    if smp and smp["sampled"] and smp["checked"] == 0:
        return EXIT_UNAVAILABLE
    return EXIT_OK


def cmd_reconcile(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        w = wallets_arg([args.wallet])[0]
        integ = require_complete(app, w)
        if integ.get("window"):
            say(f"{short(w)} 只拉取了时间窗口：逐市场对账需要全部历史。用 `pm-data fetch {w} --since all` 拉全量后再对账。")
            return EXIT_QUALITY
        if not usable(integ):
            say(f"数据不完整（{'；'.join(integ.get('problems') or [])}）：不给出盈亏和对账结论。")
            return EXIT_QUALITY
        dates = [d.strip() for d in (args.snapshot_dates or "").split(",") if d.strip()]
        rep = do_reconcile(app, w, args.explain_top, online=not args.offline, snapshot_dates=dates)
        print_reconcile(w, rep)
        return EXIT_OK if rep["passed"] else EXIT_QUALITY
    finally:
        app.close()


def cmd_export(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        w = wallets_arg([args.wallet])[0]
        integ = require_complete(app, w)
        formats = [f.strip() for f in args.format.split(",") if f.strip()] if args.format else None
        if not usable(integ):
            say(f"数据不完整（{'；'.join(integ.get('problems') or [])}）：不导出盈亏文件。"
                f"先执行 pm-data verify-chain {w} 找出并补回缺的部分。")
            return EXIT_QUALITY
        try:
            do_export(app, w, formats)
        except ValueError as exc:
            raise UsageError(str(exc)) from exc
        return EXIT_OK
    finally:
        app.close()


def run_wallet(app: App, wallet: str, since: str, sample: int | None, seed: int | None, formats: list[str] | None,
               explain_top: int | None = None) -> int:
    """fetch -> markets -> build -> verify-chain -> reconcile -> export，并写运行清单。"""
    from pm_data.build.manifest import write_manifest
    say(f"== {wallet} ==")
    f = do_fetch(app, wallet, since)
    m = do_markets(app, wallet)
    res = do_build(app, wallet)
    print_build(wallet, res)
    integ = res["integrity"]
    window = res["window"]
    if not integ["complete"]:
        say("  数据不完整：先执行链上核对，找出并补回漏掉的成交，再重做完整性检查。")
    ver = do_verify(app, wallet, sample, seed)
    print_verify(wallet, ver)
    res = do_build(app, wallet)                    # 链上核对可能补回了成交，也更新了 recon_status
    integ = res["integrity"]
    codes = [EXIT_QUALITY if m["missing"] else EXIT_OK, verify_exit(ver)]
    rec = None
    if window is not None:
        say(f"  仅时间窗口：跳过逐市场对账和全历史盈亏。完整性：{integ['status_text']}")
        codes.append(EXIT_OK if integ["status"] == "window" else EXIT_QUALITY)
    elif not usable(integ):
        say(f"  数据不完整（{'；'.join(integ['problems'])}）：不给出盈亏，不做对账，不导出。")
        codes.append(EXIT_QUALITY)
        bad = [c for c in codes if c != EXIT_OK]
        say(f"  报告目录：{rel(app.cfg.data_dir / 'reports' / wallet)}")
        return EXIT_QUALITY if EXIT_QUALITY in bad else bad[0]
    else:
        if integ["status"] == "api_gap":
            gaps = app.storage.rows("SELECT condition_id, token_id, missing_shares FROM api_gaps WHERE wallet = ?",
                                    [wallet])
            say(f"  有 {len(gaps)} 处已定位但补不回来的缺口（共缺 {sum((g[2] or D0 for g in gaps), D0)} 份），"
                f"涉及的市场在对账时单独列出。")
        print_build(wallet, res)
        rec = do_reconcile(app, wallet, explain_top)
        print_reconcile(wallet, rec)
        codes.append(EXIT_OK if rec["passed"] else EXIT_QUALITY)
        if not res["summary"]["self_check_passed"]:
            say("  账本自检未通过，见 stage_c_qc_report.md")
            codes.append(EXIT_QUALITY)
    exp = do_export(app, wallet, formats)
    path = write_manifest(app.storage, wallet, f"{app.run_id}-{wallet[2:10]}", "run",
                          {"since": since, "sample": sample, "seed": seed, "formats": formats},
                          (f["since_ts"], f["end_ts"]),
                          {"integrity_status": integ["status"], "window_only": window is not None,
                           "reconcile_verdict": rec["verdict"] if rec else None,
                           "cash_check": ver["cash_check"]["status"],
                           "exports": {k: {"rows": v["rows"], "sha256": v["sha256"]} for k, v in exp["files"].items()}})
    say(f"  运行清单：{rel(path)}")
    say(f"  报告目录：{rel(app.cfg.data_dir / 'reports' / wallet)}")
    bad = [c for c in codes if c != EXIT_OK]
    return EXIT_QUALITY if EXIT_QUALITY in bad else (bad[0] if bad else EXIT_OK)


def cmd_run(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        formats = [f.strip() for f in args.format.split(",") if f.strip()] if args.format else None
        codes = [run_wallet(app, w, args.since, args.sample, args.seed, formats, args.explain_top)
                 for w in wallets_arg(args.wallets)]
        bad = [c for c in codes if c != EXIT_OK]
        return EXIT_QUALITY if EXIT_QUALITY in bad else (bad[0] if bad else EXIT_OK)
    finally:
        app.close()


def cmd_screen(args: argparse.Namespace) -> int:
    from pm_data.screening import run_screen
    app = App(args)
    try:
        return run_screen(app, args)
    finally:
        app.close()


def cmd_schedule(args: argparse.Namespace) -> int:
    from pm_data.scheduler import Scheduler
    cfg = load_config(args.config, data_dir=args.data_dir)
    setup_logging(cfg.data_dir / "logs", level="WARNING" if args.quiet else "INFO")
    sch = Scheduler(cfg, args.config, args.data_dir)
    if args.loop:
        say("定时执行已启动（Ctrl+C 结束）")
        try:
            sch.loop()
        except KeyboardInterrupt:
            return EXIT_OK
    results = sch.run_due()
    if not results:
        say("配置里没有任务（schedule.jobs 为空）。")
        return EXIT_OK
    for r in results:
        if r["status"] == "skipped":
            say(f"  {r['job']}：跳过（{r['reason']}）")
        else:
            say(f"  {r['job']}：{'成功' if r['status'] == 'ok' else '失败'}，退出码 {r['exit_code']}，日志 {rel(r['log'])}"
                + ("，已调用告警命令" if r.get("alerted") else ""))
    return EXIT_ERROR if any(r["status"] == "failed" for r in results) else EXIT_OK


# ============================================================================ 参数
class Parser(argparse.ArgumentParser):
    def error(self, message: str):
        self.print_usage(sys.stderr)
        self.exit(EXIT_USAGE, f"参数错误：{message}\n")


def build_parser() -> argparse.ArgumentParser:
    ap = Parser(prog="pm-data", description="Polymarket 钱包数据的获取、校验、对账和筛选工具，只读，不交易。")
    ap.add_argument("--version", action="version", version=f"pm-data {__version__}")
    ap.add_argument("--config", help="覆盖默认配置的 YAML 文件（只写要改的键）")
    ap.add_argument("--data-dir", help="数据目录（默认：当前目录下的 data/，或环境变量 PM_DATA_DIR）")
    ap.add_argument("-q", "--quiet", action="store_true", help="只输出结果，不输出过程日志")
    sub = ap.add_subparsers(dest="cmd", required=True, parser_class=Parser)

    p = sub.add_parser("doctor", help="检查各接口、节点、磁盘空间和配置")
    p.set_defaults(func=cmd_doctor)

    p = sub.add_parser("fetch", help="拉取成交、活动、持仓、官方统计（可中断续传，重复执行只补新增）")
    p.add_argument("wallets", nargs="+", metavar="钱包")
    p.add_argument("--since", default="all", help="all（默认）、90d 这样的时长，或 2026-06-01 这样的日期")
    p.add_argument("--force", action="store_true", help="删掉已入库的成交和活动，整个窗口重新拉取")
    p.set_defaults(func=cmd_fetch)

    p = sub.add_parser("markets", help="从 Gamma 补全市场和代币元数据")
    p.add_argument("wallets", nargs="+", metavar="钱包")
    p.set_defaults(func=cmd_markets)

    p = sub.add_parser("build", help="生成阶段 B（事实表）和阶段 C（账本、盈亏）的表")
    p.add_argument("wallets", nargs="+", metavar="钱包")
    p.add_argument("--offline", action="store_true", help="不联网取未结算持仓的价格")
    p.set_defaults(func=cmd_build)

    p = sub.add_parser("verify-chain", help="现金余额核对、补回漏掉的成交、抽样与链上回执核对")
    p.add_argument("wallet", metavar="钱包")
    p.add_argument("--sample", type=int, default=None, help="抽样笔数（默认 60；0 表示不抽样）")
    p.add_argument("--seed", type=int, default=None, help="抽样的随机种子（给定后可复现）")
    p.add_argument("--no-known-gaps", action="store_true", help="不使用配置里的空洞清单（让现金余额核对自己找）")
    p.set_defaults(func=cmd_verify_chain)

    p = sub.add_parser("reconcile", help="与官方逐市场对账并给出是否达标")
    p.add_argument("wallet", metavar="钱包")
    p.add_argument("--explain-top", type=int, default=None, help="差额最大的几个市场用链上回执判断哪边正确（默认 10）")
    p.add_argument("--snapshot-dates", help="逗号分隔的 UTC 日期：这些天的收盘持仓与官方快照比较")
    p.add_argument("--offline", action="store_true", help="不联网（不做链上重算）")
    p.set_defaults(func=cmd_reconcile)

    p = sub.add_parser("screen", help="阶段 A：筛选盈利钱包")
    p.add_argument("--candidates", help="候选清单：每行一个地址的文本，或带 wallet 列的 CSV（如 wallet_mentions.csv）")
    p.add_argument("--from-markets", type=int, default=0, metavar="N", help="从最近 N 个已结束的短周期市场里取活跃钱包")
    p.add_argument("--leaderboard", action="store_true", help="加入官方 crypto 排行榜（月榜和总榜各取前 100 名）")
    p.add_argument("--preset", default="v2", help="筛选预设：v2（默认）、v1、crypto15m、crypto5m")
    p.add_argument("--timeframe", default=None, help="--from-markets 取哪种周期的市场：5m 或 15m（默认随预设）")
    p.add_argument("--as-of", default=None, help="统计窗口的终点：日期，或 last-trade（该钱包最后一次成交那天的结束）")
    p.add_argument("--window-days", type=int, default=None, help="统计窗口天数（v2 默认 180，不能少于 60）")
    p.add_argument("--max-full", type=int, default=None, help="最多对多少个钱包拉全量（默认见配置）")
    p.add_argument("--keep-raw", action="store_true", help="算完一个钱包后不删它的原始响应")
    p.set_defaults(func=cmd_screen)

    p = sub.add_parser("export", help="导出 trades、transfers、positions、prices、pnl_summary")
    p.add_argument("wallet", metavar="钱包")
    p.add_argument("--format", default=None, help="逗号分隔：csv,json,jsonl,parquet（默认 csv,parquet）")
    p.set_defaults(func=cmd_export)

    p = sub.add_parser("run", help="一条命令：fetch → markets → build → verify-chain → reconcile → export")
    p.add_argument("wallets", nargs="+", metavar="钱包")
    p.add_argument("--since", default="all", help="all（默认）、90d 这样的时长，或日期；不是 all 时只做时间窗口的核对")
    p.add_argument("--sample", type=int, default=None, help="链上抽样笔数（默认 60）")
    p.add_argument("--seed", type=int, default=None, help="抽样的随机种子")
    p.add_argument("--explain-top", type=int, default=None)
    p.add_argument("--format", default=None, help="导出格式，逗号分隔（默认 csv,parquet）")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("schedule", help="按配置定时执行")
    g = p.add_mutually_exclusive_group()
    g.add_argument("--once", action="store_true", help="执行一轮到期的任务后退出（默认）")
    g.add_argument("--loop", action="store_true", help="一直运行，每 30 秒检查一次")
    p.set_defaults(func=cmd_schedule)
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    PROGRESS.configure(enabled=not args.quiet and sys.stderr.isatty(), command=args.cmd)
    try:
        return int(args.func(args) or 0)
    except UsageError as exc:
        print(f"参数错误：{redact(str(exc))}", file=sys.stderr)
        return EXIT_USAGE
    except DiskSpaceError as exc:
        print(f"磁盘空间不足：{exc}", file=sys.stderr)
        return EXIT_ERROR
    except HttpError as exc:
        code = f"HTTP {exc.status_code}" if exc.status_code else "连接失败"
        print(f"接口不可用（{code}）：{redact(str(exc))[:300]}", file=sys.stderr)
        return EXIT_UNAVAILABLE
    except PaginationError as exc:
        print(f"接口返回的数据不符合预期：{redact(str(exc))}", file=sys.stderr)
        return EXIT_UNAVAILABLE
    except KeyboardInterrupt:
        print("已中断。重新执行同一条命令会从断点继续。", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001 - 命令行的最后一道防线
        from pm_data.collectors.chain import NodeFailure
        if isinstance(exc, NodeFailure):
            print(f"Polygon 节点不可用：{redact(str(exc))[:300]}", file=sys.stderr)
            return EXIT_UNAVAILABLE
        log.exception("unhandled error")
        print(f"运行错误：{type(exc).__name__}: {redact(str(exc))[:300]}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

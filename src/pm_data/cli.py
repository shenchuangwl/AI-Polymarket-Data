"""pm-data 命令行：Polymarket 钱包数据的获取、校验、对账和筛选（只读，不交易）。

退出码：0 成功；1 运行错误；2 参数错误；3 接口不可用；4 数据质量或对账未达标；130 被 Ctrl-C 中断。
数据没拿全时，后续命令明确提示“数据不完整”，不给出盈亏，退出码为 4。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from collections.abc import Callable, Iterable
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from pm_data import __version__
from pm_data.clean import D0, dec, fmt_usd, is_combo, iso, norm_wallet, short
from pm_data.config import Config, ConfigError, load_config
from pm_data.http import ApiClient, DiskSpaceError, HttpError, PaginationError, RawArchive, ensure_free_space
from pm_data.incremental import resolve_since
from pm_data.log import get_logger, log_event, redact, register_secret_env, setup_logging
from pm_data.progress import PROGRESS

log = get_logger("cli")

EXIT_OK, EXIT_ERROR, EXIT_USAGE, EXIT_UNAVAILABLE, EXIT_QUALITY, EXIT_INTERRUPTED = 0, 1, 2, 3, 4, 130


class UsageError(Exception):
    pass


class App:
    """一次命令的上下文：配置、存储、HTTP 客户端和各采集器。"""

    def __init__(self, args: argparse.Namespace, need_storage: bool = True):
        self.cfg: Config = load_config(args.config, data_dir=args.data_dir)
        if self.cfg.unknown:
            say(f"提醒：配置文件里有不认识的键，没有起作用：{'、'.join(self.cfg.unknown)}")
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
    from pm_data.dq import fetched_window
    return fetched_window(app.storage, wallet)


def fetch_run_id(app: App, wallet: str) -> str:
    """上一次拉取被中断时沿用它的编号（这条命令做完后把那一行记为完成）。成交和活动按各自的时间断点续传；
    持仓：没平的总是重新取一遍；已平的停在中间、而且钱包没有动过时才接着取（见 DataApiCollector.resume_snapshot）。"""
    rows = app.storage.rows("SELECT run_id FROM wallet_runs WHERE wallet = ? AND command = 'fetch' AND "
                            "status = 'running' ORDER BY started_at_utc DESC LIMIT 1", [wallet])
    return rows[0][0] if rows else app.run_id


def do_fetch(app: App, wallet: str, since: str = "all", mode: str = "resume", end: int | None = None,
             positions: bool = True) -> dict:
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
        counts["pages"] += n >= 0
        counts["rows"] += n

    t0 = time.time()
    out = app.data.fetch_wallet(wallet, since, mode, end=end, progress=on_page, positions=positions)
    app.storage.execute("UPDATE wallet_runs SET status = 'complete', finished_at_utc = ?, window_start = ?, "
                        "window_end = ? WHERE run_id = ? AND wallet = ? AND command = 'fetch'",
                        [utcnow_naive(), out["since_ts"], out["end_ts"], rid, wallet])
    out["seconds"] = round(time.time() - t0, 1)
    out["resumed"] = resumed
    feeds = out["feeds"]
    say(f"拉取完成 {short(wallet)}：" + "；".join(
        f"{name} 返回 {r.rows_returned:,} 行、新增 {r.rows_stored:,} 行" for name, r in sorted(feeds.items()))
        + (f"；持仓 OPEN {out['positions_open']:,}、CLOSED {out['positions_closed']:,}"
           + ("（接着上一次没取完的那一页）" if out.get("positions_resumed") else "") if positions
           else "；没有读持仓") + f"；用时 {out['seconds']} 秒"
        + ("（接着上次中断的位置继续）" if resumed else ""))
    c = out["counts"]
    say(f"  已入库：activity {c['activity']['rows']:,} 行，trades {c['trades_all']['rows']:,} 行"
        f"（其中吃单 {c['trades_taker']['rows']:,} 行）")
    return out


def needed_conditions(app: App, wallet: str) -> list[str]:
    """要补全元数据的条件编号：接口的成交和活动里的，加上从链上补回的那些代币所在的市场（见 name_restored）。
    组合投注和 CONVERSION 行里的事件编号本来就查不到，不算。"""
    from pm_data.build.trades import proxy_wallets
    rows = app.storage.rows(
        "SELECT DISTINCT condition_id, slug FROM api_trades WHERE wallet = ? UNION SELECT DISTINCT condition_id, "
        "slug FROM api_activity WHERE wallet = ? AND type IN ('TRADE', 'SPLIT', 'MERGE', 'REDEEM') UNION "
        "SELECT DISTINCT COALESCE(t.condition_id, e.condition_id), NULL FROM chain_extra_events e LEFT JOIN dim_tokens t USING (token_id) "
        "WHERE e.wallet IN (SELECT UNNEST(?))", [wallet, wallet, proxy_wallets(app.storage, wallet)])
    return sorted({c for c, slug in rows if c and not is_combo(c, slug) and len(c) == 66})


def name_restored(app: App, wallet: str) -> None:
    """从链上补回的成交和份额只有代币编号。接口没提过它所在的市场时，按代币编号去问是哪一个：不知道是哪个市场，盈亏就归不到市场和
    周期，也不知道结算结果。没有问到的（Gamma 不知道，或者这次出错了）由完整性检查去数（见 dq.nameless_tokens），下次构建再问。"""
    from pm_data.build.trades import proxy_wallets
    tokens = [r[0] for r in app.storage.rows(
        "SELECT DISTINCT token_id FROM chain_extra_events WHERE token_id IS NOT NULL AND wallet IN (SELECT UNNEST(?)) "
        "AND token_id NOT IN (SELECT token_id FROM dim_tokens) ORDER BY 1", [proxy_wallets(app.storage, wallet)])]
    if tokens:
        name_tokens(app, tokens)


def name_tokens(app: App, tokens: list[str]) -> None:
    """按代币编号问出是哪个市场，元数据入库。问不到的不算出错。"""
    try:
        app.gamma.markets_by_tokens(tokens)
    except HttpError as exc:
        log_event(log, "restored tokens not looked up", error=redact(str(exc))[:200])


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


def do_build(app: App, wallet: str, online: bool = True, pairing_only: bool = False, marks: bool = True) -> dict:
    """生成阶段 B 和阶段 C 的表，并做完整性检查（笔数、份额）。返回 {'pairing', 'summary', 'integrity'}。
    marks=False：不为未结算的持仓逐个去问市价（用不到持仓市值时；这些持仓记作没有价格）。
    先记下“正在构建”，全部写完才改成“做完了”：在中间任何一刻被杀，读账本的命令都认得出来（见 unfinished）。"""
    from pm_data import dq, report
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades, proxy_wallets
    from pm_data.storage import utcnow_naive
    window, before = wallet_window(app, wallet), app.storage.build_state(wallet)
    cash = load_json(report.reports_dir(app.storage, wallet) / "cash_check.json")
    owed, since, at = ((before or {}).get(k) for k in ("cash_open", "cash_open_from", "cash_open_at"))
    if not owed and (cash or {}).get("status") == "failed":            # 早先的版本只写在文件里
        owed, since = "failed", (cash.get("window") or [0])[0]
        times = [f.get("ts") for f in cash.get("findings") or [] if f.get("category") == "unexplained"]
        at = json.dumps([[t - 1, t] for t in times]) if times and all(times) else None
    if before is None:                          # 第一次构建时本来就没有；有的话是 1.0.0 按旧规则写下的，补错过，由 verify-chain 重新核对
        app.storage.execute("DELETE FROM chain_extra_events WHERE wallet IN (SELECT UNNEST(?))", [proxy_wallets(app.storage, wallet)])
        before, cash = {}, None                 # 那时的现金余额核对也一样：1.0.0 不看最后一笔活动之后的余额，它的“通过”不能沿用
    if online:
        name_restored(app, wallet)
    app.storage.save_build_state(wallet, status="building", command=app.args.cmd, run_id=app.run_id, started_at_utc=utcnow_naive())
    pairing = build_fact_trades(app.storage, app.cfg, wallet, app.run_id, __version__)
    summary = build_ledger(app.storage, app.cfg, wallet, app.run_id, make_mark_fn(app) if online and marks else None,
                           window_only=window is not None)
    cash = still_valid(app, wallet, cash)
    integ = dq.integrity(app.storage, app.cfg, wallet, window, pairing, cash,
                         block_time=app.chain.block_timestamp if online else None,
                         cash_fresh=before.get("cash_feeds_end") == dq.feeds_end(app.storage, wallet), cash_open=owed,
                         cash_open_from=since)
    report.write_integrity(app.storage, wallet, integ)
    report.write_qc(app.storage, wallet, summary, window_only=window is not None,
                    incomplete=None if usable(integ) else integ["problems"], advice=next_step(wallet, integ, CHECK_FIRST))
    app.storage.save_build_state(wallet, status="complete", finished_at_utc=utcnow_naive(), cash_open=owed, cash_open_from=since,
                                 cash_open_at=at, window_from=window[0] if window else None, feeds_end=dq.feeds_end(app.storage, wallet),
                                 tables_mark=dq.tables_mark(app.storage, wallet), events_mark=dq.events_mark(app.storage, wallet))
    return {"pairing": pairing, "summary": summary, "integrity": integ, "window": window}


def usable(integ: dict) -> bool:
    """这份数据能不能给出盈亏：完整，或者缺的部分已全部定位到市场（api_gap）。"""
    return bool(integ.get("complete")) or integ.get("status") == "api_gap"


def ledger_fingerprint(app: App, wallet: str) -> str:
    """账本的指纹（行数和现金合计）：用来判断一次现金余额核对的结论是否还适用于当前账本。开头的 2 是核对规则的版本：1.0.0 写下的没有它，
    那时不看最后一笔活动之后的余额，它的“通过”在任何时候都不能沿用。"""
    r = app.storage.rows("SELECT COUNT(*), COALESCE(SUM(cash_delta), 0) FROM ledger_full WHERE wallet = ?", [wallet])
    return f"2:{r[0][0]}:{r[0][1]}"


def still_valid(app: App, wallet: str, cash: dict | None) -> dict | None:
    """存下的现金余额核对结论；账本在那之后变了（补回了数据或重新计算）的不再适用，要重做。"""
    if cash and cash.get("ledger_fingerprint") != ledger_fingerprint(app, wallet):
        return {"status": "not_run", "note": "账本已变化，上一次现金余额核对的结论不再适用"}
    return cash


def load_json(path: Path) -> dict | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


CHECK_FIRST = "先执行 verify-chain 找出并补回漏掉的成交。"


def next_step(wallet: str, integ: dict, first: str) -> str:
    """数据不完整时接着做什么。数据流没有拉完的先接着拉：链上核对补不出整段的成交。没做过现金余额核对的，照 first 说的先执行
    verify-chain；已经做过的不能再这样说。"""
    cash, counts = integ.get("cash_check") or {}, integ.get("counts") or {}
    if not counts.get("feeds_complete", True):
        return f"接口的数据还没有拉完：先重新执行 pm-data fetch {wallet}（接着上次中断的位置继续），再执行 build。"
    if cash.get("status") in (None, "not_run"):
        return first
    if cash["status"] == "unavailable" and counts.get("result") == "pending":
        return (f"现金余额核对没有做成（{cash.get('note') or '节点查不到'}）。官方统计只是比数据流新：过一会儿重新执行 "
                f"pm-data fetch {wallet} 和 build，笔数就能比了。")
    if cash["status"] == "unavailable":
        return (f"上一次现金余额核对没有做成（{cash.get('note') or '节点查不到'}）；是节点的问题的话，过一会儿再执行 "
                f"pm-data verify-chain {wallet}。")
    return f"现金余额核对已经做过，结果是 {cash['status']}，逐项说明在 reports/{wallet}/data_integrity_report.md。"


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
        say("  数据不完整：不给出盈亏。" + next_step(wallet, integ, CHECK_FIRST))
    else:
        say(f"  成交盈亏（FIFO）{fmt_usd(s['total_pnl_fifo'])}：已实现 {fmt_usd(s['realized_fifo'])}，"
            f"已结算未赎回 {fmt_usd(s['settled_unredeemed_fifo'])}，未实现 {fmt_usd(s['unrealized_fifo'])}；"
            f"返佣奖励 {fmt_usd(s['income'])}；自检{'通过' if s['self_check_passed'] else '未通过'}")


def do_verify(app: App, wallet: str, sample: int | None = None, seed: int | None = None,
              skip_gaps: bool = False, gaps: list | None = None) -> dict:
    """先用回执剔除接口重复列出的行，再补已知空洞并做现金余额核对（找到漏掉的成交就补回并重新 build），最后抽样与链上回执核对。
    上一次中途中断了的（构建只做了一半，或者结论写下了还没入账），先重新 build：下面每一步都只看“这一次有没有新结论”。"""
    from pm_data import dq, report
    from pm_data.verify_chain import ChainVerifier
    state, booked = app.storage.build_state(wallet), {}
    window = wallet_window(app, wallet)
    if state is None or unfinished(app, wallet) or state["feeds_end"] != dq.feeds_end(app.storage, wallet):
        fetched = state is not None and state["status"] == "complete" and (
            state["window_from"], state["feeds_end"]) != (window[0] if window else None, dq.feeds_end(app.storage, wallet))
        say("  " + ("这份账是旧版本构建的" if state is None else "上一次构建之后又拉取过数据" if fetched else
                    "上一次构建或链上核对没有做完就中断了") + "：先重新构建")
        if state is not None and state["finished_at_utc"] is not None:
            booked = dq.findings_since(app.storage, wallet, state["finished_at_utc"])
        do_build(app, wallet)
    app.storage.save_build_state(wallet, command=app.args.cmd)      # 中途被杀时，说得出该重新执行哪条命令

    def verifier() -> ChainVerifier:
        v = ChainVerifier(app.cfg, app.storage, app.chain, wallet, app.run_id)
        v.markets_fn = lambda tokens: name_tokens(app, tokens)
        return v

    def rebuild() -> None:
        dq.owe(app.storage, wallet, "checking")               # 从这里到核对完之前被杀：账是改过的，结论还没有
        do_build(app, wallet)
    v = verifier()
    out: dict[str, Any] = {"wallet": wallet}
    dup = v.resolve_api_duplicates()
    if dup["changed"]:
        say(f"  有交易在接口里列在两个出块时刻：按链上回执剔除 {len(dup['findings'])} 个多出来的时刻，重新构建" if dup["findings"]
            else "  以前剔除的接口行按现在的链上回执应当恢复，重新构建")
        rebuild()
    out["gaps"] = {"checked": [], "recovered": 0} if skip_gaps else v.fill_known_gaps(gaps)
    out["fee_fix"] = v.resolve_unknown_fees()
    out["conversions"] = v.resolve_conversions(app.gamma.event_by_slug)
    relabelled = v.relabel_transfers()
    if out["gaps"]["recovered"] or out["fee_fix"]["resolved"] or out["conversions"]["resolved"] or relabelled:
        if out["gaps"]["recovered"]:
            say(f"  从链上补回已知空洞里的成交 {out['gaps']['recovered']} 笔，重新构建")
        if out["fee_fix"]["resolved"]:
            say(f"  用回执确定了 {out['fee_fix']['resolved']} 笔成交的手续费，重新构建")
        if out["conversions"]["resolved"]:
            say(f"  用回执入账了 {out['conversions']['resolved']} 笔转换，重新构建")
        if relabelled:
            say(f"  以前存下的直接转出里，有 {relabelled} 笔按现在的规则要在佣金和转出之间改归类，重新构建")
        rebuild()
    passes, most = [v.cash_check(window=window)], 4          # 最多补回这么多次；补回之后重新构建，再核对，直到没有要补的
    while passes[-1].get("recovered_rows"):
        rebuild()
        shifted, v = v.shifted, verifier()
        v.shifted = shifted                                  # 已经知道接口给错时刻的交易，接着按区块时间核对
        passes.append(v.cash_check(window=window, recover=len(passes) < most))
    cash = passes[-1]
    earlier, seen = [], {(f["tx_hash"], f["category"], str(f["amount"])) for f in cash["findings"] if f.get("tx_hash")}
    for f in [f for p in passes[:-1] for f in p["findings"]]:        # 只抽样的，每一遍都会再抽到没有入账的那几处：不重复列
        if (key := (f.get("tx_hash"), f["category"], str(f["amount"]))) not in seen:
            earlier.append(f)
            seen |= {key} if key[0] else set()
    if earlier and cash["status"] == "passed":
        # 前几次的差额都已归类并入账，再核对没有差额；那时归不了类的，也随着别处改正消失了
        cash = {**cash, "status": "explained", "findings": [f for f in earlier if f["category"] != "unexplained"],
                "rpc_requests": sum(p.get("rpc_requests", 0) for p in passes)}
    elif earlier:
        cash = {**cash, "findings": earlier + cash["findings"]}
    if cash.get("not_booked"):
        cash.update(status="failed", note="又找到了差额的原因，但这一次没有再入账：再执行一次 verify-chain 接着改",
                    unexplained_between=cash.get("unexplained_between", []) + cash["not_booked"])
    if dup["findings"]:                                    # 找到了原因并已剔除，也是这次核对的结果
        cash = {**cash, "findings": dup["findings"] + cash["findings"],
                "status": "explained" if cash["status"] == "passed" else cash["status"]}
    if booked and cash["status"] == "passed":              # 上一次找到、这次一开始就入了账的，同样是找到了原因
        cash = {**cash, "status": "explained", "note": "上一次核对中途中断之前找到的差额，这次开始时已经入账："
                + "、".join(f"{k} {n} 条" for k, n in booked.items())}
    if cash.get("commission_addresses"):
        # 第三方应用的佣金：把接口记成小额提现的那部分也按收款地址归为佣金，然后重新构建
        out["commission_scan"] = v.scan_commission_withdrawals(cash["commission_addresses"])
        if out["commission_scan"].get("commissions"):
            rebuild()
    v.settle_unresolved()
    out["duplicates"] = v.duplicates_report(dup["listed"])
    cash["ledger_fingerprint"] = ledger_fingerprint(app, wallet)
    out["cash_check"] = cash
    # 从这里到写完整性报告之间被杀：结论有了，报告还是上一次的。cash_feeds_end 等写完再记，中断了的不能当成核对过
    if cash["status"] == "failed":
        dq.owe(app.storage, wallet, "failed", cash.get("unexplained_between"))
    state = app.storage.build_state(wallet) or {}
    owed, since = state.get("cash_open"), state.get("cash_open_from") or 0
    if paid_off(cash, owed, not window or window[0] <= since):
        owed = None
    app.storage.save_build_state(wallet, status="checking", command=app.args.cmd, cash_feeds_end=None, cash_open=owed,
                                 cash_open_from=since if owed else None, cash_open_at=state.get("cash_open_at") if owed else None)
    d = report.reports_dir(app.storage, wallet)
    report.write_json(d / "cash_check.json", cash)
    n = int(sample if sample is not None else app.cfg.get("chain.sample", 60))
    out["sample"] = v.sample_check(n, seed) if n > 0 else None
    report.write_json(d / "chain_sample.json", out["sample"])
    report.write_json(d / "verify_chain.json", out)
    if cash["status"] != "unavailable":                    # 以前补不回来的缺口现在也许补上了：按这一次的结论重新记
        app.storage.execute("DELETE FROM api_gaps WHERE wallet = ?", [wallet])
    res = do_build_integrity_only(app, wallet, cash)
    if cash["status"] == "api_gap" and res["shares"]["ours_smaller"]:
        # 已经定位、但补不回来的缺口：把市场、代币、缺少的份额记下来，对账时单独列出
        from pm_data.storage import utcnow_naive
        app.storage.insert_rows("api_gaps", [
            {"wallet": wallet, "condition_id": it.get("condition_id"), "token_id": it["token_id"],
             "missing_shares": -dec(it["diff"]), "detail": cash.get("note"), "found_at_utc": utcnow_naive()}
            for it in res["shares"]["ours_smaller"]])
        res = do_build_integrity_only(app, wallet, cash)
    app.storage.save_build_state(wallet, status="complete", cash_feeds_end=dq.feeds_end(app.storage, wallet))
    out["integrity"] = res
    return out


def paid_off(cash: dict, owed: str | None, covers: bool) -> bool:
    """这一次核对之后，以前欠着的（见 dq.CASH_OPEN）是不是有了着落。covers：这次的范围不比欠账的小；只核对了后面一段的，说明不了更早的账。"""
    from pm_data import dq
    if owed == "checking":                       # 只改了手续费之类就中断了，没有见过说不清的差额：节点查不到余额、只看窗口，都不欠什么
        return cash["status"] in dq.CASH_SETTLED or cash["status"] == "unavailable"
    if owed == "recovered":                      # 名下有几个钱包的账户没有现金余额核对，与没有补回过的一样，只看笔数和份额
        return covers and cash["status"] in dq.CASH_SETTLED or cash.get("note") == dq.MANY_WALLETS
    # 归不了类的差额：只抽了样的，要单独看过上次的那几处才算
    return covers and cash["status"] in dq.CASH_SETTLED and cash.get("rechecked", cash["status"] != "not_applicable")


def do_build_integrity_only(app: App, wallet: str, cash: dict | None) -> dict:
    from pm_data import dq, report
    window = wallet_window(app, wallet)
    pairing = {"unpaired_activity": 0, "unpaired_trades": 0}
    old = load_json(report.reports_dir(app.storage, wallet) / "data_integrity_report.json") or {}
    pairing = old.get("pairing") or pairing
    state = app.storage.build_state(wallet) or {}
    integ = dq.integrity(app.storage, app.cfg, wallet, window, pairing, cash, block_time=app.chain.block_timestamp,
                         cash_open=state.get("cash_open"), cash_open_from=state.get("cash_open_from"))
    report.write_integrity(app.storage, wallet, integ)
    summ = app.storage.rows("SELECT summary_json FROM wallet_summary WHERE wallet = ?", [wallet])
    if summ:
        report.write_qc(app.storage, wallet, json.loads(summ[0][0]), window_only=window is not None,
                        incomplete=None if usable(integ) else integ["problems"], advice=next_step(wallet, integ, CHECK_FIRST))
    return integ


def print_verify(wallet: str, out: dict) -> None:
    cash, smp = out["cash_check"], out.get("sample")
    say(f"链上核对 {short(wallet)}：现金余额核对 {cash['status']}（{cash.get('points', 0)} 个时间点，"
        f"最大差额 {cash.get('max_abs_diff')} USDC，节点请求 {cash.get('rpc_requests', 0)} 次）")
    if cash.get("note"):
        say(f"  {cash['note']}")
    dup = out.get("duplicates") or {}
    if dup.get("txs"):
        say(f"  接口重复行：{dup['txs']} 笔交易在接口里有两个出块时刻，按链上回执剔除 {dup['dropped_rows']} 行；"
            f"一行没有剔除、账本与回执一致的 {dup['real_txs']} 笔，分不清哪几行是真的 {dup['unresolved_txs']} 笔，"
            f"还没有可靠回执的 {dup['pending_txs']} 笔")
    if dup.get("not_onchain_rows"):
        say(f"  链上不存在的交易：剔除 {dup['not_onchain_rows']} 行")
    late = cash.get("time_shifts") or []
    if late:
        say(f"  接口给的时刻不是区块时间的交易 {len(late)} 笔，已按区块时间核对（账本里的时间仍是接口给的）："
            + "；".join(f"{x['tx_hash']} 接口 {x['listed_ts']}，区块 {x['block_ts']}" for x in late[:5]) + ("……" if late[5:] else ""))
    cs = out.get("commission_scan")
    if cs and cs.get("scanned"):
        say(f"  第三方应用佣金：核对了 {cs['scanned']} 条小额提现的收款地址，其中 {cs['commissions']} 条是佣金，"
            f"合计 {cs.get('commission_usdc')} USDC（单独列示，不算提现）")
    elif cs and cs.get("skipped"):
        say(f"  第三方应用佣金：{cs['skipped']}")
    paid = [f for f in cash.get("findings") or [] if f.get("category") == "third_party_commission"]
    for f in [f for f in cash.get("findings") or [] if f.get("category") != "third_party_commission"] + paid[:10]:
        say(f"  差额 {f.get('amount')} USDC：{f.get('category')}，{iso(f.get('ts'))} UTC，{f.get('note')}，交易 {f.get('tx_hash')}")
    if paid[10:]:
        say(f"  另有 {len(paid) - 10} 处也是第三方应用的佣金，全部列在 cash_check.json")
    integ = out.get("integrity")
    if integ is not None and (not usable(integ) or integ["unnamed_tokens"] or integ["problems"]):
        say(f"  完整性：{integ['status_text']}（{'；'.join(integ['problems'])}）")
    if smp:
        share = "—" if smp["ok_share"] is None else f"{smp['ok_share']:.1%}"
        say(f"  抽样 {smp['sampled']} 笔（成交 {smp['trade_txs']}、其他 {smp['other_txs']}）：一致 {smp['ok']}（{share}），"
            f"不一致 {len(smp['mismatch'])}，节点失败 {smp['node_failed']}，链上不存在 {smp['missing_onchain']}；"
            f"角色核对 {smp['role_ok']}/{smp['role_checked']}")
        for m in smp["mismatch"][:10]:
            say(f"    不一致 {m['tx_hash']}：{m['detail']}")


def require_complete(app: App, wallet: str) -> dict | None:
    """后续命令的前提：构建过。返回完整性报告；第一次构建就中途被杀的还没有报告，返回 None（unfinished 会说清楚）。"""
    from pm_data import report
    integ = load_json(report.reports_dir(app.storage, wallet) / "data_integrity_report.json")
    if integ is None and (app.storage.build_state(wallet) or {}).get("status") in (None, "complete"):
        raise UsageError(f"还没有 {wallet} 的构建结果：先执行 pm-data fetch、markets、build（或直接 pm-data run）")
    return integ


CLEARED = "库里没有这个钱包的接口数据和账本（筛选算完一个钱包就清掉它们，只留汇总和报告）：先执行 pm-data run "


def nothing_in(app: App, wallet: str, *tables: str) -> bool:
    """这几张表里都没有这个钱包的行。"""
    return not any(app.storage.count(t, f"{'query_wallet' if t == 'fact_trades' else 'wallet'} = ?", [wallet]) for t in tables)


def unfinished(app: App, wallet: str, optional: bool = False) -> str | None:
    """这个钱包的账现在能不能用：能用返回 None；不能用返回怎么回事、重新执行哪条命令。读账本的命令都要先问它：构建中途被杀时，
    磁盘上的完整性报告还是上一次的，只看报告会把半份账当成完整的；1.0.0 构建的账（没有记下构建做到哪一步）是按旧算法算的。
    optional：没有账本也能做、也不看完整性结论的命令（chain-recover）。从没构建过、筛选之后清空了的钱包，它照常做。"""
    from pm_data import dq
    state = app.storage.build_state(wallet)
    if state is not None and state["status"] != "complete":
        # screen 里的构建和核对，单独重做那一步
        again = state["command"] if state["command"] in ("verify-chain", "run") else "build" if state["status"] == "building" else "verify-chain"
        same = "（run 当时带了哪些参数，照样带上）" if again == "run" else ""
        return ("上一次构建没有做完就中断了，成交表、账本和报告可能只写了一部分" if state["status"] == "building" else
                "上一次链上核对没有做完就中断了，它的结论还没有写进完整性报告") + f"：重新执行 pm-data {again} {wallet}{same}。"
    empty = nothing_in(app, wallet, "fact_trades", "ledger_full")
    if empty and optional:
        return None
    if nothing_in(app, wallet, "feed_state"):                 # 清理最先删的就是它：成交表、账本也许还剩一部分
        return f"{CLEARED}{wallet}。"
    if state is None:
        return ("这份账是 1.0.0 构建的，那之后改正过几处会影响盈亏的算法，旧账里的数不能直接用："
                f"先执行 pm-data verify-chain {wallet}（它会先重新构建一遍）。")
    if state["tables_mark"] != dq.tables_mark(app.storage, wallet):
        return f"成交表、账本和完整性报告对不上（上一次构建没有做完，或者那之后表又被改过）：重新执行 pm-data build {wallet}。"
    window = wallet_window(app, wallet)
    if state["window_from"] != (window[0] if window else None):
        was, now = (f"从 {iso(x)} UTC 起的时间窗口" if x else "全部历史" for x in (state["window_from"], window[0] if window else None))
        return f"这份账是按{was}构建的，之后拉取的范围改成了{now}：重新执行 pm-data build {wallet}。"
    if state["events_mark"] != dq.events_mark(app.storage, wallet):
        return ("链上核对写下的结论还没有入账（verify-chain 写下结论之后、重新构建之前中断了）："
                f"重新执行 pm-data verify-chain {wallet}。")
    return None


def do_reconcile(app: App, wallet: str, explain_top: int | None = None, online: bool = True,
                 snapshot_dates: list[str] | None = None) -> dict:
    from pm_data import report
    from pm_data.reconcile import reconcile_wallet
    from pm_data.verify_chain import ChainVerifier
    cash = still_valid(app, wallet, load_json(report.reports_dir(app.storage, wallet) / "cash_check.json")) or {}
    explain = newer = None
    if online:
        v = ChainVerifier(app.cfg, app.storage, app.chain, wallet, app.run_id)
        v.tokens_fn = lambda condition: app.data.tokens(condition=condition)
        v.later_fn = app.data.later_moves
        explain, newer = v.explain_market, v.official_newer
    rep = reconcile_wallet(app.storage, app.cfg, wallet, explain, explain_top, cash.get("status"), newer)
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
    if rep.get("unread_note"):
        say(f"  {rep['unread_note']}")
    if rep["official_errors"] or rep["official_newer"] or rep["api_gap_markets"]:
        s = rep["in_scope"]
        es = "—" if s["error_pct"] is None else f"{s['error_pct']:.2f}%"
        say(f"  单独列出：官方记录有误 {rep['official_errors']} 个市场，官方的记录与账本不是同一刻的 {rep['official_newer']} 个市场，"
            f"接口缺口 {rep['api_gap_markets']} 个市场；"
            f"不计它们时误差 {es}，≤1 USDC {s['share_le_1']:.2%}")
    for w in rep["why_all"]:
        say(f"  {'全部市场都算进去时超出标准' if rep['passed'] else '未达标'}：{w}")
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
                         f"不能据此计算全历史盈亏。\n窗口之前买入、窗口内卖出或赎回的代币在异常表里记为 "
                         f"position_opened_before_window（级别 info）：这是预期现象，不是数据缺口。\n", encoding="utf-8")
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

    def reply(ok: bool, status: int | None, err: str) -> str:
        """探测结果写成什么。HTTP 200 里装着报错时写那句报错，不写“HTTP 200”。"""
        return (err if status == 200 and not ok else f"HTTP {status}") if status else err

    def probe(name: str, url: str, required: bool = True, **kw) -> None:
        ok, status, err = app.client.probe(url, **kw)
        checks.append((name, ok, reply(ok, status, err), required))

    probe("Data API v2", cfg.get("apis.data.base_url") + "/v2/status")
    probe("Gamma", cfg.get("apis.gamma.base_url") + "/markets", params={"limit": 1})
    probe("CLOB", cfg.get("apis.clob.base_url") + "/time", required=False)
    body = {"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []}
    rpc_ok = 0
    for i, url in enumerate(cfg.rpc_urls()):
        from pm_data.collectors.chain import host_of
        ok, status, err = app.client.probe(url, method="POST", json_body=body, chain_id=int(cfg.get("chain.chain_id", 137)))
        rpc_ok += int(ok)
        checks.append((f"Polygon 节点 {host_of(url)}", ok, reply(ok, status, err), False))
    checks.append(("至少一个 Polygon 节点可用", rpc_ok > 0, f"{rpc_ok} 个可用", True))
    # 链上重建（chain-recover）的免密钥来源要用的日志扫描节点：同样只试一次。不是必需项，其他命令不受影响
    from pm_data.collectors.chain import host_of
    scan, unset = [], []
    for it in cfg.get("chain.logs_scan.nodes") or []:
        if it.get("env"):                                 # 自己的节点地址常带密钥：先登记进脱敏名单
            register_secret_env(str(it["env"]))
        url = it.get("url") or (cfg.env(str(it["env"])) if it.get("env") else None)
        if url:
            ok, status, err = app.client.probe(str(url), method="POST", json_body=body, chain_id=int(cfg.get("chain.chain_id", 137)))
            why = "连不上" if status is None else reply(ok, status, err) + "，请求太多或当天的额度用完" * (status == 429)
            scan.append((ok, f"{host_of(str(url))} {'可达' if ok else why}"))
        elif it.get("env"):
            unset.append(f"环境变量 {it['env']} 没有设置，它指的节点没有试")
    checks.append(("日志扫描节点（chain-recover 的免密钥来源）", any(ok for ok, _ in scan),
                   f"{len(scan)} 个里 {sum(ok for ok, _ in scan)} 个可达"
                   + "（" + ("、".join([text for _, text in scan] + unset) or "配置 chain.logs_scan.nodes 是空的") + "）", False))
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
    for key in ("POLYGON_RPC_URL",):
        checks.append((f"环境变量 {key}", True, "已设置（可选）" if cfg.env(key) else "未设置（可选，不影响核心功能）", False))
    # 区块浏览器密钥：只报有没有，绝不显示值。没有不是错误
    checks.append(("区块浏览器密钥（环境变量 ETHERSCAN_API_KEY）", True,
                   "已配置（chain-recover 默认用区块浏览器来源；值不显示）" if cfg.env("ETHERSCAN_API_KEY")
                   else "未配置（不是错误：chain-recover 会改用免密钥的日志扫描，其他命令不受影响）", False))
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


def when_arg(flag: str, value: str) -> str:
    """--since、--as-of 写错时在命令开头就报参数错误，不等到开始拉取。"""
    try:
        resolve_since(value, int(time.time()))
    except ValueError as exc:
        raise UsageError(f"{flag}：{exc}") from exc
    return value


def dates_arg(flag: str, value: str | None) -> list[str]:
    """逗号分隔的 UTC 日期。"""
    try:
        return [date.fromisoformat(d.strip()).isoformat() for d in (value or "").split(",") if d.strip()]
    except ValueError as exc:
        raise UsageError(f"{flag} 要写 2026-06-01 这样的日期，几个用逗号隔开，现在是 {value!r}") from exc


def overall(codes: list[int], broken: Iterable[int] = ()) -> int:
    """几个钱包（或几个步骤）合起来的退出码。broken：没有做完就出错的那些，它们说了算：程序错误（1）先于接口不可用（3）。
    都做完了的：有一个没有达标就是 4，否则取第一个不是 0 的。"""
    broken, bad = list(broken), [c for c in codes if c != EXIT_OK]
    if broken:
        return min(broken)
    return EXIT_QUALITY if EXIT_QUALITY in bad else (bad[0] if bad else EXIT_OK)


def each_wallet(wallets: list[str], work: Callable[[str], int]) -> int:
    """逐个处理几个钱包，返回整条命令的退出码。一个钱包没有做完就出错（接口、节点不可用，或程序错误），后面的照常处理，
    最后写明哪些没有做完。参数错误、磁盘空间不足、Ctrl-C 不是某一个钱包的问题，马上停下；只有一个钱包时照常由 main 报告。"""
    codes, broken = [], {}
    for w in wallets:
        try:
            codes.append(work(w))
        except Exception as exc:  # noqa: BLE001 - 一个钱包的错误不影响别的钱包
            if len(wallets) == 1 or isinstance(exc, DiskSpaceError):
                raise
            code, message = failure(exc)
            if code == EXIT_USAGE:
                raise
            broken[w] = code
            print(f"{w} 没有做完：{message}", file=sys.stderr, flush=True)
    if broken:
        print(f"{len(wallets)} 个钱包里有 {len(broken)} 个没有做完：{'、'.join(broken)}（原因见上面）。其余的已经处理完；"
              f"对没有做完的重新执行这条命令，会从断点继续。", file=sys.stderr)
    return overall(codes, broken.values())


def cmd_fetch(args: argparse.Namespace) -> int:
    wallets, since = wallets_arg(args.wallets), when_arg("--since", args.since)
    app = App(args)

    def work(w: str) -> int:
        do_fetch(app, w, since, "force" if args.force else "resume")
        return EXIT_OK
    try:
        return each_wallet(wallets, work)
    finally:
        app.close()


def cmd_markets(args: argparse.Namespace) -> int:
    wallets = wallets_arg(args.wallets)
    app = App(args)
    try:
        return each_wallet(wallets, lambda w: EXIT_QUALITY if do_markets(app, w)["missing"] else EXIT_OK)
    finally:
        app.close()


def cmd_build(args: argparse.Namespace) -> int:
    wallets = wallets_arg(args.wallets)
    app = App(args)

    def work(w: str) -> int:
        if nothing_in(app, w, "feed_state"):         # 没有可以构建的；构建还会把筛选留下的汇总冲成 0
            say(f"不构建。{CLEARED}{w}。")
            return EXIT_QUALITY
        res = do_build(app, w, online=not args.offline)
        print_build(w, res)
        checked = res["summary"]["self_check_passed"] or res["window"] is not None
        return EXIT_OK if usable(res["integrity"]) and checked else EXIT_QUALITY
    try:
        return each_wallet(wallets, work)
    finally:
        app.close()


def cmd_verify_chain(args: argparse.Namespace) -> int:
    app = App(args)
    try:
        w = wallets_arg([args.wallet])[0]
        require_complete(app, w)
        if nothing_in(app, w, "feed_state"):         # 接口数据清掉了，没有可以核对的；重新构建还会把留下的汇总冲掉
            say(f"不做链上核对。{CLEARED}{w}。")
            return EXIT_QUALITY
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
    dates = dates_arg("--snapshot-dates", args.snapshot_dates)
    app = App(args)
    try:
        w = wallets_arg([args.wallet])[0]
        integ = require_complete(app, w)
        if why := unfinished(app, w):
            say(f"不给出对账结论。{why}")
            return EXIT_QUALITY
        if integ.get("window"):
            say(f"{short(w)} 只拉取了时间窗口：逐市场对账需要全部历史。用 `pm-data fetch {w} --since all` 拉全量后再对账。")
            return EXIT_QUALITY
        if not usable(integ):
            say(f"数据不完整（{'；'.join(integ.get('problems') or [])}）：不给出盈亏和对账结论。")
            return EXIT_QUALITY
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
        if why := unfinished(app, w):
            say(f"不导出。{why}")
            return EXIT_QUALITY
        formats = [f.strip() for f in args.format.split(",") if f.strip()] if args.format else None
        if not usable(integ):
            say(f"数据不完整（{'；'.join(integ.get('problems') or [])}）：不导出盈亏文件。"
                + next_step(w, integ, f"先执行 pm-data verify-chain {w} 找出并补回缺的部分。"))
            return EXIT_QUALITY
        try:
            do_export(app, w, formats)
        except ValueError as exc:
            raise UsageError(str(exc)) from exc
        return EXIT_OK
    finally:
        app.close()


def fetch_profile_page(app: App, wallet: str) -> None:
    """--page-fetch：对个人主页发一次 GET，读页面内嵌的统计数字，写进 official_page.json。读不到不报错退出：核对报告里
    写明原因，结论是“通过（网页数字待人工复核）”。"""
    from pm_data import pnl_recon
    d = app.storage.root / "chain_recovery" / wallet
    emb = pnl_recon.fetch_page(app.client, app.cfg, wallet)
    pnl_recon.save_embedded(d, emb)
    if emb.get("error"):
        say(f"主页内嵌数据：页面数据读取失败（{emb['error']}），网页数字待人工复核")
    else:
        say(f"主页内嵌数据已写入 {rel(d / pnl_recon.PAGE_FILE)}：" + "，".join(
            f"{k}={emb[k]}" for k in pnl_recon.EMBEDDED_FIELDS + ("positionsValue",) if k in emb))


def do_chain_recover(app: App, wallet: str, source: str | None = None, from_block: int | None = None,
                     to_block: int | None = None, force: bool = False, with_receipts: bool = False,
                     page_fetch: bool = False) -> dict:
    """链上重建（四步），结果写进 <数据目录>/chain_recovery/<钱包>/。返回摘要，其中 exit_code 是这一步的退出码。
    page_fetch：开始之前先读一次个人主页的内嵌数据，核对报告里拿它与链上重建值比。"""
    from pm_data.chain_recover import ChainRecovery, RecoverUsageError
    from pm_data.collectors.etherscan import EtherscanKeyError
    if page_fetch:
        fetch_profile_page(app, wallet)
    rec = ChainRecovery(app.cfg, app.storage, app.chain, gamma=app.gamma, data=app.data, client=app.client,
                        mark_fn=make_mark_fn(app), run_id=app.run_id, version=__version__, say=say)
    try:
        res = rec.run(wallet, source=source, from_block=from_block, to_block=to_block, force=force,
                      with_receipts=with_receipts)
    except (RecoverUsageError, EtherscanKeyError) as exc:
        raise UsageError(str(exc)) from exc
    say(f"  输出目录：{rel(res['dir'])}")
    return res


def chain_error_code(exc: BaseException) -> int | None:
    """链上步骤抛出的错误对应哪个退出码（与 main 里的对应关系相同）；不认识的返回 None，照常往上抛。"""
    from pm_data.collectors.chain import NodeFailure
    from pm_data.collectors.etherscan import EtherscanError, EtherscanKeyError
    if isinstance(exc, (UsageError, EtherscanKeyError)):
        return EXIT_USAGE
    if isinstance(exc, (NodeFailure, EtherscanError, HttpError, PaginationError)):
        return EXIT_UNAVAILABLE
    return None


def check_chain_source(app: App, wallet: str, source: str | None) -> None:
    """pm-data run --chain 在命令开头调用：来源写错、要密钥而没有、密钥不被接受，都在这里报参数错误，
    不必等 fetch、build、verify 全做完才暴露。来源用不到区块浏览器时不发任何请求。"""
    from pm_data.chain_recover import ChainRecovery, RecoverUsageError, resolve_source
    from pm_data.collectors.etherscan import EtherscanError, EtherscanKeyError
    try:
        resolved = resolve_source(app.cfg, source)
        if resolved in ("etherscan", "both"):
            ChainRecovery(app.cfg, app.storage, app.chain, client=app.client).check_key(wallet)
    except (RecoverUsageError, EtherscanKeyError) as exc:
        raise UsageError(str(exc)) from exc
    except (EtherscanError, HttpError):
        pass                                          # 这一次只为了校验密钥：接口暂时不可用留给链上步骤自己去报


def chain_step(app: App, wallet: str, source: str | None, from_block: int | None,
               page_fetch: bool = False) -> tuple[dict | None, int, str]:
    """run --chain 里的链上重建。它自己出错（参数、节点、区块浏览器）不往上抛：返回 (摘要或 None, 退出码, 错误说明)，
    调用方照常做导出和运行清单，最后以这一步的退出码结束。"""
    try:
        recovery = do_chain_recover(app, wallet, source, from_block, page_fetch=page_fetch)
        return recovery, int(recovery["exit_code"]), ""
    except Exception as exc:  # noqa: BLE001 - 只接住认识的几种，其余照常抛出
        code = chain_error_code(exc)
        if code is None:
            raise
        what = {EXIT_USAGE: "参数错误", EXIT_UNAVAILABLE: "节点或接口不可用"}[code]
        msg = f"{what}：{redact(str(exc))[:300]}"
        say(f"  链上重建没有完成（{msg}）。导出和运行清单照常做，这条命令最后以退出码 {code} 结束。")
        return None, code, msg


def run_wallet(app: App, wallet: str, since: str, sample: int | None, seed: int | None, formats: list[str] | None,
               explain_top: int | None = None, chain: bool = False, chain_source: str | None = None,
               chain_from_block: int | None = None, page_fetch: bool = False) -> int:
    """fetch -> markets -> build -> verify-chain -> reconcile -> export，并写运行清单。
    chain=True 时在导出之前再做链上重建，并与刚生成的接口账本逐交易对照；page_fetch 同 chain-recover 的 --page-fetch。"""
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
        recovery, chain_code = None, None
        if chain:                                  # 接口数据不完整时，链上重建照做：它不依赖接口的成交
            recovery, chain_code, _ = chain_step(app, wallet, chain_source, chain_from_block, page_fetch)
            codes.append(chain_code)
        say(f"  报告目录：{rel(app.cfg.data_dir / 'reports' / wallet)}")
        if recovery_failed(chain, chain_code, recovery):
            return chain_code                      # 链上步骤自己出错：以它的退出码结束
        return overall(codes)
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
    recovery, chain_code, chain_err = None, None, ""
    if chain:                                      # 在导出之前做：导出的成交带着逐交易对照的结果（状态、区块号、日志序号）
        # 链上步骤自己出错（节点、区块浏览器、参数）不拦住后面的导出和运行清单
        recovery, chain_code, chain_err = chain_step(app, wallet, chain_source, chain_from_block, page_fetch)
        codes.append(chain_code)
    exp = do_export(app, wallet, formats)
    path = write_manifest(app.storage, wallet, f"{app.run_id}-{wallet[2:10]}", "run",
                          {"since": since, "sample": sample, "seed": seed, "formats": formats, "chain": chain},
                          (f["since_ts"], f["end_ts"]),
                          {"integrity_status": integ["status"], "window_only": window is not None,
                           "reconcile_verdict": rec["verdict"] if rec else None,
                           "cash_check": ver["cash_check"]["status"],
                           "chain_recovery": recovery["status"] if recovery else ("error" if chain_err else None),
                           "chain_recovery_error": chain_err or None,
                           "chain_recovery_fingerprints": recovery["fingerprints"] if recovery else None,
                           "exports": {k: {"rows": v["rows"], "sha256": v["sha256"]} for k, v in exp["files"].items()}})
    say(f"  运行清单：{rel(path)}")
    say(f"  报告目录：{rel(app.cfg.data_dir / 'reports' / wallet)}")
    if recovery_failed(chain, chain_code, recovery):
        return chain_code                          # 链上步骤自己出错：以它的退出码结束
    return overall(codes)


def recovery_failed(chain: bool, chain_code: int | None, recovery: dict | None) -> bool:
    """链上步骤是不是没做完就出错了（不是“做完了，有校验没通过”）。"""
    return bool(chain) and recovery is None and chain_code not in (None, EXIT_OK)


def cmd_run(args: argparse.Namespace) -> int:
    if args.page_fetch and not args.chain:
        raise UsageError("--page-fetch 要和 --chain 一起用：主页上的数字只在链上重建的核对报告里比")
    wallets, since = wallets_arg(args.wallets), when_arg("--since", args.since)
    app = App(args)
    try:
        formats = [f.strip() for f in args.format.split(",") if f.strip()] if args.format else None
        if args.chain:                             # 来源和密钥在命令开头校验，不等接口流程全做完
            check_chain_source(app, wallets[0], args.chain_source)
        return each_wallet(wallets, lambda w: run_wallet(
            app, w, since, args.sample, args.seed, formats, args.explain_top, chain=args.chain,
            chain_source=args.chain_source, chain_from_block=args.chain_from_block, page_fetch=args.page_fetch))
    finally:
        app.close()


def cmd_chain_recover(args: argparse.Namespace) -> int:
    from pm_data import pnl_recon
    app = App(args)
    try:
        w = wallets_arg([args.wallet])[0]
        if args.from_block is not None and args.to_block is not None and args.to_block < args.from_block:
            raise UsageError(f"--to-block {args.to_block} 比 --from-block {args.from_block} 还早")
        if why := unfinished(app, w, optional=True):        # 重建的结果要与接口账本逐交易对照：不能拿半份账、旧算法的账来对
            say(f"不做链上重建。{why}")
            return EXIT_QUALITY
        d = app.storage.root / "chain_recovery" / w
        if args.page_values:
            try:
                vals = pnl_recon.parse_page_values(args.page_values)
            except ValueError as exc:
                raise UsageError(str(exc)) from exc
            doc = pnl_recon.save_page(d, vals)
            say(f"官方网页的数字已写入 {rel(d / pnl_recon.PAGE_FILE)}：" + "，".join(
                f"{k}={doc[k]}" for k in pnl_recon.PAGE_FIELDS if k in doc))
        res = do_chain_recover(app, w, args.source, args.from_block, args.to_block, args.force, args.with_receipts,
                               page_fetch=args.page_fetch)
        return int(res["exit_code"])
    finally:
        app.close()


def cmd_screen(args: argparse.Namespace) -> int:
    import signal

    from pm_data.screening import ScreenUnavailable, run_screen
    app = App(args)

    def on_term(signum, frame):                # kill 默认不给收尾的机会：当成 Ctrl-C，让已有的结果写出来
        raise KeyboardInterrupt
    try:
        previous, hooked = signal.signal(signal.SIGTERM, on_term), True
    except ValueError:                         # 不在主线程里：装不了信号处理函数
        previous, hooked = None, False
    try:
        return run_screen(app, args)
    except ScreenUnavailable as exc:           # 接口给不出筛选要用的数据：不是参数错误
        print(f"接口不可用：{redact(str(exc))}", file=sys.stderr)
        return EXIT_UNAVAILABLE
    except KeyboardInterrupt:
        # 逐个钱包计算期间的中断由 run_screen 自己收尾（写出已有的结果）。走到这里只有两种情况：
        # 候选清单还没有取完，或者收尾时又被中断了一次
        rid = getattr(app, "screen_run_id", None)
        print("已中断。" + (f"进度在 screening/{rid}/partial.jsonl 里，接着算：pm-data screen --resume {rid}"
                           f"（--data-dir、--config 与这次相同）。" if rid else
                           "候选清单还没有取完，没有可以接着算的进度：重新执行原来的命令，会从头取候选。"),
              file=sys.stderr)
        return EXIT_ERROR
    finally:
        if hooked:
            signal.signal(signal.SIGTERM, previous if previous is not None else signal.SIG_DFL)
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
    p.add_argument("--resume", metavar="运行编号", default=None,
                   help="接着算一次被中断、或有钱包出错的筛选（运行编号是 <数据目录>/screening/ 下面的目录名）："
                        "候选清单和参数从那次的 run_state.json 恢复，已经算完的钱包不重算，输出写回同一个目录。"
                        "不能再给候选来源（--candidates、--from-markets、--top-wallets、--market-sample、--timeframe、--leaderboard、"
                        "--leaderboard-min-pnl）；"
                        "--max-full、--keep-raw 可以重新给。"
                        "配置里影响判定的键或代码与那次不同时会停下来")
    p.add_argument("--accept-changed-settings", action="store_true",
                   help="与 --resume 一起用：影响判定的设置或代码变了也接着算。已有的结果沿用，其余的按现在的条件从快速筛算起，"
                        "报告开头写明各有几个钱包是用哪一套条件算的")
    p.add_argument("--redo", metavar="文件", default=None,
                   help="与 --resume 一起用：文件里的钱包丢弃已有的结果，从快速筛重算（每行一个地址，或带 wallet 列的 CSV）")
    p.add_argument("--redo-review", action="store_true",
                   help="与 --resume 一起用：已有结果是 needs_review 的钱包全部重算")
    p.add_argument("--candidates", help="候选清单：每行一个地址的文本，或带 wallet 列的 CSV（如 wallet_mentions.csv）")
    p.add_argument("--from-markets", type=int, default=0, metavar="N", help="从 N 个已结束的短周期市场里取活跃钱包")
    p.add_argument("--top-wallets", type=int, default=None, metavar="N",
                   help="--from-markets 按这些市场里的成交额取前 N 个钱包作候选（默认见配置 screen.from_markets_top_wallets；"
                        "0 表示不限）")
    p.add_argument("--market-sample", choices=["recent", "spread"], default=None,
                   help="--from-markets 怎样取市场：recent 取最近结束的 N 个；spread 在最近 30 天里均匀取 N 个回合"
                        "（固定种子，可复现）。默认随预设：crypto5m、crypto15m 是 spread")
    p.add_argument("--leaderboard", action="store_true", help="加入官方 crypto 排行榜（月榜和总榜各取前 100 名）")
    p.add_argument("--leaderboard-min-pnl", default=None, metavar="金额",
                   help="与 --leaderboard 一起用：总榜一直往下翻到盈利低于这个数（USDC）为止，至少仍取前 100 名，不设别的上限；月榜不变"
                        "（默认见配置 screen.leaderboard_min_pnl，不写就只取前 100 名）。候选多一个，快速筛就多几十到上百次请求")
    p.add_argument("--preset", default=None, help="筛选预设：v2（默认）、v1、crypto15m、crypto5m")
    p.add_argument("--timeframe", default=None, help="--from-markets 取哪种周期的市场：5m 或 15m（默认随预设）")
    p.add_argument("--as-of", default=None, help="统计窗口的终点：日期，或 last-trade（该钱包最后一次成交那天的结束）")
    p.add_argument("--window-days", type=int, default=None, help="统计窗口天数（v2 默认 180，不能少于 60）")
    p.add_argument("--max-full", type=int, default=None,
                   help="最多对多少个钱包拉全量（默认见配置）。写 0 是只做快速筛：一个都不拉，超大钱包的窗口拉取也不做，"
                        "通过了快速筛的标成“未评估，不是不合格”")
    p.add_argument("--keep-raw", action="store_true", help="算完一个钱包后不删它的原始响应")
    p.set_defaults(func=cmd_screen)

    p = sub.add_parser("export", help="导出 trades、transfers、positions、prices、pnl_summary")
    p.add_argument("wallet", metavar="钱包")
    p.add_argument("--format", default=None, help="逗号分隔：csv,json,jsonl,parquet（默认 csv,parquet）")
    p.set_defaults(func=cmd_export)

    p = sub.add_parser("chain-recover", help="链上重建：只凭链上日志重建全部交易，并与链上余额、官方数字核对")
    p.add_argument("wallet", metavar="钱包")
    p.add_argument("--source", choices=["etherscan", "rpc-logs", "both"], default=None,
                   help="链上数据来源：etherscan（区块浏览器账户接口，要 ETHERSCAN_API_KEY；有密钥时是默认值，"
                        "但交易数超过 chain.etherscan.max_txs_default 时要明确写出）、"
                        "rpc-logs（按钱包地址扫描日志，免密钥；没有密钥时是默认值）、both（两种都做并逐交易比对）")
    p.add_argument("--from-block", type=int, default=None, help="起点区块（不写就沿用这个钱包上一次的起点；从没做过、或者加了 --force，用配置 chain.logs_scan.start_block）")
    p.add_argument("--to-block", type=int, default=None, help="终点区块（默认是最新区块减去确认数）")
    p.add_argument("--force", action="store_true", help="不用上次的断点，从头重新取")
    p.add_argument("--with-receipts", action="store_true",
                   help="来源是 rpc-logs 时也取每笔交易的回执（补 gas，并核对回执里的日志与扫描结果一致）")
    p.add_argument("--page-values", metavar="键=值,…",
                   help="官方网页上人工读取的数字，写进 official_page.json 再生成核对报告："
                        "profit_loss、predictions、volume、positions_value、read_at_utc、note")
    p.add_argument("--page-fetch", action="store_true",
                   help="对个人主页发一次 GET，读出页面内嵌的统计数字（headlinePnl、trades、volume 等），写进 "
                        "official_page.json 的 page_embedded 一栏；读不到时不报错，报告里写明原因")
    p.set_defaults(func=cmd_chain_recover)

    p = sub.add_parser("run", help="一条命令：fetch → markets → build → verify-chain → reconcile → export")
    p.add_argument("wallets", nargs="+", metavar="钱包")
    p.add_argument("--since", default="all", help="all（默认）、90d 这样的时长，或日期；不是 all 时只做时间窗口的核对")
    p.add_argument("--sample", type=int, default=None, help="链上抽样笔数（默认 60）")
    p.add_argument("--seed", type=int, default=None, help="抽样的随机种子")
    p.add_argument("--explain-top", type=int, default=None, help="对账时差额最大的几个市场用链上回执判断哪边正确（默认 10）")
    p.add_argument("--format", default=None, help="导出格式，逗号分隔（默认 csv,parquet）")
    p.add_argument("--chain", action="store_true", help="导出之前再做链上重建（chain-recover），并与接口账本逐交易对照")
    p.add_argument("--chain-source", choices=["etherscan", "rpc-logs", "both"], default=None,
                   help="--chain 时链上数据的来源（同 chain-recover 的 --source）")
    p.add_argument("--chain-from-block", type=int, default=None,
                   help="--chain 时的起点区块（同 chain-recover 的 --from-block；不写就沿用上一次的起点）")
    p.add_argument("--page-fetch", action="store_true",
                   help="--chain 时先读一次个人主页的内嵌统计数字，与链上重建值核对（同 chain-recover 的 --page-fetch）")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("schedule", help="按配置定时执行")
    g = p.add_mutually_exclusive_group()
    g.add_argument("--once", action="store_true", help="执行一轮到期的任务后退出（默认）")
    g.add_argument("--loop", action="store_true", help="一直运行，每 30 秒检查一次")
    p.set_defaults(func=cmd_schedule)
    return ap


def failure(exc: Exception) -> tuple[int, str]:
    """一个错误对应的退出码，和给用户看的说明（密钥已隐去）。不认识的错误把经过记进日志。"""
    from pm_data.collectors.chain import NodeFailure
    from pm_data.collectors.etherscan import EtherscanError, EtherscanKeyError
    text = redact(str(exc))
    if isinstance(exc, (UsageError, ConfigError, EtherscanKeyError)):
        return EXIT_USAGE, f"参数错误：{text}"
    if isinstance(exc, DiskSpaceError):
        return EXIT_ERROR, f"磁盘空间不足：{text}"
    if isinstance(exc, HttpError):
        return EXIT_UNAVAILABLE, f"接口不可用（{f'HTTP {exc.status_code}' if exc.status_code else '连接失败'}）：{text[:300]}"
    if isinstance(exc, PaginationError):
        return EXIT_UNAVAILABLE, f"接口返回的数据不符合预期：{text}"
    if isinstance(exc, NodeFailure):
        return EXIT_UNAVAILABLE, f"Polygon 节点不可用：{text[:300]}"
    if isinstance(exc, EtherscanError):
        return EXIT_UNAVAILABLE, f"区块浏览器接口不可用：{text[:300]}"
    log.error("unhandled error", exc_info=exc)
    return EXIT_ERROR, f"运行错误：{type(exc).__name__}: {text[:300]}"


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    PROGRESS.configure(enabled=not args.quiet and sys.stderr.isatty(), command=args.cmd)
    try:
        return int(args.func(args) or 0)
    except KeyboardInterrupt:
        print("已中断。重新执行同一条命令会从断点继续。", file=sys.stderr)
        return EXIT_INTERRUPTED
    except Exception as exc:  # noqa: BLE001 - 命令行的最后一道防线
        code, message = failure(exc)
        print(message, file=sys.stderr)
        return code


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())

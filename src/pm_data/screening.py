"""阶段 A：筛选盈利钱包。

分两步：先用官方统计、每日盈亏曲线和 /v2/positions 的逐市场记录快速筛（只用能从官方数据准确得到的条件
淘汰：成交笔数、已实现盈利；v2 还有最大回撤）；通过的再拉全量历史，按每次平仓计算精确指标。
胜率和利润集中度要按平仓次数算，只在第二步判定；第一步只列出按市场统计的数值作参考。
只做了第一步的钱包标 needs_review，不会标成 selected。

短周期预设（crypto5m、crypto15m）：硬性条件是该周期涨跌市场的盈利、日均成交和
活跃天数（missed_conditions）；胜率和两种回撤都不淘汰，只用来标注风险（risk_flags、risk_level）。成交超过规模上限的钱包不拉
全量，按最近 30 天评估：回合开始时刻落在最近 30 天内的该周期市场，它们的全部成交和结算都计入（recent_metrics）。快速筛对
频率和活跃天数只用上界淘汰：上界都不够的才淘汰，说不准的留给第二步。

一轮筛选要跑几个小时，所以边算边落盘：候选清单、参数、影响判定的设置和代码标识在运行一开始写进
screening/<运行编号>/run_state.json，每个钱包每一步算完就往 partial.jsonl 追加一行，然后才清理它的明细。
单个钱包的任何异常只影响它自己；中断（Ctrl-C、kill）或整轮性的错误（磁盘空间不足、接口整体不可用：连续很多个钱包都连不
上）发生时，已有的结果照常写出，没算完的钱包标 not_evaluated_run_interrupted。`pm-data screen --resume <运行编号>`
接着算，已经算完的不重算；设置或代码变了时停下来，除非明确接受。
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import re
import shutil
import threading
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from functools import lru_cache
from importlib import resources
from pathlib import Path
from typing import Any, Collection, Mapping

from pm_data.clean import D0, TIMEFRAME_SECONDS, dec, is_combo, is_wallet, iso, parse_updown_slug, short, unix
from pm_data.collectors.data_api import normalize_position
from pm_data.config import unreadable
from pm_data.dq import CASH_OK, MANY_WALLETS, official_token_pnl
from pm_data.http import HttpError
from pm_data.incremental import now_unix, resolve_since
from pm_data.log import get_logger, log_event, redact
from pm_data.metrics import closing_metrics, daily_curve_drawdown
from pm_data.scoring import score_wallets

log = get_logger("screening")

PURGE_TABLES = {"api_activity": "wallet", "api_trades": "wallet", "fact_trades": "query_wallet",
                "fact_activity": "query_wallet", "ledger_full": "wallet", "positions_event_driven": "wallet",
                "positions_event_driven_costed": "wallet", "positions_snapshot_daily": "wallet"}


class ScreenUnavailable(Exception):
    """筛选要用的接口给不出数据（不是参数写错了）：命令以退出码 3 结束。"""


# 绝对路径：/a/b…，或 C:\a\b…。前面紧挨着字母、数字、点、冒号、斜杠的不算（那是网址的一部分）
_ABS_PATH_RE = re.compile(r"(?<![\w.:/\\-])(?:[A-Za-z]:[\\/]|/)(?:[^\s/\\:'\"<>|(),;，。；：（）]+[\\/])+"
                          r"[^\s/\\:'\"<>|(),;，。；：（）]*")


def strip_local_paths(text: str) -> str:
    """把本机的绝对路径换成“<本机路径>/文件名”。第一级目录在本机不存在的（接口路径 /v2/positions 之类）原样保留。"""
    def repl(m: re.Match) -> str:
        path = m.group(0)
        parts = [x for x in re.split(r"[\\/]", path) if x]
        if path.startswith("/") and not os.path.isdir("/" + parts[0]):
            return path
        return "<本机路径>/" + parts[-1]
    return _ABS_PATH_RE.sub(repl, text)


def safe_error(exc: BaseException, limit: int = 200) -> str:
    """写进筛选结果 error 字段的异常文本：类型加信息，先隐去密钥（redact），再把本机绝对路径换成文件名，最后截短。
    顺序不能反：先截短的话，密钥可能被截成半截而认不出来。"""
    return strip_local_paths(str(redact(f"{type(exc).__name__}: {exc}")))[:limit]


def is_outage(exc: BaseException) -> bool:
    """这次失败说明接口整体不可用（连不上、网关报错、被限流），而不是这一个钱包自己的问题（例如固定答 500）。"""
    return isinstance(exc, HttpError) and exc.status_code in (None, 429, 502, 503, 504)


FAILED_CODES = ("quick_failed", "full_history_failed", "recent_window_failed")     # 这个钱包出错了，没有得到结论


def with_error(r: dict, exc: BaseException) -> dict:
    """出错的钱包的结果：说明以错误信息开头，原来的说明接在后面——反过来的话，真正的错误在报告里会被盖住。"""
    err = safe_error(exc)
    return {**r, "error": err, "reason_detail": "；".join(x for x in (err, r.get("reason_detail")) if x)}


def failures(results: list[dict]) -> tuple[int, str]:
    """(出错的钱包数, 各种出错的个数)。"""
    count = Counter(c for r in results for c in r.get("reason_codes") or [] if c in FAILED_CODES)
    return sum(count.values()), "、".join(f"{c} {count[c]}" for c in FAILED_CODES if count[c])


NO_DATA_CODES = ("official_data_unavailable", "official_recent_stats_unavailable")     # 官方有应答，判定要用的数却用不了


def without_data(results: list[dict]) -> tuple[int, str]:
    """(官方数据用不了、因此没有结论的钱包数, 各种原因的个数)。出错的在 failures 里数，这里不重复。它们都停在快速筛，续跑时会重做。"""
    codes = [r.get("reason_codes") or [] for r in results]
    count = Counter(c for cs in codes if not set(FAILED_CODES) & set(cs) for c in cs if c in NO_DATA_CODES)
    return sum(count.values()), "、".join(f"{c} {count[c]} 个" for c in NO_DATA_CODES if count[c])


# ------------------------------------------------------------------ 候选
def read_candidates(path: str) -> tuple[list[tuple[str, str]], int]:
    """候选清单：每行一个地址的文本，或 CSV（有 wallet 列的用那一列，例如 Information 导出的 wallet_mentions.csv；没有的取每行
    第一个是地址的格子）。# 后面是说明，空行跳过。返回 (钱包, 不是钱包地址的行数)，表头不算在内。"""
    p = Path(path)
    rows = [[c.strip().lower() for c in row] for row in csv.reader(
        line.split("#")[0] for line in p.read_text(encoding="utf-8-sig").splitlines())]
    rows = [row for row in rows if any(row)]
    column = None
    if rows and not any(is_wallet(c) for c in rows[0]) and ("wallet" in rows[0] or len(rows[0]) > 1):    # 表头
        column = rows[0].index("wallet") if "wallet" in rows[0] else None
        rows = rows[1:]
    out, seen, bad = [], set(), 0
    for row in rows:
        cells = row if column is None else row[column:column + 1]
        w = next((c for c in cells if is_wallet(c)), None)
        if w is None:
            bad += 1
        elif w not in seen:
            seen.add(w)
            out.append((w, f"file:{p.name}"))
    return out, bad


def wallet_file(flag: str, path: str) -> tuple[list[tuple[str, str]], int]:
    """命令行给的钱包清单（见 read_candidates）；文件读不出是参数错误。"""
    from pm_data.cli import UsageError
    try:
        return read_candidates(path)
    except (OSError, UnicodeDecodeError) as exc:
        raise UsageError(f"读不出 {flag} 的文件 {path}：{unreadable(exc)}") from exc


def candidates_from_markets(app, n_markets: int, timeframe: str, top: int, sample: str = "recent"
                            ) -> tuple[list[tuple[str, str]], dict]:
    """n 个已结束的短周期市场的全部成交，按钱包汇总成交额，取前 top 个（0 表示不限）。
    sample：recent 取最近结束的 n 个（只覆盖很少几个开始时刻）；spread 在最近 screen.market_sample_days 天里
    均匀取 n 个回合（固定种子，可复现），screen.market_sample_coins 里的币种各取一样多。"""
    cfg = app.cfg
    sinfo: dict[str, Any] = {}
    if sample == "spread":
        days = int(cfg.get("screen.market_sample_days", 30))
        markets, sinfo = app.gamma.spread_closed_updown(
            timeframe, n_markets, now_unix(), days, list(cfg.get("screen.market_sample_coins") or []),
            int(cfg.get("screen.market_sample_seed", 20261224)), int(cfg.get("screen.market_sample_tries", 3)))
        sinfo["sample_days"] = days
    else:
        markets = app.gamma.recent_closed_updown(timeframe, n_markets, now_unix(), list(cfg.get("screen.coins", [])))
    vol: dict[str, Decimal] = defaultdict(lambda: D0)
    fills = 0
    per_market = []
    for m in markets:
        cid = str(m.get("conditionId") or "").lower()
        seen: set[str] = set()
        n = 0
        for t in app.data.market_trades(cid):
            w = str(t.get("proxy_wallet") or "").lower()
            if not is_wallet(w):
                continue
            vol[w] += (dec(t.get("size"), D0) or D0) * (dec(t.get("price"), D0) or D0)
            seen.add(w)
            n += 1
        fills += n
        start = (parse_updown_slug(m.get("slug")) or {}).get("start")
        per_market.append({"slug": m.get("slug"), "start_utc": iso(start), "fills": n, "wallets": len(seen)})
    ranked = sorted(vol.items(), key=lambda kv: (-kv[1], kv[0]))[:top or None]
    starts = sorted(x["start_utc"] for x in per_market if x["start_utc"])
    info = {"markets": len(markets), "market_slugs": [m.get("slug") for m in markets], "fills": fills,
            "wallets_seen": len(vol), "top": top, "taken": len(ranked), "timeframe": timeframe, "sample": sample,
            "per_market": per_market, "date_from": starts[0] if starts else None,
            "date_to": starts[-1] if starts else None, "start_times": len(set(starts)),
            "skipped": sinfo.get("skipped", 0), **{k: v for k, v in sinfo.items() if k != "skipped"}}
    return [(w, f"markets:{timeframe}") for w, _ in ranked], info


def no_markets_text(timeframe: str, sample: str, minfo: dict, cfg) -> str:
    """--from-markets 一个市场都没有取到时的说明：查了几次、是什么情况。这是接口给不出数据，不是参数写错了。"""
    tail = ("每次接口都正常应答，但没有返回 slug 相符的已结束市场。可能的原因：接口的参数或 slug 的规则变了，"
            "或这段时间没有这种周期的市场。候选市场一个都没有，没有继续筛选")
    if sample == "spread":
        return (f"spread 取样没有取到任何已结束的 {timeframe} 涨跌市场：在最近 {minfo.get('sample_days')} 天里计划了 "
                f"{minfo.get('planned')} 个回合，向 Gamma 按 slug 查询了 {minfo.get('lookups')} 次（每个回合最多试 "
                f"{int(cfg.get('screen.market_sample_tries', 3))} 次：原定的回合和相邻的回合），{tail}")
    return (f"{sample} 取法没有取到任何已结束的 {timeframe} 涨跌市场：从最近的回合往前，向 Gamma 按 slug 逐个查询，{tail}")


def leaderboard_min_pnl(args, cfg) -> Decimal | None:
    """总榜往下翻到盈利低于多少为止：命令行的 --leaderboard-min-pnl 优先，其次是配置。None：与月榜一样只取前 leaderboard_top 名。"""
    from pm_data.cli import UsageError
    name, value = "--leaderboard-min-pnl", getattr(args, "leaderboard_min_pnl", None)
    if value is None:
        name, value = "screen.leaderboard_min_pnl", cfg.get("screen.leaderboard_min_pnl")
    if value is None:
        return None
    amount = None if isinstance(value, bool) else dec(value)
    if amount is None or amount <= 0:
        raise UsageError(f"{name} 要写一个大于 0 的金额（USDC，不带逗号），现在是 {value!r}")
    return amount


def board_down_to(app, top: int, min_pnl: Decimal) -> tuple[list[dict], bool]:
    """总榜从第一名往下翻，到盈利低于 min_pnl 为止，至少取前 top 名，不设别的上限。翻页途中榜单会变，相邻两页可能重复同一个
    钱包：按钱包去重。返回 (行, 有没有翻到低于 min_pnl 的；False 是榜已经到头了)。"""
    rows, seen = [], set()
    for page in app.data.iter_pages("/v2/leaderboard", {"category": "crypto", "time_period": "all", "sort_by": "PNL"}):
        if page.items and all(dec(r.get("pnl")) is None for r in page.items):
            raise ScreenUnavailable(f"官方总榜的第 {page.page_no + 1} 页没有给出一个能用的盈利（pnl），不知道该翻到哪里为止。"
                                    f"不写 --leaderboard-min-pnl 就只取前 {top} 名")
        for r in page.items:
            w, pnl = str(r.get("user_id") or "").lower(), dec(r.get("pnl"))
            if len(rows) >= top and pnl is not None and pnl < min_pnl:
                return rows, True
            if w not in seen:
                seen.add(w)
                rows.append(r)
    return rows, any(p is not None and p < min_pnl for p in (dec(r.get("pnl")) for r in rows))


def candidates_from_leaderboard(app, top: int, min_pnl: Decimal | None = None) -> tuple[list[tuple[str, str]], dict]:
    """官方 crypto 排行榜：月榜和总榜各取前 top 名（不翻完整个榜）。min_pnl 给出时，总榜一直往下翻到盈利低于它为止（见
    board_down_to）；月榜是 30 天的盈亏，拿总盈利的门槛去截没有意义，不变。返回 (候选, 两个榜各取了多少名、翻到哪里)。"""
    out, info, last = [], {}, {}
    for period in ("month", "all"):
        if min_pnl is not None and period == "all":
            rows, info["reached_min"] = board_down_to(app, top, min_pnl)
        else:
            rows = app.data.leaderboard("crypto", period, "PNL", top)
        info[period] = len(rows)
        if rows:
            rank, pnl = dec(rows[-1].get("rank")), dec(rows[-1].get("pnl"))
            last[period] = {"rank": None if rank is None else int(rank), "pnl": None if pnl is None else str(pnl)}
        for r in rows:
            w = str(r.get("user_id") or "").lower()
            if is_wallet(w):
                out.append((w, f"leaderboard:{period}"))
    return out, {k: info[k] for k in ("month", "all")} if min_pnl is None else {
        **info, "top": top, "min_pnl": format(min_pnl, "f"), "last": last}


def leaderboard_text(board: dict) -> str:
    """给了 --leaderboard-min-pnl 时，两个榜各取到哪里：总榜和月榜的名数、截止的盈利、最后一名是第几名和盈利多少。"""
    def last(period: str) -> str:
        x = board["last"].get(period)
        return f"（最后一名是第 {_count(x['rank'])} 名，盈利 {_money(dec(x['pnl']))}）" if x else ""
    line = f"{dec(board['min_pnl']):,f}"
    return ("排行榜候选：" + ("总榜没有返回任何钱包" if not board["all"] else f"总榜取 {board['all']:,} 名{last('all')}，" + (
        f"往下翻到盈利低于 {line} 为止（至少取前 {board['top']} 名）" if board["reached_min"] else
        f"翻到了榜尾，最后一名的盈利仍不低于 {line}：接口没有列出更靠后的，可能还有漏掉的"))
            + f"；月榜是最近 30 天的盈亏，不按这个数截，仍取前 {board['top']} 名：实际 {board['month']:,} 名{last('month')}")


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
    """官方逐代币记录（两种状态都取，读完所有页；CLOSED 默认按盈亏降序，没读完就计算会严重高估胜率）。
    先读 OPEN：两次之间赎回的仓位会从 OPEN 挪到 CLOSED，反过来读就两边都看不到它。两边都有时留 OPEN 那一行。"""
    seen: dict[tuple, dict] = {}
    for status in ("OPEN", "CLOSED"):
        for p in app.data.positions(wallet, status, store=False):
            seen.setdefault((p["proxy_wallet"], p["token_id"]), p)
    return list(seen.values())


OFFICIAL_SLACK = Decimal("0.95")     # 官方逐市场的合计会比按成交算出的少一点（真实数据里最多少 1.8%）：低于门槛的 95% 才淘汰
OFFICIAL_FILLS_SLACK = Decimal("0.85")     # 官方的成交笔数会少记（独立复算的真实钱包里最多少 10.7%）：低于下限的 85% 才淘汰


def official_near(profit: Decimal | None, preset: dict) -> bool:
    """官方逐市场的合计够不够得着盈利门槛：差得不多的，要按真实成交算过才知道。"""
    line = Decimal(str(preset.get("min_profit", 50000)))
    return profit is not None and profit >= min(line, line * OFFICIAL_SLACK)


def count_conflict(fills: int, traded: int | None, listed: int | None) -> str:
    """官方的成交笔数和市场数对不上时的说明，对得上时为空。对不上的不拿来淘汰，由第二步按真实成交判定；也不能拿来断定一共缺几笔。
    traded：官方统计里的市场数，一个市场至少一笔成交，笔数比它还少（或者有成交、它却是 0），两个数至少有一个是错的。listed：官方逐市场
    记录里的市场数。"""
    if traded is not None and (fills < traded or (fills and not traded)):
        return f"官方统计自相矛盾：成交 {fills:,} 笔，市场却有 {traded:,} 个（一个市场至少一笔成交），没有拿这两个数淘汰"
    if listed and fills < listed:
        return (f"官方统计对不上：成交 {fills:,} 笔，逐市场记录里却有 {listed:,} 个市场（只拆分、或从别处转入的也会有记录），"
                f"没有拿笔数淘汰")
    return ""


CURVE_GAP = 3 * 86400     # 官方每日曲线从第一次交易起逐日都有点，停止交易以后也一直有：边界之前这么久都没有点，就是没有给全


def window_curve(points: list[dict], fills: int, start: int, end: int) -> tuple[list[tuple[int, Decimal]], str]:
    """官方每日曲线落在窗口里的点（减去起点的数），和“窗口盈利算不出来”的原因（算得出时为空）。

    窗口盈利是起点（窗口之前的最后一个点）和终点（窗口里的最后一个点）相减：这两个点没有、没有给出数、或者离边界太远的，算不出来，
    不能当成 0，也不能拿旧的数顶替。中间的点用不了，只是按天的回撤少看几天。第一个点就在窗口之后，才是窗口里没有交易。"""
    value = {unix(p["timestamp"]): dec(p.get("realized_market_pnl")) for p in points if p.get("timestamp") is not None}
    before, within = sorted(t for t in value if t <= start), sorted(t for t in value if start < t <= end + 86400)
    if not value:
        return [], "一个点都没有给出" if fills else ""
    base = value[before[-1]] if before else D0
    if before and start - before[-1] > CURVE_GAP:
        base, why = None, f"在窗口起点（{iso(start)[:10]}）之前只到 {iso(before[-1])[:10]}"
    elif before and not within:
        why = "在窗口里一个点都没有"
    elif base is None or (within and value[within[-1]] is None):
        why = "在窗口的起点或终点没有给出已实现盈亏（realized_market_pnl 不是数字）"
    elif within and min(end, now_unix()) - within[-1] > CURVE_GAP:
        why = f"只到 {iso(within[-1])[:10]}，窗口到 {iso(end)[:10]}"
    else:
        why = ""
    return [] if base is None else [(t, v - base) for t in within if (v := value[t]) is not None], why


def quick_screen(app, wallet: str, preset_name: str, preset: dict, as_of: str | None, window_days: int | None
                 ) -> dict[str, Any]:
    cfg = app.cfg
    min_peak = Decimal(str(cfg.get("screen.drawdown_min_peak", 1000)))
    out: dict[str, Any] = {"wallet": wallet, "status": "needs_review", "reason_codes": [], "stage": "quick"}
    stats = app.data.user_stats(wallet, store=False)
    atp = stats.get("all_time_pnl") or {}
    out["trade_count"] = atp.get("trade_count")
    out["official_markets"] = stats.get("trades")
    out["official_economic_pnl"] = dec(atp.get("economic_pnl"))
    out["official_position_pnl"] = dec(atp.get("position_pnl"))
    out["official_income"] = dec(atp.get("wallet_income"))        # 返佣和奖励：只列出来，不算进盈利
    if not stats:
        out.update(status="rejected", reason_codes=["no_official_stats"])
        return out
    if out["trade_count"] is None and stats.get("trades") == 0:
        out["trade_count"] = 0                 # 官方的市场数是 0：从没交易过的账户，本来就没有累计统计
    if out["trade_count"] is None:             # 有应答、却缺笔数：不知道做了多少笔，也判断不了规模，不能当成 0 笔淘汰
        out.update(reason_codes=["official_data_unavailable"], reason_detail="官方统计有应答，但没有给出成交笔数，没法判断")
        return out
    end, stopped, last = resolve_as_of(app, wallet, as_of)
    days = int(window_days or preset.get("window_days", 180))
    start = end - days * 86400
    # 最后一笔成交是什么时候，这一步不知道（--as-of last-trade 除外）：留空，第二步由真实成交填
    out.update(as_of_ts=end, window_start_ts=start, window_days=days,
               stopped_trading=stopped if as_of == "last-trade" else None, last_trade_ts=last,
               basis="full_history", hard_conditions=hard_conditions_text(preset_name, preset))
    reasons: list[str] = []
    lacking: list[str] = []                    # 判定要用、官方却没有给出的数：不能当成 0。没有别的原因淘汰它时转人工
    fills, traded = out["trade_count"], out["official_markets"]
    tf = preset.get("timeframe")
    too_large = out["trade_count"] > int(cfg.get("screen.max_fills_full", 500000))
    if tf and too_large:
        # 超过规模上限的钱包不拉全量，也不去翻它的全部持仓（持仓接口没有时间过滤，大户有几十万个持仓）：
        # 改走近期窗口，按最近 30 天评估，单独标明口径
        return recent_quick(app, wallet, preset, out, days)
    # 逐市场记录只在按周期筛选时需要（按市场算窗口内的盈利）；v2、v1 用官方统计和每日曲线就够了，
    # 按市场统计的参考值在第二步由全量数据给出。笔数太少、注定不合格的也读：报告里要看得到它赚了多少、参与了几天
    # （真实的一轮里，这些钱包只占快速筛用时的 1.2%）
    pos = _positions(app, wallet) if tf else []
    by_market: dict[str, dict] = {}
    for p in pos:
        m = by_market.setdefault(p["condition_id"] or p["token_id"], {"pnl": D0, "slug": p["slug"],
                                                                       "neg_zero": False, "blank": False})
        m["pnl"] += official_token_pnl(p)
        m["blank"] |= p["total_pnl"] is None
        if p["module"] == "neg_risk" and p["status"] == "CLOSED" and (p["total_pnl"] or D0) == 0:
            m["neg_zero"] = True
    out["positions_markets"] = len(by_market) if tf else None
    conflict = count_conflict(fills, traded, out["positions_markets"])
    if any(m["neg_zero"] for m in by_market.values()):
        out["official_pnl_hint"] = "official_pnl_unreliable"      # 新一代合约上自行赎回的多结果市场，官方可能不记
    if tf:
        # 只看这个周期的涨跌市场；按 slug 里的开始时间归到每一天，逐天累计
        per_day: dict[int, Decimal] = defaultdict(lambda: D0)
        in_window, may_trade, floating, blank, now = [], set(), D0, 0, now_unix()
        for m in by_market.values():
            info = parse_updown_slug(m["slug"])
            if not info or info["timeframe"] != tf:
                continue
            may_trade.update(possible_fill_days(info["start"], tf, start, end))
            if start <= info["start"] <= end:
                in_window.append(m["pnl"])
                blank += m["blank"]
                per_day[info["start"] // 86400 * 86400] += m["pnl"]
                if m["pnl"] < 0 and info["start"] + TIMEFRAME_SECONDS[tf] + SETTLING > now:
                    floating -= m["pnl"]         # 没走完的回合的浮亏：第二步不计没走完的回合，不能拿它淘汰
        wins = [v for v in in_window if v > 0]
        cum, pts = D0, []
        for d in sorted(per_day):
            cum += per_day[d]
            pts.append((d, cum))
        dd = daily_curve_drawdown(pts, min_peak)
        out.update(window_profit=cum, _floating=floating, tf_markets=len(in_window), active_days=len(per_day),
                   daily_drawdown_pct=dd["max_drawdown_pct"],
                   win_rate_by_market=(len(wins) / len(in_window)) if in_window else None,
                   concentration_by_market=float(max(wins) / sum(wins, D0)) if wins else None)
        # 频率和活跃天数在这一步只有上界：上界都不够的才淘汰，说不准的留给第二步按真实成交判定（不错杀）。
        # 短周期预设不用回撤淘汰：按天曲线的回撤只列出来，供参考
        need, over = frequency_lines(preset)
        least, details = math.ceil((over + 1) * need), []
        if out["trade_count"] < least * OFFICIAL_FILLS_SLACK and not conflict:
            reasons.append("too_few_trades")
            details.append(f"官方成交一共 {out['trade_count']:,} 笔（全部市场、全部时间），而活跃天数大于 {over}、日均成交不少于 "
                           f"{preset.get('min_daily_trades', 10)} 至少要 {least:,} 笔（官方的笔数可能少记，低于它的 "
                           f"{share_text(OFFICIAL_FILLS_SLACK)} 才在这一步淘汰）")
        near = official_near(cum + floating, preset)
        if not near and blank:
            lacking.append(f"官方逐市场记录里，窗口内有 {blank} 个 {tf} 涨跌市场没有给出盈亏（total_pnl），其余的合计 {cum:.2f}")
        elif not near:
            reasons.append("profit_below_min")
            details.append(f"官方逐市场记录里，窗口内 {tf} 涨跌市场盈利 {cum:.2f}（门槛 {preset.get('min_profit', 50000)}；官方记录可能"
                           f"少记一点，低于门槛的 {share_text(OFFICIAL_SLACK)} 才在这一步淘汰）")
        # 成交的日子多半就是回合所在的日子，提前下单的会多出各自的前一天，所以按参与天数的两倍算。may_trade 再管两种少见的
        # 情况：当天最后几个回合在午夜之后还有成交；窗口外的回合在窗口里有成交
        most = max(2 * len(per_day), len(may_trade))
        if most <= over:
            reasons.append("active_days_not_over_min")
            details.append(f"参与的 {tf} 回合只落在 {len(per_day)} 个 UTC 日，算上提前一天的下单，有成交的最多 {most} 天，"
                           f"活跃天数要大于 {over}")
        if details:
            out["reason_detail"] = "；".join(details)
    else:
        inside, trouble = window_curve(app.data.user_pnl(wallet, store=False), fills, start, end)
        profit: Decimal | None = None if trouble else inside[-1][1] if inside else D0
        dd = daily_curve_drawdown(inside, min_peak)
        out.update(window_profit=profit, daily_drawdown_pct=dd["max_drawdown_pct"], curve_points=len(inside))
        if preset_name == "v2":
            if out["trade_count"] < min(int(preset.get("min_trades", 200)), int(preset.get("min_sells", 80))) and not conflict:
                reasons.append("too_few_trades")
            if profit is None:
                lacking.append("官方每日曲线" + trouble)
            elif profit < Decimal(str(preset.get("min_realized_profit", 1000))):
                reasons.append("profit_below_min")
            if dd["max_drawdown_pct"] is not None and dd["max_drawdown_pct"] > float(preset.get("max_drawdown", 0.35)):
                reasons.append("drawdown_above_max")
        else:    # v1
            if out["trade_count"] < int(preset.get("min_trades", 30)) and not conflict:
                reasons.append("too_few_trades")
            if traded is None:
                lacking.append("官方统计没有给出市场数")
            elif traded < int(preset.get("min_markets", 3)) and not conflict:
                reasons.append("too_few_markets")
    if reasons:
        out.update(status="rejected", reason_codes=reasons)
    elif too_large:
        out.update(status="needs_review", reason_codes=["too_large_for_full_history"])
    elif lacking:
        out.update(status="needs_review", reason_codes=["official_data_unavailable"], reason_detail=f"{'；'.join(lacking)}，没法判断")
    else:
        out.update(status="passed_quick", reason_codes=[])
    if conflict:
        out["reason_detail"] = "；".join(x for x in (out.get("reason_detail"), conflict) if x)
    if out.get("official_pnl_hint") and out["status"] != "rejected" and not tf:      # 短周期的盈利不靠官方合计，见 judge_full
        out["reason_codes"] = out["reason_codes"] + ["official_pnl_unreliable"]
        if out["status"] == "passed_quick":
            out["status"] = "needs_review_full"       # 仍然拉全量，但结论转人工复核
    return out


# ------------------------------------------------------------------ 超大钱包：近期窗口口径
RECENT_FIELDS = (("official_recent_fills", "trade_count"), ("official_recent_pnl", "realized_pnl"),
                 ("official_recent_fees", "fees_paid"), ("official_recent_income", "wallet_income"),
                 ("official_recent_volume_usdc", "volume_usdc"))


def prorated_raw(preset: dict, recent_days: int, window_days: int) -> Decimal:
    """按天数折算的值 = min_profit × 近期窗口天数 ÷ 预设的统计窗口天数（30 天、365 天时约 4,110）。"""
    return Decimal(str(preset.get("min_profit", 50000))) * Decimal(recent_days) / Decimal(max(1, window_days))


def prorated_threshold(preset: dict, recent_days: int, window_days: int) -> Decimal:
    """折算门槛 = min(全额门槛, 按天数折算的值)。统计窗口比近期窗口还短时（--window-days 小于 30），折算值会比
    全额门槛高，盈利够全额门槛的钱包也会被它淘汰，所以封顶在全额门槛。"""
    return min(Decimal(str(preset.get("min_profit", 50000))), prorated_raw(preset, recent_days, window_days))


def prorated_text(preset: dict, recent_days: int, window_days: int) -> str:
    """折算门槛的算式；封顶时写明。"""
    full, raw = Decimal(str(preset.get("min_profit", 50000))), prorated_raw(preset, recent_days, window_days)
    formula = f"{preset.get('min_profit', 50000)} × {recent_days} ÷ {window_days}"
    if raw > full:
        return (f"{formula} = {raw:.2f}，统计窗口比近期窗口短，折算门槛不高于全额门槛，取 "
                f"{preset.get('min_profit', 50000)}，两档相同")
    return formula


def recent_conditions_text(preset: dict, basis_days: int, recent_days: int, window_days: int) -> str:
    low = prorated_threshold(preset, recent_days, window_days)
    return (f"近 {basis_days} 天口径（实际窗口 {recent_days} 天）：回合开始时刻在窗口内的 {preset.get('timeframe')} 涨跌市场，"
            f"全部成交和结算的盈利 ≥ {preset.get('min_profit', 50000)}（full_threshold，不折算）或 ≥ {low:.2f}（prorated_threshold = "
            f"{prorated_text(preset, recent_days, window_days)}）；{frequency_text(preset, '窗口里')}")


SERIES_SHORT = "official_recent_series_short"
SERIES_BLIND_HOURS = 36        # 官方每日曲线的第一个点通常比窗口起点晚 12–24 小时；晚过这么多，开头那几天就看不到了
NOT_REJECTED = "未评估，不是不合格"


def window_steps(cfg, days: int) -> list[int]:
    """依次尝试的窗口天数：先是 days 天，再是 screen.recent_shrink_days 里更短的（默认没有：不缩短窗口）。"""
    return [days] + [int(d) for d in cfg.get("screen.recent_shrink_days") or [] if int(d) < days]


CURVE_LAG = 7200         # 秒。曲线上标着 0 点的点，实际只统计到将近一小时之前（真实数据里最多早 59.7 分钟）；留两小时


def curve_active_days(series: list[tuple[int, dict]], start: int, now: int) -> tuple[int, int] | None:
    """官方每日累计曲线（全部市场）能说明窗口里有几天成交过：(成交笔数有增加的天数, 活跃天数的上界)。

    真实的点在每天 0 点（UTC），相邻两点之间大致就是一个 UTC 日；但每个点都早统计一会儿，前一天最后一小时的成交算进下一段。
    上界是把每段增加可能落在的日子都数上，再加窗口开头、结尾曲线看不到的两段；中间缺了点时，一段跨过的每一天都算。
    任何一个点缺成交笔数、或累计笔数变小过，就说不清，返回 None：不拿它淘汰。"""
    counts = [dec(p.get("trade_count")) for _, p in series]
    if None in counts or any(b < a for a, b in zip(counts, counts[1:])):
        return None
    at = [t for t, _ in series]
    grew = [(a - CURVE_LAG, b) for a, b, m, n in zip(at, at[1:], counts, counts[1:]) if n > m]
    days = {d for a, b in [(start, at[0]), *grew, (at[-1] - CURVE_LAG, now)]
            for d in range(max(a, start) // 86400, (b - 1) // 86400 + 1)}
    return len(grew), len(days)


def recent_quick(app, wallet: str, preset: dict, out: dict, window_days: int) -> dict[str, Any]:
    """近期快速筛：每个钱包一次请求。官方每日累计曲线（interval=1m，约 31 个点）首尾两点相减，就是最近 30 天的
    成交笔数、盈亏（全部市场）、手续费、收入和成交金额。这一步只淘汰两种钱包：最近窗口内没有成交的；曲线里可能有成交的日子
    全算上也不够活跃天数的（见 curve_active_days）。
    硬性条件说的是该周期涨跌市场的盈利，而官方的近期盈亏是全部市场的（别的市场亏了钱，这个数就会偏低），
    不能拿来淘汰，只用来排先后（设了 screen.large_wallet_max 时按它从高到低截取）和写进输出列。
    recent_profit_below_min 只在窗口拉取并算出该周期盈利之后才会出现。
    再用官方的近期成交笔数预估窗口内的数据量：超过 screen.recent_max_fills 的不评估（使用者配置了
    screen.recent_shrink_days 时先依次缩短窗口）。

    官方的点用不了的时候不猜：
    - 时间戳解析不了的点丢弃；剩下不足 2 个点，或首尾两点任一缺成交笔数或盈亏（缺键、null、解析不了）：
      转人工（official_recent_stats_unavailable），不按 0 算。
    - 第一个点晚于“窗口起点 + screen.recent_series_grace_hours（84 小时）”：钱包比窗口新，或接口只给了后半段，
      第一个点之前的累计说不清是哪一天的，首尾相减不代表整个窗口。不做减法，几个官方近期列留空，
      写明 official_recent_series_short，照常进入窗口拉取（窗口里拉到的是真实成交，不依赖这组点）；
      数据量没法事先预估，由窗口拉取边拉边数（见 recent_metrics）。
    - 第一个点晚过 36 小时：开头那几天官方点看不到，不拿曲线数活跃天数；首尾笔数又正好相同时也不能判“没有成交”，
      同样照常进入窗口拉取。"""
    cfg = app.cfg
    basis_days = int(cfg.get("screen.large_wallet_recent_days", 30))
    now = now_unix()
    start = now - basis_days * 86400
    out.update(basis=f"recent_{basis_days}d", as_of_ts=now, window_start_ts=start,
               window_days=basis_days, stopped_trading=None, last_trade_ts=None, threshold_window_days=window_days,
               hard_conditions=recent_conditions_text(preset, basis_days, basis_days, window_days))
    # interval 只认 1m、max 这样的写法（30d、month 会返回 400）；窗口超过 30 天时用整条曲线
    pts = app.data.user_pnl(wallet, interval="1m" if basis_days <= 30 else "max", store=False)
    series, dropped = [], 0
    for p in pts or []:
        t = unix(p.get("timestamp")) if isinstance(p, dict) else None
        if t is None:
            dropped += 1
        else:
            series.append((t, p))
    series.sort(key=lambda x: x[0])
    if len(series) < 2:
        out.update(status="needs_review", reason_codes=["official_recent_stats_unavailable"], reason_detail=(
            f"官方每日曲线只有 {len(series)} 个可用的点"
            + (f"（另有 {dropped} 个点的时间戳解析不了，已丢弃）" if dropped else "") + "，算不出近期的量"))
        return out
    (first_ts, _), (last_ts, last) = series[0], series[-1]
    late = first_ts - start                    # 第一个点比窗口起点晚多少秒

    def fetch_anyway(why: str) -> dict[str, Any]:
        note = (f"{SERIES_SHORT}：官方每日曲线从 {iso(first_ts)} UTC 才开始，{why}：官方近期成交笔数和盈亏留空，"
                f"照常做窗口拉取，数据量在拉取中按实际笔数控制")
        out.update(status="passed_quick_recent", reason_codes=[], recent_days=basis_days, risk_notes=[note],
                   reason_detail=note, official_fills_by_window={}, recent_fills_unknown=True)
        return out

    if late > int(float(cfg.get("screen.recent_series_grace_hours", 84)) * 3600):
        return fetch_anyway(f"只覆盖 {(last_ts - first_ts) / 86400:.1f} 天（钱包比窗口新，或接口只给了后半段），"
                            f"首尾两点相减不代表最近 {basis_days} 天")

    def since(n_days: int) -> int:
        """n 天前的那个点（下标）：不晚于“最后一个点减 n 天”的最后一个点；没有就用第一个点。"""
        return max(0, sum(1 for t, _ in series if t <= last_ts - n_days * 86400) - 1)

    def delta(key: str, n_days: int) -> Decimal | None:
        """最后一个点减 n 天前的那个点；任一边缺这个字段就是 None（不按 0 算）。"""
        a, b = dec(last.get(key)), dec(series[since(n_days)][1].get(key))
        return None if a is None or b is None else a - b

    missing = [f"{name}的 {key}" for name, point in (("第一个点", series[since(basis_days)][1]), ("最后一个点", last))
               for key in ("trade_count", "realized_pnl") if dec(point.get(key)) is None]
    if missing:
        out.update(status="needs_review", reason_codes=["official_recent_stats_unavailable"], reason_detail=(
            f"官方每日曲线首尾两点缺字段（{'、'.join(missing)}），算不出近期的成交笔数和盈亏；不按 0 计算"))
        return out
    fills = int(delta("trade_count", basis_days))
    if fills < 0:
        out.update(status="needs_review", reason_codes=["official_recent_stats_unavailable"], reason_detail=(
            f"官方每日曲线的累计成交笔数在窗口内变小了（首尾相差 {fills:,}），这组点不可用"))
        return out
    if fills == 0 and late > SERIES_BLIND_HOURS * 3600:
        return fetch_anyway(f"比窗口起点晚 {late / 3600:.1f} 小时（超过 {SERIES_BLIND_HOURS} 小时），这之后没有成交，"
                            f"但开头这一段有没有成交看不到")
    for col, key in RECENT_FIELDS:
        out[col] = delta(key, basis_days)
    out["official_recent_fills"] = fills
    out["window_profit"] = out["official_recent_pnl"]
    if fills == 0:
        out.update(status="rejected", reason_codes=["no_trades_in_recent_window"],
                   reason_detail=f"官方统计里最近 {basis_days} 天没有成交")
        return out
    over = frequency_lines(preset)[1]
    seen = None if late > SERIES_BLIND_HOURS * 3600 else curve_active_days(series[since(basis_days):], start, now)
    if seen:
        grew, most = seen
        out["official_recent_active_days"] = grew
        if most <= over:
            out.update(status="rejected", reason_codes=["active_days_not_over_min"], reason_detail=(
                f"官方每日曲线（全部市场）里，最近 {basis_days} 天只有 {grew} 天成交笔数有增加；曲线看不全首尾两天，每个点又早统计"
                f"将近一小时，把可能有成交的日子都算上，活跃天数最多 {most} 天，要大于 {over}"))
            return out
    # 每个可能的窗口预估多少笔；那一天的点缺成交笔数时没法预估（None），留给窗口拉取边拉边数
    limit, steps = int(cfg.get("screen.recent_max_fills", 1500000)), window_steps(cfg, basis_days)
    estimates = {d: (None if delta("trade_count", d) is None else int(delta("trade_count", d))) for d in steps}
    out["official_fills_by_window"] = estimates
    chosen = next((d for d in steps if estimates[d] is None or estimates[d] <= limit), None)
    if chosen is None:
        out.update(status="needs_review", reason_codes=["too_large_even_for_recent_window"], reason_detail=(
            f"官方统计的近期成交笔数：" + "，".join(f"{d} 天 {n:,} 笔" for d, n in estimates.items())
            + f"；超过 screen.recent_max_fills = {limit:,} 笔。{NOT_REJECTED}"))
        return out
    out.update(status="passed_quick_recent", reason_codes=[], recent_days=chosen, window_days=chosen,
               window_start_ts=now - chosen * 86400, recent_fills_unknown=estimates[chosen] is None,
               hard_conditions=recent_conditions_text(preset, basis_days, chosen, window_days))
    return out


class WindowTooLarge(Exception):
    """窗口拉取中实际成交笔数超过了 screen.recent_max_fills。"""

    def __init__(self, days: int, fills: int):
        super().__init__(f"{days} 天窗口内的成交超过 {fills:,} 笔")
        self.days, self.fills = days, fills


def fetch_window(app, wallet: str, days: int, max_fills: int | None = None, force: bool = False) -> dict:
    """近期口径的窗口拉取：只拉成交和活动，不读持仓。从“窗口起点 − screen.recent_warmup_hours”拉起（预热期），窗口里的
    回合提前买入、拆分的份额才都有成本。返回 do_fetch 的结果，另加 window_start_ts（窗口起点）和 run_ts（运行时刻）。
    force：删掉这个钱包已入库的成交和活动，整个重新拉。
    max_fills 不是 None 时边拉边数窗口起点之后的成交，超过就让三路都停下来并抛出 WindowTooLarge——官方的近期成交
    笔数用不了、没法事先预估数据量时用。预热期的成交不算在内。"""
    from pm_data.cli import do_fetch
    now = now_unix()
    start = now - days * 86400
    since = max(1, start - int(float(app.cfg.get("screen.recent_warmup_hours", 26)) * 3600))
    mode = "force" if force else fetch_mode(app, wallet)
    window = {"window_start_ts": start, "run_ts": now}
    if max_fills is None:
        return {**do_fetch(app, wallet, since, mode, positions=False), **window}
    # 接着上次中断的地方拉时，已经入库的那部分也要算
    seen = {"fills": 0 if mode == "force" else app.storage.count(
        "api_trades", "wallet = ? AND variant = 'all' AND ts >= ?", [wallet, start]), "last": False}
    real_specs, real_fetch = app.data.feed_specs, app.data.fetch_wallet

    def specs(w: str) -> dict:
        out = real_specs(w)
        normalize = out["trades_all"].normalize

        def counting(row: dict) -> dict:
            r = normalize(row)
            seen["last"] = r["ts"] is not None and r["ts"] >= start
            seen["fills"] += seen["last"]
            return r
        out["trades_all"].normalize = counting
        return out

    def counted(*args, progress=None, **kw):
        def on_page(feed: str, n: int) -> None:
            if n < 0 and feed == "trades_all" and seen["last"]:      # 换新的查询：最后那一秒的几行会重新取，先减掉
                seen["fills"] += n
            if seen["fills"] > max_fills:              # 三个数据流共用：任何一路翻到下一页都停
                raise WindowTooLarge(days, seen["fills"])
            if progress:
                progress(feed, n)
        return real_fetch(*args, progress=on_page, **kw)

    app.data.feed_specs, app.data.fetch_wallet = specs, counted      # do_fetch 不接收回调：只在这一次拉取期间包一层
    try:
        return {**do_fetch(app, wallet, since, mode, positions=False), **window}
    finally:
        del app.data.feed_specs, app.data.fetch_wallet


def round_start_ts(slug: str | None, window_start_ts: Any = None, start_date: Any = None) -> int | None:
    """市场的回合开始时刻：slug 末尾的 Unix 秒；slug 里取不到时用市场元数据里的开始时间（都没有返回 None）。"""
    info = parse_updown_slug(slug)
    if info:
        return int(info["start"])
    if window_start_ts is not None:
        return int(window_start_ts)
    if isinstance(start_date, datetime):       # 库里的时间不带时区，按 UTC 约定
        return int((start_date if start_date.tzinfo else start_date.replace(tzinfo=timezone.utc)).timestamp())
    return None


GAP_SLUGS_SHOWN = 5          # 说明里最多列出几个“卖出或赎回多于买入”的市场


def timeframe_markets(app, wallet: str, tf: str, since: int) -> tuple[dict[str, str], set[str], int]:
    """这个钱包在 since 之后有成交、拆分、合并、赎回或平仓的市场里，哪些是 tf 周期的涨跌市场：{条件编号: slug}。
    盈亏和成交笔数都只按这一份名单挑，口径才一致。

    slug 先用 Gamma 的元数据；Gamma 查不到的用成交接口、活动接口自己带的，再用官方持仓里写的（从链上补回的成交没有 slug）。
    都没有的认不出周期，不计入，只数个数（组合投注本来就没有 slug，不算）。
    返回 (名单, 名单里 Gamma 查不到元数据的, 认不出周期的市场数)。"""
    slugs, no_meta, unknown = {}, set(), 0
    for cid, gamma_slug, feed_slug in app.storage.rows(
            "SELECT x.condition_id, MIN(m.slug), MIN(x.slug) FROM ("
            "SELECT condition_id, MIN(slug) AS slug, MAX(ts) AS ts FROM fact_trades WHERE query_wallet = ? GROUP BY 1 "
            "UNION ALL SELECT condition_id, MIN(slug), MAX(ts) FROM fact_activity WHERE query_wallet = ? AND type IN "
            "('SPLIT', 'MERGE', 'REDEEM') GROUP BY 1 "
            "UNION ALL SELECT condition_id, MIN(slug), MAX(ts) FROM closings WHERE wallet = ? GROUP BY 1 "
            "UNION ALL SELECT condition_id, MIN(slug), NULL FROM api_positions WHERE wallet = ? GROUP BY 1) x "
            "LEFT JOIN dim_markets m USING (condition_id) WHERE x.condition_id IS NOT NULL AND x.condition_id <> '' "
            "GROUP BY 1 HAVING MAX(x.ts) >= ?", [wallet, wallet, wallet, wallet, since]):
        slug = gamma_slug or feed_slug
        if not slug:
            unknown += int(not is_combo(cid, slug))
        elif (parse_updown_slug(slug) or {}).get("timeframe") == tf:
            slugs[cid] = slug
            if not gamma_slug:
                no_meta.add(cid)
    return slugs, no_meta, unknown


SETTLING = 900               # 回合结束之后几分钟里还会有成交（真实数据里最晚 625 秒）


def counted_rounds(app, wallet: str, tf: str, slugs: dict[str, str], no_meta: set[str], start: int, stop: int,
                   cutoff: int) -> tuple[dict[str, int], dict[str, int]]:
    """该周期的市场里哪些计入统计。全历史和近期口径同一条规则，按回合归属：回合开始的时刻在窗口 [start, stop] 里，结束的时候离数据
    截止 cutoff 还有至少 15 分钟的，整个市场计入——它的全部成交、拆分、赎回和结算，不管发生在什么时刻。按每次平仓的
    时刻来挑会算偏：窗口终点之前买入、之后才赎回的盈利丢了，同时结算的亏损却照记。
    窗口终点和数据截止是两回事：--as-of 某一天的窗口早就结束了，那天最后几个回合的数据是齐的。

    返回 ({条件编号: 回合结束时刻}, 没有计入的个数)。没有计入的三种：
    - warmup_markets_excluded：回合开始早于窗口起点；
    - after_window_markets_excluded：回合开始晚于窗口终点（提前下的单，或快速筛之后又做的）；
    - unsettled_markets_excluded：数据截止时回合还没走完（成交没有取全），或者还没有结算结果、手里又有份额。这时只看得到
      已经卖掉的那部分，盈亏是片面的。Gamma 查不到元数据的市场不在此列（见 market_notes）。"""
    waiting = {r[0] for r in app.storage.rows("SELECT DISTINCT condition_id FROM pnl_decomposition WHERE wallet = ? AND "
                                              "status IN ('open', 'price_missing')", [wallet])} - no_meta
    ends, early, later, unsettled = {}, 0, 0, 0
    for cid, slug in slugs.items():
        begin = round_start_ts(slug)
        end = begin + TIMEFRAME_SECONDS[tf]
        if begin < start:
            early += 1
        elif begin > stop:
            later += 1
        elif end + SETTLING > cutoff or cid in waiting:
            unsettled += 1
        else:
            ends[cid] = end
    return ends, {"warmup_markets_excluded": early, "after_window_markets_excluded": later,
                  "unsettled_markets_excluded": unsettled}


def last_trades(app, wallet: str, tf_markets: Collection[str], now: int) -> dict[str, Any]:
    """由入库的真实成交得出：最后一笔成交的时刻（任何市场的、该周期市场的）、到现在几天、是否已停止交易
    （不少于 screen.stopped_after_days 天没有任何成交）。只用来说明，不影响判定。"""
    rows = app.storage.rows("SELECT condition_id, MAX(ts) FROM fact_trades WHERE query_wallet = ? GROUP BY 1", [wallet])
    last = max((ts for _, ts in rows), default=None)
    last_tf = max((ts for cid, ts in rows if cid in tf_markets), default=None)
    return {"last_trade_ts": last, "last_tf_trade_ts": last_tf,
            "days_since_last_trade": None if last is None else max(0, now - last) // 86400,
            "days_since_last_tf_trade": None if last_tf is None else max(0, now - last_tf) // 86400,
            "stopped_trading": None if last is None else
            now - last >= int(app.cfg.get("screen.stopped_after_days", 7)) * 86400}


def unknown_results(app, wallet: str, no_meta: Collection[str]) -> dict[str, Any] | None:
    """计入统计、但 Gamma 查不到元数据的市场（no_meta）：不知道结算结果。已经卖出、赎回的照算；手里还有份额的，盈亏只能给出范围。
    赢的一边每份 1 USDC、输的一边 0：最坏拿回两边中较少的那个份数（只有一边就是 0），最好拿回较多的那个。
    返回 {markets 几个, cost 这些份额的成本, worst 和 best 这部分盈亏的下限和上限}；没有这种市场返回 None。"""
    if not no_meta:
        return None
    held: dict[str, list[tuple[Decimal, Decimal]]] = defaultdict(list)
    for cid, qty, cost in app.storage.rows(
            f"SELECT d.condition_id, d.net_position, c.cost FROM pnl_decomposition d JOIN (SELECT token_id, "
            f"arg_max(cost_basis_fifo_usdc, seq) AS cost FROM positions_event_driven_costed WHERE wallet = ? GROUP BY 1) c "
            f"USING (token_id) WHERE d.wallet = ? AND d.status IN ('open', 'price_missing') AND d.condition_id IN "
            f"({','.join('?' * len(no_meta))})", [wallet, wallet, *sorted(no_meta)]):
        held[cid].append((qty, cost))
    if not held:
        return None
    cost = sum((c for v in held.values() for _, c in v), D0)
    least = sum((min(q for q, _ in v) for v in held.values() if len(v) > 1), D0)
    return {"markets": len(held), "cost": cost, "worst": least - cost,
            "best": sum((max(q for q, _ in v) for v in held.values()), D0) - cost}


def oversold(app, wallet: str, markets: Collection[str]) -> dict[str, Decimal]:
    """计入统计的市场里“卖出或赎回多于买入”的那些：{条件编号: 多出几份}。多出来的份额是从别处转入的，或者买入那一笔缺了，成本不
    知道，账本按 0 算。一个市场合计不到 0.01 份的是零头（不到 0.01 份的成交接口本来就不列出），不算。"""
    from pm_data.build.ledger import WINDOW_ANOMALY        # 窗口模式的账本里，同样的情况叫这个名字
    return {cid: qty for cid, qty in app.storage.rows(
        "SELECT condition_id, SUM(amount) FROM anomalies_full WHERE wallet = ? AND kind IN (?, 'negative_position') "
        "GROUP BY 1 HAVING SUM(amount) >= 0.01", [wallet, WINDOW_ANOMALY]) if cid in markets}


def gap_slugs(cids: Collection[str], slugs: dict[str, str], ends: Mapping[str, int]) -> str:
    """说明里列出这些市场：按回合的先后，最多 GAP_SLUGS_SHOWN 个。"""
    shown = [slugs[cid] for cid in sorted(cids, key=lambda cid: (ends[cid], slugs[cid]))[:GAP_SLUGS_SHOWN]]
    return "、".join(shown) + (" 等" if len(cids) > len(shown) else "")


def market_notes(tf: str, left: dict | None, unknown: int, profit: Decimal) -> list[str]:
    """盈亏里漏掉了什么，写进结果的说明。left：见 unknown_results；unknown：认不出周期、没有计入的市场数；
    profit：已知的市场合计的盈利。"""
    notes = []
    if left:
        notes.append(f"有 {left['markets']} 个 {tf} 市场 Gamma 查不到元数据，里面还有没赎回的份额（成本 {left['cost']:.2f}）：结算结果"
                     f"不知道，没有计入盈利；计入的话，盈利在 {profit + left['worst']:.2f} 到 {profit + left['best']:.2f} 之间")
    if unknown:
        notes.append(f"有 {unknown} 个市场在 Gamma 和成交接口里都没有 slug，认不出是不是 {tf} 涨跌市场：盈亏和成交笔数"
                     f"都没有计入")
    return notes


def undecided(preset: dict, out: dict, unsure: Collection[dict | None], lines: Collection[Decimal], profit_code: str
              ) -> bool:
    """盈亏说不准的那些份额（unsure：结算结果不知道的、成本不知道的，各有 worst 和 best）会不会改变结论：盈利的下限和上限落在某条
    门槛（lines）的两边，而且别的硬性条件都达到了（别的条件不达标时，盈利是多少都一样淘汰）。"""
    low = high = out["net_profit_realized_usdc"]
    for x in filter(None, unsure):
        low, high = low + x["worst"], high + x["best"]
    return any((low < x) != (high < x) for x in lines) and not \
        set(missed_conditions(preset, out, min(lines), profit_code)) - {profit_code}


UNDECIDED = "这些份额的盈亏会改变结论，所以不下结论"


def settle_double_listings(app, wallet: str) -> tuple[bool, dict[tuple[str, str], dict]]:
    """一笔交易只会在一个区块里，接口有时却把它按两个出块时刻各列一次，多出来的行会重复计入盈利和笔数。逐笔取链上回执判断哪些行
    是多出来的，结论存进库里，重新构建时剔除（与 verify-chain 是同一套判断）。没有这种交易时一次请求都不发。
    返回 (要不要重新构建, {(钱包, 交易): 现在的结论，rows 是它在接口里的行})。"""
    from pm_data.build.trades import api_rows_of, api_verdicts, multi_time_txs
    from pm_data.cli import say
    from pm_data.verify_chain import ChainVerifier
    listed = multi_time_txs(app.storage, wallet)
    if not listed:
        return False, {}
    say(f"  {short(wallet)} 有 {len(listed)} 笔交易在接口里列在两个出块时刻：取链上回执判断哪些行是多出来的…")
    changed = ChainVerifier(app.cfg, app.storage, app.chain, wallet, app.run_id).resolve_api_duplicates()["changed"]
    verdicts, rows = api_verdicts(app.storage, wallet), api_rows_of(app.storage, wallet, (tx for _, tx in listed))
    out = {key: {**verdicts.get(key, {"status": "pending", "note": "没有下结论", "drop": {}}), "rows": rows[key]} for key in listed}
    if not app.chain.urls:
        for v in out.values():
            v["note"] = "没有配置节点" if v["status"] == "pending" else v["note"]
    return changed, out


def double_listing_texts(verdicts: dict[tuple[str, str], dict], tf: str, markets: Collection[str]
                         ) -> tuple[list[str], list[str]]:
    """两个出块时刻的交易写进说明的话：(判断不了的，每种情形一句, 已经剔除的)。只看 markets 里的市场：别的市场不计入统计，哪一行
    是真的都不影响这里的结论。"""
    from pm_data.build.trades import NO_SUCH_TX, dropped_rows
    mine = {key: v for key, v in verdicts.items() if any(r["condition_id"] in markets for r in v["rows"])}
    kinds = Counter((v["status"], v["note"] if v["status"] == "pending" else "") for v in mine.values()
                    if v["status"] in ("pending", "unresolved"))
    doubts = [f"有 {n} 笔 {tf} 市场的交易在接口里有两个出块时刻，" + (
        "没有一种取法与链上回执一致，分不清哪些行是多出来的" if status == "unresolved" else
        f"没能用链上回执判断哪些行是多出来的（{why}）；" + ("重算也一样，要人工看" if why == NO_SUCH_TX else
                                         "节点可用之后，用 --resume 加 --redo-review 重算")
    ) + "。多出来的行会重复计入盈利和笔数，所以不下结论" for (status, why), n in kinds.items()]
    gone = dropped_rows(mine)
    return doubts, [f"有 {len({r['tx_hash'] for r in gone})} 笔 {tf} 市场的交易在接口里有两个出块时刻，已按链上回执剔除多出来的 "
                    f"{len(gone)} 条记录"] if gone else []


def recent_metrics(app, wallet: str, preset_name: str, preset: dict, q: dict) -> dict[str, Any]:
    """近期口径的第二步：只拉窗口内的成交和活动（不读持仓），构建窗口账本，算同一套指标。
    完整性只看两个成交接口的互相印证（没有持仓，做不了按市场与官方逐一比对）。

    统计范围按回合归属（见 counted_rounds），窗口起点是运行时刻往前 days 天。拉取从窗口起点再往前多取一段（预热期，见
    fetch_window），所以为窗口里的回合提前买入、拆分的份额都有成本。

    统计范围内的市场仍然出现“卖出或赎回多于买入”，就是数据问题（接口缺口、没列出的拆分、份额转入）：这个钱包转人工
    （data_incomplete），说明里写明有几个、是哪几个。不能把它们悄悄剔除后照常判定，否则亏损的市场被剔除会让
    不合格的入选。

    同一笔交易在接口里有两个出块时刻的，先取链上回执剔除多出来的行再判定；判断不了的同样转人工（见 settle_double_listings）。"""
    from pm_data.cli import do_build, do_markets
    from pm_data.storage import utcnow_naive
    cfg = app.cfg
    days, window_days = int(q["recent_days"]), int(q.get("threshold_window_days") or preset.get("window_days", 365))
    basis_days = int(cfg.get("screen.large_wallet_recent_days", 30))
    tf = preset.get("timeframe")
    out = dict(q)
    notes = [n for n in q.get("risk_notes") or [] if str(n).startswith(SERIES_SHORT)]
    if q.get("recent_fills_unknown"):
        # 没有官方的预估：先按原定的窗口拉，边拉边数；实际笔数超过上限就换下一档更短的窗口（配置了才有），整个重拉
        limit = int(cfg.get("screen.recent_max_fills", 1500000))
        f, over = None, []
        for i, d in enumerate(window_steps(cfg, days)):
            try:
                f, days = fetch_window(app, wallet, d, max_fills=limit, force=i > 0), d
                break
            except WindowTooLarge as exc:
                over.append(f"{exc.days} 天超过 {limit:,} 笔（数到 {exc.fills:,} 笔时停下）")
        if f is None:
            # 这次拉取不会再接着做。不记为结束的话，使用者以后自己执行 pm-data fetch 会沿用它的编号，续跑时就分不清是谁拉的
            app.storage.execute("UPDATE wallet_runs SET status = 'stopped', finished_at_utc = ? WHERE wallet = ? AND "
                                "command = 'fetch' AND status = 'running'", [utcnow_naive(), wallet])
            out.update(stage="window", status="needs_review", reason_codes=["too_large_even_for_recent_window"],
                       reason_detail="；".join(notes + [
                           "窗口拉取中按实际成交笔数判断：" + "，".join(over)
                           + f"；上限是 screen.recent_max_fills。{NOT_REJECTED}"]))
            return out
        if over:
            notes.append(f"窗口缩短到 {days} 天：没有官方的预估，拉取中按实际成交笔数判断，" + "，".join(over))
            out.update(recent_days=days, hard_conditions=recent_conditions_text(preset, basis_days, days, window_days))
    else:
        f = fetch_window(app, wallet, days)
    do_markets(app, wallet)
    res = do_build(app, wallet, marks=False)       # 只统计已经走完的回合，用不到没结算的持仓现在值多少钱
    changed, doubled = settle_double_listings(app, wallet)
    if changed:
        res = do_build(app, wallet, marks=False)
    start, end, run_ts = int(f["window_start_ts"]), int(f["end_ts"]), int(f["run_ts"])
    out.update(stage="window", as_of_ts=end, data_end_ts=end, window_start_ts=start, window_days=days)
    slugs, no_meta, unknown = timeframe_markets(app, wallet, tf, int(f["since_ts"]))
    counted, left_out = counted_rounds(app, wallet, tf, slugs, no_meta, start, end, end)
    out.update(markets_without_slug=unknown, **left_out, **last_trades(app, wallet, slugs, run_ts))
    gaps = oversold(app, wallet, counted)
    metrics, _, _ = compute_metrics(app, wallet, preset, start, end,
                                    markets={cid: t for cid, t in counted.items() if cid not in gaps})
    out.update(metrics)
    left = unknown_results(app, wallet, no_meta & counted.keys())
    notes += market_notes(tf, left, unknown, out["net_profit_realized_usdc"])
    # 没有计入的回合也看（只有窗口之前开始的不看）：一个市场显得还没结算、因此没有计入，可能正是多出来的行造成的
    doubts, settled = double_listing_texts(doubled, tf, {cid for cid in slugs if round_start_ts(slugs[cid]) >= start})
    notes += settled
    out["window_gap_markets"] = len(gaps)
    pairing, counts = res["pairing"], res["integrity"]["counts"]
    unpaired = int(pairing.get("unpaired_activity") or 0) + int(pairing.get("unpaired_trades") or 0)
    problems = doubts + ([f"窗口内两个成交接口有 {unpaired} 笔配不上"] if unpaired else []) + \
        ([] if counts.get("feeds_complete") else ["有数据流没有拉取完成"])
    if gaps:
        problems.insert(0, (
            f"有 {len(gaps)} 个 {tf} 市场出现了“卖出或赎回多于买入”（接口缺口、没列出的拆分或份额转入）："
            f"{gap_slugs(gaps, slugs, counted)}。这些市场没有计入盈利数字（其余市场合计 "
            f"{out['net_profit_realized_usdc']:.2f}），真实盈亏可能更高也可能更低"))
    low, top = prorated_threshold(preset, days, window_days), Decimal(str(preset.get("min_profit", 50000)))
    if not problems and undecided(preset, out, [left], (low, top), "recent_profit_below_min"):
        problems, notes = notes + [UNDECIDED], []
    out["integrity_status"] = "incomplete" if problems else "window"
    if problems:
        out.update(status="needs_review", reason_codes=["data_incomplete"], reason_detail="；".join(problems + notes))
        return out
    reasons = missed_conditions(preset, out, low, "recent_profit_below_min")
    out["risk_flags"], out["risk_notes"] = risk_assessment(preset, out, None)    # 窗口不到 90 天，不做“近 90 天盈利”一项
    out["risk_notes"] = out["risk_notes"] + notes       # 官方曲线太短、窗口在拉取中缩短、市场没有 slug：只是说明，不算风险标注
    if reasons:
        out.update(status="rejected", reason_codes=reasons, recent_tier=None, risk_level=None,
                   reason_detail="；".join([conditions_detail(preset, out, low, "折算门槛")] + notes))
        return out
    full = out["net_profit_realized_usdc"] >= top
    out.update(status="selected", reason_codes=[], recent_tier="full_threshold" if full else "prorated_threshold",
               risk_level=risk_level_of(out["risk_flags"]), reason_detail="；".join(notes) or None)
    return out


# ------------------------------------------------------------------ 短周期预设的硬性条件：盈利、日均成交、活跃天数
ORDER_LEAD = 86400        # 涨跌市场在回合开始前约 24 小时就接受下单（真实元数据里是提前 23.6–24 小时）
LATE_FILLS = 3600         # 回合结束之后几分钟里还会有成交（真实数据里最晚 625 秒）：留一小时


def frequency_lines(preset: dict) -> tuple[Decimal, int]:
    """(日均成交的下限, 活跃天数要大于几天)。自己写的预设里没有 min_active_days_over 时，有成交就行。"""
    return Decimal(str(preset.get("min_daily_trades", 10))), int(preset.get("min_active_days_over", 0))


def frequency_text(preset: dict, where: str = "") -> str:
    return (f"日均成交（成交笔数 ÷ 有成交的天数）≥ {preset.get('min_daily_trades', 10)}；"
            f"活跃天数（{where}有成交的 UTC 日数）> {frequency_lines(preset)[1]}")


def possible_fill_days(round_start: int, tf: str, lo: int, hi: int) -> range:
    """一个回合的成交，在 [lo, hi] 这段时间里可能落在哪几个 UTC 日（1970 年以来的第几天）。"""
    last = round_start + TIMEFRAME_SECONDS.get(tf, 86400) + LATE_FILLS
    return range(max(lo, round_start - ORDER_LEAD) // 86400, min(hi, last) // 86400 + 1)


def missed_conditions(preset: dict, r: dict, low: Decimal, profit_code: str) -> list[str]:
    """三个硬性条件里没有达到的（原因代码，可以并列）。全历史和近期口径用同一套，只有盈利门槛 low 和它的代码不同。"""
    need, over = frequency_lines(preset)
    fills, days = r["fills_in_window"], r["active_days"]
    return [code for code, missed in ((profit_code, r["net_profit_realized_usdc"] < low),
                                      ("daily_trades_below_min", not days or fills < need * days),
                                      ("active_days_not_over_min", days <= over)) if missed]


def conditions_detail(preset: dict, r: dict, low: Decimal, low_name: str) -> str:
    """不合格的钱包的说明：三个条件各自的实际数值和门槛。日均成交向下取整到两位小数：249.996 不能写成 250.00。"""
    fills, days = r["fills_in_window"], r["active_days"]
    daily = fills * 100 // days / 100 if days else 0
    return (f"窗口内 {preset.get('timeframe')} 涨跌市场盈利 {r['net_profit_realized_usdc']:.2f}（{low_name} {low:.2f}），"
            f"日均成交 {daily:.2f}（{fills:,} 笔 ÷ {days} 天，门槛 {preset.get('min_daily_trades', 10)}），"
            f"活跃天数 {days}（要大于 {frequency_lines(preset)[1]}）")


# ------------------------------------------------------------------ 第二步：全量指标
def hard_conditions_text(preset_name: str, preset: dict) -> str:
    """本次用了哪些硬性条件（不达标就淘汰），原文写进每一行和报告开头。"""
    tf = preset.get("timeframe")
    if tf:
        return f"{tf} 涨跌市场窗口内盈利 ≥ {preset.get('min_profit', 50000)}；{frequency_text(preset)}"
    if preset_name == "v2":
        return (f"成交 ≥ {preset.get('min_trades', 200)} 或卖出 ≥ {preset.get('min_sells', 80)}；"
                f"已实现盈利 ≥ {preset.get('min_realized_profit', 1000)}；胜率 ≥ {preset.get('min_win_rate', 0.55)}；"
                f"最大回撤（÷ 当时峰值）≤ {preset.get('max_drawdown', 0.35)}")
    return (f"成交 ≥ {preset.get('min_trades', 30)}；活跃天数 ≥ {preset.get('min_active_days', 20)}；"
            f"市场 ≥ {preset.get('min_markets', 3)}")


def share_text(v: Any) -> str:
    return f"{float(v) * 100:g}%"


def risk_lines_text(preset: dict) -> str:
    """风险参考线（只标注、不淘汰）。没有配置参考线的预设返回空字符串。"""
    win_rate, drawdown = preset.get("risk_win_rate_below"), preset.get("risk_drawdown_above")
    if win_rate is None and drawdown is None:
        return ""
    return "；".join(([f"胜率低于 {share_text(win_rate)} 标 low_win_rate"] if win_rate is not None else [])
                    + ([f"两种回撤任一高于 {share_text(drawdown)} 标 high_drawdown"] if drawdown is not None else [])
                    + [f"最近 {preset.get('risk_recent_profit_days', 90)} 天盈利不大于 0 标 no_profit_last_90d",
                       f"单次最大盈利占全部正盈利超过 {share_text(preset.get('risk_single_trade_share', 0.5))} 标 "
                       f"single_trade_dominant"])


def risk_assessment(preset: dict, r: dict, recent_profit: Decimal | None) -> tuple[list[str], list[str]]:
    """风险标注（都不淘汰）。返回 (标注代码, 每个标注的说明)；说明里写明数值和参考线。
    recent_profit：最近 risk_recent_profit_days 天的盈利；统计窗口比这段时间短时传 None，不做这一项。"""
    flags, notes = [], []
    wr, line = r.get("win_rate"), preset.get("risk_win_rate_below")
    if line is not None and wr is not None and wr < float(line):
        flags.append("low_win_rate")
        notes.append(f"low_win_rate：胜率（按平仓）{wr:.1%}，低于参考线 {share_text(line)}")
    line = preset.get("risk_drawdown_above")
    if line is not None:
        over = [f"{label} {v:.1%}" for label, v in (("÷ 当时峰值", r.get("max_drawdown_pct")),
                                                   ("÷ 全程最高峰值", r.get("max_drawdown_pct_of_max_peak")))
                if v is not None and v > float(line)]
        if over:
            flags.append("high_drawdown")
            notes.append(f"high_drawdown：最大回撤（{'、'.join(over)}）高于参考线 {share_text(line)}")
    n = int(preset.get("risk_recent_profit_days", 90))
    if recent_profit is not None and recent_profit <= 0:
        flags.append("no_profit_last_90d")
        notes.append(f"no_profit_last_90d：最近 {n} 天该周期盈利 {recent_profit:,.2f}，不大于 0")
    share, line = r.get("concentration"), float(preset.get("risk_single_trade_share", 0.5))
    if share is not None and share > line:
        flags.append("single_trade_dominant")
        notes.append(f"single_trade_dominant：单次最大盈利占全部正盈利的 {share:.1%}，超过 {share_text(line)}")
    return flags, notes


def risk_level_of(flags: list[str]) -> str:
    """没有任何标注 low；1 个 medium；2 个及以上 high。"""
    return ("low", "medium", "high")[min(len(flags), 2)]


def read_closings(app, wallet: str, lo: int, hi: int, markets: Collection[str] | None) -> list[dict]:
    """[lo, hi] 之间的平仓记录（markets 不是 None 时只要这些市场的），先后与 metrics.sort_closings 相同。
    百万笔的钱包有几十万次平仓：按天分段读，由数据库排序，只留算指标要用的列，重复的字符串只存一份。"""
    where = "wallet = ? AND ts >= ? AND ts <= ?"
    out, shared = [], {}
    for (d,) in app.storage.rows(f"SELECT DISTINCT ts // 86400 FROM closings WHERE {where} ORDER BY 1",
                                 [wallet, lo, hi]):
        for r in app.storage.dicts(
                f"SELECT ts, condition_id, kind, pnl_fifo FROM closings WHERE {where} ORDER BY ts, "
                f"COALESCE(tx_hash, ''), COALESCE(condition_id, ''), COALESCE(kind, ''), COALESCE(pnl_fifo, 0), "
                f"COALESCE(qty, 0)", [wallet, max(lo, d * 86400), min(hi, d * 86400 + 86399)]):
            if markets is None or r["condition_id"] in markets:
                r["condition_id"] = shared.setdefault(r["condition_id"], r["condition_id"])
                r["kind"] = shared.setdefault(r["kind"], r["kind"])
                out.append(r)
    return out


RATIOS = ("return_rate", "capital_efficiency")
INVESTED = "buys+splits"     # 这两个数的投入怎样算，随结果存进 partial.jsonl。算法再变就换一个写法：沿用的结果没有记或对不上，这两个数留空


def compute_metrics(app, wallet: str, preset: dict, start: int, end: int, stopped: bool = False,
                    markets: Mapping[str, int] | None = None) -> tuple[dict[str, Any], list[dict], dict]:
    """由已经构建好的表（closings、fact_trades、ledger_full）按每次平仓计算指标。
    markets：{条件编号: 回合结束时刻}，短周期预设用（由 counted_rounds 挑出）：只统计这些市场，盈亏和笔数用同一份名单，它们的成交
    和平仓全部计入，不再按时间挑；回撤按回合结束时刻排；按市场的胜率只算有成交的市场；盈利日占比只看这些市场。
    活跃天数、日历天数仍然只在窗口里数。None（v1、v2）：全部市场，平仓和成交按时刻落在窗口里的算。
    返回 (指标, 参与计算的平仓行, closing_metrics 的结果)。"""
    min_peak = Decimal(str(app.cfg.get("screen.drawdown_min_peak", 1000)))
    forever = 2 ** 62
    lo, hi = (start, end) if markets is None else (0, forever)
    f = app.storage.rows(
        "SELECT condition_id, COUNT(*), COUNT(*) FILTER (WHERE side = 'SELL'), COALESCE(SUM(usdc_amount) FILTER "
        "(WHERE side = 'BUY'), 0), MIN(ts) FILTER (WHERE ts >= ?), MAX(ts) FROM fact_trades WHERE query_wallet = ? AND "
        "ts >= ? AND ts <= ? GROUP BY 1", [start, wallet, lo, hi])
    if markets is not None:
        f = [r for r in f if r[0] in markets]
    # 已停止交易：随后的结算和赎回也算进去
    rows = read_closings(app, wallet, lo, forever if stopped else hi, markets)
    m = closing_metrics(rows, min_peak, presorted=True, round_ends=markets,
                        traded=None if markets is None else {r[0] for r in f})
    fills, sells = sum(r[1] for r in f), sum(r[2] for r in f)
    # 投入的现金：买入额加拆分支出。靠拆分拿份额的钱包买入很少，甚至没有，只除以买入额会把收益率高估几十倍
    splits = app.storage.rows("SELECT condition_id, -SUM(cash_delta) FROM ledger_full WHERE wallet = ? AND event_type = "
                              "'CTF_SPLIT' AND ts >= ? AND ts <= ? GROUP BY 1", [wallet, lo, hi])
    invested = sum((r[3] for r in f), D0) + sum((c for cid, c in splits if markets is None or cid in markets), D0)
    last = max((r[5] for r in f), default=None)
    first = min((r[4] for r in f if r[4] is not None), default=last)        # 日历天数从窗口里的第一笔算起
    calendar_days = (last // 86400 - first // 86400 + 1) if f else 0
    days = len({r[0] for r in app.storage.rows(
        "SELECT DISTINCT CAST(timestamp_utc AS DATE), condition_id FROM fact_trades WHERE query_wallet = ? AND "
        "ts >= ? AND ts <= ?", [wallet, start, hi]) if markets is None or r[1] in markets})
    ext = app.storage.rows("SELECT COALESCE(SUM(cash_delta) FILTER (WHERE cash_delta > 0), 0) FROM ledger_full "
                           "WHERE wallet = ? AND category = 'external' AND ts >= ? AND ts <= ?", [wallet, start, end])
    inflow = ext[0][0] if ext else D0
    if markets is not None:
        by_day: dict[int, Decimal] = defaultdict(lambda: D0)
        for r in rows:
            by_day[r["ts"] // 86400] += r["pnl_fifo"]
        daily = list(by_day.values())
    else:
        daily = [r[0] for r in app.storage.rows("SELECT realized_fifo_day FROM wallet_pnl_timeseries_daily WHERE "
                                                "wallet = ? AND closings > 0", [wallet])]
    pos_days = sum(1 for v in daily if v > 0)
    out = dict(
        fills_in_window=int(fills), sells_in_window=int(sells), active_days=int(days),
        calendar_days=int(calendar_days),
        net_profit_realized_usdc=m["net_realized"], win_rate=m["win_rate"], closings=m["closings"],
        max_drawdown_pct=m["max_drawdown_pct"], max_drawdown_pct_of_max_peak=m["max_drawdown_pct_of_max_peak"],
        max_drawdown_usdc=m["max_drawdown_usdc"], max_peak_usdc=m["max_peak_usdc"],
        max_drawdown_at=m["max_drawdown_at"], peak_at_max_drawdown=m["peak_at_max_drawdown"],
        max_drawdown_usdc_at=m["max_drawdown_usdc_at"], peak_at_max_drawdown_usdc=m["peak_at_max_drawdown_usdc"],
        profit_factor=m["profit_factor"], concentration=m["concentration"],
        win_rate_by_market_full=m["win_rate_by_market"], concentration_by_market_full=m["concentration_by_market"],
        markets_in_window=m["markets"], external_inflow=inflow,
        return_rate=float(m["net_realized"] / invested) if invested > 0 else None,
        stability=(pos_days / len(daily)) if daily else None,
        risk_inverse=None if m["max_drawdown_pct"] is None else max(0.0, 1 - m["max_drawdown_pct"]),
        capital_efficiency=float(m["net_realized"] / (invested / max(1, int(days)))) if invested > 0 else None,
        _invested=INVESTED,
        # 交易频率的两种算法：÷ 有成交的天数（判定用），÷ 第一笔到最后一笔的日历天数（参考）
        daily_trades=(fills / days) if days else None,
        daily_trades_calendar=(fills / calendar_days) if calendar_days else None)
    return out, rows, m


def hard_reasons(preset_name: str, preset: dict, out: dict) -> list[str]:
    """硬性条件里数值上没达到的那些（原因代码）。"""
    tf = preset.get("timeframe")
    reasons: list[str] = []
    profit, fills, sells = out["net_profit_realized_usdc"], out["fills_in_window"], out["sells_in_window"]
    if tf:
        return missed_conditions(preset, out, Decimal(str(preset.get("min_profit", 50000))), "profit_below_min")
    if preset_name == "v2":
        if fills < int(preset.get("min_trades", 200)) and sells < int(preset.get("min_sells", 80)):
            reasons.append("too_few_trades")
        if profit < Decimal(str(preset.get("min_realized_profit", 1000))):
            reasons.append("profit_below_min")
        if out["win_rate"] is None or out["win_rate"] < float(preset.get("min_win_rate", 0.55)):
            reasons.append("win_rate_below_min")
        if out["max_drawdown_pct"] is not None and out["max_drawdown_pct"] > float(preset.get("max_drawdown", 0.35)):
            reasons.append("drawdown_above_max")
    else:
        if fills < int(preset.get("min_trades", 30)):
            reasons.append("too_few_trades")
        if out["active_days"] < int(preset.get("min_active_days", 20)):
            reasons.append("too_few_active_days")
        if out["markets_in_window"] < int(preset.get("min_markets", 3)):
            reasons.append("too_few_markets")
    return reasons


def missing_fills(q: dict, integ: dict) -> float:
    """最多还可能缺几笔成交；说不出上限的是无穷大。

    现金余额核对通过之后，每一笔收付都有了着落，最多只缺官方多出来的那几笔。没有核对过的：官方自己的笔数会少记（见
    OFFICIAL_FILLS_SLACK），它不比我方多，不等于我方没有漏。所以两边的笔数不同、份额对不上、或者有还没查清的重复行（我方的笔数里多算了
    它们，恰好与漏掉的抵消也看不出来）时，按官方最多少记到那个程度来算；我方已经比那还多的，这个数说明不了一共有几笔。笔数和份额都对得上
    的，没有漏的迹象，不凭空假设。"""
    counts, shares, pairing = (integ.get(k) or {} for k in ("counts", "shares", "pairing"))
    cash = (integ.get("cash_check") or {}).get("status")
    unpaired = sum(int(pairing.get(k) or 0) for k in ("unpaired_activity", "unpaired_trades")) + int(integ.get("unnamed_fills") or 0)
    said, diff = counts.get("official_trade_count"), counts.get("diff_vs_official")
    doubled = int(integ.get("unclear_double_listings") or 0)
    if cash in CASH_OK and diff is not None:
        return max(0, doubled - diff) + unpaired
    # 官方没有给出笔数、或者给的数自相矛盾，没法比；现金余额有说不清的差额，也不知道缺几笔
    if diff is None or cash == "failed" or integ.get("cash_open") or count_conflict(
            said, counts.get("official_markets"), q.get("positions_markets")):
        return math.inf
    if not (diff or doubled or shares.get("ours_smaller") or shares.get("only_official")):
        return unpaired
    ours, most = int(said) + diff - doubled, math.ceil(int(said) / OFFICIAL_FILLS_SLACK)
    return math.inf if ours > most else most - ours + unpaired


def could_qualify(preset: dict, out: dict, q: dict, integ: dict, preset_name: str = "") -> bool:
    """数据不完整、又有硬性条件没达到的钱包，缺的补上、多的去掉之后，有没有可能全部达到。笔数、活跃天数、市场数按还可能缺的成交笔数往上加
    （一笔最多多出一天、一个市场）；还没查清的重复行，假的那一行可能单独占着一天，活跃天数也可能少掉这么多，日均就变高。盈利：短周期预设看官方
    逐市场的合计够不够得着门槛，没走完的回合的浮亏不算（与快速筛一样）；v2 的盈利、胜率、回撤，缺一笔成交就可能改变一个市场里每一次平仓的
    成本，往哪边变都说不准，都算有可能。"""
    lacking, fills, days = missing_fills(q, integ), out["fills_in_window"], out["active_days"]
    if preset.get("timeframe"):
        need, over = frequency_lines(preset)
        official = q.get("window_profit")
        return ((out["net_profit_realized_usdc"] >= Decimal(str(preset.get("min_profit", 50000)))
                 or official_near(None if official is None else official + (q.get("_floating") or D0), preset))
                and fills + lacking >= need * (days - int(integ.get("unclear_double_listings") or 0)) and days + lacking > over)
    fees, problems = bool(integ.get("fee_unknown_fills")), len(integ.get("problems") or [])
    if fees and problems == 1 and not lacking:
        # 只有手续费还没确定：不会多出成交，盈利只会更少、胜率只会更低。回撤说不准：峰值变小，有的阶段就不算百分比了
        return hard_reasons(preset_name, preset, out) == ["drawdown_above_max"]
    if preset_name == "v2":
        return (fills + lacking >= int(preset.get("min_trades", 200))
                or out["sells_in_window"] + lacking >= int(preset.get("min_sells", 80)))
    counts, pairing = integ.get("counts") or {}, integ.get("pairing") or {}
    unpaired = any(pairing.get(k) for k in ("unpaired_activity", "unpaired_trades"))
    others = problems > fees + unpaired + (counts.get("result") == "less")      # 笔数以外的问题，例如转换没有入账：市场数也会变
    return (fills + lacking >= int(preset.get("min_trades", 30)) and days + lacking >= int(preset.get("min_active_days", 20))
            and (others or out["markets_in_window"] + lacking >= int(preset.get("min_markets", 3))))


def shortfall_text(preset_name: str, preset: dict, r: dict) -> str:
    """v2、v1 各条硬性条件的实际数值和门槛。胜率向下、回撤向上取到两位小数：54.996% 不能写成 55.00%。"""
    if preset_name != "v2":
        return (f"成交 {r['fills_in_window']:,} 笔（门槛 {preset.get('min_trades', 30)}），活跃天数 {r['active_days']}"
                f"（门槛 {preset.get('min_active_days', 20)}），市场 {r['markets_in_window']} 个（门槛 {preset.get('min_markets', 3)}）")

    def share(v: float | None, rounding: str) -> str:
        return "—" if v is None else f"{(dec(v) * 100).quantize(Decimal('0.01'), rounding=rounding)}%"
    return (f"成交 {r['fills_in_window']:,} 笔（门槛 {preset.get('min_trades', 200)}）或卖出 {r['sells_in_window']:,} 笔"
            f"（门槛 {preset.get('min_sells', 80)}），已实现盈利 {r['net_profit_realized_usdc']:.2f}"
            f"（门槛 {preset.get('min_realized_profit', 1000)}），胜率 {share(r['win_rate'], ROUND_FLOOR)}"
            f"（门槛 {share_text(preset.get('min_win_rate', 0.55))}），最大回撤（÷ 当时峰值）"
            f"{share(r['max_drawdown_pct'], ROUND_CEILING)}（上限 {share_text(preset.get('max_drawdown', 0.35))}）")


def full_metrics(app, wallet: str, preset_name: str, preset: dict, q: dict) -> dict[str, Any]:
    """拉全量并按每次平仓计算指标。返回并入 q 的结果。

    数据不完整时（四个预设都一样）：硬性条件数值上不达标、补齐了也不可能达标的（见 could_qualify）直接淘汰，不做链上核对；其余的自动
    做一次链上核对（补回已知空洞、用回执确定未知手续费、转换入账、现金余额核对），重新构建后再判定。
    节点不可用不让整轮失败：这个钱包标 needs_review（chain_check_unavailable）。"""
    from pm_data.cli import do_build, do_fetch, do_markets, do_verify, say
    from pm_data.collectors.chain import RpcError
    data_end = do_fetch(app, wallet, "all", fetch_mode(app, wallet))["end_ts"]
    do_markets(app, wallet)
    res = do_build(app, wallet)
    out = judge_full(app, wallet, preset_name, preset, q, res["integrity"], data_end=data_end)
    if not out.pop("_needs_chain_check", False):
        return out
    say(f"  {short(wallet)} 数据不完整（{'；'.join(res['integrity'].get('problems') or [])}），"
        f"而硬性条件数值上达标、或补齐后可能达标：自动做一次链上核对…")
    integ, cash_status = res["integrity"], "unavailable"
    try:
        ver = do_verify(app, wallet, sample=0)                # 不抽样：只做补齐和现金余额核对
        cash_status = ver["cash_check"]["status"]
        integ = do_build(app, wallet)["integrity"]            # 链上核对可能补回了成交
    except (RpcError, HttpError) as exc:
        log_event(log, "chain check unavailable", wallet=wallet, err=str(exc)[:200])
        integ = do_build(app, wallet)["integrity"]            # 中途也许已经改过账：完整性结论要与账本是同一份
    return judge_full(app, wallet, preset_name, preset, q, integ, chain_check=cash_status, data_end=data_end)


def judge_full(app, wallet: str, preset_name: str, preset: dict, q: dict, integ: dict,
               chain_check: str | None = None, data_end: int | None = None) -> dict[str, Any]:
    """全历史口径的判定：算指标，对硬性条件，再给风险标注。chain_check：已经做过链上核对时，现金余额核对的结果。
    data_end：成交取到了什么时刻（钱包仍在交易时，第二步紧接着第一步做的话会早于统计窗口的终点）。"""
    min_peak = Decimal(str(app.cfg.get("screen.drawdown_min_peak", 1000)))
    out = dict(q)
    told = [x] if (x := out.pop("reason_detail", None)) else []        # 快速筛写下的说明（官方统计自相矛盾）：下面写的不能把它盖掉
    out.update(stage="full", basis="full_history", integrity_status=integ["status"],
               hard_conditions=hard_conditions_text(preset_name, preset),
               chain_check="" if chain_check is None else ("unavailable" if chain_check == "unavailable" else "done"))
    start, end, stopped = q["window_start_ts"], q["as_of_ts"], q.get("stopped_trading")
    tf = preset.get("timeframe")
    slugs, markets, notes, aside, unsure = {}, None, [], [], False
    line = Decimal(str(preset.get("min_profit", 50000)))
    if tf:
        slugs, no_meta, out["markets_without_slug"] = timeframe_markets(app, wallet, tf, start)
        cutoff = data_end or end
        markets, left_out = counted_rounds(app, wallet, tf, slugs, no_meta, start, end, cutoff)
        out.update(data_end_ts=cutoff, **left_out)
    out.update(last_trades(app, wallet, slugs, now_unix()))
    metrics, rows, m = compute_metrics(app, wallet, preset, start, end, bool(stopped), markets)
    out.update(metrics)
    if tf:
        profit, left = out["net_profit_realized_usdc"], unknown_results(app, wallet, no_meta & markets.keys())
        notes = market_notes(tf, left, out["markets_without_slug"], profit)
        # 成本不知道的份额按 0 成本算，等于全是盈利。每份的成本最多 1 USDC，真实的盈利不会比算出来的少过这个份数
        gaps = oversold(app, wallet, markets)
        extra = sum(gaps.values(), D0)
        out["window_gap_markets"] = len(gaps)
        if gaps:
            notes.append(
                f"有 {len(gaps)} 个 {tf} 市场“卖出或赎回多于买入”（多半是从别处转入的份额，也可能是接口缺了买入）："
                f"{gap_slugs(gaps, slugs, markets)}。多出的 {extra:.2f} 份没有成本记录，按 0 算；每份成本最多 1 USDC，"
                f"所以盈利在 {profit - extra:.2f} 到 {profit:.2f} 之间")
        unsure = undecided(preset, out, [left, {"worst": -extra, "best": D0}], (line,), "profit_below_min")

    def done() -> dict[str, Any]:
        # notes：有市场认不出周期、结算结果或成本不知道；aside：与这里的盈利无关的说明。都不改变判定
        extras = notes + (aside if out["status"] != "rejected" else []) + told
        if extras:
            out["reason_detail"] = "；".join(x for x in [out.get("reason_detail")] + extras if x)
        if notes:
            out["risk_notes"] = (out.get("risk_notes") or []) + notes
        return out

    reasons = [r for r in q.get("reason_codes", []) if r == "official_pnl_unreliable" and not tf]
    neg_zero = app.storage.count("api_positions", "wallet = ? AND module = 'neg_risk' AND status = 'CLOSED' AND "
                                 "total_pnl = 0", [wallet])
    # 新一代合约上由钱包自己赎回的多结果市场，官方的 total_pnl 可能不记这笔赎回。v2、v1 转人工复核；短周期预设的盈利是由真实成交
    # 算的，涨跌市场也不是多结果市场，只写一句说明
    if neg_zero and tf:
        aside.append(f"另有 {neg_zero} 条多结果市场的官方持仓记录盈亏记 0，官方的全部市场合计可能不准；不影响这里的 {tf} 盈利"
                     f"（由真实成交算出）")
    elif neg_zero and not reasons:
        reasons.append("official_pnl_unreliable")
    incomplete = not integ["complete"] and integ["status"] != "api_gap" or bool(integ.get("unnamed_tokens"))
    recent_profit = None
    if tf:
        def of_last(n: int) -> list[dict]:
            """最近 n 天开始的回合的全部平仓。与盈利、回撤一样按回合归属：老回合最近才赎回的，不算最近赚的。"""
            since = end - n * 86400 + TIMEFRAME_SECONDS[tf]
            return [r for r in rows if markets[r["condition_id"]] >= since]
        for n in preset.get("extra_windows", []):
            sm = closing_metrics(of_last(int(n)), min_peak, presorted=True)
            out[f"profit_{n}d"], out[f"win_rate_{n}d"] = sm["net_realized"], sm["win_rate"]
        recent_profit = sum((r["pnl_fifo"] for r in of_last(int(preset.get("risk_recent_profit_days", 90)))), D0)
    reasons += hard_reasons(preset_name, preset, out)
    hard = [r for r in reasons if r != "official_pnl_unreliable"]
    inflow = out["external_inflow"]
    missing = "；".join(integ.get("problems") or []) or integ.get("status_text") or ""
    numbers = conditions_detail(preset, out, line, "门槛") if tf else ""
    facts, official = numbers, ""                             # 数据不完整时写进说明的：按现有数据的数值，和官方那边的数
    if incomplete and hard:
        facts = numbers or shortfall_text(preset_name, preset, out)
        floating = q.get("_floating") or D0
        official = (f"官方逐市场记录里盈利 {q['window_profit']:.2f}"
                    + (f"（含没走完的回合的浮亏 {floating:.2f}，判定时不算）" if floating else "") if tf else
                    f"官方一共 {int(q['trade_count']):,} 笔成交，官方每日曲线里窗口内的已实现盈利 {_money(q.get('window_profit'))}")
    possible = bool(incomplete and hard) and (unsure or could_qualify(preset, out, q, integ, preset_name))
    if incomplete and hard and not possible:
        # 数值上不达标，补齐了也不可能达标：不做链上核对，直接按数值淘汰，原因里保留 data_incomplete
        out.update(status="rejected", reason_codes=reasons + ["data_incomplete"],
                   chain_check=out["chain_check"] or "skipped_not_qualified",
                   reason_detail=f"指标来自不完整的数据，但无论如何都不达标（数据还差：{missing}）；{facts}")
    elif incomplete and chain_check is None:
        out["_needs_chain_check"] = True                      # 数值上达标、或可能达标：由调用方做一次链上核对后再判定
        out.update(status="needs_review", reason_codes=reasons + ["data_incomplete"], reason_detail=missing)
        return done()
    elif incomplete:
        # 链上核对做过了（或节点不可用）仍然不完整：转人工，写明还差什么
        code = NODE_DOWN if chain_check == "unavailable" else "data_incomplete"
        broke = (integ.get("cash_check") or {}).get("note") or ""
        out.update(status="needs_review", reason_codes=reasons + [code], reason_detail=(
            (f"{broke}；" + ("隔十分钟以上用 --resume 重做，官方统计不再比数据流新时就能比笔数；" if integ["counts"]["result"] == "pending"
                             else "重做也一样，要人工看：") if broke == MANY_WALLETS else
             "节点不可用，链上核对没有做完；" if chain_check == "unavailable" else "链上核对之后仍然不完整：") + missing
            + (f"。按现有的数据：{facts}；{official}，缺的补齐后可能达标" if possible else "")))
        return done()
    elif unsure:                                              # 数据完整，但有些份额的盈亏说不准，恰好跨过门槛
        out.update(status="needs_review", reason_codes=["data_incomplete"], risk_notes=notes,
                   reason_detail="；".join(notes + [UNDECIDED] + told))
        return out
    elif hard:
        out.update(status="rejected", reason_codes=reasons, **({"reason_detail": numbers} if numbers else {}))
    else:
        review = list(reasons)
        if preset_name == "v2" and inflow >= Decimal(str(preset.get("review_external_inflow", 5000))) and \
                inflow >= Decimal(str(preset.get("review_external_ratio", 0.5))) * max(m["net_realized"], D0):
            review.append("external_inflow_review")
        out.update(status="needs_review" if review else "selected", reason_codes=review)
    if tf:
        # 短周期预设：风险等级按标注的个数；被淘汰的钱包不给风险等级
        out["risk_flags"], out["risk_notes"] = risk_assessment(preset, out, recent_profit)
        out["risk_level"] = None if hard else risk_level_of(out["risk_flags"])
    else:
        conc = m["concentration"]
        out["risk_level"] = "low" if (conc is not None and conc < float(
            (app.cfg.get("screen.presets.v2") or {}).get("low_risk_concentration", 0.25))) else "medium"
    return done()


def purge_wallet(app, wallet: str, keep_raw: bool) -> None:
    """算完一个钱包：删掉它的原始响应和体积大的明细表（平仓记录、盈亏分解和汇总保留）。

    先删“已拉取完成”的记录（feed_state），再删明细。每条语句各自提交，所以任何时刻被杀掉、或中途抛异常，留下的都是
    “没有完成记录，明细也许还剩一部分”：下一次拉取由 fetch_mode 认出来，整个重拉。反过来（先删明细）的话，
    下一次会以为已经拉完，用半空的表算指标，把入选的钱包判成不合格。可以重复执行。"""
    if keep_raw:
        return
    app.storage.execute("DELETE FROM feed_state WHERE wallet = ?", [wallet])
    for tbl, col in PURGE_TABLES.items():
        app.storage.execute(f'DELETE FROM {tbl} WHERE "{col}" = ?', [wallet])
    shutil.rmtree(app.storage.raw_dir / wallet, ignore_errors=True)
    app.storage.checkpoint()


def fetch_mode(app, wallet: str) -> str:
    """这个钱包该接着拉（resume）还是整个重拉（force）。feed_state 里记着每个数据流入库了多少行，与明细写在同一个
    事务里；和明细表里实际的行数不同，说明上一次清理只做了一半（被中断、出错，或旧版本先删了明细），库里的数据不能用。"""
    for name, spec in app.data.feed_specs(wallet).items():
        recorded = int((app.storage.feed_state(wallet, name) or {}).get("rows_stored") or 0)
        have = app.storage.count(spec.table, "wallet = ?" + (f" AND {spec.where}" if spec.where else ""), [wallet])
        if have != recorded:
            log_event(log, "stored rows do not match the feed state, fetching the wallet again", wallet=wallet,
                      feed=name, recorded=recorded, have=have)
            return "force"
    return "resume"


def not_cleaned(app, wallets: set[str], run_ids: set[str]) -> list[str]:
    """这些算完了的钱包里，明细表还有数据、而且那是这次筛选自己拉的（最近一次拉取的编号在 run_ids 里）：上一次运行的清理没有
    做完。之后又被别的命令拉过的不算——例如对入选的钱包单独执行了 pm-data run，那是使用者要的数据，不能删。"""
    have: set[str] = set()
    for tbl, col in PURGE_TABLES.items():
        have |= {r[0] for r in app.storage.rows(f'SELECT DISTINCT "{col}" FROM {tbl}')}
    last_fetch = dict(app.storage.rows("SELECT wallet, arg_max(run_id, started_at_utc) FROM wallet_runs WHERE "
                                       "command = 'fetch' GROUP BY 1"))
    return sorted(w for w in have & wallets if last_fetch.get(w) in run_ids)


def entity_txs(app, wallet: str, max_txs: int = 8) -> list[str]:
    """查“疑似同一人”要看的交易：这个钱包最早的几笔充值、提现。要在删掉它的明细表之前取出来。"""
    return [x[0] for x in app.storage.rows(
        "SELECT tx_hash FROM (SELECT tx_hash, MIN(ts) AS t FROM api_activity WHERE wallet = ? AND type IN "
        "('DEPOSIT', 'WITHDRAWAL') GROUP BY 1) ORDER BY t, tx_hash LIMIT ?", [wallet, max_txs])]


ENTITY_RETRY_WAIT = 30       # 秒。第一遍没取到的回执隔这么久再取一遍：免费节点多半只是一时限流
ENTITY_GIVE_UP = 8           # 连续这么多次都问不到：节点整体不可用，这一遍不再逐个去试
SERVICE_SENT = 20_000        # 自己发出过这么多笔交易的地址：交易所、跨链服务的热钱包。实测热钱包在一百万笔以上，个人钱包不到一千笔
BATCH_PAYEES = 20            # 一笔交易里同时付给这么多个地址：发奖励、发空投的
SMART_WALLET_BYTES = 200     # 智能钱包是一份很短的代理合约（实测 45、124、171 字节）；兑换、跨链、存款合约都比它长


def address_kind(app, address: str) -> str:
    """几个候选共用的一个地址在链上是什么：wallet（个人钱包）、proxy（很短的代理合约，多半是智能钱包）、service（公共服务）。
    节点答不出来时抛出 NodeFailure。"""
    facts = app.chain.address_facts(address)
    if facts["code_bytes"] and not facts["delegated"]:
        return "proxy" if facts["code_bytes"] <= SMART_WALLET_BYTES else "service"
    return "service" if facts["sent"] >= SERVICE_SENT else "wallet"


def entity_groups(app, results: list[dict], max_txs: int = 8) -> dict[str, str]:
    """疑似同一人的钱包：候选之间有互转，或充值、提现共用同一个人的地址。零地址、Polymarket 自己的合约、公共服务（跨链、兑换、
    交易所、发奖励的）不作为依据：看那个地址在链上是什么（address_kind），不看它连着几个候选——候选少时，公共服务也只连着
    两三个。经过 pUSD 合约和中转合约的充值、提现，看同一笔交易里真正的付款人、收款人（cash_flows）。连着 4 个以上
    的要更强的证据：只算核对过的交易里至少一半与它往来的钱包；短代理合约分不清是不是智能钱包，不算。
    返回 {钱包: 组号}。只检查已拉过全量的钱包的充值、提现交易，不查全部代币互转（有没有区块浏览器密钥都一样）。
    回执取不到（节点报错，或都说没有这笔交易）的隔一会儿再取一遍；仍取不到的，笔数记在那个钱包的 entity_unchecked 里：
    它没有核对完，不能写成核对过。查不到是什么的共用地址同样：不作为依据，记在那几个钱包的 entity_unknown 里。"""
    from pm_data.cli import say
    from pm_data.collectors.chain import ZERO_ADDR, NodeFailure, cash_flows
    cand = {r["wallet"] for r in results}
    skip = {ZERO_ADDR} | {str(v).lower() for v in (app.cfg.get("chain.contracts") or {}).values()}
    source: dict[str, Counter] = defaultdict(Counter)       # 共用的地址 -> {钱包: 几笔交易与它往来}
    link: dict[str, set[str]] = defaultdict(set)
    checked, crowd = Counter(), set()
    todo: list[tuple[dict, str]] = []
    for r in results:
        if r.get("stage") in ("full", "window"):
            txs = r.get("_entity_txs")      # 第二步里在删明细表之前取好的；没有（例如 --keep-raw）就现查
            todo += [(r, tx) for tx in (entity_txs(app, r["wallet"], max_txs) if txs is None else txs)]
    if todo:
        say(f"最后核对“疑似同一人”：{len({r['wallet'] for r, _ in todo})} 个钱包的 {len(todo)} 笔充值、提现交易，逐笔取链上回执…")
    for wait in (0, ENTITY_RETRY_WAIT):
        if wait and todo:
            app.client.sleep(wait)
        missed, in_a_row = [], 0
        for r, tx in todo:
            rec = app.chain.stored_receipt(tx)              # 存在本地的先用：节点不通时也不丢
            if not rec and in_a_row < ENTITY_GIVE_UP:
                try:
                    rec, in_a_row = app.chain.receipt(tx), 0        # 答“没有这笔交易”也是答了：节点是通的
                except NodeFailure:
                    in_a_row += 1
            if not rec:
                missed.append((r, tx))
                continue
            w = r["wallet"]
            checked[w] += 1
            paid: dict[str, set[str]] = defaultdict(set)
            others: set[str] = set()
            for f in cash_flows(rec, app.cfg):
                for src in {f["from_addr"], f["payer"]}:
                    paid[src].add(f["to_addr"])
                if w in (f["from_addr"], f["to_addr"]):
                    others.add(f["payer"] if f["to_addr"] == w else f["payee"])
                    others |= {f["from_addr"], f["to_addr"]} & cand             # 候选直接付给候选的，不管钱又从哪里来、到哪里去
            crowd |= {a for a, to in paid.items() if len(to) >= BATCH_PAYEES}
            for cp in others - skip - {w}:
                if cp in cand:
                    link[w].add(cp)
                    link[cp].add(w)
                else:
                    source[cp][w] += 1
        todo = missed
    for r, _ in todo:
        r["entity_unchecked"] = r.get("entity_unchecked", 0) + 1
    users: dict[str, set[str]] = {}         # 共用的地址 -> 它是个人钱包时，哪几个候选算同一个人
    for cp, ws in source.items():
        near = set(ws) if len(ws) <= 3 else {w for w in ws if ws[w] * 2 >= checked[w]}
        if len(near) >= 2 and cp not in crowd:
            users[cp] = near
    kinds: dict[str, str] = {}
    ask = list(users)
    if ask:
        say(f"再看候选共用的 {len(ask)} 个地址在链上是什么：个人钱包，还是公共服务…")
    for wait in (0, ENTITY_RETRY_WAIT):
        if wait and ask:
            app.client.sleep(wait)
        in_a_row = 0
        for cp in ask:
            stored = app.chain.stored_address_facts(cp)     # 存在本地的先用，与上面的回执一样
            if not stored and in_a_row >= ENTITY_GIVE_UP:
                continue
            try:
                kinds[cp] = address_kind(app, cp)
                in_a_row = in_a_row if stored else 0
            except NodeFailure:
                in_a_row += 1
        ask = [cp for cp in ask if cp not in kinds]
    by_wallet = {r["wallet"]: r for r in results}
    for cp in ask:
        for w in users[cp]:
            by_wallet[w].setdefault("entity_unknown", []).append(cp)
    for cp, kind in kinds.items():
        if kind == "wallet" or (kind == "proxy" and len(source[cp]) <= 3):
            for a in users[cp]:
                link[a] |= users[cp] - {a}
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
PROFITABLE_COLS = ["wallet", "status", "basis", "recent_tier", "rank_by_profit", "rank_by_risk", "risk_level",
                   "risk_flags", "reason_codes", "net_profit_realized_usdc", "win_rate", "max_drawdown_pct",
                   "max_drawdown_pct_of_max_peak", "trade_count", "screening_run_id", "data_version"]
PROFILE_COLS = ["wallet", "sources", "stage", "status", "basis", "rank_by_profit", "rank_by_risk", "reason_codes",
                "hard_conditions", "stopped_trading",
                "as_of_utc", "window_days", "trade_count", "official_markets", "official_position_pnl",
                "official_economic_pnl", "official_income", "window_profit", "daily_drawdown_pct", "win_rate_by_market",
                "concentration_by_market", "fills_in_window", "sells_in_window", "active_days", "calendar_days",
                "daily_trades", "daily_trades_calendar", "closings", "net_profit_realized_usdc", "win_rate",
                "max_drawdown_pct", "max_drawdown_pct_of_max_peak", "max_drawdown_usdc", "max_peak_usdc",
                "max_drawdown_at", "peak_at_max_drawdown", "max_drawdown_usdc_at", "peak_at_max_drawdown_usdc",
                "profit_factor", "concentration", "stability", "win_rate_by_market_full",
                "concentration_by_market_full", "external_inflow", "risk_level", "risk_flags", "risk_notes", "score",
                "entity_group", "integrity_status", "profit_180d", "win_rate_180d", "profit_90d", "win_rate_90d",
                "last_trade_utc", "days_since_last_trade", "last_tf_trade_utc", "days_since_last_tf_trade", "recent_days",
                "recent_tier", "warmup_markets_excluded", "after_window_markets_excluded",
                "unsettled_markets_excluded", "official_recent_fills",
                "official_recent_active_days", "official_recent_pnl", "official_recent_fees", "official_recent_income",
                "official_recent_volume_usdc", "official_window_fills", "chain_check", "reason_detail", "error"]


def _fmt(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:.6f}"
    if isinstance(v, (list, tuple)):
        return "|".join(str(x) for x in v)
    return str(v)


SOURCE_NAMES = {"file": "清单文件", "markets": "候选市场", "leaderboard": "排行榜"}
SELECTED_HEAD = ["钱包", "盈利", "胜率（按平仓）", "胜率（按市场）", "回撤（÷ 当时峰值）", "回撤（÷ 全程最高峰值）",
                 "日均成交（÷ 有成交的天数）", "日均成交（÷ 日历天数）", "活跃天数", "最后成交（该周期，UTC）",
                 "近 180 天盈利", "近 90 天盈利", "返佣和奖励（官方，全部市场）",
                 "风险等级", "风险标注", "数据完整性"]


def _pc(v: Any) -> str:
    return "—" if v is None else f"{v:.1%}"


def _money(v: Any) -> str:
    return "—" if v is None else f"{v:,.2f}"


def _num(v: Any) -> str:
    return "—" if v is None else f"{v:,.1f}"


def _cell(text: Any) -> str:
    """放进表格的一段话：换行变空格、竖线转义，异常信息里有这些字符时不弄坏表格。"""
    return " ".join(str(text).split()).replace("|", "\\|")


def _count(v: Any) -> str:
    return "—" if v is None else f"{int(v):,}"


def _table(head: list[str], rows: list[list[str]]) -> list[str]:
    return ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)] + ["| " + " | ".join(r) + " |" for r in rows]


def _last_trade(r: dict) -> str:
    """该周期的最后一笔成交；停了的写明停了几天。"""
    if not r.get("last_tf_trade_utc"):
        return "—"
    days, idle = r.get("days_since_last_tf_trade") or 0, r.get("days_since_last_trade") or 0
    if days > idle:                                     # 日期是该周期的，后来还做过别的市场：两个天数都写，不能只写一个
        note = f"（{days} 天前，" + (f"之后只交易别的市场，已全部停止 {idle} 天）" if r.get("stopped_trading") else "仍在交易别的市场）")
    else:
        note = f"（已停止交易 {idle} 天）" if r.get("stopped_trading") else f"（{days} 天前）" if days else ""
    return r["last_tf_trade_utc"][:16] + note


def _selected_row(r: dict) -> list[str]:
    return [f"`{r['wallet']}`", _money(r.get("net_profit_realized_usdc")), _pc(r.get("win_rate")),
            _pc(r.get("win_rate_by_market_full")), _pc(r.get("max_drawdown_pct")),
            _pc(r.get("max_drawdown_pct_of_max_peak")), _num(r.get("daily_trades")),
            _num(r.get("daily_trades_calendar")), str(r.get("active_days") if r.get("active_days") is not None else "—"),
            _last_trade(r), _money(r.get("profit_180d")), _money(r.get("profit_90d")), _money(official_income(r)),
            r.get("risk_level") or "—",
            "、".join(r.get("risk_notes") or []) or "没有", r.get("integrity_status") or "—"]


def shown_profit(r: dict) -> Decimal | None:
    """名单里排先后、显示用的盈利：第二步按成交算的；没有做第二步的是快速筛的官方数字。算出来正好是 0 的就是 0。"""
    computed = r.get("net_profit_realized_usdc")
    return r.get("window_profit") if computed is None else computed


def all_time_income(r: dict) -> Decimal | None:
    """官方统计的全部时间的返佣和奖励。没有 official_income 的（旧代码写的结果没有这一列）用经济盈亏减持仓盈亏，两个都有才算。"""
    total, held = r.get("official_economic_pnl"), r.get("official_position_pnl")
    if r.get("official_income") is not None or total is None or held is None:
        return r.get("official_income")
    return total - held


def official_income(r: dict) -> Decimal | None:
    """官方统计的返佣和奖励（全部市场，含推荐奖励等）：全历史口径是全部时间的，近期口径是最近那些天的。不算进盈利，不参与判定。"""
    return r.get("official_recent_income") if is_recent(r) else all_time_income(r)


def enough_with_income(rejected: list[dict], preset: dict, window_days: int) -> tuple[list[tuple[dict, Decimal, Decimal]], int]:
    """写出来的原因只有“盈利不够”、加上返佣和奖励就不低于门槛的钱包。返佣算不算盈利由使用者决定，所以只点名、不改判。
    返回 ([(钱包, 盈利, 返佣和奖励)], 同样只差盈利、但没有返佣数据的个数)。"""
    out, unknown = [], 0
    for r in rejected:
        profit, income = shown_profit(r), official_income(r)
        if profit is None or set(r.get("reason_codes") or []) - {"data_incomplete"} not in (
                {"profit_below_min"}, {"recent_profit_below_min"}):
            continue
        line = (prorated_threshold(preset, int(r.get("recent_days") or 30), window_days) if is_recent(r)
                else Decimal(str(preset.get("min_profit", 50000))))
        if income is None:
            unknown += 1
        elif profit + income >= line:
            out.append((r, profit, income))
    return out, unknown


def _other_row(r: dict) -> list[str]:
    fills = r.get("trade_count") if r.get("fills_in_window") is None else r["fills_in_window"]
    profit = _money(shown_profit(r))
    if profit != "—" and is_recent(r) and r.get("net_profit_realized_usdc") is None:
        profit += "（官方，全部市场）"       # 近期口径的快速筛只有这个数，不是这个周期的盈利
    basis = (r.get("basis") or "—") + (f"（实际窗口 {r['recent_days']} 天）" if is_shortened(r) else "")
    return [f"`{r['wallet']}`", basis, r.get("stage") or "—", "、".join(r.get("reason_codes") or []) or "—",
            _cell(r.get("reason_detail") or r.get("error") or ""), profit, _count(fills)]


def _reason_lines(rows: list[dict]) -> list[str]:
    """一段里各个原因的个数（“阶段:原因代码”）：只数这一段的钱包。"""
    count: dict[str, int] = defaultdict(int)
    for r in rows:
        for c in r.get("reason_codes") or []:
            count[f"{r.get('stage')}:{c}"] += 1
    return [f"- {k}：{v} 个" for k, v in sorted(count.items())]


def is_recent(r: dict) -> bool:
    return str(r.get("basis") or "").startswith("recent")


def is_shortened(r: dict) -> bool:
    """近期口径里，实际窗口比口径写明的天数短（使用者配置了 screen.recent_shrink_days 才会有）。"""
    return is_recent(r) and bool(r.get("recent_days")) and f"recent_{r['recent_days']}d" != r["basis"]


def window_official_fills(r: dict) -> Any:
    """官方在实际窗口天数里的成交笔数（全部市场）。从 partial.jsonl 读回来的，天数是字符串。"""
    est, days = r.get("official_fills_by_window") or {}, r.get("recent_days")
    return est.get(days, est.get(str(days)))


RISK_ORDER = {"low": 0, "medium": 1, "high": 2}


def rank_group(r: dict) -> tuple:
    """入选的钱包分成几组，各排各的：全历史口径、近期口径的两档、每一种缩短了的窗口（长的在前）的两档。"""
    return (is_recent(r), is_shortened(r), -int(r["recent_days"]) if is_shortened(r) else 0,
            r.get("recent_tier") == "prorated_threshold")


def listing_key(r: dict) -> tuple:
    """各个输出文件里钱包的先后：入选的在前（一组一组地排，见 rank_group），然后是未评估或待人工、不合格。都按盈利从高到低。"""
    selected = r["status"] == "selected"
    return (not selected, r["status"] == "rejected", rank_group(r) if selected else (),
            -(shown_profit(r) or D0), r["wallet"])


def set_ranks(results: list[dict]) -> None:
    """入选的钱包写上两个名次，每组从 1 排起；没有入选的留空。results 已经按 listing_key 排好，所以 rank_by_profit 就是名单的
    先后；rank_by_risk 先按风险等级 low、medium、high，同级保持按盈利的先后。"""
    groups: dict[tuple, list[dict]] = defaultdict(list)
    for r in results:
        r["rank_by_profit"] = r["rank_by_risk"] = None
        if r["status"] == "selected":
            groups[rank_group(r)].append(r)
    for rows in groups.values():
        for name, ranked in (("rank_by_profit", rows),
                             ("rank_by_risk", sorted(rows, key=lambda r: RISK_ORDER.get(r.get("risk_level"), 3)))):
            for i, r in enumerate(ranked, 1):
                r[name] = i


def result_summary(results: list[dict], candidates: int | None = None) -> dict[str, int]:
    """各段的个数，合计等于候选数：入选（全历史口径）、入选（近期口径，分两档）、不合格、未评估或待人工。
    有窗口缩短了的入选钱包时另加一段 selected_recent_shortened，不算在 selected_recent 里。"""
    sel = [r for r in results if r["status"] == "selected"]
    recent = [r for r in sel if is_recent(r) and not is_shortened(r)]
    shortened = [r for r in sel if is_shortened(r)]
    out = {"candidates": len(results) if candidates is None else candidates,
           "selected_full_history": len(sel) - len(recent) - len(shortened), "selected_recent": len(recent),
           "selected_recent_full_threshold": sum(1 for r in recent if r.get("recent_tier") == "full_threshold"),
           "selected_recent_prorated_threshold": sum(1 for r in recent if r.get("recent_tier") == "prorated_threshold"),
           "rejected": sum(1 for r in results if r["status"] == "rejected"),
           "needs_review": sum(1 for r in results if r["status"] not in ("selected", "rejected"))}
    return {**out, "selected_recent_shortened": len(shortened)} if shortened else out


def write_outputs(app, run_id: str, preset_name: str, results: list[dict], info: dict) -> Path:
    from pm_data import __version__
    cfg = app.cfg
    preset = (cfg.get("screen.presets") or {}).get(preset_name) or {}
    tf = preset.get("timeframe")
    out_dir = cfg.data_dir / "screening" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    results = sorted(results, key=listing_key)
    set_ranks(results)
    for r in results:
        r["screening_run_id"], r["data_version"] = run_id, __version__
        r["as_of_utc"] = iso(r.get("as_of_ts"))
        r["last_trade_utc"], r["last_tf_trade_utc"] = iso(r.get("last_trade_ts")), iso(r.get("last_tf_trade_ts"))
        if all_time_income(r) is not None:
            r["official_income"] = all_time_income(r)
        if is_recent(r):
            r["official_window_fills"] = window_official_fills(r)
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
        w.writerow(["wallet", "status", "stage", "basis", "reason_code", "detail"])
        for r in results:
            for code in r.get("reason_codes") or []:
                w.writerow([r["wallet"], r["status"], r.get("stage"), r.get("basis") or "", code,
                            r.get("reason_detail") or r.get("error") or ""])
    summary = result_summary(results, info.get("candidates"))
    info["summary"] = summary
    sel = [r for r in results if r["status"] == "selected"]
    sel_full = [r for r in sel if not is_recent(r)]
    sel_recent = [r for r in sel if is_recent(r) and not is_shortened(r)]
    sel_short = [r for r in sel if is_shortened(r)]            # 窗口缩短过的：单独成表，不与满窗口的一起计数
    rejected = [r for r in results if r["status"] == "rejected"]
    review = [r for r in results if r["status"] not in ("selected", "rejected")]
    basis_days = int(cfg.get("screen.large_wallet_recent_days", 30))
    win = info.get("window") or {}
    window_days = int(win.get("window_days") or preset.get("window_days", 180))
    sources = "、".join(f"{SOURCE_NAMES.get(k, k)} {v} 个" for k, v in (info.get("sources") or {}).items()) or "—"

    lines = [f"# 钱包筛选报告（预设 {preset_name}）", "",
             f"- 运行编号：`{run_id}`，生成时间 {iso(now_unix())} UTC；代码版本 pm-data {__version__}"
             + (f"（代码标识 {info['code']}，设置标识 {info.get('settings_id')}）" if info.get("code") else "")]
    mixed = info.get("mixed_conditions")
    if mixed:
        old = "、".join((f"代码 {x['code']}、设置 {x['settings']}" if x["code"] else "没有记录（旧版本写的）") + f" {x['wallets']} 个"
                       for x in mixed["earlier"])
        lines.append(f"- **{sum(x['wallets'] for x in mixed['earlier'])} 个钱包是用旧设置或旧代码算的**（{old}），"
                     f"{mixed['this_run']} 个是这一次算的。下面写的条件是这一次的；每个钱包实际用的条件见 wallet_profiles.csv 的 "
                     f"hard_conditions 列，用的是哪一套见 screening.json 的 code、settings。要让旧的也按现在的条件重算："
                     f"把地址写进一个文件，`pm-data screen --resume {run_id} --redo 文件`")
    if info.get("ratios_blank"):
        lines.append(f"- {info['ratios_blank']} 个钱包的收益率和资金效率（screening.json 的 return_rate、capital_efficiency）留空：沿用的是"
                     f"更早的代码算的结果，没有记下投入是怎样算的（较早的只算买入、没有算拆分支出），不能与现在算的并排"
                     + ("；它们也不参加评分" if preset_name == "v1" else ""))
    left_out = info.get("left_out") or []          # 达到上限而没有评估的：[{"text": 为什么、几个, "wallets": [(钱包, 官方盈利)]}]
    run = info.get("run") or {}
    if run.get("interrupted"):
        lines.append(f"- **本次运行被中断，结果不完整：已完成 {run.get('done')} / {run.get('total')}**。没算完的钱包标 "
                     f"needs_review（{INTERRUPTED}），列在“未评估或待人工”一段；用 `pm-data screen --resume {run_id}`"
                     f"（数据目录相同）接着算，已经算完的不重算")
    elif int(run.get("invocations") or 1) > 1:
        lines.append(f"- 这次筛选分 {run.get('invocations')} 次跑完（中断或有钱包出错之后用 --resume 接着算）；"
                     f"请求数和用时是各次的合计")
    n_failed, failed_kinds = failures(results)
    if n_failed:
        lines.append((f"- **{n_failed} 个候选钱包全部出错，没有一个得到结论**" if n_failed == len(results) else
                      f"- **{n_failed} 个钱包出错，没有结论**")
                     + f"（{failed_kinds}）：原因见“未评估或待人工”一段的说明和 wallet_profiles.csv 的 error 列；排除问题后用 "
                       f"`pm-data screen --resume {run_id}` 重做它们")
    n_blank, blank_kinds = without_data(results)
    if n_blank:
        lines.append((f"- **{n_blank} 个候选钱包全部没有得到结论：官方数据用不了**" if n_blank == len(results) else
                      f"- **{n_blank} 个钱包的官方数据用不了，没有结论**")
                     + f"（{blank_kinds}）：各缺什么见“未评估或待人工”一段的说明；官方接口恢复后用 "
                       f"`pm-data screen --resume {run_id}` 重做它们")
    lines.append(f"- 硬性条件（不达标就淘汰）：{hard_conditions_text(preset_name, preset)}")
    large_max = int(cfg.get("screen.large_wallet_max", 0))
    if tf:
        over = frequency_lines(preset)[1]
        lines += [f"- 成交超过 {int(cfg.get('screen.max_fills_full', 500000)):,} 笔的钱包按近期口径评估，硬性条件："
                  + recent_conditions_text(preset, basis_days, basis_days, window_days)
                  + (f"。近期快速筛只淘汰两种钱包：官方统计里最近 {basis_days} 天没有成交的；官方每日曲线里把可能有成交的日子都算上，活跃天数最多也不超过 "
                     f"{over} 天的" if over > 2 else f"。近期快速筛只淘汰官方统计里最近 {basis_days} 天没有成交的钱包")
                  + f"。官方近期盈亏是全部市场的，不代表 {tf} 涨跌市场的盈利，只用来排序"
                  + ("（--max-full 0：不做窗口拉取）" if info.get("quick_only") else
                     f"（从高到低取前 {large_max} 个做窗口拉取，screen.large_wallet_max）" if large_max > 0 else
                     "（通过的全部做窗口拉取）") + "和列在表里",
                  f"- 风险参考线（只标注、不淘汰）：{risk_lines_text(preset)}。没有标注 low，1 个 medium，"
                  f"2 个及以上 high；被淘汰的钱包不给风险等级",
                  *([f"- 结果文件里的 window_profit 一列是快速筛里的官方盈利，范围看同一行的 basis：full_history 的是窗口内 {tf} 涨跌市场的合计；"
                     f"recent_{basis_days}d 的是最近 {basis_days} 天全部市场的，不是 {tf} 涨跌市场的盈利（那个是 net_profit_realized_usdc，"
                     f"做了窗口拉取才有）"] if any(is_recent(r) for r in results) else []),
                  "- 盈利是扣手续费后的成交盈亏，不含返佣和奖励。入选的表里“返佣和奖励”一栏是官方统计的（全部市场，含推荐奖励等；"
                  f"全历史口径是全部时间的，近期口径是最近 {basis_days} 天的），只供参考，不参与判定",
                  "- 标准（2026-12-25 确定）：硬性条件是盈利、交易频率和活跃天数；胜率和两种回撤都不淘汰；名单按盈利排；成交超过规模上限的钱包"
                  "按最近 30 天评估，单独标明口径，盈利门槛两档都列。预设默认值的取数：15 分钟每天“90 多笔”、5 分钟每天“250 多笔”，取 90 和 250 作下限（一天的回合数是 96 和 288）；"
                  "活跃天数“大于”20 个，取 > 20"]
    lines += [f"- 统计窗口：全历史口径 {win.get('start_utc') or '—'} 至 {win.get('end_utc') or '—'}（UTC，{window_days} 天"
              + ("；用了 --as-of last-trade，每个钱包各自的终点见 wallet_profiles.csv 的 as_of_utc" if
                 win.get("as_of") == "last-trade" else "") + "）"
              + (f"；近期口径是回合开始时刻落在运行时刻往前 {basis_days} 天之内的市场" if tf else ""),
              f"- 候选 {summary['candidates']} 个（去重后；来源：{sources}）"]
    if (info.get("leaderboard") or {}).get("min_pnl"):
        lines.append(f"- {leaderboard_text(info['leaderboard'])}")
    mk = info.get("markets")
    if mk:
        seen, top = int(mk.get("wallets_seen") or 0), mk.get("top")
        taken = int(mk.get("taken", seen))
        lines.append(f"- 候选市场 {mk.get('markets')} 个（{mk.get('timeframe')}，取法 {mk.get('sample', 'recent')}），"
                     f"成交 {mk.get('fills'):,} 笔，出现过的钱包 {seen:,} 个，"
                     + (f"按成交额取前 {taken:,} 个作候选（--top-wallets 或 screen.from_markets_top_wallets，0 表示不限）"
                        if taken < seen else "全部作为候选" + ("（不限个数）" if top == 0 else f"（上限 {top:,} 个）" if top else ""))
                     + f"；覆盖 {mk.get('date_from') or '—'} 至 {mk.get('date_to') or '—'}（UTC），"
                     f"{mk.get('start_times', 0)} 个不同的开始时刻"
                     + (f"；计划 {mk.get('planned')} 个，换了相邻回合的 {mk.get('replaced', 0)} 个，取不到而跳过的 "
                        f"{mk.get('skipped', 0)} 个" if mk.get("sample") == "spread" else ""))
    parts = [summary["selected_full_history"], summary["selected_recent"]] + ([len(sel_short)] if sel_short else []) \
        + [summary["rejected"], summary["needs_review"]]
    total = sum(parts)
    lines += [f"- 结果：入选（全历史口径）{summary['selected_full_history']} 个，入选（近 {basis_days} 天口径）"
              f"{summary['selected_recent']} 个（full_threshold {summary['selected_recent_full_threshold']}、"
              f"prorated_threshold {summary['selected_recent_prorated_threshold']}），"
              + (f"入选（窗口缩短，不满 {basis_days} 天）{len(sel_short)} 个，" if sel_short else "")
              + f"不合格 {summary['rejected']} 个，未评估或待人工 {summary['needs_review']} 个；"
              f"{'四五'[len(parts) - 4]}段合计 {' + '.join(str(n) for n in parts)} = {total}"
              + ("，等于候选数" if total == summary["candidates"] else f"，**不等于候选数 {summary['candidates']}**")
              + "".join(f"；**{x['text']}**" for x in left_out),
              f"- 拉过全量的钱包 {sum(1 for r in results if r.get('stage') == 'full')} 个，做了窗口拉取的 "
              f"{sum(1 for r in results if r.get('stage') == 'window')} 个；请求数 {info.get('requests', '—')}，"
              f"用时 {info.get('seconds', '—')} 秒"]
    if info.get("note"):
        lines.append(f"- {info['note']}")

    lines += ["", f"## 入选（全历史口径）：{len(sel_full)} 个", "",
              "按每次平仓计算，按盈利从高到低排。胜率（按市场）只供参考。"
              + ("胜率和回撤都不淘汰，只用来得出风险等级（单独一列，不影响这里的先后）。" if tf else "")
              + "wallet_profiles.csv 和 profitable_wallets.csv 里另有两列名次：rank_by_profit 就是这里的先后；rank_by_risk 先按风险"
                "等级（low、medium、high），同级再按盈利。" + ("全历史口径、近期口径的两档各自从 1 排起。" if tf else ""), ""]
    lines += _table(SELECTED_HEAD, [_selected_row(r) for r in sel_full]) if sel_full else ["没有。"]

    lines += ["", f"## 入选（近 {basis_days} 天口径）：{len(sel_recent)} 个", ""]
    if tf:
        low = prorated_threshold(preset, basis_days, window_days)
        excluded = sum(int(r.get("warmup_markets_excluded") or 0) for r in results if is_recent(r))
        lines += [f"成交超过规模上限的钱包不拉全量，只统计回合开始时刻落在最近 {basis_days} 天内的 {tf} 涨跌市场，这些市场的全部"
                  f"成交和结算都计入；与全历史口径分开列、不合并计数。门槛两档都给，由你取舍：full_threshold 是盈利 ≥ "
                  f"{preset.get('min_profit', 50000)}（不折算）；prorated_threshold 是按窗口天数折算，"
                  + (f"{prorated_text(preset, basis_days, window_days)}" if
                     prorated_raw(preset, basis_days, window_days) > low else
                     f"{prorated_text(preset, basis_days, window_days)} = {low:.2f}")
                  + f"。两档都要求{frequency_text(preset, '窗口里')}。每张表都按盈利从高到低排，名次各排各的。",
                  "",
                  "这一口径只拉窗口内的成交和活动，不读持仓接口（它没有时间过滤，这类钱包有几十万个持仓），"
                  "所以不做“按市场与官方逐一比对”：数据完整性只看两个成交接口的互相印证（列里写 window）。"
                  f"涨跌市场在回合开始前约 24 小时就能下单，所以拉取从窗口起点再往前多取 "
                  f"{float(cfg.get('screen.recent_warmup_hours', 26)):g} 小时，为窗口里的回合提前买入、拆分的成本都在账本里。"
                  f"回合开始早于窗口起点的市场整个不计入（做了窗口拉取的钱包合计 {excluded} 个，各自的个数见 "
                  "wallet_profiles.csv 的 warmup_markets_excluded）。统计范围内的市场仍然出现“卖出或赎回多于买入”，"
                  "就是数据问题（接口缺口、没列出的拆分或份额转入），这个钱包转人工（data_incomplete）。"
                  f"官方近期盈亏（全部市场）只用来排序，不淘汰：盈利不足（recent_profit_below_min）"
                  f"只按窗口内 {tf} 涨跌市场的盈利判定。"
                  "“近 180 天盈利”“近 90 天盈利”两列在这个口径下没有，风险标注里也不做 no_profit_last_90d 一项。"]
        head = SELECTED_HEAD + [f"官方最近 {basis_days} 天盈亏（全部市场）", f"官方最近 {basis_days} 天成交（全部市场）"]
        for tier, title in (("full_threshold", f"窗口内盈利 ≥ {preset.get('min_profit', 50000)}，不折算"),
                            ("prorated_threshold", "只过了按窗口天数折算的门槛")):
            rows = [r for r in sel_recent if r.get("recent_tier") == tier]
            lines += ["", f"### {tier}（{title}）：{len(rows)} 个", ""]
            lines += _table(head, [_selected_row(r) + [_money(r.get("official_recent_pnl")),
                                                       _count(r.get("official_recent_fills"))] for r in rows]) \
                if rows else ["没有。"]
        if sel_short:
            lines += ["", f"## 入选（窗口缩短，不满 {basis_days} 天）：{len(sel_short)} 个", "",
                      f"这些钱包成交太多，按 screen.recent_shrink_days 缩短了窗口：评估的天数不足 {basis_days} 天，所以单独列、"
                      f"单独计数，不算在上一段里。折算门槛按实际天数算（见 hard_conditions 列）。"]
            for d in sorted({r["recent_days"] for r in sel_short}, reverse=True):
                rows = [r for r in sel_short if r["recent_days"] == d]
                lines += ["", f"### 实际窗口 {d} 天：{len(rows)} 个", ""]
                lines += _table(SELECTED_HEAD + ["门槛", f"官方最近 {d} 天成交（全部市场）"], [
                    _selected_row(r) + [r.get("recent_tier") or "—", _count(r.get("official_window_fills"))]
                    for r in rows])
    else:
        lines.append("这个预设不做近期口径（成交超过规模上限的钱包标 too_large_for_full_history）。")

    other_head = ["钱包", "口径", "阶段", "原因", "说明", "盈利（第一步是官方数字）", "成交"]
    lines += ["", f"## 不合格：{len(rejected)} 个", ""]
    lines += _reason_lines(rejected)
    n_skip = sum(1 for r in results if r.get("chain_check") == "skipped_not_qualified")
    if n_skip:
        lines += ["", f"其中 {n_skip} 个钱包的指标来自不完整的数据，但无论如何都不达标：硬性条件数值上已经不达标，"
                      f"所以没有做链上核对，直接按数值淘汰，原因里同时保留 data_incomplete。"]
    if rejected:
        if tf:
            near, unknown = enough_with_income(rejected, preset, window_days)
            lines += ["", f"写出来的原因只有“盈利不够”、加上返佣和奖励（官方，全部市场）就不低于门槛的有 {len(near)} 个"
                      + ("，返佣算不算盈利由你决定，这里只点名：" + "；".join(
                          f"`{r['wallet']}` {_money(a)} + {_money(b)} = {_money(a + b)}" for r, a, b in near)
                         + "。只做了第一步的，日均成交和活跃天数还没有按真实成交算过。" if near else "。")
                      + (f"另有 {unknown} 个没有返佣数据，没有算进来。" if unknown else "")]
        lines += ["", "按盈利从高到低排。" + ("“说明”一列写明没有达到的条件、实际数值和门槛。" if tf else ""), ""]
        lines += _table(other_head, [_other_row(r) for r in rejected])
    lines += ["", f"## 未评估或待人工：{len(review)} 个", ""]
    lines += _reason_lines(review)
    again = (f"用 `pm-data screen --resume {run_id} --max-full 个数`（最多拉几个的全量；超大钱包的窗口拉取一并接着做）"
             if info.get("quick_only") else
             f"在配置里调大这个上限（0 表示不限；--max-full 直接写个数），再用 `pm-data screen --resume {run_id}`")
    for x in left_out:
        lines += ["", f"{x['text']}（{NOT_REJECTED}）。要接着评估：{again}，已经算完的不重算。它们在快速筛里的官方盈利，从高到低：", ""]
        large = {r["wallet"] for r in review if is_recent(r)}
        scope = f"（最近 {basis_days} 天，全部市场）" if {w for w, _ in x["wallets"]} <= large else ""
        lines += _table(["没有评估的钱包", f"快速筛里的官方盈利{scope}"], [[f"`{w}`", _money(dec(v))] for w, v in x["wallets"]])
    if review:
        lines += [""] + _table(other_head, [_other_row(r) for r in review])
    if mk and mk.get("per_market"):
        lines += ["", "## 候选市场", "", "| 市场 | 开始（UTC） | 成交笔数 | 钱包数 |", "|---|---|---|---|"]
        lines += [f"| {x['slug']} | {x['start_utc']} | {x['fills']:,} | {x['wallets']:,} |" for x in mk["per_market"]]
    lines += ["", "说明：只做了第一步的钱包标 needs_review 或 rejected，不会标成 selected。原因代码的含义和各列的口径见 "
              "README 的“筛选标准与指标”。“疑似同一人”没有查全部代币互转（token_transfers_unchecked）。"
              "本报告不是投资建议。"]
    (out_dir / "screening_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out_dir / "screening.json").write_text(json.dumps({"info": info, "results": results}, ensure_ascii=False,
                                                       indent=2, default=str), encoding="utf-8")
    return out_dir


# ------------------------------------------------------------------ 结论是按哪一套条件算的
# screen 一节里不影响“一个钱包怎样判定”的键：只决定候选从哪里来、评估多少个、跑多快。续跑时改了它们不拦。
# 没有列在这里的（包括以后新加的）都当成会影响判定
NOT_JUDGING = {"presets", "leaderboard_top", "leaderboard_min_pnl", "from_markets_top_wallets", "market_sample",
               "market_sample_days", "market_sample_coins", "market_sample_seed", "market_sample_tries", "coins",
               "full_history_max_wallets", "target_selected", "large_wallet_max", "threads", "fail_fast_after"}


def judging_settings(cfg, preset_name: str) -> dict[str, Any]:
    """会影响判定的设置：这个预设的全部键，加上 screen 一节里影响判定的键。{完整的键: 值}，值都能原样写进 JSON。"""
    screen = cfg.get("screen") or {}
    presets = screen.get("presets") or {}
    out = {f"screen.{k}": v for k, v in screen.items() if k not in NOT_JUDGING}
    out.update({f"screen.presets.{preset_name}.{k}": v for k, v in (presets.get(preset_name) or {}).items()})
    if preset_name == "v1":                    # v1 的风险等级也用 v2 的这条线
        out["screen.presets.v2.low_risk_concentration"] = (presets.get("v2") or {}).get("low_risk_concentration")
    return json.loads(json.dumps(out, sort_keys=True, default=str))


def settings_id(settings: dict) -> str:
    return hashlib.sha256(json.dumps(settings, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:8]


def source_digest(root) -> str:
    """一个包目录里源码和默认配置（.py、.yaml、.sql）的内容的短哈希；文件名也算在内，换行符的写法不算。"""
    files: dict[str, bytes] = {}

    def walk(d, prefix: str) -> None:
        for item in d.iterdir():
            if item.is_dir():
                if item.name != "__pycache__":
                    walk(item, f"{prefix}{item.name}/")
            elif item.name.endswith((".py", ".yaml", ".sql")):
                files[prefix + item.name] = item.read_bytes().replace(b"\r\n", b"\n")
    walk(root, "")
    h = hashlib.sha256()
    for name in sorted(files):
        h.update(f"{name}\0{len(files[name])}\0".encode() + files[name])
    return h.hexdigest()[:10]


@lru_cache(maxsize=1)
def code_id() -> str:
    """代码标识：版本号 + 包内源码的短哈希。只看版本号认不出“代码改过、版本号没变”；不依赖 git，装成 wheel 也能算。"""
    from pm_data import __version__
    return f"{__version__}+{source_digest(resources.files('pm_data'))}"


def changed_conditions(state: dict, now: dict) -> list[str]:
    """保存的条件（run_state.json 里最近一次接受过的）和这一次的有哪些不同，每条写成“键：原来 → 现在”。"""
    if not state.get("code") or not isinstance(state.get("settings"), dict):
        return ["那次运行没有保存设置和代码标识（旧版本写的 run_state.json），没法确认条件相同"]
    old, new = state["settings"], now["settings"]

    def show(d: dict, k: str) -> str:
        return json.dumps(d[k], ensure_ascii=False) if k in d else "没有"
    out = [f"{k}：{show(old, k)} → {show(new, k)}" for k in sorted(old.keys() | new.keys())
           if (k in old, old.get(k)) != (k in new, new.get(k))]
    if state["code"] != now["code"]:
        out.append(f"代码：{state['code']} → {now['code']}")
    return out


# ------------------------------------------------------------------ 进度文件：边算边落盘，中断后续跑
STATE_FILE, PARTIAL_FILE = "run_state.json", "partial.jsonl"
INTERRUPTED = "not_evaluated_run_interrupted"
PENDING = ("passed_quick", "needs_review_full", "passed_quick_recent")       # 过了快速筛，等着做第二步
REDO = "redo"                                                                # partial.jsonl 里的一种行：之前的结果作废
SECOND_FAILED = {"full_history_failed", "recent_window_failed"}              # 第二步出过错的：已经拉到的数据还在，能接着拉
NODE_DOWN = "chain_check_unavailable"                                        # 数值上达标、或补齐后可能达标，但节点不可用
RETRY_ON_RESUME = SECOND_FAILED | {NODE_DOWN}                                # 没有得到结论的：续跑时重做第二步
_RUN_ID_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z_.-]*")


def _typed(o: Any) -> Any:
    """partial.jsonl 里的金额续跑时要原样读回来（接着排序、排版）：Decimal 写成 {"$decimal": "…"}。"""
    return {"$decimal": str(o)} if isinstance(o, Decimal) else str(o)


def _untyped(d: dict) -> Any:
    return Decimal(d["$decimal"]) if len(d) == 1 and "$decimal" in d else d


class RunFiles:
    """一次筛选的进度文件，都在 <数据目录>/screening/<运行编号>/ 下面：
    - run_state.json：候选清单和参数，运行一开始就写；每次运行（含续跑）的起止和结局记在 invocations 里。
    - partial.jsonl：每个钱包在快速筛、第二步各自算完就追加一行（stage 是 quick、full 或 window），
      result 是那一步的完整结果，code、settings 写明是用哪份代码、哪套设置算的。筛选要跑几个小时，结果不能只在最后落盘。
      只追加：要重算的钱包先追加一行 stage 是 redo 的，它前面的结果就作废了。"""

    def __init__(self, out_dir: Path):
        self.dir = out_dir
        self.code = self.settings = ""                     # 这一次运行的代码标识和设置标识：写进每一行
        self.lock = threading.Lock()
        self.count: dict[str, int] = defaultdict(int)      # 每一步已经有结果的钱包数（含上一次运行留下的）
        self.redo: set[str] = set()                        # 点名要重算的钱包（含以前的运行里点名的）：不受个数上限影响

    def save_state(self, state: dict) -> None:
        self.dir.mkdir(parents=True, exist_ok=True)
        tmp = self.dir / (STATE_FILE + ".tmp")
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        os.replace(tmp, self.dir / STATE_FILE)

    def load_state(self) -> dict | None:
        try:
            state = json.loads((self.dir / STATE_FILE).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return state if isinstance(state, dict) and state.get("candidates") and state.get("args") else None

    def load_partial(self) -> tuple[dict[str, dict], dict[str, dict], int]:
        """读回已经落盘的结果：({钱包: 快速筛的结果}, {钱包: 第二步的结果}, 读不出来的行数)，各取最后一行。
        一行 redo 让这个钱包前面的结果作废；快速筛重做过的，更早的第二步结果也不算数。
        读不出来的行（进程被杀时写了一半）丢掉，文件按读得出的行重写，免得后面追加的行接在半行后面。"""
        path = self.dir / PARTIAL_FILE
        quick: dict[str, dict] = {}
        second: dict[str, dict] = {}
        good, bad = [], 0
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            return quick, second, 0
        for line in text.splitlines():
            if not line.strip():
                continue
            try:
                obj = json.loads(line, object_hook=_untyped)
                stage, wallet = obj["stage"], obj["wallet"]
                r = None if stage == REDO else {
                    **obj["result"], "code": obj.get("code"), "settings": obj.get("settings")}
            except (ValueError, KeyError, TypeError):
                bad += 1
                continue
            good.append(line)
            if r is None or stage == "quick":
                quick.pop(wallet, None)
                second.pop(wallet, None)
            if r is None:
                self.redo.add(wallet)
            if r is not None:
                (quick if stage == "quick" else second)[wallet] = r
        if bad or (text and not text.endswith("\n")):
            tmp = self.dir / (PARTIAL_FILE + ".tmp")
            tmp.write_text("".join(ln + "\n" for ln in good), encoding="utf-8")
            os.replace(tmp, path)
        return quick, second, bad

    def reusable(self, quick: dict[str, dict], second: dict[str, dict]) -> tuple[dict[str, dict], dict[str, dict]]:
        """续跑时哪些结果沿用、不重算：
        - 第二步：有结果的沿用；出过错的、因为节点不可用没有核对完的（RETRY_ON_RESUME）重做，前一种已经拉到的数据还在，
          从断点接着拉。
        - 快速筛：被淘汰的沿用；转人工的（出错、官方数据用不了等，既没淘汰也没有第二步结果）重做；通过了、还没有第二步结果
          的，只有代码和设置都与这一次相同才沿用——它带着按当时的设置选好的窗口。"""
        second = {w: r for w, r in second.items() if not RETRY_ON_RESUME & set(r.get("reason_codes") or [])}
        same = {w for w, r in quick.items() if (r.get("code"), r.get("settings")) == (self.code, self.settings)}
        quick = {w: r for w, r in quick.items() if r.get("status") == "rejected" or w in second
                 or (r.get("status") in PENDING and w in same)}
        second = {w: r for w, r in second.items() if w in quick}
        self.count["quick"] = len(quick)
        for r in second.values():
            self.count["window" if is_recent(r) else "full"] += 1
        return quick, second

    def append(self, stage: str, result: dict, of: int, seconds: float, requests: int) -> None:
        """追加一行。前面几个字段是给人看进度用的；result 是这一步的完整结果，续跑时读它。"""
        profit = result.get("net_profit_realized_usdc") if stage != "quick" else result.get("window_profit")
        result["code"], result["settings"] = self.code, self.settings
        with self.lock:
            self.count[stage] += 1
            self._write({"stage": stage, "wallet": result["wallet"], "status": result["status"],
                         "reason_codes": result.get("reason_codes") or [], "error": result.get("error"),
                         "seq": self.count[stage], "of": of, "profit": None if profit is None else str(profit),
                         "seconds": seconds, "requests": requests, "at_utc": iso(now_unix()),
                         "code": self.code, "settings": self.settings, "result": result})

    def discard(self, wallet: str) -> None:
        """这个钱包之前的结果作废，从快速筛重算。写进文件：重算的中途再被打断，下一次续跑也不会把旧结果捡回来。"""
        self.redo.add(wallet)
        with self.lock:
            self._write({"stage": REDO, "wallet": wallet, "at_utc": iso(now_unix()), "code": self.code,
                         "settings": self.settings})

    def _write(self, line: dict) -> None:
        with open(self.dir / PARTIAL_FILE, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(line, ensure_ascii=False, default=_typed) + "\n")
            fh.flush()
            os.fsync(fh.fileno())


def _conditions(cfg, preset_name: str) -> dict[str, Any]:
    """这一次运行用的条件：代码标识、影响判定的设置和它的短标识。写进 run_state.json。"""
    settings = judging_settings(cfg, preset_name)
    return {"code": code_id(), "settings_id": settings_id(settings), "settings": settings}


def check_windows(cfg, preset_name: str, preset: dict, window_days: int | None) -> None:
    """活跃天数要大于 N 时，短于 N 天的窗口谁都过不了（d 天的窗口最多碰到 d + 1 个 UTC 日）：一开始就报参数错误，不要跑几个小时才
    发现一个都不入选，也不能把“窗口太短”算成钱包不合格。"""
    from pm_data.cli import UsageError
    over = frequency_lines(preset)[1] if preset.get("timeframe") else 0
    windows = [("--window-days", window_days) if window_days else
               (f"screen.presets.{preset_name}.window_days", preset.get("window_days", 180)),
               ("screen.large_wallet_recent_days", cfg.get("screen.large_wallet_recent_days", 30))]
    windows += [("screen.recent_shrink_days", d) for d in cfg.get("screen.recent_shrink_days") or []]
    short_ones = [f"{name} = {d}" for name, d in windows if int(d) < over]
    if short_ones:
        raise UsageError(f"预设 {preset_name} 要求活跃天数大于 {over}（min_active_days_over），短于 {over} 天的窗口里谁都不可能达到："
                         f"{'、'.join(short_ones)}。把窗口调到不少于 {over} 天，或者调小 min_active_days_over")


def _new_run(app, args, presets: dict) -> tuple[str, RunFiles, dict]:
    """一次新的筛选：取候选，把候选清单、参数和条件写进 run_state.json。返回 (运行编号, 进度文件, 状态)。"""
    from pm_data import __version__
    from pm_data.cli import UsageError, say, when_arg
    cfg = app.cfg
    only_resume = [flag for flag, value in (("--redo", args.redo), ("--redo-review", args.redo_review),
                                            ("--accept-changed-settings", args.accept_changed_settings)) if value]
    if only_resume:
        raise UsageError(f"{'、'.join(only_resume)} 只能和 --resume 一起用")
    preset_name = args.preset or "v2"
    if preset_name not in presets:
        raise UsageError(f"没有名为 {preset_name} 的预设（可用：{', '.join(sorted(presets))}）")
    preset = presets[preset_name]
    if preset_name == "v2" and args.window_days is not None and args.window_days < int(preset.get("min_window_days", 60)):
        raise UsageError(f"v2 的统计窗口不能少于 {preset.get('min_window_days', 60)} 天")
    check_windows(cfg, preset_name, preset, args.window_days)
    if args.as_of not in (None, "last-trade"):
        when_arg("--as-of", args.as_of)
    top_arg = getattr(args, "top_wallets", None)
    if top_arg is not None and not args.from_markets:
        raise UsageError("--top-wallets 说的是从 --from-markets 的市场里取前多少个钱包，要和 --from-markets 一起用")
    board_arg = getattr(args, "leaderboard_min_pnl", None)
    if board_arg is not None and not args.leaderboard:
        raise UsageError("--leaderboard-min-pnl 说的是官方总榜往下翻到盈利低于多少为止，要和 --leaderboard 一起用")
    min_pnl = leaderboard_min_pnl(args, cfg) if args.leaderboard else None
    cands: list[tuple[str, str]] = []
    info: dict[str, Any] = {"sources": {}}
    if args.candidates:
        got, bad = wallet_file("--candidates", args.candidates)
        if not got:                            # 就算还有别的来源也停下：多半是给错了文件，不能悄悄少了一个来源
            raise UsageError(f"候选清单 {Path(args.candidates).name} 里一个钱包地址都没有（每行一个 0x 开头的 42 位地址，或带 wallet "
                             f"列的 CSV）")
        if bad:
            say(f"候选清单 {Path(args.candidates).name}：读出 {len(got)} 个地址，另有 {bad} 行不是钱包地址，已跳过")
        info["sources"]["file"], info["file_lines_skipped"] = len(got), bad
        cands += got
    if args.from_markets:
        tf = args.timeframe or preset.get("timeframe") or "15m"
        if tf not in TIMEFRAME_SECONDS:
            raise UsageError(f"不支持的周期 {tf}（可用：{', '.join(TIMEFRAME_SECONDS)}）")
        sample = getattr(args, "market_sample", None) or preset.get("market_sample") or \
            cfg.get("screen.market_sample", "recent")
        if sample not in ("recent", "spread"):
            raise UsageError(f"不认识的市场取法 {sample!r}（可用：recent、spread）")
        top_name = "--top-wallets" if top_arg is not None else "screen.from_markets_top_wallets"
        top = int(top_arg if top_arg is not None else cfg.get(top_name, 300) or 0)
        if top < 0:
            raise UsageError(f"{top_name} 不能是 {top}：写一个正数，或者写 0（不限）")
        say(f"候选市场：{sample} 取法，{args.from_markets} 个 {tf} 市场…")
        got, minfo = candidates_from_markets(app, args.from_markets, tf, top, sample)
        if not minfo.get("markets"):
            raise ScreenUnavailable(no_markets_text(tf, sample, minfo, cfg))
        info["markets"], info["sources"]["markets"] = minfo, len(got)
        cands += got
    if args.leaderboard:
        got, linfo = candidates_from_leaderboard(app, int(cfg.get("screen.leaderboard_top", 100)), min_pnl)
        if min_pnl is not None:
            say(leaderboard_text(linfo))
        info["leaderboard"], info["sources"]["leaderboard"] = linfo, len(got)
        cands += got
    if not cands:
        raise UsageError("没有候选钱包：用 --candidates 文件、--from-markets N 或 --leaderboard 指定来源")
    days = int(args.window_days or preset.get("window_days", 180))
    end = now_unix() if args.as_of in (None, "last-trade") else resolve_since(args.as_of, now_unix()) + 86399
    info["window"] = {"window_days": days, "as_of": args.as_of or "now", "end_utc": iso(end),
                      "start_utc": iso(end - days * 86400)}
    sources: dict[str, list[str]] = defaultdict(list)
    for w, src in cands:
        if src not in sources[w]:
            sources[w].append(src)
    info["candidates"] = len(sources)
    base, run_id, n = cfg.data_dir / "screening", app.run_id, 1
    while (base / run_id / STATE_FILE).exists():           # 同一秒里的第二次运行：不往别人的进度文件里写
        n += 1
        run_id = f"{app.run_id}-{n}"
    files = RunFiles(base / run_id)
    state = {"run_id": run_id, "version": __version__, **_conditions(cfg, preset_name), "created_utc": iso(now_unix()),
             "args": {"preset": preset_name, "as_of": args.as_of, "window_days": args.window_days,
                      "max_full": args.max_full, "keep_raw": bool(args.keep_raw),
                      "candidates_file": Path(args.candidates).name if args.candidates else None,
                      "from_markets": int(args.from_markets or 0), "top_wallets": top_arg,
                      "leaderboard": bool(args.leaderboard), "leaderboard_min_pnl": board_arg,
                      "timeframe": args.timeframe, "market_sample": getattr(args, "market_sample", None)},
             "discovery": bool(args.from_markets or args.leaderboard),
             "candidates": [{"wallet": w, "sources": sources[w]} for w in sorted(sources)],
             "info": info, "invocations": []}
    files.save_state(state)
    return run_id, files, state


def _resumed_run(app, args, presets: dict) -> tuple[str, RunFiles, dict]:
    """--resume <运行编号>：候选清单和参数从 run_state.json 恢复。候选来源不能再给；会改变判定的参数与保存的不一致时
    报参数错误（--max-full、--keep-raw 只影响做多少、留不留原始响应，可以重新给）。
    配置里影响判定的键、或代码与保存的不同时也停下来，除非写了 --accept-changed-settings。"""
    from pm_data.cli import UsageError, rel
    cfg = app.cfg
    rid = str(args.resume or "")
    given = [flag for flag, value in (("--candidates", args.candidates), ("--from-markets", args.from_markets),
                                      ("--top-wallets", getattr(args, "top_wallets", None) is not None),    # 0 也算给了
                                      ("--leaderboard", args.leaderboard),
                                      ("--leaderboard-min-pnl", getattr(args, "leaderboard_min_pnl", None) is not None),
                                      ("--timeframe", args.timeframe),
                                      ("--market-sample", getattr(args, "market_sample", None))) if value]
    if given:
        raise UsageError(f"--resume 沿用那次运行保存的候选清单，不能再给 {'、'.join(given)}")
    if not _RUN_ID_RE.fullmatch(rid):
        raise UsageError(f"运行编号 {rid!r} 的写法不对：它是 <数据目录>/screening/ 下面的目录名，例如 20261224T085002Z")
    files = RunFiles(cfg.data_dir / "screening" / rid)
    state = files.load_state()
    if state is None:
        have = sorted(p.parent.name for p in (cfg.data_dir / "screening").glob(f"*/{STATE_FILE}"))
        raise UsageError(f"没有找到运行 {rid} 的进度文件 {rel(files.dir / STATE_FILE)}（--data-dir 要与那次运行相同）。"
                         + ("这个数据目录里可以续跑的运行：" + "、".join(have[-5:]) if have else
                            "这个数据目录里没有可以续跑的筛选运行"))
    saved = state["args"]
    for flag, key, value in (("--preset", "preset", args.preset), ("--as-of", "as_of", args.as_of),
                             ("--window-days", "window_days", args.window_days)):
        if value is not None and value != saved.get(key):
            was = "没有给（用默认值）" if saved.get(key) is None else saved.get(key)
            raise UsageError(f"{flag} {value} 与运行 {rid} 保存的参数不一致（那次是 {was}）：续跑沿用那次的参数，"
                             f"不用再写；要换参数就重新开一次筛选")
    if saved.get("preset") not in presets:
        raise UsageError(f"运行 {rid} 用的预设 {saved.get('preset')} 在现在的配置里没有（可用：{', '.join(sorted(presets))}）")
    now = _conditions(cfg, saved["preset"])
    changes = changed_conditions(state, now)
    if changes and not args.accept_changed_settings:
        raise UsageError(f"运行 {rid} 的条件与现在的不同：{'；'.join(changes)}。已有的结果是按原来的条件算的，和新算的放在一起会"
                         f"自相矛盾，所以没有接着算。要沿用已有的结果、其余的按现在的条件算，加 --accept-changed-settings"
                         f"（报告开头会写明各有几个钱包是用哪一套条件算的）；要全部按原来的条件算，把配置和代码换回去")
    check_windows(cfg, saved["preset"], presets[saved["preset"]], saved.get("window_days"))
    state.update(now, accepted_changes=changes)
    return rid, files, state


def _wallets_to_redo(args, sources: dict, quick: dict[str, dict], second: dict[str, dict]) -> list[str]:
    """--redo 文件里的钱包，加上 --redo-review：已有结果是 needs_review 的全部钱包。"""
    from pm_data.cli import UsageError, say
    redo: set[str] = set()
    if args.redo:
        listed = {w for w, _ in wallet_file("--redo", args.redo)[0]}
        redo = listed & sources.keys()
        if not redo:
            raise UsageError(f"--redo 的文件 {args.redo} 里有 {len(listed)} 个地址，没有一个在这次运行的候选清单里")
        if len(listed) > len(redo):
            say(f"--redo：{len(listed) - len(redo)} 个地址不在这次运行的候选清单里，已忽略")
    if args.redo_review:
        redo |= {w for w in sources if (second.get(w) or quick.get(w) or {}).get("status") == "needs_review"}
    return sorted(redo)


# ------------------------------------------------------------------ 入口
def run_screen(app, args) -> int:
    import sys
    import time
    from pm_data.cli import EXIT_ERROR, EXIT_OK, EXIT_UNAVAILABLE, chain_error_code, rel, say
    from pm_data.http import DiskSpaceError, ensure_free_space
    cfg = app.cfg
    t0 = time.time()
    presets = cfg.get("screen.presets") or {}
    resumed = getattr(args, "resume", None) is not None
    run_id, files, state = _resumed_run(app, args, presets) if resumed else _new_run(app, args, presets)
    app.screen_run_id = run_id                 # 从这里起，中断之后可以用 --resume 接着算
    saved = state["args"]
    preset_name = saved["preset"]
    preset = presets[preset_name]
    as_of, window_days = saved.get("as_of"), saved.get("window_days")
    max_full_arg = args.max_full if args.max_full is not None else saved.get("max_full")
    quick_only = max_full_arg is not None and int(max_full_arg) <= 0         # --max-full 0：只做快速筛，超大钱包的窗口拉取也不做
    keep_raw = bool(args.keep_raw or saved.get("keep_raw"))
    discovery = bool(state.get("discovery"))
    sources: dict[str, list[str]] = {c["wallet"]: list(c.get("sources") or []) for c in state["candidates"]}
    wallets = sorted(sources)
    files.code, files.settings = state["code"], state["settings_id"]
    quick, final, unreadable, redo, failed_before = {}, {}, 0, [], set()
    if resumed:
        quick, final, unreadable = files.load_partial()
        failed_before = {w for w, r in [*quick.items(), *final.items()] if set(FAILED_CODES) & set(r.get("reason_codes") or [])}
        redo = _wallets_to_redo(args, sources, quick, final)       # 参数有错就在这里报，还没有改动任何东西
        for w in redo:
            files.discard(w)
            if w in final and not SECOND_FAILED & set(final[w].get("reason_codes") or []):
                # 上一次算完时库里若还留着它的数据（--keep-raw），也不能用：漏掉的行补不回来。去掉完成记录，整个重拉
                app.storage.execute("DELETE FROM feed_state WHERE wallet = ?", [w])
            quick.pop(w, None)
            final.pop(w, None)
        quick, final = files.reusable({w: r for w, r in quick.items() if w in sources},
                                      {w: r for w, r in final.items() if w in sources})
    invocation: dict[str, Any] = {"started_utc": iso(now_unix()), "resumed": resumed, "outcome": "running",
                                  "app_run_id": app.run_id,
                                  **{k: state[k] for k in ("code", "settings_id", "settings")}}
    accepted = state.pop("accepted_changes", None)
    if accepted:
        invocation["accepted_changes"] = accepted
    if redo:
        invocation["redo"] = redo
    # 这次筛选之前各次运行拉取数据时用的编号（旧版本没有记，第一次运行的就是运行编号本身）。不含当前这一次：编号精确到秒，
    # 紧接着别的命令续跑时可能与它同号，而当前这一次还没有拉过任何数据
    earlier_runs = {str(state["run_id"]).split("-")[0]} | {
        i["app_run_id"] for i in state.setdefault("invocations", []) if i.get("app_run_id")}
    state["invocations"].append(invocation)
    files.save_state(state)
    if resumed:
        say(f"续跑 {run_id}：候选钱包 {len(wallets)} 个，预设 {preset_name}；快速筛已有结果 {len(quick)} 个，"
            f"第二步已有结果 {len(final)} 个，这些不重算"
            + (f"；按要求从快速筛重算 {len(redo)} 个" if redo else "")
            + (f"；partial.jsonl 里有 {unreadable} 行读不出来（多半是上次被杀时只写了一半），已丢掉" if unreadable else ""))
    else:
        say(f"候选钱包 {len(wallets)} 个（去重后），预设 {preset_name}。第一步：快速筛…")
    if app.client.archive is not None:
        app.client.archive.root = app.storage.raw_dir / "_screen" / app.run_id
    large_max = int(cfg.get("screen.large_wallet_max", 0))     # 0：不限
    halted: list[str] = []                     # 第二步拉全量因为哪个上限停了下来（没有停就是空的）
    errors: dict[str, Exception] = {}          # 这一次运行里出错的钱包和它的异常
    fail_fast = int(cfg.get("screen.fail_fast_after", 8) or 0)               # 0：关掉
    streak: dict[str, Any] = {"kind": "", "n": 0, "ok": False}               # 眼下连续失败的情况（几个线程共用）
    streak_lock = threading.Lock()
    stop = threading.Event()                   # 整轮要停下来（Ctrl-C、磁盘空间不足）：还没开始的钱包不再开始

    def hopeless(w: str) -> bool:
        """记下一个钱包这一步的成败。连续 fail_fast 个钱包都以同一种异常失败时返回 True：再试几百个也是白等。两种情况算数：
        - 接口整体不可用（见 is_outage）：不管跑到了哪里，也不管这个钱包以前有没有失败过；
        - 别的异常：只在这次运行还没有一个钱包成功过的时候（多半是代码里有对谁都会抛的错误）。以前的运行里就出过错的钱包
          不计入：那多半是它自己的问题，不然几个固定出错的钱包会让每一次续跑都停在这里。"""
        exc = errors.get(w)
        with streak_lock:
            if exc is None:
                streak.update(kind="", n=0, ok=True)
                return False
            if not is_outage(exc) and (streak["ok"] or w in failed_before):
                return False
            kind = type(exc).__name__
            streak.update(kind=kind, n=streak["n"] + 1 if kind == streak["kind"] else 1)
            return 0 < fail_fast <= streak["n"]

    def quick_one(w: str) -> None:
        """一个钱包的快速筛。它自己的任何异常都只影响它自己；Ctrl-C 和磁盘空间不足是整轮的事，原样抛出，
        连续很多个钱包以同一种异常失败时也按整轮的事处理（见 hopeless）。"""
        if stop.is_set():
            return
        started = time.time()
        try:
            r = quick_screen(app, w, preset_name, preset, as_of, window_days)
        except DiskSpaceError:
            stop.set()
            raise
        except Exception as exc:  # noqa: BLE001 - 一个钱包失败不影响其他钱包
            codes = ["quick_failed"]
            if isinstance(exc, HttpError):
                codes.append("official_data_unavailable")
                log_event(log, "quick screen: official data unavailable", wallet=w, err=safe_error(exc))
            else:
                log.exception("quick screen failed: %s", w)
            r = with_error({"wallet": w, "status": "needs_review", "stage": "quick", "reason_codes": codes}, exc)
            errors[w] = exc
        except BaseException:
            stop.set()
            raise
        r["sources"] = sources[w]
        quick[w] = r
        files.append("quick", r, len(wallets), round(time.time() - started, 1), app.client.requests_made)
        if hopeless(w):
            stop.set()
            raise errors[w]

    def second_one(stage: str, fn, q: dict, fail_code: str, of: int) -> None:
        """一个钱包的第二步（全历史或近期窗口）。算完先落盘，再删它的原始响应和明细表，然后才拉下一个：清理中途被打断
        也不会丢掉已经算出来的结果。失败的留着它已经拉到的数据：续跑时从断点接着拉。"""
        w, started = q["wallet"], time.time()
        # 每个钱包开始之前看一次剩余空间：原始响应归档关掉之后，写盘途中就没有别处会检查了
        ensure_free_space(app.storage.root, float(cfg.get("storage.min_free_gb", 0) or 0))
        try:
            r = fn(app, w, preset_name, preset, q)
        except DiskSpaceError:
            raise
        except Exception as exc:  # noqa: BLE001 - 一个钱包失败不影响其他钱包
            log.exception("%s screen failed: %s", stage, w)
            r = with_error({**q, "status": "needs_review", "reason_codes": [fail_code]}, exc)
            errors[w] = exc
        r["sources"] = sources[w]
        computed = r.get("stage") == stage     # 算完了（不是出错）
        if computed:
            r["details_kept"] = keep_raw       # 明细要不要留，跟着结果落盘：以后续跑补做清理时，要留的不能删
            try:                               # 核对“疑似同一人”要用的交易在明细表里：清理之前取出来，随结果一起落盘
                r["_entity_txs"] = entity_txs(app, w)
            except Exception as exc:  # noqa: BLE001 - 结果已经算出来了，不能因为它丢掉
                log.exception("could not read the entity transactions: %s", w)
                r["cleanup_error"] = safe_error(exc)
        final[w] = r
        files.append(stage, r, of, round(time.time() - started, 1), app.client.requests_made)
        if computed and "cleanup_error" not in r:
            clean(w, r)
        if hopeless(w):
            raise errors[w]

    def clean(w: str, r: dict) -> None:
        """删掉一个算完的钱包的明细。出错只记下来：它的结果已经落盘了。"""
        try:
            purge_wallet(app, w, keep_raw)
        except DiskSpaceError:
            raise
        except Exception as exc:  # noqa: BLE001 - 清理失败不影响结论，留下的数据下次由 fetch_mode 认出来
            log.exception("cleanup after screening failed: %s", w)
            r["cleanup_error"] = safe_error(exc)

    def evaluate() -> None:
        if resumed and not keep_raw:           # 上一次算完了、但清理没有做完的：补做，免得一直占着磁盘。写明了不留明细的才动
            for w in not_cleaned(app, {w for w, r in final.items() if r.get("details_kept") is False}, earlier_runs):
                clean(w, final[w])
        todo = sorted((w for w in wallets if w not in quick), key=lambda w: (w in failed_before, w))
        if todo:
            pool = ThreadPoolExecutor(max_workers=int(cfg.get("screen.threads", 4)))
            try:
                for fut in as_completed([pool.submit(quick_one, w) for w in todo]):
                    fut.result()
            except BaseException:
                stop.set()
                pool.shutdown(wait=True, cancel_futures=True)   # 正在算的那几个等它算完（结果照常落盘），其余取消
                raise
            pool.shutdown()
        qs = [quick[w] for w in wallets]
        passed = [r for r in qs if r["status"] in ("passed_quick", "needs_review_full")]
        say(f"  快速筛：通过 {len(passed)} 个，超大钱包通过近期快速筛 "
            f"{sum(1 for r in qs if r['status'] == 'passed_quick_recent')} 个，"
            f"淘汰 {sum(1 for r in qs if r['status'] == 'rejected')} 个，"
            f"转人工 {sum(1 for r in qs if r['status'] == 'needs_review')} 个"
            + (f"（本次新算 {len(todo)} 个，其余沿用已有的结果）" if resumed else ""))
        passed.sort(key=lambda r: (-(r.get("window_profit") or D0), r["wallet"]))
        # 两个上限只对发现式筛选（候选来自市场或排行榜）起作用，0 表示不限。--max-full 是明确给的个数：0 就是一个都不拉（见 quick_only）
        max_name = "--max-full" if max_full_arg is not None else "screen.full_history_max_wallets"
        max_full = int(max_full_arg) if max_full_arg is not None else (_limit(cfg, max_name, 25) if discovery else None)
        target = _limit(cfg, "screen.target_selected", 10) if discovery else None
        # 达到上限之后，只有点名重算的（--redo、--redo-review）还要做：它们的旧结果已经作废，不重算就什么都没有了
        planned = sum(1 for i, q in enumerate(passed) if max_full is None or i < max_full or q["wallet"] in files.redo)
        done = selected = 0
        for q in passed:
            if not halted and target is not None and selected >= target:
                halted.append(f"入选达到 {target} 个（screen.target_selected）后停止")
            if not halted and max_full is not None and done >= max_full:
                halted.append(f"拉全量达到 {max_full} 个（{max_name}）后停止")
            w = q["wallet"]
            if halted and w not in files.redo:
                continue
            if w not in final:                 # 续跑时已经有第二步结果的不重算，但照样占名额
                say(f"第二步：拉全量 {short(w)}（官方 {q['trade_count']:,} 笔）…")
                second_one("full", full_metrics, q, "full_history_failed", planned)
            done += 1
            selected += int(final[w]["status"] == "selected")
        # 超大钱包（近期口径）：默认全部做窗口拉取；设了 large_wallet_max 时按官方近期盈亏从高到低截取；--max-full 0 时只做点名重算的
        recent = _recent_ranking(qs)
        chosen = ([q for q in recent if q["wallet"] in files.redo] if quick_only else
                  large_wallets_to_run(recent, large_max, files.redo))
        if recent and quick_only:
            say(f"超大钱包 {len(recent)} 个通过了近期快速筛，--max-full 0 只做快速筛，不做窗口拉取"
                + (f"（点名重算的 {len(chosen)} 个照做）" if chosen else ""))
        elif recent:
            say(f"超大钱包 {len(recent)} 个通过了近期快速筛，"
                + (f"按官方近期盈亏取前 {large_max} 个" if large_max > 0 else "全部") + "做窗口拉取（不读持仓）…")
        for q in chosen:
            w = q["wallet"]
            if w in final:
                continue
            n_official = q.get("official_recent_fills")
            say(f"近期口径：窗口拉取 {short(w)}（最近 {q['recent_days']} 天，官方近期成交 "
                + ("笔数不可用，边拉边数" if n_official is None else f"{n_official:,} 笔") + "）…")
            second_one("window", recent_metrics, q, "recent_window_failed", len(chosen))

    failure: BaseException | None = None
    try:
        evaluate()
    except BaseException as exc:  # noqa: BLE001 - 含 Ctrl-C：已有的结果照常写出，再按原来的方式退出
        failure = exc
    interrupted = failure is not None

    # ---- 每个钱包的结果：第二步的，没有就用快速筛的；一步都没有做的给一个占位
    rank = {q["wallet"]: i + 1 for i, q in enumerate(
        q for q in _recent_ranking(list(quick.values())) if q.get("official_recent_pnl") is not None)}
    results: list[dict] = []
    for w in wallets:
        r = dict(final.get(w) or quick.get(w) or {"wallet": w, "status": "needs_review", "stage": "not_started",
                                                  "reason_codes": []})
        r["sources"] = sources[w]
        if w not in final and (w not in quick or r["status"] in PENDING):
            if interrupted:                    # 没算完：不是不合格，也不是已经判定的待人工
                r.update(status="needs_review", reason_codes=list(r.get("reason_codes") or []) + [INTERRUPTED])
            elif r["status"] == "passed_quick_recent":
                why = ("--max-full 0 只做快速筛，没有做窗口拉取" if quick_only else
                       f"按官方近期盈亏排在第 {rank.get(w, 0)} 位，超过 screen.large_wallet_max = {large_max}")
                r.update(status="needs_review", reason_codes=["large_wallet_not_evaluated"], reason_detail="；".join(
                    x for x in (r.get("reason_detail"), f"{why}。{NOT_REJECTED}") if x))
            else:                              # 通过了快速筛但没有轮到拉全量
                r.update(status="needs_review",
                         reason_codes=list(r.get("reason_codes") or []) + ["full_history_not_run"],
                         reason_detail=f"{'；'.join(halted)}，没有轮到这个钱包。{NOT_REJECTED}")
        results.append(r)
    n_done = sum(1 for r in results if INTERRUPTED not in (r.get("reason_codes") or []))
    n_failed, failed_kinds = failures(results)
    n_blank, blank_kinds = without_data(results)
    # 全部候选不是出错、就是官方数据用不了，没有一个得到判定：不能说“完成”
    nothing = not interrupted and n_failed + n_blank == len(results)
    hint = f"pm-data screen --resume {run_id}（--data-dir、--config 与这次相同；已经算完的钱包不重算）"

    check: dict[str, Any] = {"stopped": ""}    # 最后核对“疑似同一人”时的情况：没有做完的原因

    def finish() -> Path:
        groups: dict[str, str] = {}
        if not interrupted:                    # 中断时不再去取回执：尽快把已有的结果写出来
            try:
                groups = entity_groups(app, results)
            except KeyboardInterrupt:          # 钱包都算完了，只差这一项：结果照常写出
                check.update(stopped="中途被中断", interrupted=True)
            except Exception as exc:  # noqa: BLE001 - 这一项做不成不影响别的结论，但要写明
                log.exception("entity check failed")
                check["stopped"] = f"出错：{safe_error(exc)}"
        best: dict[str, list[dict]] = defaultdict(list)
        for r in results:
            r["entity_group"] = groups.get(r["wallet"])
            if r["entity_group"]:
                best[r["entity_group"]].append(r)
        for rs in best.values():               # 每组只保留盈利最高的 1–2 个。不合格、没有结论的不在名单里，不占名额
            chosen = sorted((r for r in rs if r["status"] == "selected"),
                            key=lambda r: (-(shown_profit(r) or D0), r["wallet"]))
            for r in chosen[2:]:
                r.update(status="needs_review", reason_codes=["same_entity_suspected"])
        old_ratios = set()                     # 沿用的旧结果，投入不知道是不是按现在的算法算的：这两个数留空，也不拿去评分
        for r in results:
            r.pop("_floating", None)
            if r.pop("_invested", None) != INVESTED and any(r.get(k) is not None for k in RATIOS):
                r.update(dict.fromkeys(RATIOS))
                old_ratios.add(r["wallet"])
        if preset_name == "v1":
            full = [r for r in results if r.get("stage") == "full" and r["wallet"] not in old_ratios]
            scored = {s["wallet"]: s["score"] for s in score_wallets(full, preset.get("weights") or {})}
            for r in results:
                r["score"] = scored.get(r["wallet"])
        unchecked = [r for r in results if r.get("entity_unchecked") or r.get("entity_unknown")]

        def not_checked(rs: list[dict]) -> str:
            n, k = sum(r.get("entity_unchecked") or 0 for r in rs), len({a for r in rs for a in r.get("entity_unknown") or []})
            return "，".join([f"{n} 笔充值、提现交易取不到链上回执"] * bool(n) + [f"{k} 个共用的地址查不到是个人钱包还是公共服务"] * bool(k))
        again = f"再执行一次 pm-data screen --resume {run_id} 就补做，已经算完的钱包不重算"
        gap = ""
        if check["stopped"]:
            gap = f"“疑似同一人”的核对没有做完（{check['stopped']}），入选名单里可能有属于同一个人的钱包：{again}"
        elif unchecked:
            gap = (f"“疑似同一人”有 {len(unchecked)} 个钱包没有核对完：{not_checked(unchecked)}，入选名单里可能有属于同一个人的钱包。"
                   f"节点恢复后{again}")
        for r in unchecked:
            r["risk_notes"] = list(r.get("risk_notes") or []) + [
                f"“疑似同一人”没有核对完：{not_checked([r])}"]
        notes = ["本次运行被中断，“疑似同一人”的核对还没有做（续跑完成时做）" if interrupted else
                 "“疑似同一人”只看充值、提现交易的对手方，没有查全部代币互转（token_transfers_unchecked）；"
                 "有没有区块浏览器密钥都一样"] + [gap] * bool(gap)
        if preset_name.startswith("crypto"):
            stale = [k for k in ("min_win_rate", "max_drawdown") if k in preset]
            if stale:                                          # 改名之前的写法：留在自己的配置里不会报错，但也不起作用
                notes.append(f"预设 {preset_name} 里的 {'、'.join(stale)} 不再是硬性条件，已被忽略；胜率和回撤现在只作风险标注，"
                             "对应的键是 risk_win_rate_below、risk_drawdown_above")
        for r in results:
            r.pop("_entity_txs", None)
        if not keep_raw:
            shutil.rmtree(app.storage.raw_dir / "_screen" / app.run_id, ignore_errors=True)
        invocation.update(outcome="interrupted" if isinstance(failure, KeyboardInterrupt) or check.get("interrupted") else
                          ("failed" if interrupted or nothing else "completed"),
                          finished_utc=iso(now_unix()), done=n_done, total=len(wallets),
                          requests=app.client.requests_made, seconds=round(time.time() - t0, 1))
        runs = state["invocations"]
        info = json.loads(json.dumps(state["info"], default=str))      # 报告用的副本：不把汇总写回进度文件
        info["requests"] = sum(int(i.get("requests") or 0) for i in runs)
        info["seconds"] = round(sum(float(i.get("seconds") or 0) for i in runs), 1)
        info["left_out"] = _left_out(results, halted, large_max, quick_only)
        if quick_only:
            info["quick_only"] = True
        if old_ratios:
            info["ratios_blank"] = len(old_ratios)
        info["code"], info["settings_id"] = files.code, files.settings
        used = Counter((r["code"], r["settings"]) for r in results if "code" in r)      # 每个结论是按哪一套条件算的
        this = used.pop((files.code, files.settings), 0)
        if used:
            info["mixed_conditions"] = {"this_run": this, "earlier": [
                {"code": c, "settings": st, "wallets": n} for (c, st), n in sorted(used.items(), key=str)]}
        info["run"] = {"interrupted": interrupted, "invocations": len(runs), "done": n_done, "total": len(wallets)}
        n_sel = sum(1 for r in results if r["status"] == "selected")
        want = int(cfg.get("screen.target_selected", 10) or 0)
        if preset_name.startswith("crypto") and n_sel < want and not interrupted:
            notes.append(f"合格的钱包 {n_sel} 个，不足 {want} 个：按实际数量给出，不放宽条件；其余的钱包各差在哪一条，见“不合格”一段"
                         f"（按盈利从高到低）")
        info["note"] = "；".join(notes)
        out = write_outputs(app, run_id, preset_name, results, info)
        files.save_state(state)
        sm = info["summary"]
        say(("筛选被中断，已有的结果已写出" if interrupted else "筛选没有得到任何结论" if nothing else "筛选完成")
            + f"：入选（全历史口径）{sm['selected_full_history']}，入选（近期口径）{sm['selected_recent']}，"
            + (f"入选（窗口缩短）{sm['selected_recent_shortened']}，" if sm.get("selected_recent_shortened") else "")
            + f"不合格 {sm['rejected']}，未评估或待人工 {sm['needs_review']}，合计 {sm['candidates']}；"
            f"请求 {info['requests']} 次，用时 {info['seconds']} 秒")
        if n_failed:
            say(f"  {n_failed} 个钱包出错，没有结论（{failed_kinds}）：原因见报告。排除问题后重做它们：pm-data screen --resume {run_id}")
        if n_blank:
            say(f"  {n_blank} 个钱包的官方数据用不了，没有结论（{blank_kinds}）：原因见报告。官方接口恢复后重做它们："
                f"pm-data screen --resume {run_id}")
        n_down = sum(1 for r in results if NODE_DOWN in (r.get("reason_codes") or []))
        if n_down:
            say(f"  {n_down} 个钱包数值上达标、或补齐后可能达标，但节点不可用、链上核对没有做完，没有结论（{NODE_DOWN}）。节点恢复后重做它们："
                f"pm-data screen --resume {run_id}")
        if gap:
            say(f"  {gap}")
        for x in info["left_out"]:
            say(f"  {x['text']}（{NOT_REJECTED}）")
        say(f"  输出目录：{rel(out)}")
        return out

    if not interrupted:
        out_dir = finish()
        if check.get("interrupted"):
            print(f"已中断：{len(wallets)} 个钱包都算完了，结果已写在 {rel(out_dir)}；只有最后核对“疑似同一人”没有做完。"
                  f"补做：{hint}", file=sys.stderr)
            return EXIT_ERROR
        if not nothing:
            return EXIT_OK
        kinds = "、".join(f"{k} {n} 个" for k, n in Counter(type(e).__name__ for e in errors.values()).most_common())
        why = "，".join([f"出错 {n_failed} 个（{kinds}）"] * bool(n_failed) + [f"官方数据用不了 {n_blank} 个（{blank_kinds}）"])
        print(f"筛选没有得到任何结论：{len(results)} 个候选钱包" + (f"全部没有得到判定：{why}" if n_blank else f"全部出错（{kinds}）")
              + f"。原因写在 {rel(out_dir)} 的报告和 wallet_profiles.csv 里。排除问题后接着算：{hint}", file=sys.stderr)
        return EXIT_UNAVAILABLE if all(chain_error_code(e) == EXIT_UNAVAILABLE for e in errors.values()) else EXIT_ERROR
    out_dir = None
    try:
        out_dir = finish()
    except Exception:  # noqa: BLE001 - 原来的错误更要紧：写不出来就只记日志，进度仍在 partial.jsonl 里
        log.exception("could not write the outputs of an interrupted screening run")
    where = (f"已有的结果写在 {rel(out_dir)}（不完整，没算完的钱包标 {INTERRUPTED}）" if out_dir is not None else
             f"进度在 {rel(files.dir / PARTIAL_FILE)}")
    if isinstance(failure, KeyboardInterrupt):
        print(f"已中断：已完成 {n_done} / {len(wallets)} 个钱包，{where}。接着算：{hint}", file=sys.stderr)
        return EXIT_ERROR
    gave_up = (f"连续 {streak['n']} 个钱包都以同一种错误（{streak['kind']}）失败，不再往下试（screen.fail_fast_after）；"
               if failure in errors.values() else "")
    print(f"筛选没有跑完：{gave_up}已完成 {n_done} / {len(wallets)} 个钱包{f'（其中 {n_failed} 个出错）' if n_failed else ''}，"
          f"{where}。排除下面的问题后接着算：{hint}", file=sys.stderr)
    raise failure


def _limit(cfg, key: str, default: int) -> int | None:
    """配置里的个数上限：0（或负数）表示不限，返回 None。"""
    n = int(cfg.get(key, default) or 0)
    return n if n > 0 else None


def _left_out(results: list[dict], halted: list[str], large_max: int, quick_only: bool = False) -> list[dict]:
    """因为达到个数上限（或 --max-full 0）而没有评估的钱包：每个上限一项，写明是哪个上限、有几个，并列出它们快速筛里的官方盈利
    （从高到低）。"""
    out = []
    for code, why in (("full_history_not_run", f"{'；'.join(halted)}，另有 {{n}} 个通过快速筛的没有评估"),
                      ("large_wallet_not_evaluated",
                       "--max-full 0 只做快速筛，超大钱包的窗口拉取也不做，有 {n} 个没有评估" if quick_only else
                       f"超大钱包按官方近期盈亏取前 {large_max} 个（screen.large_wallet_max），另有 {{n}} 个没有评估")):
        rs = sorted((r for r in results if code in (r.get("reason_codes") or [])),
                    key=lambda r: (-(r.get("window_profit") or D0), r["wallet"]))
        if rs:
            out.append({"text": why.format(n=len(rs)), "wallets": [(r["wallet"], r.get("window_profit")) for r in rs]})
    return out


def _recent_ranking(quick_results: list[dict]) -> list[dict]:
    """通过了近期快速筛的超大钱包，按官方近期盈亏从高到低（官方数字用不了的按 0 排）。只决定先后，不淘汰。"""
    return sorted((r for r in quick_results if r["status"] == "passed_quick_recent"),
                  key=lambda r: (-(r.get("official_recent_pnl") or D0), r["wallet"]))


def large_wallets_to_run(ranking: list[dict], limit: int, named: Collection[str] = ()) -> list[dict]:
    """要做窗口拉取的超大钱包。limit（screen.large_wallet_max）大于 0 时只取官方近期盈亏最高的 limit 个；官方近期盈亏
    用不了的说不清该排在哪里，不参与截取，总是评估；点名重算的（named）也总是评估。"""
    ranked = [q["wallet"] for q in ranking if q.get("official_recent_pnl") is not None]
    dropped = set(ranked[limit:]) - set(named) if limit > 0 else set()
    return [q for q in ranking if q["wallet"] not in dropped]

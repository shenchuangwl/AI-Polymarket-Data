"""钱包指标（阶段 A 的口径）。怎样数平仓对结果影响很大，规则在 build/ledger.py 生成 closings 时已经落实：

- 每笔卖出算一次；同一笔交易里对同一市场的赎回（赢、输两行）合成一次；合并按“交易加市场”算一次。
- 已结算但没有赎回的持仓，在市场结算时按结算价记一次平仓。
- 同一秒有多次平仓时，按交易哈希、条件编号排序，保证每次运行结果相同。

胜率 = 盈利的平仓次数 / 全部平仓次数；利润集中度 = 单次最大盈利 / 全部正盈利之和；
收益因子 = 总盈利 / 总亏损；回撤按已实现盈亏的累计曲线计算，每次平仓取一个点，
百分比 = 回撤额 / 历史峰值，峰值还不到门槛（默认 1,000 USDC）的阶段只列回撤额、不算百分比。
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Iterable

from pm_data.clean import D0, iso


def sort_closings(rows: Iterable[dict], key: str = "pnl_fifo") -> list[dict]:
    """全序：时间、交易哈希、条件编号相同时再按类型、盈亏、数量排，读出的行序不同也得到同样的结果。"""
    return sorted(rows, key=lambda r: (r["ts"], r.get("tx_hash") or "", r.get("condition_id") or "",
                                       r.get("kind") or "", r.get(key) or D0, r.get("qty") or D0))


def drawdown(points: Iterable[tuple[int, Decimal]], min_peak: Decimal) -> dict[str, Any]:
    """points：(时间, 这一步的盈亏)，按时间排好。返回最大回撤的百分比（只在峰值达到门槛后计算）、金额和发生时间。"""
    cum = peak = D0
    max_pct, max_amt = None, D0
    at_pct = at_amt = peak_at = None
    for ts, pnl in points:
        cum += pnl
        if cum > peak:
            peak = cum
        dd = peak - cum
        if dd > max_amt:
            max_amt, at_amt = dd, ts
        if peak >= min_peak and peak > 0:
            p = dd / peak
            if max_pct is None or p > max_pct:
                max_pct, at_pct, peak_at = p, ts, peak
    return {"max_drawdown_pct": None if max_pct is None else float(max_pct), "max_drawdown_usdc": max_amt,
            "max_drawdown_at": at_pct, "max_drawdown_usdc_at": at_amt, "peak_at_max_drawdown": peak_at,
            "final": cum, "peak": peak}


def closing_metrics(closings: Iterable[dict], min_peak: Decimal = Decimal(1000), key: str = "pnl_fifo"
                    ) -> dict[str, Any]:
    """按平仓次数计算的指标（判定用），另附按市场统计的胜率和集中度（只供参考）。"""
    rows = sort_closings(closings, key)
    n = len(rows)
    wins = [r[key] for r in rows if r[key] > 0]
    losses = [-r[key] for r in rows if r[key] < 0]
    gp, gl = sum(wins, D0), sum(losses, D0)
    dd = drawdown(((r["ts"], r[key]) for r in rows), min_peak)
    by_market: dict[str, Decimal] = {}
    for r in rows:
        by_market[r.get("condition_id") or ""] = by_market.get(r.get("condition_id") or "", D0) + r[key]
    m_wins = [v for v in by_market.values() if v > 0]
    return {
        "closings": n, "wins": len(wins), "losses": len(losses),
        "win_rate": (len(wins) / n) if n else None,
        "gross_profit": gp, "gross_loss": gl, "net_realized": gp - gl,
        "profit_factor": float(gp / gl) if gl > 0 else None,
        "concentration": float(max(wins) / gp) if gp > 0 else None,
        "max_drawdown_pct": dd["max_drawdown_pct"], "max_drawdown_usdc": dd["max_drawdown_usdc"],
        "max_drawdown_at": iso(dd["max_drawdown_at"]) if dd["max_drawdown_at"] else None,
        "peak_at_max_drawdown": dd["peak_at_max_drawdown"],
        "markets": len(by_market), "win_rate_by_market": (len(m_wins) / len(by_market)) if by_market else None,
        "concentration_by_market": float(max(m_wins) / sum(m_wins, D0)) if m_wins else None,
        "sells": sum(1 for r in rows if r.get("kind") == "SELL"),
    }


def daily_curve_drawdown(cum_points: list[tuple[int, Decimal]], min_peak: Decimal) -> dict[str, Any]:
    """由每天的累计值算回撤（快速筛用）。按天的曲线算出的回撤只会偏小，所以超过门槛的可以放心淘汰。"""
    steps, prev = [], None
    for ts, cum in cum_points:
        steps.append((ts, cum - (prev if prev is not None else D0)))
        prev = cum
    return drawdown(steps, min_peak)

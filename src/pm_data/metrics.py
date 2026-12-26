"""钱包指标（阶段 A 的口径）。怎样数平仓对结果影响很大，规则在 build/ledger.py 生成 closings 时已经落实：

- 每笔卖出算一次；同一笔交易里对同一市场的赎回（赢、输两行）合成一次；合并按“交易加市场”算一次。
- 已结算但没有赎回的持仓，在市场结算时按结算价记一次平仓。
- 同一秒有多次平仓时，按交易哈希、条件编号排序，保证每次运行结果相同。

胜率 = 盈利的平仓次数 / 全部平仓次数；利润集中度 = 单次最大盈利 / 全部正盈利之和；
收益因子 = 总盈利 / 总亏损。

回撤按已实现盈亏的累计曲线计算。v1、v2 每次平仓取一个点；短周期预设按市场汇总、排在回合结束时刻（见 round_steps）。
给两个数，多半不是同一次回撤，所以各配各的发生时间和当时的峰值：
- max_drawdown_pct：回撤额 / 当时的峰值，最大的那一次；峰值还不到门槛（默认 1,000 USDC）的阶段只列回撤额、不算百分比，
  早期峰值很小时的一次回撤会算出 100% 以上。时间和峰值是 max_drawdown_at、peak_at_max_drawdown。
- max_drawdown_usdc：金额最大的那一次。时间和峰值是 max_drawdown_usdc_at、peak_at_max_drawdown_usdc；
  max_drawdown_pct_of_max_peak 是它 / 全程最高的累计盈利，全程最高不大于 0 时留空。
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Collection, Iterable, Mapping

from pm_data.clean import D0, iso


def sort_closings(rows: Iterable[dict], key: str = "pnl_fifo") -> list[dict]:
    """全序：时间、交易哈希、条件编号相同时再按类型、盈亏、数量排，读出的行序不同也得到同样的结果。"""
    return sorted(rows, key=lambda r: (r["ts"], r.get("tx_hash") or "", r.get("condition_id") or "",
                                       r.get("kind") or "", r.get(key) or D0, r.get("qty") or D0))


def drawdown(points: Iterable[tuple[int, Decimal]], min_peak: Decimal) -> dict[str, Any]:
    """points：(时间, 这一步的盈亏)，按时间排好。返回最大回撤的两种百分比（÷ 当时峰值的只在峰值达到门槛后计算；
    ÷ 全程最高峰值的不设门槛）和金额；百分比最大的一次、金额最大的一次各有自己的时间和当时的峰值。"""
    cum = peak = D0
    max_pct, max_amt = None, D0
    at_pct = at_amt = peak_pct = peak_amt = None
    for ts, pnl in points:
        cum += pnl
        if cum > peak:
            peak = cum
        dd = peak - cum
        if dd > max_amt:
            max_amt, at_amt, peak_amt = dd, ts, peak
        if peak >= min_peak and peak > 0:
            p = dd / peak
            if max_pct is None or p > max_pct:
                max_pct, at_pct, peak_pct = p, ts, peak
    return {"max_drawdown_pct": None if max_pct is None else float(max_pct), "max_drawdown_usdc": max_amt,
            "max_drawdown_pct_of_max_peak": float(max_amt / peak) if peak > 0 else None,
            "max_drawdown_at": at_pct, "peak_at_max_drawdown": peak_pct,
            "max_drawdown_usdc_at": at_amt, "peak_at_max_drawdown_usdc": peak_amt, "final": cum, "peak": peak}


def round_steps(rows: Iterable[dict], round_ends: Mapping[str, int], key: str = "pnl_fifo"
                ) -> list[tuple[int, Decimal]]:
    """短周期涨跌市场的盈亏曲线：一个市场的盈亏加总，放在它的回合结束时刻；同时结束的市场（同一回合的几个币种）是一步。
    按每次平仓的时刻排会多出实际不存在的高点：同一回合里 BTC 的赎回比 ETH 早几秒入账；拆分进场的，两边先后赎回。"""
    steps: dict[int, Decimal] = {}
    for r in rows:
        t = round_ends[r["condition_id"]]
        steps[t] = steps.get(t, D0) + r[key]
    return sorted(steps.items())


def closing_metrics(closings: Iterable[dict], min_peak: Decimal = Decimal(1000), key: str = "pnl_fifo",
                    presorted: bool = False, round_ends: Mapping[str, int] | None = None,
                    traded: Collection[str] | None = None) -> dict[str, Any]:
    """按平仓次数计算的指标（判定用），另附按市场统计的胜率和集中度（只供参考）。
    presorted：调用方已经按 sort_closings 的顺序排好了（大钱包有几十万次平仓，由数据库排序）。
    round_ends：{条件编号: 回合结束时刻}，给了就按 round_steps 算回撤（要包含每一个有平仓的市场）。
    traded：有成交的市场，给了就只有它们和盈亏不为 0 的市场才算进市场数和按市场的胜率。"""
    rows = list(closings) if presorted else sort_closings(closings, key)
    n = len(rows)
    wins = [r[key] for r in rows if r[key] > 0]
    losses = [-r[key] for r in rows if r[key] < 0]
    gp, gl = sum(wins, D0), sum(losses, D0)
    dd = drawdown(((r["ts"], r[key]) for r in rows) if round_ends is None else round_steps(rows, round_ends, key),
                  min_peak)
    by_market: dict[str, Decimal] = {}
    for r in rows:
        by_market[r.get("condition_id") or ""] = by_market.get(r.get("condition_id") or "", D0) + r[key]
    if traded is not None:
        by_market = {cid: v for cid, v in by_market.items() if v != 0 or cid in traded}
    m_wins = [v for v in by_market.values() if v > 0]
    return {
        "closings": n, "wins": len(wins), "losses": len(losses),
        "win_rate": (len(wins) / n) if n else None,
        "gross_profit": gp, "gross_loss": gl, "net_realized": gp - gl,
        "profit_factor": float(gp / gl) if gl > 0 else None,
        "concentration": float(max(wins) / gp) if gp > 0 else None,
        "max_drawdown_pct": dd["max_drawdown_pct"], "max_drawdown_usdc": dd["max_drawdown_usdc"],
        "max_drawdown_pct_of_max_peak": dd["max_drawdown_pct_of_max_peak"], "max_peak_usdc": dd["peak"],
        "max_drawdown_at": iso(dd["max_drawdown_at"]) if dd["max_drawdown_at"] else None,
        "peak_at_max_drawdown": dd["peak_at_max_drawdown"],
        "max_drawdown_usdc_at": iso(dd["max_drawdown_usdc_at"]) if dd["max_drawdown_usdc_at"] else None,
        "peak_at_max_drawdown_usdc": dd["peak_at_max_drawdown_usdc"],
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

"""v1 预设的综合评分：各项先在候选之间归一化到 0–1，再加权求和。

评分 = 0.35 收益率 + 0.25 收益因子 + 0.15 稳定性 + 0.15 风险逆指标 + 0.10 资金效率（权重在配置里）。
"""

from __future__ import annotations

from typing import Any

FIELDS = ("return_rate", "profit_factor", "stability", "risk_inverse", "capital_efficiency")


def normalize(values: list[float | None]) -> list[float]:
    """最小-最大归一化；缺失值记 0；全部相同时记 0.5。"""
    known = [v for v in values if v is not None]
    if not known:
        return [0.0 for _ in values]
    lo, hi = min(known), max(known)
    if hi - lo < 1e-12:
        return [0.5 if v is not None else 0.0 for v in values]
    return [0.0 if v is None else (v - lo) / (hi - lo) for v in values]


def score_wallets(profiles: list[dict[str, Any]], weights: dict[str, float]) -> list[dict[str, Any]]:
    """profiles：每个钱包一个字典，含 FIELDS 里的原始值。返回加上 score 和各项归一化值的副本，按分数从高到低。"""
    cols = {f: normalize([p.get(f) for p in profiles]) for f in FIELDS}
    out = []
    for i, p in enumerate(profiles):
        parts = {f"{f}_norm": cols[f][i] for f in FIELDS}
        score = sum(float(weights.get(f, 0.0)) * cols[f][i] for f in FIELDS)
        out.append({**p, **parts, "score": round(score, 6)})
    return sorted(out, key=lambda r: (-r["score"], r.get("wallet", "")))

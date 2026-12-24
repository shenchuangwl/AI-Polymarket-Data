"""历史价格（只读）：Data API 的 /v2/prices-history。未结算持仓分层取价的最后一层。"""

from __future__ import annotations

from decimal import Decimal

from pm_data.clean import dec, unix
from pm_data.collectors.data_api import DataApiCollector
from pm_data.http import HttpError

MAX_SPAN = 15 * 86400          # 接口限制：start..end 不超过 15 天


def last_price_before(data: DataApiCollector, token_id: str, as_of: int, lookback_days: int = 14
                      ) -> tuple[Decimal | None, int | None]:
    """as_of 之前最近的一个历史价格 (价格, 时间)。取不到返回 (None, None)，不用默认值代替。"""
    start = max(1, as_of - min(lookback_days * 86400, MAX_SPAN))
    try:
        pts = data.prices_history(token_id, start, as_of)
    except HttpError as exc:
        if exc.status_code in (400, 404):
            return None, None
        raise
    best = None
    for p in pts:
        t, price = unix(p.get("timestamp")), dec(p.get("price"))
        if t is None or price is None or t > as_of:
            continue
        if best is None or t > best[1]:
            best = (price, t)
    return best if best else (None, None)

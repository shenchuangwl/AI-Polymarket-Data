"""CLOB 行情（只读）：盘口、中间价、最近成交价。只用于给未结算的持仓估值。

CLOB 的 /prices-history 已于 2026-12-11 停用（410），历史价格改用 Data API 的 /v2/prices-history
（见 collectors/price_history.py）。不调用任何需要交易凭证的接口。
"""

from __future__ import annotations

from decimal import Decimal

from pm_data.clean import dec
from pm_data.config import Config
from pm_data.http import ApiClient, Endpoint, HttpError


class ClobCollector:
    def __init__(self, cfg: Config, client: ApiClient):
        self.cfg, self.client = cfg, client
        self.base = str(cfg.get("apis.clob.base_url"))

    def ep(self, path: str) -> Endpoint:
        return Endpoint("clob", self.base, path, "clob")

    def book(self, token_id: str) -> dict:
        return self.client.get(self.ep("/book"), {"token_id": token_id}).payload or {}

    def midpoint(self, token_id: str) -> Decimal | None:
        """盘口中间价；没有盘口（市场已结束等）返回 None。"""
        try:
            b = self.book(token_id)
        except HttpError as exc:
            if exc.status_code in (400, 404):
                return None
            raise
        bids = [dec(x.get("price")) for x in b.get("bids") or [] if dec(x.get("price")) is not None]
        asks = [dec(x.get("price")) for x in b.get("asks") or [] if dec(x.get("price")) is not None]
        if bids and asks:
            return (max(bids) + min(asks)) / 2
        return None

    def last_trade_price(self, token_id: str) -> Decimal | None:
        """最近一次成交的价格。从来没有成交过的代币，接口照样答 200：{"price": "0.5", "side": ""}——方向是空的，这个 0.5 是默认值，
        不是价格（2026-12-25 实测），返回 None。"""
        try:
            res = self.client.get(self.ep("/last-trade-price"), {"token_id": token_id})
        except HttpError as exc:
            if exc.status_code in (400, 404):
                return None
            raise
        last = res.payload or {}
        return dec(last.get("price")) if last.get("side") else None

    def mark(self, token_id: str) -> tuple[Decimal | None, str]:
        """(价格, 来源)：先中间价，再最近成交价。"""
        mid = self.midpoint(token_id)
        if mid is not None:
            return mid, "clob_midpoint"
        last = self.last_trade_price(token_id)
        if last is not None and last > 0:
            return last, "clob_last_trade"
        return None, "none"

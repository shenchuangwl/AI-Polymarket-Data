"""清洗与标准化的小工具：小数、地址、时间、市场 slug、组合投注识别。"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation, getcontext
from typing import Any

getcontext().prec = 50

D0 = Decimal(0)
D1 = Decimal(1)
MICRO = Decimal("0.000001")
UNKNOWN_OUTCOME_INDEX = 999          # 接口的哨兵值：没有对应的结果
ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
# 涨跌市场的 slug：新写法 <币种>-updown-<周期>-<开始秒>，旧写法 <币种>-up-or-down-<周期>-<开始秒>
UPDOWN_RE = re.compile(r"^(?P<coin>[a-z0-9]+)-(?:updown|up-or-down)-(?P<tf>\d+[mh])-(?P<start>\d{9,11})$")
TIMEFRAME_SECONDS = {"5m": 300, "15m": 900, "1h": 3600, "4h": 14400}


def dec(v: Any, default: Decimal | None = None) -> Decimal | None:
    """任意输入 -> Decimal；空值或无法解析时返回 default。浮点数先转成字符串，避免带入二进制误差。"""
    if v is None or v == "":
        return default
    if isinstance(v, Decimal):
        return v if v.is_finite() else default
    if isinstance(v, bool):
        return Decimal(int(v))
    try:
        d = Decimal(str(v))
    except (InvalidOperation, ValueError):
        return default
    return d if d.is_finite() else default


def q6(v: Decimal) -> Decimal:
    """保留 6 位小数（USDC 和份额的最小单位）。"""
    return v.quantize(MICRO, rounding=ROUND_HALF_EVEN)


def norm_wallet(addr: str) -> str:
    addr = (addr or "").strip().lower()
    if not ADDRESS_RE.match(addr):
        raise ValueError(f"不是有效的钱包地址：{addr!r}（应为 0x 加 40 位十六进制）")
    return addr


def is_wallet(addr: str) -> bool:
    return bool(ADDRESS_RE.match((addr or "").strip()))


def short(addr: str) -> str:
    return addr[:6] + "…" + addr[-4:] if addr and len(addr) > 12 else addr


def unix(v: Any) -> int | None:
    """秒、毫秒或 ISO 字符串 -> Unix 秒。"""
    if v is None or v == "":
        return None
    if isinstance(v, (int, Decimal)) or (isinstance(v, float) and v == v):
        x = int(v)
        return x // 1000 if x > 10 ** 11 else x
    s = str(v).strip()
    if s.lstrip("-").isdigit():
        return unix(int(s))
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


# 官方统计（user-stats、user-pnl）里当数字用的字段：前一组是整数，后一组是金额和份额
STATS_COUNTS = ("trades", "trade_count", "source_block")
STATS_AMOUNTS = ("biggest_win", "volume", "volume_usdc", "fees_paid", "wallet_income", "taker_rebate", "maker_rebate",
                 "unrealized_pnl", "position_pnl", "trade_pnl", "realized_pnl", "economic_pnl", "realized_combo_pnl",
                 "realized_lp_pnl", "realized_market_pnl")


def stats_numbers(d: dict) -> dict:
    """官方统计的一层：字段在、值却不是数字（空字符串、"n/a"）的改成 None，后面就和没有给出一样处理，不会在取整、算时刻的
    地方报错退出。截止时刻统一成 Unix 秒，笔数和区块号统一成整数。"""
    out = dict(d)
    for k in STATS_COUNTS:
        n = dec(out.get(k))
        if k in out:
            out[k] = int(n) if n is not None and n == int(n) else None
    for k in STATS_AMOUNTS:
        if k in out and dec(out[k]) is None:
            out[k] = None
    if "timestamp" in out:
        out["timestamp"] = unix(out["timestamp"])
    return out


def official_stats(data: dict) -> dict:
    """/v2/user-stats 的 data -> 两层里的数字都确实是数字（见 stats_numbers）。"""
    out = stats_numbers(data)
    if "all_time_pnl" in out:
        out["all_time_pnl"] = stats_numbers(out["all_time_pnl"]) if isinstance(out["all_time_pnl"], dict) else None
    return out


def ts_utc(ts: int | None) -> datetime | None:
    """Unix 秒 -> 不带时区的 UTC 时间（DuckDB 的 TIMESTAMP 列按 UTC 约定）。"""
    return None if ts is None else datetime.fromtimestamp(int(ts), tz=timezone.utc).replace(tzinfo=None)


def iso(ts: int | None) -> str:
    return "" if ts is None else datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def day(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d")


def row_key(*parts: Any) -> str:
    """一行接口数据的身份：全部字段相同的多行共用同一个键，再用出现序号区分。"""
    blob = "|".join("" if p is None else (format(p, "f") if isinstance(p, Decimal) else str(p)) for p in parts)
    return hashlib.sha1(blob.encode()).hexdigest()


def is_combo(condition_id: str | None, slug: str | None) -> bool:
    """组合投注：slug 为空，条件编号只有 64 个字符并以 0x03 开头（普通市场是 66 个字符）。"""
    cid = condition_id or ""
    return (not slug) and len(cid) == 64 and cid.startswith("0x03")


def parse_updown_slug(slug: str | None) -> dict | None:
    """'btc-updown-15m-1772132400' -> {'coin': 'btc', 'timeframe': '15m', 'start': 1772132400}；不是涨跌市场返回 None。"""
    m = UPDOWN_RE.match(slug or "")
    if not m:
        return None
    return {"coin": m.group("coin"), "timeframe": m.group("tf"), "start": int(m.group("start"))}


def is_timeframe_market(slug: str | None, timeframe: str) -> bool:
    info = parse_updown_slug(slug)
    return bool(info and info["timeframe"] == timeframe)


def json_list(v: Any) -> list:
    """Gamma 把一些数组编码成 JSON 字符串（outcomes、outcomePrices、clobTokenIds）。"""
    if v is None or v == "":
        return []
    if isinstance(v, list):
        return v
    if isinstance(v, str):
        try:
            out = json.loads(v)
            return out if isinstance(out, list) else [out]
        except ValueError:
            return [x.strip() for x in v.split(",") if x.strip()]
    return [v]


def fmt_usd(v: Any, places: int = 2) -> str:
    d = dec(v)
    if d is None:
        return "—"
    return f"{d:,.{places}f}"


def pct(a: Any, b: Any) -> Decimal | None:
    """(a - b) / |b| × 100；b 为 0 时返回 None。"""
    a, b = dec(a), dec(b)
    if a is None or b is None or b == 0:
        return None
    return (a - b) / abs(b) * 100

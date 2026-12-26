"""真实盈亏核对报告：链上重建的数字，逐项对接口账本、官方 API 和官方网页，列出一致项、差异项和差异原因。

口径：成交盈亏 = 已实现（FIFO）+ 已结算未赎回（按结算价）+ 未实现（按取价时刻的市价）；手续费单列（新合约上
已含在成交金额里，这里只作展示，不重复扣）；返佣、奖励单列；充值、提现不算盈亏。

每个差异项都要有原因。写得出原因的标“差异（已解释）”，写不出的标“差异（未解释）”；原因找到了但要人确认的标
“差异（待人工复核）”；算不到同一时刻、没法比，或者官方的数据取不到的标“没有核对”。
“已解释”的理由都有大小限制，差额超出它就是未解释：未结算持仓的取价时刻不同，最多造成持有份额那么多的差额（一份的
价值在 0 和 1 之间）；由别的几行推出来的口径，差额要等于那几行差额的代数和；旧合约的手续费只会让官方比链上多，不超过接口账本
里实付的数（没有接口账本时，不超过日志里写的数）。
官方的成交笔数与链上不同、而原因已经知道的（官方少记，或者把接口重复列出的行也算了进去），笔数和随之不同的成交份额、成交额、
手续费标“差异（待人工复核）”：差额不能超过那几笔的。
成交盈亏的差额超出了取整容差、又定位不到原因（不在哪个市场里，按官方算法复算也得不到官方的数），哪怕在 STEP 4 的判定标准
（1 USDC 或 1%）之内，也不是“已解释”：单独标“差异（没有找到原因，在判定标准之内）”，由它推出来的几行跟着标；超出判定标准的
是未解释。
结论有四种：
- 通过：没有未解释的差异，链上余额恒等式成立，官方网页上的盈亏与链上重建值也对上了；
- 通过（网页数字待人工复核）：同上，但官方网页的数字还没有提供，或者其中没有与链上重建对上的盈亏一项；
- 待人工复核：没有未解释的差异，但有项目没有核对，有差额在判定标准之内却没有找到原因，官方的成交笔数有误，或者
  “链上已清仓、官方不符”的市场超过了上限；
- 未通过：有未解释的差异，余额恒等式没有成立，或者官方统计取不到、是空的。
STEP 4 的成交笔数、累计盈亏两项里有一项未通过时，结论不会是前两种“通过”（总闸）。

几条规矩（都是为了不让核对在仍在交易的钱包上形同虚设）：
- 官方统计只算到它的截止区块。这之后钱包在链上还有交易时，拿链上算到官方截止区块的数去比（成交笔数、盈亏、
  手续费、成交额、成交份额、返佣都一样），算到那里仍然对不上的就是未解释的差异，不因为“之后还有交易”放过；
  官方的数恰好等于算到扫描终点的数、却不等于算到它自己截止区块的数，同样是差异。
- 摘要里总要写明官方统计覆盖了链上多少笔成交、截止到什么时刻。一笔都没有覆盖到的（例如全是 0 的记录）按官方统计为空算；
  截止时刻比最后一笔成交落后超过 reconcile.official_max_lag_seconds 的，数字都对得上也最多到“待人工复核”。
- 官方少给了哪几个数，摘要里也要写明。盈亏的几个口径和手续费（KEY_OFFICIAL）缺任何一个，结论最多到“待人工复核”；别的
  （例如成交份额、排行榜）缺了只写明，不降结论。
- 接口账本比链上早截止（现在减 10 分钟）：笔数、手续费、盈亏这些行，拿链上算到账本截止时刻的数去比。
- 网页上的数字（主页内嵌数据、人工填写）对的是链上重建值，不是官方 API：它们与官方 API 同源，彼此相等说明不了什么。
  与两边都不相等、又读得比官方截止时刻或钱包最后一笔动资金的交易还早（留 reconcile.page_stale_grace_seconds 的余量）
  的，要看这段时间里的链上交易造成得了多少：差额不超过它们的现金与份额变动绝对值之和加未结算的份额，才算过期，单独标
  “网页数字已过期，待重新读取”，不算一致；没有这样的交易，或者差得更多，照样是未解释。
- 官方逐市场记录（/v2/positions）分 OPEN、CLOSED 两半，各自可能取不到：没有取到的那一半里的市场记“没有核对”，
  不能写成“官方没有这个市场的记录”。
- 逐市场“链上已清仓、官方不符”单列一种状态，不自动算已解释：这类市场的差额绝对值合计超过
  reconcile.closed_market_diff_max_usdc，或个数超过 reconcile.closed_market_diff_max_count 时，结论降为“待人工复核”。

官方网页的数字有两个来源，都写进 <数据目录>/chain_recovery/<钱包>/official_page.json，两者并存：
- 人工读取（source: manual）：`pm-data chain-recover <钱包> --page-values profit_loss=…,predictions=…`；
- 主页内嵌数据（source: page_embedded）：`pm-data chain-recover <钱包> --page-fetch` 对个人主页发一次 GET，
  从页面内嵌的流式数据里读 proxyStats。读不到时不报错，这一栏写“页面数据读取失败（原因）”。

个人主页上显示的盈亏是扣手续费前的 trade_pnl（内嵌数据的 headlinePnl），不是净盈利：报告最前面写明这一点。

官方的盈亏数值带有均价取整造成的累计偏差（官方的内部实现没有公开；开源的盈亏子图用的是“整数截断的加权
均价法”，official_method_trade_pnl 按它复算）。链上精确值与官方的差额不超过“成交笔数 ×
reconcile.official_rounding_per_fill”时，标“一致（差额在已解释的取整偏差之内）”。每笔的份额大时差额会超出它：
按官方算法复算、扣掉手续费之后与官方的差额不超过同一个容差的，才算是取整造成的。
"""

from __future__ import annotations

import heapq
import json
import re
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable

from pm_data.build.trades import NOISE, PRICE_STEP
from pm_data.clean import D0, dec, iso, q6, unix
from pm_data.config import Config

PAGE_NUMERIC = ("profit_loss", "predictions", "volume", "positions_value")
PAGE_FIELDS = PAGE_NUMERIC + ("read_at_utc", "note")
PAGE_FILE = "official_page.json"
EXACT = Decimal("0.000001")
OFFICIAL_TOL = Decimal("0.000005")       # 官方统计给到 5 位小数
PAGE_TOL = Decimal("0.01")               # 网页显示到分
MARKET_THRESHOLD = Decimal("0.01")
OK, EXPLAINED, UNEXPLAINED, NOREF = "一致", "差异（已解释）", "差异（未解释）", "没有参考值"
REVIEW, NOT_CHECKED = "差异（待人工复核）", "没有核对"
CLOSED_DIFF = "链上已清仓、官方不符"            # 逐市场的一种状态：不自动算已解释，超过上限时结论降为待人工复核
ROUND_OK = "一致（差额在已解释的取整偏差之内）"
REF_ONLY = "仅供参考（官方口径没有公开）"
WITHIN = "差异（没有找到原因，在判定标准之内）"   # 成交盈亏、手续费的差额超出取整能造成的、又定位不到原因：不算已解释，结论降为待人工复核
PAGE_STALE = "网页数字已过期，待重新读取"         # 读得早，而且这段时间里的链上交易造成得了这么多差额；不算一致
DIFFERENT = (UNEXPLAINED, REVIEW, WITHIN, PAGE_STALE, EXPLAINED)           # 列在“差异项”一节、计入差异项数的几种
GROWING = ("trades", "markets", "volume", "notional", "taker_rebate")      # 只增不减的几项：读得早只会比现在小
EMBEDDED_KEY = "page_embedded"
EMBEDDED_FIELDS = ("trades", "largestWin", "volume", "headlinePnl", "takerRebateEarned", "makerRebateEarned", "joinDate")
MICRO_INT = 10 ** 6
V_PASS, V_PENDING, V_FAIL = "通过", "通过（网页数字待人工复核）", "未通过"
V_REVIEW = "待人工复核"
POS_STATUSES = ("OPEN", "CLOSED")                 # 官方逐市场记录的两半：还持有的、已平仓的
# 接口账本里的这几行带着未结算持仓的估值：按生成账本时的市价算，与现在的市价或结算价不同
LEDGER_VALUED = ("settled", "unrealized", "total", "holdings")
# 官方统计有截止区块的那些行：截止之后钱包还有交易时，这些行拿链上算到截止区块的数去比
CUT_KEYS = ("trades", "markets", "volume", "notional", "fees", "rewards", "taker_rebate", "unrealized", "total",
            "trade_pnl", "official_method", "realized_net", "leaderboard", "economic", "biggest_win")
SCAN_SHORT = "扫描终点早于官方统计，官方多出来的交易不在扫描范围里；重新执行以扫到最新区块"
NO_CUTOFF = "官方统计没有给出截止区块，也没有截止时刻，无法把链上的数字算到同一时刻"
CAT_OF_TYPE = {"BUY": "buy", "SELL": "sell", "REDEEM": "redeem", "SPLIT": "split", "MERGE": "merge",
               "DEPOSIT": "deposits", "WITHDRAWAL": "withdrawals", "REWARD": "rewards"}
CAT_NAME = {"buy": "买入", "sell": "卖出", "redeem": "赎回", "split": "拆分", "merge": "合并", "deposits": "充值",
            "withdrawals": "提现", "rewards": "返佣奖励", "commission": "第三方佣金", "other": "其他"}
LEDGER_CAT_SQL = (
    "CASE WHEN event_type = 'TRADE_FILL' THEN (CASE WHEN share_delta >= 0 THEN 'buy' ELSE 'sell' END) "
    "WHEN event_type = 'CTF_REDEEM' THEN 'redeem' WHEN event_type = 'CTF_SPLIT' THEN 'split' "
    "WHEN event_type = 'CTF_MERGE' THEN 'merge' WHEN event_type = 'DEPOSIT' THEN 'deposits' "
    "WHEN event_type = 'WITHDRAWAL' THEN 'withdrawals' WHEN event_type = 'REWARD' THEN 'rewards' "
    "WHEN event_type = 'ERC20_TRANSFER' THEN (CASE WHEN cash_delta >= 0 THEN 'deposits' ELSE 'withdrawals' END) "
    "WHEN event_type = 'FEE' THEN 'commission' ELSE 'other' END")


# ============================================================================ 官方网页的数字
def parse_page_values(text: str) -> dict[str, str]:
    """'profit_loss=0.55,predictions=2158' -> 字典。数字可以带千分位逗号和货币符号。"""
    out: dict[str, str] = {}
    key = None
    for part in str(text).split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            key = k.strip()
            if key not in PAGE_FIELDS:
                raise ValueError(f"不认识的网页数字 {key!r}（可用：{'、'.join(PAGE_FIELDS)}）")
            out[key] = v.strip()
        elif key is None:
            raise ValueError("要写成 键=值，多个用逗号分开，例如 profit_loss=0.55,predictions=2158")
        else:
            out[key] += "," + part                # 数字里的千分位逗号，或备注里的逗号
    for k in PAGE_NUMERIC:
        if k in out:
            raw = out[k].replace(",", "").replace("$", "").replace(" ", "")
            if dec(raw) is None:
                raise ValueError(f"{k} 不是数字：{out[k]!r}")
            out[k] = raw
    return out


def load_page(d: Path) -> dict | None:
    try:
        doc = json.loads((Path(d) / PAGE_FILE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) else None


def manual_page(doc: dict | None) -> dict | None:
    """official_page.json 里人工填写的那一栏（顶层的键）；一项都没填过返回 None。"""
    return doc if doc and any(k in doc for k in PAGE_NUMERIC) else None


def embedded_page(doc: dict | None) -> dict | None:
    """official_page.json 里主页内嵌数据的那一栏；没读过返回 None，读取失败时里面有 error。"""
    emb = (doc or {}).get(EMBEDDED_KEY)
    return emb if isinstance(emb, dict) else None


def save_page(d: Path, values: dict[str, str]) -> dict:
    """把人工读取的网页数字写进 official_page.json：只改给出的那几项，其余保留（主页内嵌数据那一栏也保留）；
    没给读取时间就记现在。"""
    doc = load_page(d) or {}
    doc.update(values)
    doc["source"] = "manual"
    if "read_at_utc" not in values:
        doc["read_at_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    Path(d).mkdir(parents=True, exist_ok=True)
    (Path(d) / PAGE_FILE).write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
    return doc


def save_embedded(d: Path, embedded: dict) -> dict:
    """把主页内嵌数据（或读取失败的原因）写进 official_page.json 的 page_embedded 一栏，人工填写的值不动。"""
    doc = load_page(d) or {}
    doc[EMBEDDED_KEY] = embedded
    Path(d).mkdir(parents=True, exist_ok=True)
    (Path(d) / PAGE_FILE).write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
    return doc


# 逐项对比表里各行的先后
ITEM_ORDER = ("trades", "markets", "buy", "sell", "redeem", "split", "merge", "volume", "notional", "fees", "rewards",
              "taker_rebate", "realized", "settled", "unrealized", "trade_pnl", "official_method", "total",
              "realized_net", "leaderboard", "economic", "biggest_win", "deposits", "withdrawals", "cash", "identity",
              "holdings", "win_shares", "lose_shares")
PUSH_RE = re.compile(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)')
POSITIONS_VALUE_RE = re.compile(r'"positionsValue"\s*:\s*(-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)')


def parse_profile_page(html: str) -> dict[str, str]:
    """个人主页的 HTML -> 内嵌的统计数字。数据在若干个 `self.__next_f.push([1,"…"])` 片段里（JSON 字符串转义），
    逐段解码后拼接，再找 `"proxyStats":{…}` 对象和紧随其后的 `"positionsValue"`。数字按原文保存成字符串。
    页面结构变了（找不到片段或对象）抛 ValueError，说明缺的是什么。"""
    parts = []
    for m in PUSH_RE.finditer(html or ""):
        try:
            piece = json.loads(m.group(1))
        except ValueError:
            continue
        if isinstance(piece, str):
            parts.append(piece)
    if not parts:
        raise ValueError("页面里没有内嵌的流式数据（self.__next_f.push 片段）")
    text = "".join(parts)
    mark = '"proxyStats":'
    at = text.find(mark + "{")
    if at < 0:
        raise ValueError("内嵌数据里没有 proxyStats 对象")
    try:
        stats, end = json.JSONDecoder(parse_float=Decimal).raw_decode(text, at + len(mark))
    except ValueError as exc:
        raise ValueError("proxyStats 不是完整的 JSON 对象") from exc
    if not isinstance(stats, dict):
        raise ValueError("proxyStats 不是对象")
    out = {k: str(stats[k]) for k in EMBEDDED_FIELDS if stats.get(k) is not None}
    m = POSITIONS_VALUE_RE.search(text, end, end + 400)          # 紧随 proxyStats 之后的那一个
    if m:
        out["positionsValue"] = m.group(1)
    if "headlinePnl" not in out:
        raise ValueError("proxyStats 里没有 headlinePnl")
    return out


def fetch_page(client, cfg: Config, wallet: str) -> dict[str, Any]:
    """对个人主页发一次 GET（浏览器 User-Agent，走客户端的限速和重试），读出内嵌数据。
    用单独的、无状态的客户端发（stateless=True）：主页设置的 Cookie 不留下，之后发给官方接口的请求不会带着它。
    读不到（被拦截、页面结构变了）不抛错：返回的字典里带 error，报告据此写“页面数据读取失败（原因）”。"""
    from pm_data.http import HttpError
    from pm_data.log import redact
    url = str(cfg.get("apis.profile_page.base_url", "https://polymarket.com/profile")).rstrip("/") + "/" + wallet
    out: dict[str, Any] = {"source": EMBEDDED_KEY, "url": url,
                           "read_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    try:
        res = client.request("GET", url, rate_group="profile_page", source="profile_page", endpoint="profile",
                             archive=False, raw=True, stateless=True, headers={
                                 "User-Agent": str(cfg.get("apis.profile_page.user_agent", "Mozilla/5.0")),
                                 "Accept": "text/html,application/xhtml+xml"})
        out.update(parse_profile_page(res.payload))
    except HttpError as exc:
        code = f"HTTP {exc.status_code}" if exc.status_code else "连接失败"
        out["error"] = f"{code}：{redact(str(exc))[:120]}"
    except ValueError as exc:
        out["error"] = str(exc)
    return out


# ============================================================================ 官方统计缺不缺数
def settled_by(market: dict | None, ts: int | None) -> bool:
    """这个代币的市场在 ts 那一刻已经结算：Gamma 给出了结果和结算时刻，而且不晚于 ts。说不清的一律算还没有。"""
    at = (market or {}).get("closed_time")
    return bool((market or {}).get("resolved")) and at is not None and ts is not None and \
        at.replace(tzinfo=timezone.utc).timestamp() <= ts


def stats_gap(stats: dict) -> str:
    """官方统计有应答、却没有要对的数字时，说明缺的是什么；齐全时返回空字符串。"""
    atp = stats.get("all_time_pnl")
    if not atp:
        return "没有 all_time_pnl"
    missing = [k for k in ("trade_count", "position_pnl") if dec(atp.get(k)) is None]
    return ("缺 " + "、".join(missing)) if missing else ""


def coverage_text(cut: dict, stats: dict, stats_err: str | None) -> str:
    """官方统计覆盖了链上多少笔成交、截止到什么时刻。cut：ChainRecovery._cutoff 的结果。只覆盖一小部分的统计，数字对上了也
    说明不了什么，所以不管结论是什么都写。"""
    fills, covered = cut.get("fills"), cut.get("covered")
    if fills is None:
        return ""
    if not fills:
        return "链上没有成交，官方统计没有要覆盖的"
    if stats_err or not stats.get("all_time_pnl"):
        return f"官方统计覆盖 0 / {fills:,} 笔成交（0%），{'取不到' if stats_err else '没有数据'}"
    if covered is None:
        return f"官方统计没有给出截止点，不知道覆盖了链上 {fills:,} 笔成交里的多少笔"
    share = "100%" if covered == fills else (f"{covered * 10000 // fills / 100:.2f}%" if covered else "0%")
    where = f"截止 {iso(cut['ts'])} UTC" if cut.get("ts") else (
        f"截止区块 {cut['block']:,}" if cut.get("block") is not None else "没有给出有效的截止点")
    return f"官方统计覆盖 {covered:,} / {fills:,} 笔成交（{share}），{where}"


def nothing_traded(effects: list[dict], pnl: dict) -> bool:
    """链上没有任何成交，也没有盈亏：官方没有这个钱包的统计是正常的，不算数据缺失。"""
    return pnl["total"] == 0 and not any(e["own_fills"] or e["other_fills"] for e in effects)


# ============================================================================ 按官方算法复算
def _tdiv(a: int, b: int) -> int:
    """整数相除，向零取整。"""
    q = abs(a) // abs(b)
    return q if (a >= 0) == (b > 0) else -q


def official_method_trade_pnl(fills: Iterable[dict], final_prices: dict[str, Any]) -> Decimal:
    """按“整数截断的加权均价法”复算扣手续费前的盈亏（对应官方的 trade_pnl）。Polymarket 开源的盈亏子图是这种
    算法；官方统计的内部实现没有公开，这里的结果与官方仍可能有很小的出入。

    fills：钱包自己订单的 OrderFilled（side、token、不含手续费的 cash、shares，以及排序用的 block_number、
    log_index）。final_prices：已结算代币的结算价（通常是 1 或 0）；没结算的代币只算已经卖掉的部分。
    全部用 10⁻⁶ 单位的整数：每笔价格 = 现金×10⁶÷份额取整；均价 = (旧均价×旧份额 + 价格×份额)÷新份额取整；
    平仓盈亏 = 份额×(卖出价或结算价 − 均价)÷10⁶ 取整。"""
    pos: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])          # 份额、均价、已实现
    ordered = sorted(fills, key=lambda f: (f.get("block_number") or 0, f.get("log_index") or 0))
    for f in ordered:
        shares, cash = int(Decimal(f["shares"]) * MICRO_INT), int(Decimal(f["cash"]) * MICRO_INT)
        if shares <= 0:
            continue
        p = pos[str(f["token"])]
        price = _tdiv(cash * MICRO_INT, shares)
        if f["side"] == "BUY":
            p[1] = _tdiv(p[1] * p[0] + price * shares, p[0] + shares)
            p[0] += shares
        else:
            adj = min(shares, p[0])
            p[2] += _tdiv(adj * (price - p[1]), MICRO_INT)
            p[0] -= adj
    for tok, p in pos.items():
        final = final_prices.get(tok)
        if p[0] > 0 and final is not None:
            p[2] += _tdiv(p[0] * (int(Decimal(final) * MICRO_INT) - p[1]), MICRO_INT)
            p[0] = 0
    return Decimal(sum(p[2] for p in pos.values())) / MICRO_INT


# ============================================================================ 三边的数字
def chain_numbers(rows: list[dict], effects: list[dict], pnl: dict) -> dict[str, Any]:
    s: dict[str, Decimal] = defaultdict(lambda: D0)
    for r in rows:
        s[r["type"]] += r["usdc"]
    own = [f for e in effects for f in e["own_fills"]]
    markets = {r.get("condition_id") or f"token:{r['token_id']}" for r in rows if r["type"] in ("BUY", "SELL")}
    fees = sum((r["fee_usdc"] or D0 for r in rows), D0)
    cash = sum((r["usdc"] for r in rows), D0)
    held = [v for v in pnl["by_token"].values() if v["status"] == "resolved_unredeemed" and v["held"] > 0]
    won = [v for v in held if (v["mark_price"] or D0) > 0]
    lost = [v for v in held if (v["mark_price"] or D0) == 0]
    return {"trades": len(own), "markets": len(markets), "buy": -s["BUY"], "sell": s["SELL"], "redeem": s["REDEEM"],
            "split": -s["SPLIT"], "merge": s["MERGE"], "notional": sum((f["cash"] for f in own), D0),
            "fees": fees, "rewards": s["REWARD"],
            "realized": pnl["realized"], "settled": pnl["settled_unredeemed"], "unrealized": pnl["unrealized"],
            "total": pnl["total"], "economic": pnl["total"] + s["REWARD"], "deposits": s["DEPOSIT"],
            "withdrawals": -s["WITHDRAWAL"], "cash": cash,
            "holdings": pnl["holdings_value"], "v1_fills": sum(1 for f in own if not f.get("v2")),
            # 旧合约日志里的 fee 是退还之前的数（买入以份额计，一份不超过 1 USDC）：实付的手续费不会比它多
            "v1_fee_cap": sum((f.get("fee") or D0 for f in own if not f.get("v2")), D0),
            "v1_txs": {e["tx_hash"]: n for e in effects if (n := sum(1 for f in e["own_fills"] if not f.get("v2")))},
            "v1_fee_fills": sum(1 for f in own if not f.get("v2") and (f.get("fee") or D0) > 0),
            # 接口账本里新合约的手续费是“现金 − 份额 × 价格”：价格只有 10 位小数，金额只有 6 位，太小的当作没有。每笔最多差这么多
            "fee_digits": sum((EXACT + NOISE + f["shares"] * PRICE_STEP for f in own if f.get("v2")), D0),
            "other_usdc": s["OTHER"],
            # 官方其余口径对应的数字
            "volume": sum((f["shares"] for f in own), D0), "fills_buy": sum(1 for f in own if f["side"] == "BUY"),
            "fills_sell": sum(1 for f in own if f["side"] == "SELL"),
            "taker_rebate": sum(((r.get("_kinds") or {}).get("TAKER_REBATE", D0) for r in rows), D0),
            "trade_pnl": pnl["total"] + fees,                       # 扣手续费前 = 扣手续费后 + 手续费
            "realized_net": pnl["realized"] + pnl["settled_unredeemed"],      # 官方把已结算未赎回并进已实现
            "leaderboard": pnl["total"], "identity": -s["WITHDRAWAL"] - s["DEPOSIT"] + cash,
            "win_shares": sum((v["held"] for v in won), D0), "win_tokens": len(won),
            "lose_shares": sum((v["held"] for v in lost), D0), "lose_tokens": len(lost),
            "open_value": sum((v["value"] or D0 for v in pnl["by_token"].values() if v["status"] == "open"), D0),
            "official_method": None, "biggest_win": None}


def ledger_numbers(storage, wallet: str) -> dict[str, Any] | None:
    """接口账本（fetch + build 的结果）里同样的数字。没有账本，或只拉了时间窗口时返回 None。"""
    if not storage.count("ledger_full", "wallet = ?", [wallet]):
        return None
    span = storage.rows("SELECT MAX(covered_from), MIN(covered_to) FROM feed_state WHERE wallet = ?", [wallet])
    if span and span[0][0] is not None and int(span[0][0]) > 1:
        return None
    row = storage.rows("SELECT summary_json FROM wallet_summary WHERE wallet = ?", [wallet])
    summ = json.loads(row[0][0]) if row else {}
    cats = {r[0]: r[1] or D0 for r in storage.rows(
        f"SELECT {LEDGER_CAT_SQL} AS cat, SUM(cash_delta) FROM ledger_full WHERE wallet = ? GROUP BY 1", [wallet])}
    f = storage.rows("SELECT COUNT(*), COALESCE(SUM(fee_usdc), 0) FROM fact_trades WHERE query_wallet = ?", [wallet])[0]
    g = lambda k: cats.get(k, D0)     # noqa: E731
    return {"trades": int(f[0]), "markets": summ.get("markets"), "buy": -g("buy"), "sell": g("sell"),
            "redeem": g("redeem"), "split": -g("split"), "merge": g("merge"), "notional": None, "fees": f[1],
            "rewards": g("rewards"), "realized": dec(summ.get("realized_fifo")),
            "settled": dec(summ.get("settled_unredeemed_fifo")), "unrealized": dec(summ.get("unrealized_fifo")),
            "total": dec(summ.get("total_pnl_fifo")), "economic": dec(summ.get("total_with_income_fifo")),
            "deposits": g("deposits"), "withdrawals": -g("withdrawals"), "cash": sum(cats.values(), D0),
            "holdings": dec(summ.get("holdings_value")), "api_end": int(span[0][1]) if span and span[0][1] else None,
            # 生成账本时还没结算的份额：它们是按那时的市价估值的
            "open_shares": storage.one("SELECT COALESCE(SUM(net_position), 0) FROM pnl_decomposition WHERE wallet = ? "
                                       "AND status IN ('open', 'price_missing') AND net_position > 0", [wallet]) or D0}


def old_fees_paid(storage, wallet: str, txs: dict[str, int], ledger: dict | None) -> Decimal | None:
    """旧合约（V1）上那些成交实付的手续费，取自接口账本（链上日志里是退还之前的数）。没有可用的接口账本时是 None。
    txs：{交易: 其中几笔旧合约的成交}。"""
    if ledger is None:
        return None
    return storage.one("SELECT COALESCE(SUM(fee_usdc), 0) FROM fact_trades WHERE query_wallet = ? AND tx_hash IN "
                       "(SELECT UNNEST(?))", [wallet, list(txs)]) if txs else D0


def old_fees(storage, wallet: str, txs: dict[str, int], ledger: dict | None) -> tuple[Decimal, int] | None:
    """(old_fees_paid, 其中几笔的手续费不知道)：接口账本里没有那笔交易，或者手续费还没有用回执确定。"""
    if ledger is None:
        return None
    known = {r[0] for r in storage.rows("SELECT tx_hash FROM fact_trades WHERE query_wallet = ? AND tx_hash IN (SELECT UNNEST(?)) GROUP BY 1 "
                                        "HAVING COUNT(*) FILTER (WHERE fee_basis = 'unknown') = 0", [wallet, list(txs)])} if txs else set()
    return old_fees_paid(storage, wallet, txs, ledger) or D0, sum(n for tx, n in txs.items() if tx not in known)


def old_fees_text(n_fills: int, paid: tuple[Decimal, int] | None) -> str:
    """有旧合约的成交时，“手续费”三个字后面要跟的说明：里面有没有旧合约的那部分。没有旧合约的成交是空的。paid 见 old_fees。"""
    if not n_fills:
        return ""
    if paid is None:
        return f"（不含旧合约上 {n_fills:,} 笔成交的：链上日志里是退还之前的数，先执行 pm-data run 才知道实付多少）"
    usdc, lack = paid
    return (f"（其中旧合约 {n_fills - lack:,} 笔成交的 {_fmt(usdc)}，取自接口账本" + (
        f"；另有 {lack:,} 笔的不知道，没有算进来：接口账本里没有它们，或者还没有用回执确定，先执行 pm-data verify-chain" if lack else "") + "）")


# 要和官方比的数：行的 key -> 接口里的字段名。官方没有给的，摘要里逐个写明
OFFICIAL_FIELDS = {"trades": "trade_count", "markets": "trades", "volume": "volume", "notional": "volume_usdc", "fees": "fees_paid",
                   "rewards": "wallet_income", "taker_rebate": "taker_rebate", "unrealized": "unrealized_pnl",
                   "total": "position_pnl", "trade_pnl": "trade_pnl", "realized_net": "realized_pnl",
                   "leaderboard": "leaderboard", "economic": "economic_pnl", "biggest_win": "biggest_win"}
KEY_OFFICIAL = ("trade_pnl", "fees_paid", "realized_pnl", "economic_pnl")     # 少了它们，盈亏就没有核对完整


def official_numbers(storage, wallet: str, stats: dict, leaderboard: dict | None = None) -> dict[str, Any]:
    from pm_data.dq import official_positions
    atp = stats.get("all_time_pnl") or {}
    lb = leaderboard or {}
    # 逐代币去重后的官方持仓（留有零头的持仓会被标成 CLOSED，所以两种状态都要算）
    rows = official_positions(storage, wallet)
    valued = [r for r in rows if (r.get("current_value") or D0) != 0]
    pos = (len(rows), sum((r["current_value"] for r in valued), D0),
           max((r["snapshot_at_utc"] for r in rows if r.get("snapshot_at_utc") is not None), default=None))
    position = dec(atp.get("position_pnl"))
    combo, lp = dec(atp.get("realized_combo_pnl"), D0), dec(atp.get("realized_lp_pnl"), D0)
    return {"trades": atp.get("trade_count"), "markets": stats.get("trades"),
            "notional": dec(atp.get("volume_usdc")),
            "fees": None if atp.get("fees_paid") is None else -dec(atp.get("fees_paid")),
            "rewards": dec(atp.get("wallet_income")), "unrealized": dec(atp.get("unrealized_pnl")),
            "total": None if position is None else position - combo - lp, "position_pnl": position,
            "combo": combo, "lp": lp, "economic": dec(atp.get("economic_pnl")),
            "holdings": (pos[1] or D0) if pos[0] else None, "positions": int(pos[0] or 0),
            "valued_positions": len(valued),
            "positions_at": pos[2], "cutoff_block": atp.get("source_block"), "cutoff_ts": atp.get("timestamp"),
            # 其余口径：成交份额、吃单返佣、扣手续费前后的盈亏、单个市场的最大盈利、排行榜
            "volume": dec(atp.get("volume")), "taker_rebate": dec(atp.get("taker_rebate")),
            "maker_rebate": dec(atp.get("maker_rebate")), "trade_pnl": dec(atp.get("trade_pnl")),
            "realized_net": dec(atp.get("realized_pnl")), "biggest_win": dec(stats.get("biggest_win")),
            "leaderboard": dec(lb.get("pnl")), "leaderboard_volume": dec(lb.get("volume"))}


# ============================================================================ 报告
def _plain_num(v: Decimal) -> str:
    """配置里的上限：不带多余的零。"""
    s = format(Decimal(v), "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


def _fmt(v: Any, count: bool = False) -> str:
    if v is None:
        return "—"
    if count:
        return str(int(v))
    return format(q6(Decimal(v)), "f")


def reconcile(cfg: Config, storage, wallet: str, d: Path, *, rows: list[dict], effects: list[dict], pnl: dict,
              meta: dict[str, dict], marks: dict[str, tuple], stats: dict, stats_err: str | None, checks: list[dict],
              to_block: int, stats_fresh: bool = True, leaderboard: dict | None = None,
              leaderboard_err: str | None = None, cutoff: dict | None = None,
              to_block_ts: int | None = None, from_block_ts: int | None = None,
              ledger_cut: dict | None = None, positions: dict | None = None,
              unequal: set[str] | None = None, stepped: set[str] | None = None) -> dict[str, Any]:
    """生成 pnl_reconciliation.md 和 .csv，返回 {'verdict', 'summary', …}。
    cutoff：ChainRecovery._cutoff 的结果（官方截止点，以及链上算到那里的成交表和盈亏）；ledger_cut：接口账本截止之后
    链上还有交易时，链上算到账本截止时刻的那一份；positions：ChainRecovery._ensure_positions 的结果（官方逐市场记录的
    两半各自有没有、新不新）；to_block_ts、from_block_ts：扫描终点和起点区块的时间，取不到是 None；unequal：与接口账本逐交易对照
    时不相等、或只在一边有的交易（没有做对照是 None）；stepped：旧合约卖出的手续费按费率表算、与链上差一个最小单位，算相等的交易。"""
    from pm_data.reconcile import official_by_market, ours_by_market
    chk = {c["id"]: c for c in checks}
    chain = chain_numbers(rows, effects, pnl)
    cut = cutoff or {}
    applied = bool(cut.get("applied"))                     # 官方截止之后钱包在链上还有交易，而且算得到截止点
    chain_cut = chain_numbers(cut["rows"], cut["effects"], cut["pnl"]) if applied else None
    uncomputable = cutoff is not None and not cut.get("computable", True)
    scan_short = bool(chk.get("trade_count", {}).get("scan_short"))
    uncertain = cut.get("uncertain") or D0                 # 官方截止时持有、当时可能还没结算的份额
    ledger = ledger_numbers(storage, wallet)
    chain_led = chain_numbers(ledger_cut["rows"], ledger_cut["effects"], ledger_cut["pnl"]) \
        if ledger is not None and ledger_cut else None
    # 官方统计一笔成交都没有覆盖到：它的数字不是“0”，是没有。排行榜与它同源，也是 0 时同样当作没有
    empty = cut.get("empty") or ""
    official = official_numbers(storage, wallet, {} if empty else stats,
                                {} if empty and not dec((leaderboard or {}).get("pnl")) else leaderboard)
    # 官方统计有应答，却没有要对的数字
    gap = "" if stats_err or nothing_traded(effects, pnl) else stats_gap(stats) or empty
    covers = coverage_text(cut, stats, stats_err)
    if positions is None:
        positions = {s: {"have": bool(official["positions"]), "fresh": True, "at": official["positions_at"]}
                     for s in POS_STATUSES}
    lost = [s for s in POS_STATUSES if not positions[s]["have"]]                     # 这次没有取到，库里也没有
    stale = [s for s in POS_STATUSES if positions[s]["have"] and not positions[s]["fresh"]]
    unsettled = positions.get("unsettled") or set()        # Gamma 已经给出结算价、官方持仓却还按市价记着的代币
    moved = positions.get("moved") or set()                # 扫描终点之后平了仓的代币：记录挪到了 CLOSED，那一半没有重取到
    pos_why = f"（{positions['error']}）" if positions.get("error") else ""
    if "OPEN" in lost:
        official["holdings"] = None                        # 还持有的那一半没有取到：合计不全，不能拿来比
    doc = load_page(d)
    page, emb = manual_page(doc), embedded_page(doc)       # 人工读取的一栏、主页内嵌数据的一栏
    emb_ok = emb is not None and not emb.get("error")
    api = chk.get("chain_vs_api", {})
    api_ok = api.get("status") == "passed"
    api_end = (ledger or {}).get("api_end")
    rc = cfg.get("reconcile") or {}
    # 官方按整数截断的加权均价算盈亏：差额不超过“成交笔数 × 每笔容差”时算一致
    per_fill = Decimal(str(rc.get("official_rounding_per_fill", "0.000005")))
    round_tol = Decimal(chain["trades"]) * per_fill
    round_tol_cut = Decimal(chain_cut["trades"]) * per_fill if applied else round_tol
    own_fills = [f for e in effects for f in e["own_fills"]]
    odd_types = sorted({r["type"] for r in rows} - {"BUY", "SELL", "REDEEM", "DEPOSIT", "WITHDRAWAL", "REWARD"})
    if not odd_types:
        # 只有订单成交和赎回的钱包才适用：这个算法不处理拆分、合并、转换和份额转入转出
        finals = {t: m["final_price"] for t, m in meta.items() if m.get("resolved") and m.get("final_price") is not None}
        chain["official_method"] = official_method_trade_pnl(own_fills, finals)
        if applied:
            chain_cut["official_method"] = official_method_trade_pnl(
                [f for e in cut["effects"] for f in e["own_fills"]], finals)
    # 取整容差只按笔数算，而每笔的份额越大，均价取整丢掉的越多。按官方算法复算、扣掉手续费之后与官方在容差之内相等的，超出容差
    # 的差额就是取整造成的。截止时还有没结算的份额时不这样认：复算里没有它们的估值。旧合约的手续费（最多是日志里的合计）比取整
    # 容差大时也不认：复算里没有扣它，官方恰好也没有扣的话，差的是手续费，不是取整
    src = chain_cut if applied else chain                  # 与官方比时，两边要是同一时刻的数
    redo_net = None if src["official_method"] is None or uncertain > 0 or src["v1_fee_cap"] > round_tol_cut else \
        src["official_method"] - src["fees"]
    is_rounding = redo_net is not None and official["total"] is not None and \
        abs(redo_net - official["total"]) <= round_tol_cut

    # ---- 逐交易的类别现金：用来解释“两边类别合计不同”
    chain_cat: dict[str, dict[str, Decimal]] = {}
    tx_ts: dict[str, int | None] = {}
    tx_blk: dict[str, int] = {}
    for r in rows:
        cat = CAT_OF_TYPE.get(r["type"], "other")
        by = chain_cat.setdefault(r["tx_hash"], {})
        by[cat] = by.get(cat, D0) + r["usdc"]
        tx_ts[r["tx_hash"]], tx_blk[r["tx_hash"]] = r.get("_ts"), r["block_number"]
    ledger_cat: dict[str, dict[str, Decimal]] = {}
    ledger_ts: dict[str, int] = {}
    if ledger is not None:
        for tx, cat, cash, ts in storage.rows(
                f"SELECT tx_hash, {LEDGER_CAT_SQL} AS cat, SUM(cash_delta), MIN(ts) FROM ledger_full WHERE wallet = ? AND "
                f"tx_hash IS NOT NULL GROUP BY 1, 2", [wallet]):
            by = ledger_cat.setdefault(tx, {})
            by[cat] = by.get(cat, D0) + (cash or D0)
            if ts is not None:
                ledger_ts[tx] = min(ledger_ts.get(tx, int(ts)), int(ts))
    range_unknown = bool(api.get("range_unknown"))         # 扫描起点或终点的时间取不到，接口的有些交易分不清在不在范围里
    small_cash = dec(api.get("rounding_cash"), D0)         # 逐交易对照里算相等的交易，现金差合计；其中差一个最小单位的
    step_cash = dec(api.get("fee_step_cash"), D0)

    def small_why(steps: bool, digits: bool) -> str:
        """逐交易对照里算相等的小差额是什么造成的。"""
        return "差的是" + "，以及".join(["旧合约卖出的手续费（按费率表算，与链上差一个最小单位）"] * steps
                                      + ["接口的小数位数（金额只有 6 位，价格只有 10 位）"] * digits)

    v1_paid = old_fees_paid(storage, wallet, src["v1_txs"], ledger)

    def explain_cats(cats: tuple[str, ...], expected: Decimal) -> tuple[Any, str]:
        """链上与接口账本在这些类别上的现金合计相差 expected：找出造成差额的交易，说明两边各记成了什么。
        逐笔的差额加起来必须恰好等于 expected，否则不算解释。"""
        groups: dict[tuple, list] = defaultdict(list)
        total = D0
        for tx in set(chain_cat) | set(ledger_cat):
            ca, la = chain_cat.get(tx) or {}, ledger_cat.get(tx) or {}
            dv = sum((ca.get(c, D0) - la.get(c, D0) for c in cats), D0)
            if dv == 0:
                continue
            total += dv
            if tx not in ledger_cat and api_end is not None and (tx_ts.get(tx) or 0) > api_end:
                groups[("late",)].append((tx, dv))
                continue
            if tx not in chain_cat and tx in ledger_ts:
                if from_block_ts is not None and ledger_ts[tx] < from_block_ts:
                    groups[("early",)].append((tx, dv))
                    continue
                if to_block_ts is not None and ledger_ts[tx] > to_block_ts:
                    groups[("after",)].append((tx, dv))
                    continue
                if range_unknown:
                    groups[("unknown",)].append((tx, dv))
                    continue
            a = "、".join(CAT_NAME[c] for c in sorted(ca) if ca[c] != 0) or "没有记录"
            b = "、".join(CAT_NAME[c] for c in sorted(la) if la[c] != 0) or "没有记录"
            groups[(a, b)].append((tx, dv))
        if not groups or abs(total - expected) > EXACT:
            return False, "找不到造成这笔差额的交易"
        span_text = {("late",): "晚于接口账本的截止时刻，接口账本还没有", ("early",): "早于扫描起点，链上重建里没有",
                     ("after",): "晚于扫描终点，链上重建里没有",
                     ("unknown",): "只在接口账本里，扫描起点或终点的区块时间取不到，分不清是不在扫描范围里还是链上没有"}
        parts = []
        for key, group in sorted(groups.items(), key=lambda kv: -len(kv[1])):
            txs = "、".join(f"`{t}`" for t, _ in sorted(group)[:3]) + ("…" if len(group) > 3 else "")
            amount = _fmt(sum((v for _, v in group), D0))
            if key in span_text:
                parts.append(f"{len(group)} 笔交易{span_text[key]}（合计 {amount}：{txs}）")
            elif key[0] == key[1]:
                parts.append(f"{len(group)} 笔交易两边都记为{key[0]}，现金不完全一样（合计 {amount}：{txs}）")
            else:
                parts.append(f"{len(group)} 笔交易链上记为{key[0]}、接口账本记为{key[1]}（合计 {amount}：{txs}）")
        only_span = set(groups) <= set(span_text)                # 都只是两边覆盖的时间范围不同
        if only_span:
            return ("unavailable" if ("unknown",) in groups else True), "；".join(parts)
        if unequal is None:
            return False, "与接口账本的逐交易对照没有做，差额没有逐笔核实：" + "；".join(parts)
        # 只看造成这笔差额的交易：别的交易不相等，不影响这里的原因
        doubt = sorted((tx, v) for key, group in groups.items() if key not in span_text for tx, v in group if tx in unequal)
        if doubt:
            return False, (f"其中 {len(doubt)} 笔交易两边的现金或份额不相等，没有找到原因（合计 {_fmt(sum((v for _, v in doubt), D0))}："
                           + "、".join(f"`{t}`" for t, _ in doubt[:3]) + ("…" if len(doubt) > 3 else "") + "）；" + "；".join(parts))
        same = [key for key in groups if key not in span_text and key[0] == key[1]]
        why = "差额来自对同一批交易的归类不同" if len(same) < len(set(groups) - set(span_text)) else ""
        if same:
            off = [tx in (stepped or ()) for key in same for tx, _ in groups[key]]
            why += ("；两边归类相同的，" if why else "") + small_why(any(off), not all(off))
        spans = set(groups) & set(span_text)               # 没有对照过的交易不能说成相等
        text = ("两边都有的这些交易，现金和份额都相等，" if spans or not api_ok else "两边逐交易的现金和份额全部相等，") + why + "：" + "；".join(parts)
        return ("unavailable" if ("unknown",) in groups else True), text

    # ---- 逐市场：链上重建的每个市场盈亏 对 官方 /v2/positions 的 total_pnl
    def market_key(tok: str) -> str:
        m = meta.get(tok) or {}
        if m.get("neg_risk") and m.get("event_slug"):
            return "ev:" + str(m["event_slug"])
        return m.get("condition_id") or f"token:{tok}"
    last_ts: dict[str, int] = {}
    last_blk: dict[str, int] = {}
    approx_keys: set[str] = set()
    for r in rows:
        if r["token_id"]:
            k = market_key(r["token_id"])
            last_ts[k] = max(last_ts.get(k, 0), int(r.get("_ts") or 0))
            last_blk[k] = max(last_blk.get(k, 0), int(r.get("block_number") or 0))
            if r.get("_approx"):
                approx_keys.add(k)

    def by_market(by_token: dict) -> dict[str, dict]:
        """cap：这个市场里未结算代币的持有份额合计。一份的价值在 0 和 1 之间，所以取价时刻不同最多造成这么多差额。
        settled_cap：已结算、没有赎回的份额合计；官方那边还没有按结算价更新时，最多差这么多。"""
        out_m: dict[str, dict] = {}
        for tok, v in by_token.items():
            k = market_key(tok)
            m = out_m.setdefault(k, {"pnl": D0, "name": (meta.get(tok) or {}).get("slug") or k, "open": False,
                                     "held_resolved": False, "missing": False, "cap": D0, "settled_cap": D0, "tokens": set()})
            m["pnl"] += v["total"]
            m["tokens"].add(tok)
            m["open"] = m["open"] or v["status"] == "open"
            m["held_resolved"] = m["held_resolved"] or v["status"] == "resolved_unredeemed"
            m["missing"] = m["missing"] or v["status"] == "price_missing"
            if v["status"] in ("open", "price_missing"):
                m["cap"] += v["held"]
            elif v["status"] == "resolved_unredeemed":
                m["settled_cap"] += v["held"]
        return out_m

    def top_market(mkts: dict[str, dict], effs: list[dict]) -> tuple[Decimal, int]:
        """单个市场的最大盈利（没有赚钱的市场时是 0），以及那个市场里钱包自己的成交笔数。"""
        k = max(mkts, key=lambda x: mkts[x]["pnl"], default=None)
        if k is None or mkts[k]["pnl"] <= 0:
            return D0, 0
        return mkts[k]["pnl"], sum(1 for e in effs for f in e["own_fills"] if market_key(f["token"]) == k)
    mk = by_market(pnl["by_token"])
    open_cap = sum((m["cap"] for m in mk.values()), D0)                  # 现在还持有的、没结算的份额
    chain["biggest_win"], win_fills = top_market(mk, effects)
    win_fills_cut = win_fills
    if applied:
        chain_cut["biggest_win"], win_fills_cut = top_market(by_market(cut["pnl"]["by_token"]), cut["effects"])
    off_m = official_by_market(storage, wallet) if official["positions"] else {}
    led_m = ours_by_market(storage, wallet) if ledger is not None else {}
    ats = [positions[s]["at"] for s in POS_STATUSES if positions[s]["have"] and positions[s]["at"] is not None]
    snap_ts = int(min(ats).replace(tzinfo=timezone.utc).timestamp()) if ats else None         # 两半里较早的那个读取时间
    # 扫描终点的区块时间取不到时，退而用链上最后一笔交易的时间：官方在它之后还有记录的市场，分不清在不在扫描范围里
    end_ts = to_block_ts if to_block_ts is not None else max((int(e["block_ts"] or 0) for e in effects), default=None)
    identity_ok = chk.get("balance_identity", {}).get("status") == "passed"
    market_rows: list[dict] = []
    uncovered = 0                                          # 官方记录不全（有一半没有取到）的市场数
    small_sum = D0                                         # 差额不超过逐市场阈值、没有列出的市场，合计差多少
    for k in sorted(set(mk) | set(off_m)) if len(lost) < len(POS_STATUSES) else ():
        c, o = mk.get(k), off_m.get(k)
        cv, ov = (c["pnl"] if c else D0), (o["official"] if o else D0)
        diff = cv - ov
        away = c is not None and bool(c["tokens"] & moved)
        part = away or (bool(lost) and c is not None and not c["tokens"] <= (o["tokens"] if o else set()))
        uncovered += int(part)
        if abs(diff) <= MARKET_THRESHOLD:
            small_sum += D0 if part else diff
            continue
        name = (c or {}).get("name") or (o or {}).get("slug") or k
        status, gone = None, False                         # gone：没有核对是因为接口给不出数据
        # 已经结算、没有赎回的份额，而官方那一份还是（或者可能是）结算之前的：最多还能差这么多
        late = c["settled_cap"] if c is not None and ("OPEN" in stale or c["tokens"] & unsettled) else D0
        if part:
            ok, status, gone = True, NOT_CHECKED, True
            why = f"{NOT_CHECKED}：" + ("这个市场的仓位在扫描终点之后平了，官方的记录挪到了 CLOSED，那一半这次没有刷新成功" + pos_why
                                      if away else f"官方 /v2/positions 的 {'、'.join(lost)} 没有取到{pos_why}，库里也没有") \
                + "，官方对这个市场的记录不全"
        elif o is not None and end_ts is not None and (o.get("last_event_at") or 0) > end_ts:
            ok, status = True, NOT_CHECKED
            why = (f"{NOT_CHECKED}：官方在{'扫描终点' if to_block_ts is not None else '链上最后一笔交易'}之后还有这个市场的"
                   f"记录，那些交易不在这次扫描的范围里")
        elif c is None:
            ok, why = False, "链上重建里没有这个市场的交易，官方却有盈亏记录"
        elif snap_ts is not None and last_ts.get(k, 0) > snap_ts:
            ok, status, gone = True, NOT_CHECKED, True
            why = (f"{NOT_CHECKED}：官方持仓记录读取于 {iso(snap_ts)} UTC，早于这个市场在链上的最后一笔交易，这次没有刷新"
                   f"成功{pos_why}，两边不是同一时刻")
        elif late > 0 and k not in approx_keys:
            behind_text = (f"官方持仓记录读取于 {str(positions['OPEN']['at'])[:19]} UTC，这次没有刷新成功{pos_why}，那时它可能还没有结算"
                           if "OPEN" in stale else "官方持仓记录刚刚重新读过，仍然没有按结算价更新")
            most = (f"持有的 {_fmt(late)} 份" + (f"加上未结算的 {_fmt(c['cap'])} 份" if c["cap"] > 0 else "")
                    + "（一份的估值最多差 1 USDC）")
            if abs(diff) <= late + c["cap"] + MARKET_THRESHOLD:
                ok, status, gone = True, NOT_CHECKED, True
                why = f"{NOT_CHECKED}：这个市场还有已结算、没有赎回的份额，而{behind_text}；差额不超过{most}"
            else:
                ok, why = False, f"{behind_text}，但差额超过{most}：结算前后的估值不同造成不了这么多，没有找到原因"
        elif (c["open"] or c["missing"]) and abs(diff) > c["cap"] + MARKET_THRESHOLD:
            ok, why = False, (f"差额超过这个市场未结算代币的持有份额合计 {_fmt(c['cap'])}（一份的估值最多差 1 USDC）加逐市场阈值 "
                              f"{MARKET_THRESHOLD}：取价时刻不同造成不了这么多，没有找到原因")
        elif c["missing"]:
            ok, status, gone = True, NOT_CHECKED, True
            why = (f"{NOT_CHECKED}：这个市场有未结算的持仓取不到市价，链上重建没有给它估值；差额不超过持有份额合计 "
                   f"{_fmt(c['cap'])}")
        elif c["open"]:
            ok, why = True, (f"这个市场还有未结算的持仓：链上重建按取价时刻的市价估值，与官方的取价时刻不同。差额不超过未结算"
                             f"代币的持有份额合计 {_fmt(c['cap'])}（一份的估值最多差 1 USDC）")
        elif k in approx_keys:
            ok, why = False, "这个市场有交易的现金是按比例分到各个代币的，单个市场的数字不精确"
        elif c["held_resolved"]:
            ok, why = False, ("这个市场还有已结算、没有赎回的份额，链上重建按 Gamma 的结算价估值；官方的数字不同，"
                              "哪一边对要人工确认结算价")
        elif not identity_ok and chk.get("balance_identity", {}).get("unavailable"):
            ok, status, gone = True, NOT_CHECKED, True
            why = f"{NOT_CHECKED}：链上余额没有查到，不能断定这个市场真的清仓了、是官方记录的问题"
        elif not identity_ok:
            ok, why = False, "链上余额恒等式没有成立，不能断定是官方记录的问题"
        elif o is None:
            ok, status, why = True, CLOSED_DIFF, (
                "官方 /v2/positions 没有这个市场的记录。这个市场在链上已经没有剩余份额，盈亏就是它的链上"
                "现金流合计（余额恒等式成立）")
        else:
            ok, status, why = True, CLOSED_DIFF, (
                "这个市场在链上已经没有剩余份额，盈亏就是它的链上现金流合计（余额恒等式成立）；"
                "官方的逐市场记录与之不符")
        lv = led_m.get(k, {}).get("ours") if k in led_m else None
        if lv is not None and c is not None:
            why += f"。接口账本算出的是 {_fmt(lv)}" + ("，与链上重建相同" if abs(lv - cv) <= EXACT else "")
        market_rows.append({"item": name, "key": k, "chain": cv, "ledger": lv, "official": ov if o else None,
                            "diff": diff, "status": status or (EXPLAINED if ok else UNEXPLAINED), "reason": why,
                            "unavailable": gone})
    market_rows.sort(key=lambda r: -abs(r["diff"]))
    n_markets = len(set(mk) | set(off_m))
    small_text = "" if abs(small_sum) <= round_tol else (
        f"没有列出的市场各差不超过 {MARKET_THRESHOLD} USDC，合计却有 {_fmt(small_sum)}，超过 {chain['trades']:,} 笔成交的取整容差 "
        f"{_fmt(round_tol)}" + ("" if is_rounding else "：不能当成小数位的舍入"))
    big_sum = sum((r["diff"] for r in market_rows), D0)
    big_bad = [r for r in market_rows if r["status"] == UNEXPLAINED]
    # 链上已清仓、官方不符：不自动算已解释。合计或个数超过上限时，结论降为“待人工复核”
    closed = [r for r in market_rows if r["status"] == CLOSED_DIFF]
    closed_sum = sum((abs(r["diff"]) for r in closed), D0)
    closed_max_usdc = Decimal(str(rc.get("closed_market_diff_max_usdc", 1.0)))
    closed_max_count = int(rc.get("closed_market_diff_max_count", 5))
    closed_over = closed_sum > closed_max_usdc or len(closed) > closed_max_count
    closed_text = ""
    if closed:
        closed_text = (f"{len(closed)} 个市场链上已清仓、官方的记录不符，差额绝对值合计 {_fmt(closed_sum)}"
                       f"（上限：合计 {_plain_num(closed_max_usdc)} USDC、{closed_max_count} 个）："
                       + "、".join(str(r["item"]) for r in closed[:20]) + ("…" if len(closed) > 20 else ""))
    # 官方逐市场记录缺了哪一半、是不是旧的
    pos_text = ""
    if len(lost) == len(POS_STATUSES):
        pos_text = f"官方逐市场记录（/v2/positions）取不到{pos_why}，库里也没有，逐市场对比没有做"
    elif lost:
        pos_text = (f"官方逐市场记录（/v2/positions）的 {'、'.join(lost)} 取不到{pos_why}，库里也没有，"
                    + (f"{uncovered:,} 个市场的官方记录不全，没有核对" if uncovered else "不能排除官方在那一半里还有别的市场"))
    stale_text = ""
    if stale:
        stale_text = (f"{'、'.join(stale)} 这次没有刷新成功{pos_why}，用的是库里的旧快照（"
                      + "、".join(f"{s} 读取于 {str(positions[s]['at'])[:19]} UTC" for s in stale) + "）")

    # ---- 官方网页的数字归到哪一行。对的是链上重建值（官方截止之后还有交易时，算到截止区块的那一份也算），
    #      不是官方 API：网页与官方 API 同源，彼此相等说明不了什么
    page_at: dict[str, str] = {}
    page_bad: dict[str, str] = {}
    page_note: dict[str, str] = {}

    def near(a: Any, b: Any, tol: Decimal) -> bool:
        return a is not None and b is not None and abs(Decimal(a) - Decimal(b)) <= tol

    def off_by(v: Any, key: str) -> Decimal:
        """网页数字与链上重建值（以及算到截止区块的那一份）里较近的一个相差多少。"""
        return min(abs(Decimal(v) - Decimal(src[key])) for src in (chain, chain_cut) if src and src.get(key) is not None)

    def near_chain(v: Any, key: str, tol: Decimal, tol_cut: Decimal | None = None) -> bool:
        return near(v, chain.get(key), tol) or (
            chain_cut is not None and near(v, chain_cut.get(key), tol if tol_cut is None else tol_cut))
    # 网页读得太早：官方统计之后又更新过，或者钱包之后又动过资金
    grace = int(rc.get("page_stale_grace_seconds", 3600))
    page_refs = [(t, what) for t, what in (
        (unix(official.get("cutoff_ts")), "官方统计的截止时刻"),
        (max((int(e["block_ts"]) for e in effects if e["type"] != "NOOP" and e["block_ts"] is not None), default=None),
         "钱包最后一笔动资金的交易")) if t is not None]

    def reach(key: str, since: int) -> tuple[int, Decimal, Decimal]:
        """since 起能改变这一项的东西：（几笔链上交易, 多少份那时还没结算的份额, 合起来最多能让这一项变多少）。只增不减的几项，
        最多增加这些交易自己的数；盈亏和持仓市值，最多变动这些交易的现金与份额变动绝对值之和，再加上现在仍持有、since 那时还没
        结算的份额：钱包一笔交易都不做，市价一动、市场一结算，这两项也会变，一份最多变 1 USDC。充值、提现不改变任何一项，不算
        在内；返佣只改变含返佣的盈亏。"""
        moved = [r for r in rows if (r.get("_ts") or 0) >= since]
        if key == "taker_rebate":
            paid = [v for r in moved if (v := (r.get("_kinds") or {}).get("TAKER_REBATE", D0)) != 0]
            return len(paid), D0, sum(paid, D0)
        if key in GROWING:
            traded = [r for r in moved if r["type"] in ("BUY", "SELL")]
            fills = [f for e in effects if (e["block_ts"] or 0) >= since for f in e["own_fills"]]
            return len({r["tx_hash"] for r in traded}), D0, {
                "trades": Decimal(len(fills)), "volume": sum((f["shares"] for f in fills), D0),
                "notional": sum((f["cash"] for f in fills), D0),
                "markets": Decimal(len({r.get("condition_id") or r["token_id"] for r in traded}))}[key]
        moved = [r for r in moved if r["token_id"] or (key == "economic" and r["type"] == "REWARD")]
        swing = sum((v["held"] for tok, v in pnl["by_token"].items()
                     if v["held"] > 0 and not settled_by(meta.get(tok), since)), D0)
        return len({r["tx_hash"] for r in moved}), swing, sum((abs(r["usdc"]) + abs(r["shares"]) for r in moved), swing)

    def expired(read_at: Any, v: Decimal, keys: tuple[str, ...], tol: Decimal) -> tuple[str, str]:
        """网页数字与两边都不相等时，是不是因为读得早。返回 (过期的说明, 详情)。
        读取时刻不早于官方截止时刻和钱包最后一笔动资金的交易（取较晚的，加上余量），或者看不懂写的是什么时间：两个都是空的。
        读得早也还不够：从读取之前的那段余量算起，要真的有能改变这个数的链上交易、或者那时还没结算的份额，差额也不能超过它们最多
        造成的变化。都满足才算过期；否则说明是空的，详情写明为什么不是。"""
        t, ref = unix(read_at), max(page_refs, default=None)
        if t is None or ref is None or t >= ref[0] + grace:
            return "", ""
        when = f"读取于 {iso(t)} UTC，" + (f"早于{ref[1]}（{iso(ref[0])} UTC）" if t < ref[0] else
                                       f"在{ref[1]}（{iso(ref[0])} UTC）之后不到 {grace} 秒")
        since = f"从读取之前 {grace} 秒（官方统计每小时更新一次，留的余量）算起，"
        why = ""
        for key in keys:
            now = [Decimal(chain[k]) for k in ((key, "open_value") if key == "holdings" else (key,))]
            off, count = min(abs(v - x) for x in now), key in ("trades", "markets")
            n, swing, cap = reach(key, t - grace)
            movers = ([f"{n:,} 笔链上交易"] if n else []) + ([f"那时还没结算的 {_fmt(swing)} 份"] if swing > 0 else [])
            most = f"{'和'.join(movers)}最多造成 {_fmt(cap, count)} 的差额，这里相差 {_fmt(off, count)}"
            if key in GROWING and v > max(now):
                text = "这个数只增不减：读得早只会比现在小，这里却更大"
            elif not movers:
                text = "链上没有能改变这个数的交易" + ("" if key in GROWING or key == "taker_rebate" else
                                                       "，也没有那时还没结算的份额") + "：不是读得早造成的"
            elif off > cap + tol:
                text = most + "：读得早造成不了这么多"
            else:
                return f"{PAGE_STALE}：{when}", since + most
            why = why or f"它{when}，但{since}{text}"
        return "", why

    def value_note(v: Decimal, raw: str, label: str) -> str:
        """网页上的持仓市值只算未结算的持仓。等于它、或者差额不超过未结算的份额（取价时刻不同）时返回说明。"""
        if near(v, chain["open_value"], PAGE_TOL):
            return f"{label}（{raw}）等于未结算持仓的市值 {_fmt(chain['open_value'])}：它不含已结算未赎回的份额"
        if open_cap > 0 and near(v, chain["open_value"], open_cap + PAGE_TOL):
            return (f"{label}（{raw}）：未结算的持仓按取价时刻的市价估值，时刻不同；相差不超过持有的 {_fmt(open_cap)} 份")
        return ""
    page_pnl_ok = emb_pnl_ok = False                       # 网页上的盈亏有没有与链上重建值对上
    page_old = emb_old = ""                                # 这一栏里有过期的数字：它就不能算“对上了”
    aged: set[str] = set()                                 # 网页数字过期了的行：不标“一致”
    if page is not None:
        pv = {k: dec(page.get(k)) for k in PAGE_NUMERIC}
        # 网页上的 Profit/Loss 是扣手续费前的 trade_pnl；Volume 是成交份额。旧的读法（净盈利、成交额）也认。
        # 盈亏的容差是两样相加：官方数值自己的取整偏差，加上网页只显示到分
        for field, keys, tol, tol_cut in (
                ("profit_loss", ("total", "economic", "trade_pnl"), round_tol + PAGE_TOL, round_tol_cut + PAGE_TOL),
                ("predictions", ("trades", "markets"), D0, D0),
                ("volume", ("notional", "volume"), PAGE_TOL, PAGE_TOL),
                ("positions_value", ("holdings",), PAGE_TOL, PAGE_TOL)):
            if pv[field] is None:
                continue
            hits = [k for k in keys if near_chain(pv[field], k, tol, tol_cut)]
            if hits:
                page_at[min(hits, key=lambda k: off_by(pv[field], k))] = str(page[field])        # 有几行都够近时记在最近的一行
                page_pnl_ok = page_pnl_ok or field == "profit_loss"
                continue
            if field == "positions_value" and value_note(pv[field], page[field], "官方网页上的持仓市值"):
                page_at["holdings"] = str(page[field])
                page_note["holdings"] = value_note(pv[field], page[field], "官方网页上的持仓市值")
                continue
            same = next((k for k in keys if near(pv[field], official.get(k), PAGE_TOL if tol else D0)), None)
            page_at[same or keys[0]] = str(page[field])
            old, why = expired(page.get("read_at_utc"), pv[field], keys, tol)
            if same is not None:
                page_note[same] = (f"官方网页上的数字（{page[field]}）与官方 API 相同，与链上重建不相等：不算对上，"
                                   f"差额的原因见本行官方 API 一栏")
            elif old:
                page_old = old
                aged.add(keys[0])
                page_note[keys[0]] = f"官方网页上的数字（{page[field]}）与两边都不相等：{old}。{why}"
            else:
                page_bad[keys[0]] = (f"官方网页上的数字（{page[field]}）与官方 API、链上重建都不相等；"
                                     f"{why or '可能是读取的时刻不同'}。请重新读取后用 --page-values 更新")
    emb_at: dict[str, str] = {}
    emb_bad: dict[str, str] = {}
    emb_note: dict[str, str] = {}
    if emb_ok:
        pnl_tols = (max(round_tol, OFFICIAL_TOL), max(round_tol_cut, OFFICIAL_TOL))
        win_tols = (max(win_fills * per_fill, OFFICIAL_TOL), max(win_fills_cut * per_fill, OFFICIAL_TOL))
        for field, key, tol, tol_cut in (
                ("headlinePnl", "trade_pnl", *pnl_tols), ("trades", "markets", D0, D0),
                ("volume", "volume", OFFICIAL_TOL, OFFICIAL_TOL), ("largestWin", "biggest_win", *win_tols),
                ("takerRebateEarned", "taker_rebate", OFFICIAL_TOL, OFFICIAL_TOL),
                ("positionsValue", "holdings", PAGE_TOL, PAGE_TOL)):
            v = dec(emb.get(field))
            if v is None:
                continue
            emb_at[key] = str(emb[field])
            if near_chain(v, key, tol, tol_cut):
                emb_pnl_ok = emb_pnl_ok or field == "headlinePnl"
                continue
            old, why = expired(emb.get("read_at_utc"), v, (key,), tol)
            if key == "holdings" and value_note(v, emb[field], "主页内嵌数据的 positionsValue"):
                emb_note[key] = value_note(v, emb[field], "主页内嵌数据的 positionsValue")
            elif key == "markets" and chain["markets"] is not None and v < chain["markets"]:
                emb_note[key] = f"主页内嵌数据的 trades（{emb[field]}）比链上重建的少：官方的市场数会少计，只作参考"
            elif key == "biggest_win":
                emb_note[key] = (f"主页内嵌数据的 largestWin（{emb[field]}）与链上重建不相等：官方没有公开这个数字的口径，"
                                 f"只作参考，不参与结论")
            elif near(v, official.get(key), max(tol, OFFICIAL_TOL) if tol else tol):
                emb_note[key] = (f"主页内嵌数据的 {field}（{emb[field]}）与官方 API 相同，与链上重建不相等：不算对上，"
                                 f"差额的原因见本行官方 API 一栏")
            elif old:
                emb_old = old
                aged.add(key)
                emb_note[key] = f"主页内嵌数据的 {field}（{emb[field]}）与两边都不相等：{old}。{why}"
            else:
                emb_bad[key] = (f"主页内嵌数据的 {field}（{emb[field]}）与官方 API、链上重建都不相等；"
                                f"{why or '可能是读取的时刻不同'}。请用 --page-fetch 重新读取")

    # ---- 逐项
    items: list[dict] = []
    cut_block = official["cutoff_block"]
    if cutoff is not None:
        later = int(cut.get("later") or 0) > 0
    else:
        later = cut_block is not None and any(e["block_number"] > int(cut_block) and e["type"] != "NOOP" for e in effects)
    cut_where = (f"区块 {int(cut_block):,}" if cut_block is not None else
                 (f"{iso(official['cutoff_ts'])} UTC" if official.get("cutoff_ts") else "（没有给出）"))
    cut_note = f"官方统计截止于{cut_where}，这之后钱包在链上还有交易" if later else ""

    def cut_text(v: Any, count: bool, moved: bool) -> str:
        """这一行拿去和官方比的是链上算到官方截止区块的数。"""
        return (f"官方统计截止于{cut_where}，这之后钱包在链上还有 {int(cut['later']):,} 笔交易：链上算到官方截止区块是 "
                f"{_fmt(v, count)}" + ("" if moved else "（与算到扫描终点的数相同）"))

    def round_text(diff: Decimal, n: int, tol: Decimal, where: str = "") -> str:
        return (f"官方按整数截断的加权均价计算盈亏，每笔成交带来一点取整偏差并逐笔累计：{where}{n:,} 笔成交的"
                f"判定容差是 {n:,} × {per_fill} = {_fmt(tol)}，差额 {_fmt(diff)} 在容差之内"
                f"（来源和量级见“按官方算法复算”一项）")

    def follow(refs: list[dict]) -> str | None:
        """这一行跟着别的几行走：它们里有没核对的、待人工复核的、没有找到原因的，这一行也一样。"""
        if any(i["status"] == NOT_CHECKED for i in refs):
            return "unavailable" if any(i.get("unavailable") for i in refs) else "not_checked"
        if any(i["status"] == REVIEW for i in refs):
            return "review"
        return "within" if any(i["status"] == WITHIN for i in refs) else None

    def explain_ledger(key: str, base: Any, lv: Any, count: bool, head: str) -> tuple[Any, str]:
        """不按类别核对的行（笔数、手续费、盈亏、市值）与接口账本不相等。head：已经换成账本截止时刻的数时的说明。"""
        diff = Decimal(base) - Decimal(lv)
        # 两边覆盖的交易就不一样：没法比，不往下找别的理由
        if range_unknown:
            return "unavailable", (f"接口账本里有 {int(api['range_unknown']):,} 笔交易分不清在不在扫描范围里（起点或终点的区块"
                                   f"时间取不到），没法比")
        if api.get("after_scan_end"):
            return "not_checked", (f"接口账本（{_fmt(lv, count)}）里有 {int(api['after_scan_end']):,} 笔交易晚于扫描终点，不在这次"
                                   f"扫描的范围里，没法比")
        src = chain_led or chain
        if key == "fees":
            # 旧合约日志里的是退还之前的数，链上的手续费没有算它们的：减掉账本里它们实付的，剩下的只能是小数位数造成的
            old, cap = old_fees_paid(storage, wallet, src["v1_txs"], ledger), src["v1_fee_cap"]
            rest, n1 = diff + old, src["v1_fills"]
            text = (f"{head}有 {n1:,} 笔成交在旧合约（V1）上，链上的手续费没有算它们的（日志里是退还之前的数，合计 {_fmt(cap)}）；接口账本里它们"
                    f"实付 {_fmt(old)}" if n1 else f"{head}与接口账本相差 {_fmt(diff)}")
            if old > cap + step_cash + EXACT:
                return False, text + "，比日志里的合计还多，没有找到原因"
            if abs(rest) > src["fee_digits"] + EXACT:
                return False, text + (f"，除此之外还差 {_fmt(rest)}" if n1 else "") + "，没有找到原因"
            digits = f"接口的小数位数（金额只有 6 位，价格只有 10 位；逐笔最多造成 {_fmt(src['fee_digits'])}）"
            return True, text + ("" if n1 and abs(rest) <= EXACT else f"；其余相差 {_fmt(rest)}，是{digits}" if n1 else f"：是{digits}")
        if key == "economic":
            refs = [i for i in items if i["key"] in ("total", "rewards")]
            want = sum((Decimal(src[i["key"]]) - Decimal(i["ledger"]) for i in refs if i["ledger"] is not None), D0)
            if abs(diff - want) > 2 * EXACT:
                return False, (f"{head}与接口账本（{_fmt(lv)}）不相等，也不等于“成交盈亏合计”“返佣和奖励”两项的差额之和，"
                               f"没有找到原因")
            text = f"{head}与接口账本相差 {_fmt(diff)}，等于“成交盈亏合计”“返佣和奖励”两项的差额之和"
            if any(i["status"] == UNEXPLAINED for i in refs):
                return False, text + "，这两项里有没解释的差额"
            return follow(refs) or True, text + "，原因见这两项"
        if key in LEDGER_VALUED and ledger["open_shares"] > 0 and abs(diff) <= ledger["open_shares"] + EXACT:
            return True, (f"{head}接口账本里还有 {_fmt(ledger['open_shares'])} 份没结算的持仓，按生成账本时的市价估值（这一项是 "
                          f"{_fmt(lv)}）；现在的市价或结算价不同，差额 {_fmt(diff)} 不超过这些份额")
        if key in ("realized", "settled", "unrealized", "total") and unequal is not None and not unequal and \
                abs(diff) <= small_cash + EXACT:
            return True, (f"{head}与接口账本相差 {_fmt(diff)}：逐交易对照里每一笔都算相等，{small_why(step_cash > 0, small_cash > step_cash)}，"
                          f"各笔合计不超过 {_fmt(small_cash)}")
        return False, f"{head}与接口账本（{_fmt(lv, count)}）不相等，没有找到原因"

    def add(key: str, name: str, count: bool = False, cats: tuple[str, ...] | None = None, sign: int = 1,
            official_rule=None, note: str = "", extra: tuple | None = None, off_key: str | None = None,
            rounding: bool = False, fills: tuple[int, int] | None = None, where: str = "", doubt: str = "") -> dict:
        """一行。off_key：官方 API 一栏取哪个口径（默认同 key）。rounding：这是盈亏类的数字，与官方的差额在
        取整容差之内时算一致；容差按 fills（算到扫描终点、算到截止区块的成交笔数，默认是整个钱包的）算，where 写明是哪里的
        成交。official_rule 返回 (结果, 原因)，结果是 True（已解释）、False（未解释）、None（只作参考、不参与结论）、
        "review"（原因找到了，要人确认）、"within"（没有找到原因，但在判定标准之内）、"not_checked"（算不到同一时刻，没法比）
        或 "unavailable"（同上，而且是因为接口给不出数据，退出码按接口不可用算）。doubt：链上这个数自己就要人确认的原因，与官方比出来
        怎样都要写。官方截止之后钱包还有交易时，官方 API 一栏对的是链上算到截止区块的数。"""
        cv, lv, ov = chain[key], (ledger or {}).get(key), official.get(off_key or key)
        reasons, bad = ([note] if note else []), False
        differs = rounded = ref_only = unchecked = review = within = gone = cut_equal = False
        exact = D0 if count else OFFICIAL_TOL
        at_cut = applied and key in CUT_KEYS and chain_cut.get(key) is not None and cv is not None
        cmp_v = chain_cut[key] if at_cut else cv
        n_fill = (fills or (chain["trades"], chain_cut["trades"] if applied else chain["trades"]))[int(at_cut)]
        tol = Decimal(n_fill) * per_fill
        if cv is None:                                # 链上这一项没有算（原因写在 note 里）：只列出官方的数
            it = {"key": key, "item": name, "chain": None, "ledger": None, "official": ov, "count": count,
                  "page": page_at.get(key), "emb": emb_at.get(key), "diff": None, "status": NOREF,
                  "reason": "；".join(x for x in reasons if x)}
            items.append(it)
            return it

        def take(ok: Any, why: str, head: str = "") -> None:
            """记下一处差额的结果和原因。"""
            nonlocal differs, ref_only, unchecked, review, within, gone, bad
            if ok is None:
                ref_only, head = True, ""
            elif ok in ("not_checked", "unavailable"):
                unchecked, gone = True, gone or ok == "unavailable"
            else:
                differs, bad = True, bad or ok is False
                review, within = review or ok == "review", within or ok == "within"
            prefix = "未解释：" if ok is False else ("没有核对：" if ok in ("not_checked", "unavailable") else "")
            if why:
                reasons.append((head + "；" if head else "") + prefix + why)
        if lv is not None and cats is not None:
            if not near(cv, lv, EXACT):
                take(*explain_cats(cats, sign * (Decimal(cv) - Decimal(lv))))
        elif lv is not None:
            # 接口账本比链上早截止时，拿链上算到账本截止时刻的数去比
            led_v = chain_led[key] if chain_led is not None and chain_led.get(key) is not None else cv
            head = (f"接口账本截止于 {iso(api_end)} UTC，这之后链上还有 {int(ledger_cut['later']):,} 笔交易：链上算到那一刻是 "
                    f"{_fmt(led_v, count)}，") if chain_led is not None else ""
            if not near(led_v, lv, D0 if count else EXACT):
                take(*explain_ledger(key, led_v, lv, count, head))
            elif not near(cv, lv, D0 if count else EXACT):
                take(True, head + "与接口账本相等")
        if ov is not None:
            moved = at_cut and Decimal(cmp_v) != Decimal(cv)
            head = cut_text(cmp_v, count, moved) if at_cut else ""
            if near(cmp_v, ov, exact):                # 以算到截止区块的数为准：扫描终点的数恰好相等不算数
                if not near(cv, ov, exact):
                    differs = cut_equal = True
                    reasons.append(head + "，与官方相等")
            elif rounding and abs(Decimal(cmp_v) - Decimal(ov)) <= tol:
                text = round_text(Decimal(cmp_v) - Decimal(ov), n_fill, tol, where)
                rounded, differs = True, differs or moved
                reasons.append(head + "；" + text if moved else text)
            else:
                ok, why = official_rule(cmp_v, ov) if official_rule else (
                    False, f"与官方 API（{_fmt(ov, count)}）不相等，没有找到原因")
                # 找不到原因，而两边本来就不是同一时刻、又没法算到同一时刻：这是“没有核对”，不是核对过了。扫描终点早于官方
                # 统计时，要做的就是重新执行，不管是不是还有别的原因
                if ok in (False, "unavailable", "within") and key in CUT_KEYS and scan_short:
                    ok, why = "not_checked", SCAN_SHORT
                elif ok in (False, "within") and key in CUT_KEYS and uncomputable:
                    ok, why = "not_checked", NO_CUTOFF
                take(ok, why, head)
        if extra is not None:
            label, ev = extra
            if ev is None:
                reasons.append(f"{label}没有取到")
            elif not near(cv, ev, EXACT):
                differs, bad = True, True
                reasons.append(f"未解释：与{label}（{_fmt(ev)}）不相等，见余额恒等式一项")
            else:
                reasons.append(f"{label} = {_fmt(ev)}，相等")
        if doubt:
            take("review", doubt)
        for text in (page_bad.get(key), emb_bad.get(key)):
            if text:
                differs, bad = True, True
                reasons.append("未解释：" + text)
        reasons += [t for t in (emb_note.get(key), page_note.get(key)) if t]
        has_ref = lv is not None or ov is not None or key in page_at or key in emb_at or \
            (extra is not None and extra[1] is not None)
        if not has_ref:
            status = NOREF
        elif bad:
            status = UNEXPLAINED
        elif unchecked:
            status = NOT_CHECKED
        elif review:
            status = REVIEW
        elif within:
            status = WITHIN
        elif key in aged:
            status = PAGE_STALE
        elif differs:
            status = EXPLAINED
        else:
            status = REF_ONLY if ref_only else (ROUND_OK if rounded else OK)
        ref = ov if ov is not None else lv
        it = {"key": key, "item": name, "chain": cv, "ledger": lv, "official": ov, "count": count,
              "page": page_at.get(key), "emb": emb_at.get(key),
              "diff": None if ref is None else Decimal(cmp_v if ov is not None else cv) - Decimal(ref),
              "status": status, "reason": "；".join(x for x in reasons if x), "unavailable": gone and status == NOT_CHECKED,
              "fills": n_fill, "tol": tol, "cut_equal": cut_equal and status == EXPLAINED}
        items.append(it)
        return it

    tc = chk.get("trade_count", {})
    maybe = "" if tc.get("certain", True) else "可能是"      # 官方少记（多记）了几笔的证据不全时，跟着它走的几行也只写“可能”

    def rule_trades(cv, ov):
        if tc.get("scan_short"):
            return "not_checked", SCAN_SHORT
        if tc.get("status") == "passed":
            return True, cut_note or "官方统计只算到它的截止区块，那时两边相等"
        if tc.get("known"):
            return "review", tc["why"]
        return False, f"官方 trade_count 是 {int(ov):,}，链上数到官方截止区块是 {tc.get('own_order_fills_at_cutoff', cv):,}"

    def rule_markets(cv, ov):
        if int(ov) < int(cv):
            return None, f"官方的市场数（{int(ov):,}）比链上重建的少：官方会少计，只作参考，不参与结论"
        return False, f"官方的市场数（{int(ov)}）比链上重建的多"

    def own_fills() -> list[dict]:
        return [f for e in (cut["effects"] if applied else effects) for f in e["own_fills"]]

    def undercounted(what: str, diff: Decimal, each: list[Decimal]) -> str | None:
        """官方少记了 N 笔成交时，它按笔累计的数最多少这一项最大的 N 笔。each：每笔成交的数。不是这个原因、或差额超过上限时返回 None。"""
        if tc.get("known") != "official_undercounts" or diff <= 0:
            return None
        n = int(tc.get("by") or 0)
        most = sum(heapq.nlargest(n, each), D0)
        return None if diff > most + OFFICIAL_TOL else (
            f"{maybe}官方少记了 {n:,} 笔成交（见“成交笔数”），{what}少 {_fmt(diff)}；{what}最大的 {n:,} 笔合计 {_fmt(most)}，差额没有超过它")

    def repeated(what: str, diff: Decimal, key: str, tol: Decimal = OFFICIAL_TOL) -> str | None:
        """官方把接口重复列出的行也算进去了时，它多出来的（diff）应当正好是那几行的合计。不是时返回 None。"""
        if tc.get("known") != "official_counts_repeats" or abs(diff - dec(tc["repeats"][key])) > tol:
            return None
        return f"{maybe}官方把接口重复列出的 {int(tc.get('by') or 0):,} 笔也算进去了（见“成交笔数”），{what}多出来的 {_fmt(diff)} 正好是它们的"

    def rule_volume(what: str, field: str):
        """成交份额、成交额：官方的笔数少（或多算了重复的行）时，差额最多是那几笔的。field：每笔成交里取哪个数。"""
        def rule(cv, ov):
            diff = Decimal(cv) - Decimal(ov)
            if why := undercounted(what, diff, [f[field] for f in own_fills()]) or repeated(what, -diff, field):
                return "review", why
            return False, f"与官方 API 的{what}（{_fmt(ov)}）不相等，没有找到原因"
        return rule

    def rule_fees(cv, ov):
        """旧合约的手续费不在链上重建的手续费里（日志里的是退还之前的数）。有接口账本时，加上账本里那些成交实付的再与官方比；没有时只知道
        官方多出来的不超过日志里的合计。剩下的差额（gap，官方减我方）不超过小数位数能造成的就是对上了；官方少记了成交时，它少那几笔
        的，算进了重复的行时多那几行的；都不是就没有找到原因：在判定标准之内是 "within"，超出是 False，与成交盈亏同一个标准。"""
        more, n1, cap = Decimal(ov) - Decimal(cv), src["v1_fills"], src["v1_fee_cap"]
        gap, room, head = more, OFFICIAL_TOL, ""
        if n1 and v1_paid is None:
            gap = min(more, D0) + max(more - cap, D0)
            head = (f"有 {n1:,} 笔成交在旧合约（V1）上，链上的手续费没有算它们的（日志里是退还之前的数），官方最多为它们多出日志里的合计 "
                    f"{_fmt(cap)}")
            if abs(gap) <= room:
                return True, f"{head}：多 {_fmt(more)}"
            head += "，除此之外，"
        elif n1:
            gap, room = more - v1_paid, room + src["v1_fee_fills"] * per_fill + step_cash
            head = f"加上旧合约（V1）那 {n1:,} 笔成交实付的 {_fmt(v1_paid)}（取自接口账本）再比，"
            if abs(gap) <= room:
                return True, head + ("与官方相等" if abs(gap) <= OFFICIAL_TOL else
                                     f"与官方相差 {_fmt(-gap)}，在小数位数能造成的 {_fmt(room - step_cash)}" + (
                                         f" 加上 {int(api.get('fee_step') or 0):,} 笔旧合约卖出差一个最小单位的合计 {_fmt(step_cash)}"
                                         if step_cash else "") + " 之内")
        # 旧合约日志里的手续费是退还之前的数：有接口账本时用账本里实付的，没有时上限偏大，写明
        each = [f.get("fee") or D0 for f in own_fills() if f.get("v2") or v1_paid is None]
        if n1 and v1_paid is not None:
            each += [r[0] or D0 for r in storage.rows("SELECT fee_usdc FROM fact_trades WHERE query_wallet = ? AND tx_hash IN "
                                                      "(SELECT UNNEST(?))", [wallet, list(src["v1_txs"])])]
        why = undercounted("手续费", -gap, each) if ov >= 0 else None         # 官方的手续费是负数：不是少记几笔成交能造成的
        if why and n1 and v1_paid is None:
            why += "（其中旧合约的是退还之前的数，实付的可能少得多）"
        if why := why or repeated("手续费", gap, "fees", room):
            return "review", head + why
        limit = standard(Decimal(ov))
        text = f"{head}与官方的手续费（{_fmt(ov)}）相差 {_fmt(-gap)}，没有找到原因"
        if abs(gap) > limit:
            return False, f"{text}，超过判定标准 {_fmt(limit)}"
        size = f"占官方手续费的 {abs(gap / Decimal(ov)) * 100:.4f}%，在判定标准 {_fmt(limit)} 之内" if ov else f"在判定标准 {_fmt(limit)} 之内"
        no_reason["fees"] = f"手续费与官方相差 {_fmt(-gap)}，没有找到原因：{size}"
        return "within", f"{text}：{size}"

    def by_cutoff(tx: str) -> bool:
        """这笔交易在不在官方统计的截止点之前。"""
        if not applied:
            return True
        if tx in tx_blk and cut.get("block") is not None:
            return tx_blk[tx] <= cut["block"]
        return cut.get("ts") is not None and tx in ledger_ts and ledger_ts[tx] <= cut["ts"]

    def ledger_rewards_at_cutoff() -> Decimal | None:
        """接口账本里算到官方截止点的返佣和奖励：与官方的 wallet_income 是同一时刻的数。"""
        if ledger is None or not applied:
            return (ledger or {}).get("rewards")
        return sum((by.get("rewards", D0) for tx, by in ledger_cat.items() if by_cutoff(tx)), D0)

    def misread_rewards() -> str:
        """链上按付款地址算成了返佣、接口账本里却不是的转入（多半是配置里写了谁都能用的合约）：说明文字，没有就是空的。看整个钱包，不管
        官方统计算到哪一刻：晚于官方截止的，官方一栏看不出来，但返佣和含返佣的盈亏已经多算了。"""
        wrong = {e["tx_hash"]: e for e in effects if (chain_cat.get(e["tx_hash"]) or {}).get("rewards") and e["tx_hash"] in ledger_cat
                 and not ledger_cat[e["tx_hash"]].get("rewards")}
        # 官方的合计里正好也有它们：是接口漏列了返佣，由 verify-chain 补记成了直接转入，不是付款地址写错了
        listed, told = {tx for tx in wrong if by_cutoff(tx)}, ledger_rewards_at_cutoff()
        if listed and told is not None and near(src["rewards"], official.get("rewards"), OFFICIAL_TOL) and \
                near(told + sum((chain_cat[tx]["rewards"] for tx in listed), D0), official["rewards"], OFFICIAL_TOL):
            wrong = {tx: e for tx, e in wrong.items() if tx not in listed}
        if not wrong:
            return ""
        payers = sorted({a for e in wrong.values() for a in e["cash_counterparties"]})
        total = sum((chain_cat[tx]["rewards"] for tx in wrong), D0)
        misread["rewards"] = (f"有 {len(wrong):,} 笔共 {_fmt(total)} 的转入，链上按付款地址算成了返佣，接口账本不算："
                              f"检查 chain.recover.reward_senders")
        return (f"链上多算了 {len(wrong):,} 笔转入，合计 {_fmt(total)}（"
                + "、".join(f"`{t}`" for t in sorted(wrong)[:3]) + ("…" if len(wrong) > 3 else "")
                + f"），多半是链上归类错了：付款地址 {'、'.join(payers[:3])}{'…' if len(payers) > 3 else ''} 写在配置 "
                f"chain.recover.reward_senders 里，但它也替别人转账。谁都能用的合约（例如批量转账合约）不要写进去；从配置里去掉再执行一次")

    def rule_rewards(cv, ov):
        lv = ledger_rewards_at_cutoff()
        if lv is not None and near(lv, ov, OFFICIAL_TOL) and unequal is not None and \
                not any(by.get("rewards") and tx in unequal for tx, by in ledger_cat.items()):
            paid = [tx for tx, by in ledger_cat.items() if by.get("rewards")]
            text = f"官方与接口账本一致（{'算到官方截止时刻都' if applied else '都'}是 {_fmt(lv)}）；链上的差额原因同上"
            return True, text + ("（付款地址不在 chain.recover.reward_senders 里的返佣记成了充值；只付返佣的地址可以补进配置，谁都能用的"
                                "合约不要补，别人经它转来的本金也会被算成返佣）" if any(
                tx in chain_cat and not chain_cat[tx].get("rewards") for tx in paid) else "")
        hint = ("没有接口账本可以对照" if ledger is None else
                "接口账本截止得比官方还早" if cut.get("ts") and api_end is not None and api_end < cut["ts"] else "")
        return False, (f"与官方 API 的 wallet_income（{_fmt(ov)}）不相等，没有找到原因"
                       + (f"（{hint}：付款地址不在 chain.recover.reward_senders 里的返佣会被记成充值，这里认不出来；先执行 "
                          f"pm-data run --chain 再看）" if hint and Decimal(ov) > Decimal(cv) else ""))

    def rule_unrealized(cv, ov):
        diff = Decimal(cv) - Decimal(ov)
        if uncertain > 0 and abs(diff) <= uncertain + OFFICIAL_TOL:
            return "unavailable", (f"官方截止时钱包持有 {_fmt(uncertain)} 份当时可能还没结算的代币，官方按那时的市价估值，这里重算"
                                   f"不出来；差额 {_fmt(diff)} 不超过这些份额")
        if uncertain > 0:
            return False, (f"差额 {_fmt(diff)} 超过官方截止时持有的、可能还没结算的份额 {_fmt(uncertain)}（一份的估值最多差 1 "
                           f"USDC）：取价时刻不同造成不了这么多，没有找到原因")
        return False, f"官方截止时链上没有未结算的持仓，官方的 unrealized_pnl 却是 {_fmt(ov)}"

    def standard(v: Decimal) -> Decimal:
        """判定标准：官方的这个数允许差多少。绝对值不到 small_total_usdc 时是 small_abs_usdc，否则是它的 total_error_pct（%）。"""
        return Decimal(str(rc.get("small_abs_usdc", 1))) if abs(v) < Decimal(str(rc.get("small_total_usdc", 100))) else \
            abs(v) * Decimal(str(rc.get("total_error_pct", 1))) / 100
    tol_total = None if official["total"] is None else standard(official["total"])

    misread: dict[str, str] = {}                           # 哪一行 -> 链上这一边多半归类错了，摘要里要写的一句话
    no_reason: dict[str, str] = {}                         # 哪一行 -> 没有找到原因的那部分差额，摘要里要写的一句话

    def rule_total(cv, ov):
        """差额要么定位到市场（逐市场对比里各有各的原因），要么不超过取整容差，要么按官方算法复算得出官方的数（is_rounding）。
        剩下的就是没有找到原因：在判定标准之内是 "within"，超出是 False；截止时还有没结算的份额，而且造成得了这么多的，是没有
        核对。"""
        diff = Decimal(cv) - Decimal(ov)
        if official["combo"] or official["lp"]:
            return False, (f"官方 position_pnl（{_fmt(official['position_pnl'])}）里有组合投注 {_fmt(official['combo'])} "
                           f"和做市池 {_fmt(official['lp'])}，这里已经减去；链上重建没有把这两类分开，这一行要人工核对")
        waiting = (f"。官方截止时钱包还持有 {int(cut.get('uncertain_tokens') or 0):,} 个代币共 "
                   f"{_fmt(uncertain)} 份，当时可能还没有结算：官方按当时的市价给它们估值，这里重算不出来，"
                   f"最多造成 {_fmt(uncertain)} 的差额")
        if lost or stale:
            # 逐市场记录没有、不全或者是旧的：差额定位不到市场，只能看总额在不在判定标准之内
            text = f"与官方 position_pnl 相差 {_fmt(diff)}；{pos_text or stale_text}，差额定位不到市场"
            if abs(diff) <= tol_total:
                return "unavailable", text + f"（在判定标准 {_fmt(tol_total)} 之内）"
            if uncertain > 0 and abs(diff) <= tol_total + uncertain:
                return "unavailable", text + waiting
            return False, text + f"，而且超过判定标准 {_fmt(tol_total)}"
        # 取价时刻不同只能解释判定标准之内的总额差：再大就是没法算到同一时刻，不算核对过
        drift = lambda ms: sum((r["diff"] for r in ms if r["status"] == EXPLAINED), D0)      # noqa: E731
        drift_text = "。其中未结算持仓的取价时刻不同造成的部分超过了判定标准，没法把两边算到同一时刻"
        tol_r = round_tol_cut if applied else round_tol
        unchecked = [r for r in market_rows if r["status"] == NOT_CHECKED]
        if applied:
            # 官方的总数只算到截止点，逐市场记录却是实时的：截止之前就不再交易的市场，逐市场差额在截止时已经存在
            quiet = (lambda k: last_blk.get(k, 0) <= int(cut_block)) if cut_block is not None else (
                lambda k: last_ts.get(k, 0) <= cut["ts"])
            listed = [r for r in market_rows if quiet(r["key"]) and r["status"] != NOT_CHECKED]
            resid = diff - sum((r["diff"] for r in listed), D0)
            text = (f"与官方 position_pnl 相差 {_fmt(diff)}"
                    + (f"，其中 {len(listed)} 个截止之前就不再交易的市场的逐市场差额合计 {_fmt(diff - resid)}（原因见逐市场对比），"
                       f"其余 {_fmt(resid)}" if listed else ""))
            unchecked = unchecked if abs(resid) > tol_r else []             # 没核对的市场不影响已经对上的总数
        else:
            listed, resid = market_rows, diff - big_sum
            off_sum = sum((v["official"] for v in off_m.values()), D0)
            text = (f"逐市场与官方 /v2/positions 的 total_pnl 相比，{n_markets:,} 个市场里差额超过 {MARKET_THRESHOLD} USDC 的有 "
                    f"{len(market_rows)} 个" + (f"（合计 {_fmt(big_sum)}，原因见逐市场对比）" if market_rows else "")
                    + "，" + (small_text or f"其余市场只有小数位的舍入，合计 {_fmt(small_sum)}")
                    + f"；官方 position_pnl 与官方自己的逐市场合计（{_fmt(off_sum)}）相差 {_fmt(Decimal(ov) - off_sum)}")
        wrong = sum(1 for r in listed if r["status"] == UNEXPLAINED)
        if wrong:
            return False, text + f"。其中 {wrong} 个市场的差额没有解释"
        if abs(resid) > tol_total:
            # 以前这里只要官方截止之后还有交易就放过。现在那种情况算到截止区块再比
            if uncertain > 0 and abs(resid) <= tol_total + uncertain:
                return "unavailable", text + waiting
            return False, text + f"，超过判定标准 {_fmt(tol_total)}，没有找到原因"
        if unchecked:
            return ("unavailable" if any(r["unavailable"] for r in unchecked) else "not_checked",
                    text + "。其中有市场没有核对，原因见逐市场对比")
        if abs(drift(listed)) > tol_total:
            return "unavailable", text + drift_text
        by_method = ""
        if abs(resid) > tol_r and is_rounding:
            by_method = (f"。差额 {_fmt(diff)} 超过按笔数算的取整容差 {_fmt(tol_r)}，但它是取整造成的：按官方算法用链上原始整数复算，"
                         f"扣掉手续费得 {_fmt(redo_net)}，与官方相差 {_fmt(redo_net - Decimal(ov))}，在容差之内（每笔的份额大，均价取整"
                         f"丢掉的零头也大）")
        elif abs(resid) > tol_r:
            if uncertain > 0 and abs(resid) <= uncertain + tol_r:
                return "unavailable", text + waiting
            base, whose = (Decimal(ov), "官方盈亏") if ov else (Decimal(cv), "链上盈亏")
            pct = abs(resid / base) * 100
            size = (f"占{whose}的 {pct:.2f}%，" if pct >= Decimal("0.01") else f"不到{whose}的 0.01%，") + (
                f"是取整容差 {_fmt(tol_r)} 的 {abs(resid) / tol_r:,.1f} 倍" if tol_r else "没有成交，不会有取整偏差")
            no_reason["total"] = (f"成交盈亏与官方相差 {_fmt(diff)}，" + (f"其中 {_fmt(resid)} " if resid != diff else "")
                                  + f"没有找到原因：{size}，在判定标准 {_fmt(tol_total)} 之内")
            return "within", f"{text}。没有找到原因的部分是 {_fmt(resid)}：{size}，在判定标准 {_fmt(tol_total)} 之内"
        if closed_over:
            return "review", text + by_method + "。但 " + closed_text + "：超过上限，待人工复核"
        return True, text + (by_method or f"。定位到市场之后剩下的 {_fmt(resid)} 不超过取整容差 {_fmt(tol_r)}")

    def official_diff(i: dict) -> Decimal:
        """这一行与官方的差额（截止之后还有交易时，是算到截止区块的数减官方）。官方没有这个数时按 0 算。"""
        return Decimal(i["diff"]) if i["official"] is not None and i["diff"] is not None else D0

    def rule_sum(parts: tuple[tuple[str, int], ...], what: str):
        """这一项由别的几项加减得出，两边都是：它与官方的差额就应当等于那几项差额的代数和，多出来的是没有解释的差异。
        官方这一项里含组合投注和做市池，“成交盈亏合计”一行已经把它们减掉了，这里先减成同一个口径。"""
        def rule(cv, ov):
            refs = [(i, s) for k, s in parts for i in items if i["key"] == k]
            names = "、".join(f"“{i['item']}”" for i, _ in refs)
            if any(i["status"] == UNEXPLAINED for i, _ in refs):
                return False, f"它{what}，而{names}里有没解释的差额"
            wait = follow([i for i, _ in refs])
            pools = official["combo"] + official["lp"]
            got = Decimal(cv) - (Decimal(ov) - pools)
            want = sum((s * official_diff(i) for i, s in refs), D0)
            pool_text = (f"官方的这个数里有组合投注 {_fmt(official['combo'])} 和做市池 {_fmt(official['lp'])}，减掉之后再比；"
                         if pools else "")
            off = "" if abs(got - want) <= (round_tol_cut if applied else round_tol) + OFFICIAL_TOL else (
                f"与官方的差额应当等于{names}的差额之和 {_fmt(want)}，实际是 {_fmt(got)}，多出来的 {_fmt(got - want)} 没有找到原因")
            if wait in ("not_checked", "unavailable"):
                return wait, f"它{what}：{names}里有没有核对的差额，见该项" + (f"。另外，{off}" if off else "")
            if off:
                return False, f"{pool_text}它{what}，{off}"
            return wait or True, (f"{pool_text}它{what}：差额 {_fmt(got)} 等于{names}的差额之和 {_fmt(want)}（容差是取整容差加 "
                                  f"{OFFICIAL_TOL}），" + ("那里的差额没有找到原因，这一项也一样" if wait == "within" else
                                                         f"原因见{names}"))
        return rule

    def rule_taker(cv, ov):
        r = next(i for i in items if i["key"] == "rewards")
        cap = official["rewards"] if official["rewards"] is not None else max(Decimal(cv), ledger_rewards_at_cutoff() or D0)
        if Decimal(ov) > cap + OFFICIAL_TOL or Decimal(ov) < -OFFICIAL_TOL:
            return False, (f"官方的 taker_rebate（{_fmt(ov)}）比全部返佣和奖励的合计 wallet_income（{_fmt(cap)}）还多，或者是负数："
                           f"不可能的组合")
        if r["status"] == UNEXPLAINED:
            return False, "“返佣和奖励”一项有没解释的差额"
        if follow([r]):
            return follow([r]), "见“返佣和奖励”一项"
        return True, (f"“返佣和奖励”的合计（官方 wallet_income {_fmt(cap)}）已经核对，这里只是类别不同：链上按付款地址分类（配置 "
                      f"chain.recover.reward_senders），官方的 taker_rebate 是 {_fmt(ov)}")

    def rule_redo(cv, ov):
        return None, (f"与官方 trade_pnl 相差 {_fmt(Decimal(cv) - Decimal(ov))}，超过取整容差 "
                      f"{_fmt(round_tol_cut if applied else round_tol)}；这一行只是按开源子图算法的复算，不参与结论，"
                      f"链上精确值见“扣手续费前的盈亏”一项")

    def rule_biggest(cv, ov):
        n = win_fills_cut if applied else win_fills
        return None, (f"与官方 biggest_win（{_fmt(ov)}）相差 {_fmt(Decimal(cv) - Decimal(ov))}，超过这个市场 {n:,} 笔成交的取整容差 "
                      f"{n:,} × {per_fill} = {_fmt(n * per_fill)}；官方没有公开这个数字的口径，只作参考，不参与结论")

    def rule_leaderboard(cv, ov):
        t = next(i for i in items if i["key"] == "total")
        base = official.get("position_pnl")
        cap = max(uncertain, open_cap)
        if near(ov, base, OFFICIAL_TOL):
            if t["status"] == UNEXPLAINED:
                return False, "排行榜的数字与官方 user-stats 相同，而“成交盈亏合计”一项有没解释的差额"
            if follow([t]):
                return follow([t]), "排行榜的数字与官方 user-stats 的 position_pnl 相同，见“成交盈亏合计”一项"
            pools = official["combo"] + official["lp"]
            return True, ("排行榜的数字与官方 user-stats 的 position_pnl 相同"
                          + (f"，里面有组合投注 {_fmt(official['combo'])} 和做市池 {_fmt(official['lp'])}，“成交盈亏合计”一项已经"
                             f"减去" if pools else "") + "，差额的原因见“成交盈亏合计”一项")
        gap_lb = Decimal(ov) - (Decimal(base) if base is not None else Decimal(cv))
        if cap > 0 and abs(gap_lb) <= cap + OFFICIAL_TOL:
            if t["status"] == UNEXPLAINED:
                return False, "“成交盈亏合计”一项有没解释的差额"
            return follow([t]) or True, (f"排行榜的数字与官方 user-stats 不同步，相差 {_fmt(gap_lb)}：钱包有未结算的持仓，两边的取价"
                                         f"时刻不同，差额不超过持有的 {_fmt(cap)} 份")
        # 排行榜没有给出它的截止区块：与 user-stats 不同步时，没法把链上的数字算到它那个时刻。但官方截止之后的那几笔交易能让
        # 盈亏变多少是有限的：不超过它们的现金和份额的变化之和，再加上没结算的持有份额
        after = [r for r in rows if r["token_id"] and (
            r["block_number"] > cut["block"] if cut.get("block") is not None else (r.get("_ts") or 0) > (cut.get("ts") or 0))] \
            if later else []
        reach = cap + sum((abs(r["usdc"]) + abs(r["shares"]) for r in after), D0)
        if after and abs(gap_lb) <= reach + OFFICIAL_TOL:
            return "not_checked", (f"排行榜的数字与官方 user-stats 不同步，相差 {_fmt(gap_lb)}，它没有给出自己的截止区块，"
                                   f"无法把链上的数字算到同一时刻（{cut_note}）")
        return False, (f"排行榜的 pnl（{_fmt(ov)}）与官方 user-stats 的 position_pnl（{_fmt(base)}）也不相等"
                       + (f"，相差 {_fmt(gap_lb)}，超过未结算的持有份额和截止之后的交易最多能造成的 {_fmt(reach)}" if reach > 0 else "")
                       + "，没有找到原因")

    def rule_holdings(cv, ov):
        diff = Decimal(cv) - Decimal(ov)
        n = max(official["valued_positions"], sum(1 for v in pnl["by_token"].values() if (v["value"] or D0) != 0))
        dust = Decimal("0.0001") * n
        missing = sum((v["held"] for v in pnl["by_token"].values() if v["status"] == "price_missing"), D0)
        waiting = sum((v["held"] for t, v in pnl["by_token"].items() if t in unsettled | moved), D0)
        if abs(diff) <= dust:
            return True, (f"官方持仓的份额只保留 4 位小数（每个持仓最多少记 0.0001 份）：{n} 个有市值的持仓合计相差 "
                          f"{_fmt(diff)}")
        if "OPEN" in stale:
            # 旧快照：读取之后的交易改变了份额，价格也变了（可能已经结算）。一份的价值在 0 和 1 之间，最多差这么多
            since = positions["OPEN"]["at"].replace(tzinfo=timezone.utc).timestamp()
            most = sum((v["held"] for v in pnl["by_token"].values()), D0) + sum(
                (abs(r["shares"]) for r in rows if r["token_id"] and (r.get("_ts") is None or r["_ts"] > since)), D0)
            text = f"与官方持仓的 current_value 合计（{_fmt(ov)}）相差 {_fmt(diff)}；{stale_text}"
            if abs(diff) <= most + dust:
                return "unavailable", text
            return False, (f"{text}。但差额超过持有的份额加上读取之后变动的份额，合计 {_fmt(most)}（一份的估值最多差 1 USDC）："
                           f"快照旧造成不了这么多，没有找到原因")
        if waiting > 0 and abs(diff) <= waiting + open_cap + dust:
            return "unavailable", (f"有 {_fmt(waiting)} 份 " + " 或".join(
                (["Gamma 已经给出结算价、官方持仓却还没有按它更新"] if unsettled else []) + (["在扫描终点之后平了仓"] if moved else []))
                + f"；差额 {_fmt(diff)} 不超过这些份额" + (f"和未结算的持有份额 {_fmt(open_cap)}" if open_cap > 0 else ""))
        if missing > 0 and abs(diff) <= open_cap + dust:
            return "unavailable", (f"有 {_fmt(missing)} 份未结算的持仓取不到市价，链上重建没有给它们估值；差额 {_fmt(diff)} 不超过"
                                   f"未结算的持有份额 {_fmt(open_cap)}")
        if open_cap > 0 and abs(diff) <= open_cap + dust:
            return True, (f"未结算的持仓按取价时刻的市价估值，官方持仓的取价时刻不同；差额 {_fmt(diff)} 不超过未结算的持有份额 "
                          f"{_fmt(open_cap)}")
        if end_ts is not None and any(m["last_event_at"] > end_ts for m in off_m.values()):
            return "not_checked", "官方持仓在扫描终点之后还有变动，那些交易不在这次扫描的范围里"
        return False, (f"与官方持仓的 current_value 合计（{_fmt(ov)}）不相等"
                       + (f"，差额 {_fmt(diff)} 超过未结算的持有份额 {_fmt(open_cap)}（一份的估值最多差 1 USDC）" if open_cap > 0
                          else "") + "，没有找到原因")

    add("trades", "成交笔数", count=True, official_rule=rule_trades,
        note=(f"链上数的是钱包自己的订单成交（OrderFilled 里 maker 是钱包），其中买入 {chain['fills_buy']:,} 条、"
              f"卖出 {chain['fills_sell']:,} 条；官方 API 一栏是 trade_count"))
    add("markets", "市场数", count=True, official_rule=rule_markets, note="官方 API 一栏是 trades")
    add("buy", "买入金额", cats=("buy",), sign=-1)
    add("sell", "卖出金额", cats=("sell",))
    add("redeem", "赎回金额", cats=("redeem",))
    add("split", "拆分金额", cats=("split",), sign=-1)
    add("merge", "合并金额", cats=("merge",))
    add("volume", "成交份额", official_rule=rule_volume("成交份额", "shares"), note="钱包自己的订单成交的份额合计；官方 API 一栏是 volume")
    add("notional", "成交额（不含手续费）", official_rule=rule_volume("成交额", "cash"), note="官方 API 一栏是 volume_usdc")
    add("fees", "手续费", official_rule=rule_fees,
        note="已含在成交金额里，只作展示，不重复扣；官方 API 一栏是 fees_paid（取相反数）")
    add("rewards", "返佣和奖励", cats=("rewards",), official_rule=rule_rewards, note="官方 API 一栏是 wallet_income",
        doubt=misread_rewards())
    see_rewards = "“返佣和奖励”里有多半归类错了的转入，见该项" if misread.get("rewards") else ""
    add("taker_rebate", "其中吃单返佣", official_rule=rule_taker, doubt=see_rewards,
        note="链上重建一栏是“返佣和奖励”里付款地址属于吃单返佣（TAKER_REBATE）的部分；官方 API 一栏是 taker_rebate")
    add("realized", "已实现盈亏", note="FIFO。官方把已结算未赎回并进已实现，没有单独可比的数字")
    add("settled", "已结算未赎回", note="按结算价估值")
    add("unrealized", "未实现盈亏", official_rule=rule_unrealized, note="按取价时刻的市价估值")
    add("total", "成交盈亏合计", official_rule=rule_total, note="扣手续费后；官方 API 一栏是 position_pnl", rounding=True)
    add("trade_pnl", "扣手续费前的盈亏", official_rule=rule_sum((("total", 1), ("fees", 1)), "等于“成交盈亏合计”加“手续费”"),
        note="= 成交盈亏合计 + 手续费；官方 API 一栏是 trade_pnl，个人主页上显示的就是它", rounding=True)
    add("official_method", "按官方算法复算（扣手续费前）", off_key="trade_pnl", official_rule=rule_redo, rounding=True,
        note=("按开源盈亏子图的算法（整数截断的加权均价法）用链上原始整数复算；官方的内部实现没有公开，"
              "与官方剩余的出入无法进一步确认" if chain["official_method"] is not None else
              f"钱包有{'、'.join(CAT_NAME.get(CAT_OF_TYPE.get(t, ''), t) for t in odd_types)}"
              f"（{'、'.join(odd_types)}）：这个算法只覆盖订单成交和结算，没有复算"))
    add("realized_net", "扣手续费后的盈亏",
        official_rule=rule_sum((("total", 1), ("unrealized", -1)), "等于“成交盈亏合计”减“未实现盈亏”"),
        note="= 已实现盈亏 + 已结算未赎回；官方 API 一栏是 realized_pnl", rounding=True)
    add("leaderboard", "排行榜盈亏", official_rule=rule_leaderboard, rounding=True,
        note="链上重建一栏是成交盈亏合计；官方 API 一栏是排行榜（/v2/leaderboard）的 pnl"
             + (f"；排行榜取不到（{leaderboard_err}）" if leaderboard_err else ""))
    add("economic", "含返佣的盈亏",
        official_rule=rule_sum((("total", 1), ("rewards", 1)), "等于“成交盈亏合计”加“返佣和奖励”"),
        note="官方 API 一栏是 economic_pnl", rounding=True, doubt=see_rewards)
    add("biggest_win", "单个市场的最大盈利", official_rule=rule_biggest, rounding=True, fills=(win_fills, win_fills_cut),
        where="这个市场 ", note="链上重建一栏是单个市场盈亏（扣手续费后）的最大值；官方 API 一栏是 biggest_win")
    add("deposits", "充值合计", cats=("deposits",), note="资金进出，不算盈亏")
    add("withdrawals", "提现合计", cats=("withdrawals",), sign=-1, note="资金进出，不算盈亏")
    bal = chk.get("balance_identity", {})
    add("cash", "当前现金余额", cats=tuple(CAT_NAME), extra=("链上 balanceOf", dec(bal.get("cash_balance"))))
    # 现金恒等式：提现 − 充值 + 余额 = 含返佣的盈亏 − 当前持仓市值（只用链上重建自己的数字，互相验算）。
    # 份额转入转出、转换、负持仓都不影响它；只有取不到价格的持仓会：它的成本已经花掉，盈亏里却没有它
    idv, id_ref = chain["identity"], chain["economic"] - chain["holdings"]
    id_text = (f"提现 {_fmt(chain['withdrawals'])} − 充值 {_fmt(chain['deposits'])} + 当前现金余额 {_fmt(chain['cash'])} = "
               f"{_fmt(idv)}；含返佣的盈亏 {_fmt(chain['economic'])} − 当前持仓市值 {_fmt(chain['holdings'])} = {_fmt(id_ref)}")
    lost_cost = pnl["price_missing_cost"]
    if abs(idv - id_ref) <= EXACT:
        id_status, id_text = OK, "现金恒等式成立：" + id_text
    elif pnl["price_missing"] and abs(idv - id_ref + lost_cost) <= 2 * EXACT:
        id_status = EXPLAINED
        id_text += (f"。两边相差 {_fmt(idv - id_ref)}，恰好是 {pnl['price_missing']} 个取不到价格的未结算持仓的成本 {_fmt(lost_cost)}："
                    f"它们没有估值，成本不在盈亏里")
    else:
        id_status, id_text = UNEXPLAINED, "未解释：" + id_text + "，两边不相等"
    items.append({"key": "identity", "item": "现金恒等式：提现 − 充值 + 余额", "chain": idv, "ledger": None,
                  "official": None, "count": False, "page": None, "emb": None,
                  "diff": None if id_status == OK else idv - id_ref, "status": id_status, "reason": id_text})
    add("holdings", "当前持仓市值", official_rule=rule_holdings, note="官方 API 一栏是官方持仓的 current_value 合计")
    for key, name, why in (
            ("win_shares", "已结算未赎回的获胜份额", f"{chain['win_tokens']:,} 个代币，结算价大于 0；按结算价的市值已经计入"
                                                  f"“当前持仓市值”和“已结算未赎回”"),
            ("lose_shares", "仍持有的失败份额", f"{chain['lose_tokens']:,} 个代币，结算价是 0，价值 0（输掉的份额很多人"
                                              f"从不赎回）")):
        items.append({"key": key, "item": name, "chain": chain[key], "ledger": None, "official": None, "count": False,
                      "page": None, "emb": None, "diff": None, "status": NOREF, "reason": why})
    items.sort(key=lambda i: ITEM_ORDER.index(i["key"]))

    # ---- 结论
    unexplained = [i for i in items if i["status"] == UNEXPLAINED] + big_bad
    differing = [i for i in items if i["status"] in DIFFERENT]
    consistent = [i for i in items if i["status"] in (OK, ROUND_OK)]
    ref_items = [i for i in items if i["status"] == REF_ONLY]
    unchecked_items = [i for i in items if i["status"] == NOT_CHECKED]
    unchecked_markets = [m for m in market_rows if m["status"] == NOT_CHECKED]
    n_round = sum(1 for i in items if i["status"] == ROUND_OK)
    n_aged = sum(1 for i in items if i["status"] == PAGE_STALE)
    n_within = sum(1 for i in items if i["status"] == WITHIN)
    emb_failed = emb is not None and bool(emb.get("error"))
    page_any = page is not None or emb_ok
    # 总闸：STEP 4 的成交笔数、累计盈亏两项没有通过时，这里也不能是“通过”
    gates = [chk[k] for k in ("trade_count", "pnl_vs_official") if k in chk]
    gate_bad = [c["title"] for c in gates if c["status"] == "failed"]
    gate_open = [c["title"] for c in gates if c["status"] == "not_checked" and not c.get("known") and (
        c.get("unavailable") or c.get("needs_review"))]
    # 要人看过才能下结论的情况
    review_why = [no_reason[i["key"]] for i in items if i["status"] == WITHIN and i["key"] in no_reason] + (
        [f"成交笔数与官方不同：{tc['why']}"] if tc.get("known") else []) + list(misread.values())
    lag, max_lag = cut.get("lag"), int(rc.get("official_max_lag_seconds", 21600))
    behind = ""                                            # 官方统计停在很久以前（或者停了多久算不出来）：对得上也只说明那时是对的
    if not (stats_err or gap) and cut.get("covered") is not None and cut["covered"] < cut["fills"]:
        if lag is None:
            behind = "官方统计没有覆盖到最近的成交，区块时间取不到，算不出它落后多久"
        elif lag > max_lag:
            behind = (f"官方统计还没有更新到最近的成交，稍后重新执行：它的截止时刻比最后一笔成交（{iso(cut['ts'] + lag)} UTC）早 "
                      f"{lag // 3600} 小时 {lag % 3600 // 60} 分，超过 reconcile.official_max_lag_seconds（{max_lag:,} 秒）")
        if behind:
            review_why.append(behind)
    # 官方少给了哪几个数。整份统计都没有的（取不到、是空的、一笔成交都没有覆盖到）上面已经说了；没有成交过的钱包本来就没有
    absent: dict[str, str] = {}                            # 接口里的字段名 -> 摘要里怎么写
    atp = stats.get("all_time_pnl") or {}
    if atp and not (stats_err or empty or nothing_traded(effects, pnl)):
        absent = {OFFICIAL_FIELDS[i["key"]]: f"{i['item']}（{OFFICIAL_FIELDS[i['key']]}）" for i in items
                  if i["key"] in OFFICIAL_FIELDS and official[i["key"]] is None}
        if "leaderboard" in absent:
            absent["leaderboard"] = "排行榜盈亏（/v2/leaderboard 的 pnl" + (
                f"，取不到：{leaderboard_err}" if leaderboard_err else "" if stats_fresh else "，这次没有联网取") + "）"
        absent.update({k: f"{name}（{k}，按 0 算）" for k, name in (
            ("realized_combo_pnl", "组合投注盈亏"), ("realized_lp_pnl", "做市池盈亏")) if dec(atp.get(k)) is None})
    absent_key = [k for k in absent if k in KEY_OFFICIAL]
    if absent_key:
        review_why.append(f"官方没有给出盈亏的关键数字（{'、'.join(absent_key)}），这几项没有可比的数")
    absent_text = f"官方有 {len(absent)} 项没有给出：{'、'.join(absent.values())}" if absent else ""
    if closed_over:
        review_why.append(closed_text)
    if pos_text:
        review_why.append(pos_text)
    if scan_short:
        review_why.append("扫描终点早于官方统计，重新执行以扫到最新区块")
    elif unchecked_items or unchecked_markets:
        review_why.append(
            f"{len(unchecked_items) + len(unchecked_markets)} 项没有核对（"
            + "、".join([i["item"] for i in unchecked_items][:6] + [str(m["item"]) for m in unchecked_markets][:3]) + "）")
    elif gate_open:
        review_why.append("、".join(gate_open) + "没有核对（见 reconstruction_notes.md 的校验结果）")
    # 没有核对是因为接口给不出数据：退出码按“接口不可用”算。算不到官方截止点时，成交笔数、累计盈亏两项通常已经这样报过，
    # 不重复报
    out: dict[str, Any] = {"page_provided": page_any, "unavailable": bool(
        bal.get("unavailable") or pos_text or behind or absent_key
        or any(i.get("unavailable") for i in items + market_rows)
        or (uncomputable and unchecked_items and not any(c.get("unavailable") for c in gates)))}
    fine = ("没有超出判定标准的差异" if n_within else "没有未解释的差异") + "，链上余额恒等式成立"
    page_good, emb_good = page_pnl_ok and not page_old, emb_pnl_ok and not emb_old
    if stats_err or gap:
        verdict, out["unavailable"] = V_FAIL, True
        head = (f"官方统计取不到（{stats_err}），官方 API 一栏是空的，核对没有完成" if stats_err else
                f"官方统计为空（/v2/user-stats 有应答，但{gap}），核对没有完成")
    elif not identity_ok:
        verdict, head = V_FAIL, "链上余额恒等式没有成立（或没有核对）"
    elif unexplained:
        verdict, head = V_FAIL, f"有 {len(unexplained)} 处差额没有解释"
    elif review_why:
        verdict, head = V_REVIEW, fine + "；但 " + "；".join(
            review_why + ([("、".join(gate_bad) + "没有通过")] if gate_bad else []))
    elif gate_bad:
        verdict, head = V_FAIL, "、".join(gate_bad) + "没有通过（见 reconstruction_notes.md 的校验结果）"
    elif not page_any:
        verdict, head = V_PENDING, fine + "；" + (
            f"页面数据读取失败（{emb.get('error')}），网页数字待人工复核" if emb_failed else "官方网页的数字还没有提供")
    elif not (page_good or emb_good):
        # 网页数字里至少要有盈亏一项与链上重建值对上：只填一个 predictions，或者盈亏只是与官方 API 相同，都不够
        has_pnl = (page is not None and dec(page.get("profit_loss")) is not None) or \
            (emb_ok and dec(emb.get("headlinePnl")) is not None)
        verdict, head = V_PENDING, fine + "；" + (
            (emb_old or page_old) + "。执行时加 --page-fetch 重新读取，或用 --page-values 更新" if emb_old or page_old else (
                "官方网页上的盈亏与链上重建值不相等（见该行），网页数字待人工复核" if has_pnl else
                "官方网页的数字里没有盈亏一项，至少要有盈亏一项与链上重建值相符才算通过"))
    else:
        what = "主页内嵌数据和人工读取的网页数字" if (emb_good and page_good) else (
            "主页内嵌数据" if emb_good else "官方网页的数字")
        verdict, head = V_PASS, f"{fine}，{what}也对上了"
    summary = (f"{verdict}：{head}。" + "".join(f"{t}。" for t in (covers, absent_text) if t) + f"一致 {len(consistent)} 项"
               + (f"（其中 {n_round} 项的差额在已解释的取整偏差之内）" if n_round else "")
               + f"，差异 {len(differing)} 项（未解释 {len([i for i in items if i['status'] == UNEXPLAINED])} 项"
               + (f"，没有找到原因、但在判定标准之内 {n_within} 项" if n_within else "")
               + (f"，网页数字已过期、待重新读取 {n_aged} 项" if n_aged else "") + "）"
               + (f"，仅供参考 {len(ref_items)} 项" if ref_items else "")
               + (f"，没有核对 {len(unchecked_items)} 项" if unchecked_items else "")
               + f"，逐市场差额超过 {MARKET_THRESHOLD} USDC 的 "
               f"{len(market_rows)} 个（未解释 {len(big_bad)} 个"
               + (f"，链上已清仓、官方不符 {len(closed)} 个" if closed else "")
               + (f"，没有核对 {len(unchecked_markets)} 个" if unchecked_markets else "") + "）")
    out.update(verdict=verdict, summary=summary, consistent=len(consistent), differing=len(differing),
               unexplained=len(unexplained), no_reason=n_within, markets_over_threshold=len(market_rows),
               rounding_consistent=n_round,
               reference_only=len(ref_items), not_checked=len(unchecked_items) + len(unchecked_markets),
               closed_market_diffs={"count": len(closed), "abs_sum": _fmt(closed_sum), "over_limit": closed_over},
               official_positions={s: "missing" if s in lost else ("stale" if s in stale else "ok") for s in POS_STATUSES},
               page_embedded=("ok" if emb_ok else ("failed" if emb_failed else "not_read")),
               page_expired=bool(page_old or emb_old),
               official_coverage={"covered": cut.get("covered"), "fills": cut.get("fills"),
                                  "cutoff_utc": iso(cut["ts"]) if cut.get("ts") else None, "lag_seconds": lag},
               official_missing=list(absent))
    _write_csv(Path(d) / "pnl_reconciliation.csv", items, market_rows, page, emb)
    off = next((i["diff"] for i in items if i["key"] == "total" and i["official"] is not None), None)     # 成交盈亏与官方差多少
    rounding = {"per_fill": per_fill, "fills": src["trades"], "tol": round_tol_cut, "notional": src["notional"], "off": off,
                "exact": src["trade_pnl"], "redo": src["official_method"], "official": official.get("trade_pnl"),
                "odd_types": odd_types, "at_cutoff": applied, "located": is_rounding}
    pos_notes = {"lost": lost, "why": pos_why, "text": pos_text, "stale": stale_text, "small": small_text,
                 "covers": "；".join(t for t in (covers, absent_text) if t)}
    (Path(d) / "pnl_reconciliation.md").write_text(
        _markdown(wallet, verdict, summary, items, market_rows, n_markets, page, official, ledger, marks, stats_err,
                  to_block, bal, stats_fresh, emb, chain, rounding, closed_text if closed else "",
                  cut_note if applied else "", gap, pos_notes, _composition(verdict, items, chk, rounding),
                  old_fees(storage, wallet, chain["v1_txs"], ledger)),
        encoding="utf-8")
    return out


def _composition(verdict: str, items: list[dict], chk: dict[str, dict], rounding: dict) -> list[str]:
    """“这个‘通过’由什么组成”：精确成立的、按容差判一致的、只能推断的，分三层写。"""
    good = verdict in (V_PASS, V_PENDING)
    bal, api, pv = (chk.get(k, {}) for k in ("balance_identity", "chain_vs_api", "pnl_vs_official"))
    names = lambda sel: "、".join(it["item"] for it in sel)      # noqa: E731
    L = ["", f"## 这个{'“通过”' if good else '结论'}由什么组成", ""]
    if not good:
        L += [f"结论是“{verdict}”，原因见上面的摘要。下面写的是已经核对成立的部分各靠什么成立。", ""]
    L += ["**1. 精确成立的**（逐项相等，不靠容差；官方给到几位小数就比到几位）：", ""]
    if bal.get("status") == "passed":
        L.append(f"- 链上余额恒等式：区块 {int(bal.get('block') or 0):,} 上，现金净额合计等于 balanceOf，"
                 f"{int(bal.get('tokens_checked') or 0):,} 个代币的份额净额都等于 balanceOfBatch。")
    else:
        L.append(f"- 链上余额恒等式：{bal.get('detail', '没有核对')}")
    clean = not (api.get("api_only") or api.get("mismatch") or api.get("chain_only_nonzero") or api.get("range_unknown"))
    if api.get("both") and clean:
        off, steps = dec(api.get("rounding_cash"), D0), int(api.get("fee_step") or 0)
        same_cash = "现金和每个代币的份额逐笔相等" if not off else (
            f"每个代币的份额相等，现金除合计 {_fmt(off)} 的零头之外相等（接口的小数位数造成的" + (
                f"，其中 {steps:,} 笔旧合约卖出的手续费差一个最小单位，合计 {api.get('fee_step_cash')}" if steps else "") + "）")
        L.append(f"- 逐交易对照：与接口账本两边都有的 {api['both']:,} 笔交易，{same_cash}；接口有、链上没有的 "
                 f"0 笔，链上有、接口漏掉的 0 笔" + "".join(
                     f"（另有 {api[k]:,} 笔{why}，没有对照）" for k, why in (
                         ("before_scan_start", "早于扫描起点"), ("after_api_cutoff", "晚于接口账本的截止时刻"),
                         ("after_scan_end", "晚于扫描终点")) if api.get(k)) + "。")
    else:
        L.append(f"- 逐交易对照{api.get('detail', '没有做')}" if api.get("status") == "not_checked" and not api.get("both")
                 else f"- 逐交易对照：{api.get('detail', '没有做')}")
    same = [it for it in items if it["status"] == OK]
    for label, sel in (("与官方 API 相等的", [it for it in same if it["official"] is not None]),
                       ("算到官方截止区块之后与官方 API 相等的", [it for it in items if it.get("cut_equal")]),
                       ("官方没有可比的数、与接口账本或链上余额相等的",
                        [it for it in same if it["official"] is None and it["key"] != "identity"]),
                       ("链上重建的数字互相验算成立的", [it for it in same if it["key"] == "identity"])):
        if sel:
            L.append(f"- {label} {len(sel)} 项：{names(sel)}。")
    judged = [it for it in items if it["status"] == ROUND_OK]
    L += ["", f"**2. 按容差判一致的** {len(judged)} 项：容差 = 成交笔数 × `reconcile.official_rounding_per_fill`"
              f"（{rounding['per_fill']}）。这个数是按实测偏差定的，官方没有公布过。"]
    if judged:
        L += ["", "| 项目 | 实测差额（链上重建 − 官方） | 容差 |", "|---|---|---|"]
        L += [f"| {it['item']} | {_fmt(it['diff'])} | {it['fills']:,} × {rounding['per_fill']} = {_fmt(it['tol'])} |"
              for it in judged]
    explained = [it for it in items if it["status"] == EXPLAINED and not it.get("cut_equal")]

    def differs_by(it: dict) -> str:
        if it["diff"] and _fmt(it["diff"], it["count"]).strip("-0."):
            return f"（相差 {_fmt(it['diff'], it['count'])}）"
        if it["ledger"] is not None:                      # 与官方相等，差的是接口账本那一边
            return f"（与接口账本相差 {_fmt(Decimal(it['chain']) - Decimal(it['ledger']), it['count'])}）"
        return ""
    if explained:
        L += ["", "另外标“差异（已解释）”的，每一项的理由都有大小限制，见逐项对比："
              + "、".join(it["item"] + differs_by(it) for it in explained) + "。"]
    within = [it for it in items if it["status"] == WITHIN]
    if within:
        L += ["", f"标“{WITHIN}”的 {len(within)} 项（{names(within)}）没有对上：差额超过取整容差，又定位不到原因，要人看过才能下结论。"]
    aged = [it for it in items if it["status"] == PAGE_STALE]
    if aged:
        L += ["", f"标“{PAGE_STALE}”的 {len(aged)} 项（{names(aged)}）不算一致：网页那一栏的数字读得早，重新读取之后才能比。"]
    if pv.get("tolerance"):
        L += ["", f"STEP 4 的“累计盈亏对官方”用的是宽得多的标准（差额不超过 {pv['tolerance']}），它通过不等于这里对上了。"]
    L += ["", "**3. 只能推断、无法进一步确认的**：官方统计的内部实现没有公开，“差额来自官方的均价取整”是推断。"
              + (("这个钱包有 " + "、".join(rounding["odd_types"]) + " 类的交易，没有按开源子图的算法复算，"
                  "上表里的差额全部属于推断。") if rounding["redo"] is None else (
                  f"按开源盈亏子图的算法用链上原始整数复算扣手续费前的盈亏，得 {_fmt(rounding['redo'])}"
                  + (f"，与官方 {_fmt(rounding['official'])} 仍差 "
                     f"{_fmt(Decimal(rounding['redo']) - Decimal(rounding['official']))}，这一部分无法进一步确认。"
                     if rounding["official"] is not None else "；官方没有给出可比的数。")))]
    return L


def _page_cell(it: dict, page: dict | None) -> str:
    if page is None:
        return "未提供"
    return it.get("page") or "—"


def _emb_cell(it: dict, emb: dict | None) -> str:
    """主页内嵌数据一栏：没读过、读取失败（原因）、读到的值，或这一行没有对应的数字。"""
    if emb is None:
        return "未读取"
    if emb.get("error"):
        return f"页面数据读取失败（{emb['error']}）"
    return it.get("emb") or "—"


def _write_csv(path: Path, items: list[dict], market_rows: list[dict], page: dict | None, emb: dict | None) -> None:
    import csv
    with open(path, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["section", "item", "chain", "ledger", "official_api", "official_page", "page_embedded", "diff",
                    "status", "reason"])
        for it in items:
            c = it["count"]
            w.writerow(["item", it["item"], _fmt(it["chain"], c), _fmt(it["ledger"], c), _fmt(it["official"], c),
                        _page_cell(it, page), _emb_cell(it, emb), "—" if it["diff"] is None else _fmt(it["diff"], c),
                        it["status"], it["reason"]])
        for m in market_rows:
            w.writerow(["market", m["item"], _fmt(m["chain"]), _fmt(m["ledger"]), _fmt(m["official"]),
                        "未提供" if page is None else "—", _emb_cell({}, emb), _fmt(m["diff"]), m["status"], m["reason"]])


def _headline(official: dict, chain: dict, emb: dict | None, old_paid: tuple[Decimal, int] | None) -> str:
    """报告最前面的一段：主页上的盈亏是扣手续费前的 trade_pnl，不是净盈利。old_paid：旧合约实付的手续费（见 old_fees）。"""
    emb_ok = emb is not None and not emb.get("error") and emb.get("headlinePnl") is not None
    parts = ["**先看这一条：个人主页上显示的盈亏是扣手续费前的 `trade_pnl`，不是净盈利。**"]
    if emb_ok:
        parts.append(f"这个钱包主页内嵌数据的 headlinePnl 是 {emb['headlinePnl']}"
                     + (f"，官方 API 的 trade_pnl 是 {_fmt(official['trade_pnl'])}"
                        if official.get("trade_pnl") is not None else "") + "。")
    elif official.get("trade_pnl") is not None:
        parts.append(f"这个钱包官方 API 的 trade_pnl 是 {_fmt(official['trade_pnl'])}（主页内嵌数据里叫 headlinePnl）。")
    more, note = old_paid[0] if old_paid else D0, old_fees_text(chain["v1_fills"], old_paid)
    parts.append(f"链上重建：扣手续费前 {_fmt(chain['trade_pnl'] + more)}，手续费 {_fmt(chain['fees'] + more)}{note}，扣手续费后的净盈利 "
                 f"{_fmt(chain['total'])}，再加返佣和奖励是 {_fmt(chain['economic'])}"
                 + (f"（官方 realized_pnl {_fmt(official.get('realized_net'))}、economic_pnl "
                    f"{_fmt(official.get('economic'))}）" if official.get("realized_net") is not None else "") + "。"
                 "拿主页上的数字去对净盈利，会相差一整笔手续费，这不是算错。")
    return "".join(parts)


def _markdown(wallet: str, verdict: str, summary: str, items: list[dict], market_rows: list[dict], n_markets: int,
              page: dict | None, official: dict, ledger: dict | None, marks: dict, stats_err: str | None,
              to_block: int, bal: dict, stats_fresh: bool, emb: dict | None, chain: dict, rounding: dict,
              closed_text: str, cut_note: str, gap: str, pos_notes: dict, composition: list[str],
              old_paid: tuple[Decimal, int] | None) -> str:
    L = ["# 真实盈亏核对", "", _headline(official, chain, emb, old_paid) + (
        f"（{cut_note}：官方的数只算到那里，两边不是同一时刻，逐项对比里按截止区块比。）" if cut_note else ""), "",
         f"- 钱包：`{wallet}`", f"- 结论：**{verdict}**", f"- {summary}",
         f"- 链上重建的终点：区块 {to_block:,}；余额恒等式：{bal.get('detail', '没有核对')}", *composition, "",
         "## 口径", "",
         "- 成交盈亏 = 已实现（FIFO）+ 已结算未赎回（按结算价）+ 未实现（按取价时刻的市价）。这是扣手续费后的数。",
         "- 手续费单列：新合约（V2）上手续费已经含在成交金额里，这里只作展示，不重复扣。"
         "扣手续费前的盈亏 = 成交盈亏 + 手续费。",
         "- 返佣、奖励单列，不并进成交盈亏；“含返佣的盈亏”= 成交盈亏 + 返佣和奖励。",
         "- 充值、提现不算盈亏。",
         "- 官方的几个盈亏口径：`trade_pnl` 扣手续费前；`realized_pnl`、`position_pnl` 扣手续费后；`economic_pnl` "
         "再加返佣和奖励；排行榜的 `pnl` 与 `position_pnl` 相同。个人主页显示的是 `trade_pnl`。",
         "- 链上重建：只凭链上日志算出的数字（见 reconstruction_notes.md）。"]
    if marks:
        L.append("- 未结算持仓的市价：" + "；".join(
            f"`{t[:10]}…` {v[0]}（{v[1]}，{v[2]}）" for t, v in sorted(marks.items())[:20]))
    else:
        L.append("- 未结算持仓的市价：没有未结算的持仓，没有用到市价。")
    L.append("- 接口账本：" + ("官方 Data API 的成交和活动经 fetch、build 得到的账本"
                           + (f"，数据截止 {iso(ledger.get('api_end'))} UTC" if ledger.get("api_end") else "") + "。"
                           if ledger is not None else "数据库里没有这个钱包的全历史接口账本，这一栏是空的。"))
    if stats_err:
        L.append(f"- 官方 API：取不到（{stats_err}）。" + (f"{pos_notes['covers']}。" if pos_notes["covers"] else ""))
    else:
        L.append("- 官方 API：/v2/user-stats（" + ("这次运行时现取" if stats_fresh else "数据库里最近一次取到的")
                 + (f"，统计截止 {iso(official['cutoff_ts'])} UTC、区块 {int(official['cutoff_block']):,}"
                    if official.get("cutoff_block") else "") + (f"；统计是空的：{gap}" if gap else "")
                 + (f"；{pos_notes['covers']}" if pos_notes["covers"] else "")
                 + "）和 /v2/leaderboard（排行榜）；逐市场和持仓市值来自 /v2/positions"
                 + (f"（{official['positions']:,} 行，读取于 {official['positions_at']} UTC）"
                    if official["positions"] else "（没有记录）")
                 + (f"；{pos_notes['text']}" if pos_notes["text"] else "")
                 + (f"；{pos_notes['stale']}" if pos_notes["stale"] else "") + "。")
    if emb is None:
        L.append("- 主页内嵌数据：未读取。用 `pm-data chain-recover <钱包> --page-fetch` 对个人主页发一次 GET，"
                 "读出页面内嵌的统计数字后重新生成本报告。")
    elif emb.get("error"):
        L.append(f"- 主页内嵌数据：页面数据读取失败（{emb['error']}），读取于 {emb.get('read_at_utc', '')}。"
                 "网页数字待人工复核：可以稍后再用 --page-fetch 读一次，或用 --page-values 手工填写。")
    else:
        L.append(f"- 主页内嵌数据（source: page_embedded）：读取于 {emb.get('read_at_utc', '')}，来自个人主页内嵌的 "
                 f"proxyStats：" + "，".join(f"{k}={emb[k]}" for k in EMBEDDED_FIELDS + ("positionsValue",) if k in emb)
                 + "。headlinePnl 对“扣手续费前的盈亏”，trades 对“市场数”，volume 对“成交份额”，largestWin 对"
                   "“单个市场的最大盈利”，takerRebateEarned 对“其中吃单返佣”，positionsValue 对“当前持仓市值”。")
    if page is None:
        L.append("- 官方网页（人工读取）：未提供。用 `pm-data chain-recover <钱包> --page-values profit_loss=…,"
                 "predictions=…,volume=…,positions_value=…` 写入后重新生成本报告。")
    else:
        L.append(f"- 官方网页（人工读取，source: manual）：读取于 {page.get('read_at_utc', '（没有写时间）')}"
                 + (f"；备注：{page['note']}" if page.get("note") else "")
                 + "。网页显示到分：盈亏相差不超过“取整容差 + 0.01”算一致，成交量和持仓市值不超过 0.01；Profit/Loss 与“扣手续费"
                   "前的盈亏”“成交盈亏合计”“含返佣的盈亏”哪一个相等就记在哪一行，Predictions 同理（成交笔数或市场数），"
                   "Volume 同理（成交份额或成交额）。")
    L += ["", "## 逐项对比", "",
          "| 项目 | 链上重建 | 接口账本 | 官方 API | 主页内嵌数据 | 官方网页（人工） | 差额 | 是否一致 | 说明或差异原因 |",
          "|---|---|---|---|---|---|---|---|---|"]
    for it in items:
        c = it["count"]
        L.append(f"| {it['item']} | {_fmt(it['chain'], c)} | {_fmt(it['ledger'], c)} | {_fmt(it['official'], c)} | "
                 f"{_emb_cell(it, emb)} | {_page_cell(it, page)} | {'—' if it['diff'] is None else _fmt(it['diff'], c)} | "
                 f"{it['status']} | {it['reason']} |")
    L += ["", "差额 = 链上重建 − 官方 API；没有官方 API 的数字时是 链上重建 − 接口账本。"
              + (f"{cut_note}：有截止区块的那些行，差额 = 链上算到官方截止区块的数 − 官方 API，那个数写在说明里"
                 f"（“链上重建”一栏仍然是算到扫描终点的数）。" if cut_note else ""),
          "网页上的数字（主页内嵌数据、人工读取）对的是链上重建值，不是官方 API。", "",
          "## 官方数值的取整偏差", "",
          "链上精确值逐笔可查，是确定的；官方的盈亏数值带有均价取整造成的累计偏差"
          + ("。" if rounding["off"] is None else "；两者的差额已经定位到来源和量级。" if abs(rounding["off"]) <= rounding["tol"] else
             f"。这个钱包的成交盈亏与官方相差 {_fmt(rounding['off'])}，超过下面的判定容差"
             + ("，但按官方的算法复算，结果与官方的差额在容差之内：差额是取整造成的，每笔的份额大，丢掉的零头也大。" if rounding["located"] else
                "：不能当成取整造成的，见逐项对比。")),
          f"- 判定容差（配置 `reconcile.official_rounding_per_fill`）：|差额| ≤ 成交笔数 × {rounding['per_fill']} = "
          f"{rounding['fills']:,} × {rounding['per_fill']} = {_fmt(rounding['tol'])}"
          + (f"，约占成交金额 {_fmt(rounding['notional'])} 的百万分之 "
             f"{(rounding['tol'] / rounding['notional'] * 1000000):.1f}" if rounding["notional"] else "")
          + f"。差额在这个范围之内的项目标“{ROUND_OK}”。",
          "- 算法：官方统计的内部实现没有公开。Polymarket 开源的盈亏子图用的是“整数截断的加权均价法”"
          "（每笔价格 = 现金×10⁶÷份额取整；均价 = (旧均价×旧份额 + 价格×份额)÷新份额取整；"
          "平仓盈亏 = 份额×(卖出价或结算价 − 均价)÷10⁶ 取整），每笔成交都会丢掉一点零头，逐笔累计。"]
    if rounding["redo"] is not None:
        L.append(f"- 这个钱包{'（算到官方截止区块）' if rounding.get('at_cutoff') else ''}：链上精确值（扣手续费前）"
                 f"{_fmt(rounding['exact'])}；按上面的算法用链上原始整数复算得 "
                 f"{_fmt(rounding['redo'])}"
                 + (f"；官方 trade_pnl {_fmt(rounding['official'])}。精确值与官方相差 "
                    f"{_fmt(Decimal(rounding['exact']) - Decimal(rounding['official']))}，复算值与官方相差 "
                    f"{_fmt(Decimal(rounding['redo']) - Decimal(rounding['official']))}：复算与官方剩余的出入无法进一步确认。"
                    if rounding["official"] is not None else "。"))
    else:
        L.append(f"- 这个钱包有 {'、'.join(rounding['odd_types'])} 类的交易，上面的算法只覆盖订单成交和结算，没有复算。")
    L += ["", "## 一致项", ""]
    same = [it["item"] for it in items if it["status"] == OK]
    L.append("、".join(same) if same else "没有完全相等的项目。")
    close = [it["item"] for it in items if it["status"] == ROUND_OK]
    if close:
        L += ["", f"{ROUND_OK}：" + "、".join(close) + "。"]
    noref = [it["item"] for it in items if it["status"] == NOREF]
    if noref:
        L += ["", "没有参考值可比的：" + "、".join(noref) + "。"]
    ref_only = [it["item"] for it in items if it["status"] == REF_ONLY]
    if ref_only:
        L += ["", f"{REF_ONLY}：" + "、".join(ref_only) + "。"]
    unchecked = [it["item"] for it in items if it["status"] == NOT_CHECKED]
    if unchecked:
        L += ["", f"{NOT_CHECKED}（算不到同一时刻，或者官方的数据取不到，原因见逐项对比）：" + "、".join(unchecked) + "。"]
    L += ["", "## 差异项", ""]
    diff = [it for it in items if it["status"] in DIFFERENT]
    if not diff:
        L.append("没有差异项。")
    for it in diff:
        L.append(f"- **{it['item']}**（{it['status']}）：链上重建 {_fmt(it['chain'], it['count'])}，接口账本 "
                 f"{_fmt(it['ledger'], it['count'])}，官方 API {_fmt(it['official'], it['count'])}，主页内嵌数据 "
                 f"{_emb_cell(it, emb)}，官方网页（人工）{_page_cell(it, page)}。{it['reason']}")
    L += ["", "## 逐市场对比", "",
          f"链上重建的每个市场盈亏 对 官方 /v2/positions 的 total_pnl，共 {n_markets:,} 个市场。"]
    if pos_notes["text"] or pos_notes["stale"]:
        L += ["", f"{NOT_CHECKED if pos_notes['text'] else '注意'}：{pos_notes['text'] or pos_notes['stale']}。"]
    if len(pos_notes["lost"]) == len(POS_STATUSES):
        pass                                              # 一半都没有取到：没有可以列的
    elif not market_rows:
        L.append(("官方记录齐全的市场里，" if pos_notes["lost"] else "" if pos_notes["small"] else "全部一致：")
                 + f"没有差额超过 {MARKET_THRESHOLD} USDC 的市场。")
    else:
        L += ["", f"差额超过 {MARKET_THRESHOLD} USDC 的市场 {len(market_rows)} 个"
              + ("（下表列出差额最大的 200 个，全部在 pnl_reconciliation.csv 里）：" if len(market_rows) > 200 else "："), "",
              "| 市场 | 链上重建 | 官方 | 差额 | 是否一致 | 原因 |", "|---|---|---|---|---|---|"]
        for m in market_rows[:200]:
            L.append(f"| {m['item']} | {_fmt(m['chain'])} | {_fmt(m['official'])} | {_fmt(m['diff'])} | {m['status']} | "
                     f"{m['reason']} |")
        if closed_text:
            L += ["", f"“{CLOSED_DIFF}”不自动算已解释：{closed_text}。合计或个数超过上限时，结论降为“{V_REVIEW}”。"]
    if pos_notes["small"]:
        L += ["", pos_notes["small"] + ("（原因见“成交盈亏合计”一项）。" if rounding["located"] else "。")]
    return "\n".join(L) + "\n"

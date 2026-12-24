"""SYNTHETIC TEST FIXTURE — 不是 Polymarket 的真实数据。

一个放在内存里的迷你交易所：登记一个钱包的事件，然后像官方 Data API v2、Gamma 和 Polygon JSON-RPC
那样应答（含它们的默认参数陷阱），供离线测试用 httpx.MockTransport 调用。
"""

from __future__ import annotations

import json
from collections import defaultdict
from decimal import Decimal
from urllib.parse import parse_qs, urlparse

import httpx

WALLET = "0x" + "a1" * 20
OTHER = "0x" + "b2" * 20
EXCHANGE_V2 = "0xe111180000d2663c0091e4f400237545b87b996b"
EXCHANGE_V1 = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"
CTF = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045"
PUSD = "0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb"
USDC_E = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
T_ERC20 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
T_SINGLE = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
T_FILL_V1 = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"
T_FILL_V2 = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
T0 = 1_780_000_000          # 2026-05-28：在 V2 合约分界之后
NOW = T0 + 200 * 86400
BLOCK0 = 90_000_000


def cid(n: int) -> str:
    return "0x" + f"{n:064x}"


def tok(n: int) -> str:
    return str(10 ** 70 + n)


def D(x) -> Decimal:
    return Decimal(str(x))


def _pad(addr: str) -> str:
    return "0x" + "0" * 24 + addr[2:]


def _u(n: int) -> str:
    return f"{n:064x}"


class FakeExchange:
    def __init__(self, wallet: str = WALLET):
        self.wallet = wallet
        self.markets: dict[str, dict] = {}
        self.activity: list[dict] = []        # 接口可见的活动行
        self.trades: list[dict] = []          # 接口可见的成交行（含 _taker 标记）
        self.chain: dict[str, dict] = {}      # tx -> {block, ts, cash, shares{token:Δ}, fills[...], cp}
        self.calls: list[tuple[str, dict]] = []
        self.rpc_calls: list[tuple[str, list]] = []
        self.fail_plan: dict[str, list[int]] = defaultdict(list)   # 路径 -> 第几次请求返回 500
        self.positions_heavy: tuple[int, int] | None = None        # (起始偏移, 每页上限)：更深、更大的页返回 503
        self.hits: dict[str, int] = defaultdict(int)
        self.rpc_fail_hosts: set[str] = set()
        self.official_overrides: dict[str, Decimal] = {}
        self.stats_trade_count: int | None = None
        self._n = 0

    # ------------------------------------------------------------------ 登记
    def market(self, n: int, slug: str, closed: bool = True, prices=("1", "0"), **kw) -> str:
        c = cid(n)
        self.markets[c] = {"id": str(1000 + n), "conditionId": c, "slug": slug, "question": slug,
                           "closed": closed, "active": True, "outcomes": json.dumps(["Up", "Down"]),
                           "outcomePrices": json.dumps(list(prices)),
                           "clobTokenIds": json.dumps([tok(n * 10), tok(n * 10 + 1)]),
                           "closedTime": "2026-06-01 00:10:00+00", "endDate": "2026-06-01T00:05:00Z",
                           "negRisk": False, "feesEnabled": True, "feeType": "crypto_fees_v2",
                           "makerRebatesFeeShareBps": 10000, "version": "v1",
                           "events": [{"id": str(500 + n), "slug": slug}], **kw}
        return c

    def tokens(self, c: str) -> list[str]:
        return json.loads(self.markets[c]["clobTokenIds"])

    def _tx(self) -> str:
        self._n += 1
        return "0x" + f"{self._n:064x}"

    def block(self, ts: int) -> int:
        return BLOCK0 + (ts - T0) // 2

    def _chain(self, tx: str, ts: int, cash: Decimal = D(0), shares: dict | None = None, fill: dict | None = None,
               cp: str | None = None) -> None:
        rec = self.chain.setdefault(tx, {"block": self.block(ts), "ts": ts, "cash": D(0), "shares": defaultdict(D),
                                         "fills": [], "cp": cp or EXCHANGE_V2})
        rec["cash"] += cash
        for t, q in (shares or {}).items():
            rec["shares"][t] = rec["shares"].get(t, D(0)) + q
        if fill:
            rec["fills"].append(fill)

    def _act(self, ts: int, typ: str, tx: str, **kw) -> dict:
        row = {"proxy_wallet": self.wallet, "timestamp": ts, "condition_id": "", "type": typ, "size": 0.0,
               "usdc_size": 0.0, "transaction_hash": tx, "price": 0.0, "token_id": "", "side": "",
               "outcome_index": 999, "title": "", "slug": "", "event_slug": "", "outcome": ""}
        row.update(kw)
        self.activity.append(row)
        return row

    def deposit(self, ts: int, amount, api_amount=None) -> str:
        tx = self._tx()
        a = D(amount)
        self._act(ts, "DEPOSIT", tx, size=float(api_amount if api_amount is not None else a),
                  usdc_size=float(api_amount if api_amount is not None else a))
        self._chain(tx, ts, cash=a, cp=OTHER)
        return tx

    def withdraw(self, ts: int, amount) -> str:
        tx = self._tx()
        self._act(ts, "WITHDRAWAL", tx, size=float(amount), usdc_size=float(amount))
        self._chain(tx, ts, cash=-D(amount), cp=OTHER)
        return tx

    def reward(self, ts: int, amount, typ: str = "TAKER_REBATE") -> str:
        tx = self._tx()
        self._act(ts, typ, tx, size=float(amount), usdc_size=float(amount))
        self._chain(tx, ts, cash=D(amount), cp=OTHER)
        return tx

    def trade(self, ts: int, c: str, outcome: int, side: str, size, price, usdc=None, role: str = "taker",
              gross_size=None, tx: str | None = None, in_api: bool = True, exchange: str = EXCHANGE_V2,
              chain_cash=None) -> str:
        """一笔成交。usdc：activity 的 usdc_size（默认 size×price，可加上手续费）；gross_size：旧合约吃单买入时
        activity 的 size（扣手续费之前）；in_api=False：只在链上有（接口空洞）；chain_cash：链上实际现金。"""
        tx = tx or self._tx()
        token = self.tokens(c)[outcome]
        size, price = D(size), D(price)
        usdc = D(usdc) if usdc is not None else size * price
        m = self.markets[c]
        meta = {"condition_id": c, "token_id": token, "side": side, "price": float(price), "slug": m["slug"],
                "event_slug": m["slug"], "title": m["slug"], "outcome": ["Up", "Down"][outcome],
                "outcome_index": outcome}
        if in_api:
            self._act(ts, "TRADE", tx, size=float(D(gross_size) if gross_size is not None else size),
                      usdc_size=float(usdc), **meta)
            self.trades.append({"proxy_wallet": self.wallet, "timestamp": ts, "size": float(size),
                                "transaction_hash": tx, "_taker": role == "taker", **meta})
        cash = D(chain_cash) if chain_cash is not None else usdc
        sign = 1 if side == "BUY" else -1
        gross = D(gross_size) if gross_size is not None else size
        fill = {"maker": self.wallet, "taker": exchange if role == "taker" else OTHER, "side": side,
                "token": token, "shares": gross, "cash": gross * price, "exchange": exchange,
                "v1": exchange == EXCHANGE_V1}
        self._chain(tx, ts, cash=-sign * cash, shares={token: sign * size}, fill=fill)
        return tx

    def split(self, ts: int, c: str, size, in_api: bool = True) -> str:
        tx = self._tx()
        if in_api:
            self._act(ts, "SPLIT", tx, condition_id=c, size=float(size), usdc_size=float(size),
                      slug=self.markets[c]["slug"])
        self._chain(tx, ts, cash=-D(size), shares={t: D(size) for t in self.tokens(c)})
        return tx

    def merge(self, ts: int, c: str, size) -> str:
        tx = self._tx()
        self._act(ts, "MERGE", tx, condition_id=c, size=float(size), usdc_size=float(size),
                  slug=self.markets[c]["slug"])
        self._chain(tx, ts, cash=D(size), shares={t: -D(size) for t in self.tokens(c)})
        return tx

    def redeem(self, ts: int, c: str, outcome: int, size, usdc, with_token: bool = True, burn_other=0,
               tx: str | None = None) -> str:
        """一行赎回。with_token=False：接口的 token_id 为空（只有 outcome_index），另一侧被同时烧掉 burn_other 份。"""
        tx = tx or self._tx()
        toks = self.tokens(c)
        self._act(ts, "REDEEM", tx, condition_id=c, size=float(size), usdc_size=float(usdc),
                  token_id=toks[outcome] if with_token else "", outcome_index=outcome,
                  slug=self.markets[c]["slug"])
        shares = {toks[outcome]: -D(size)}
        if burn_other:
            shares[toks[1 - outcome]] = -D(burn_other)
        self._chain(tx, ts, cash=D(usdc), shares=shares)
        return tx

    def token_transfer_in(self, ts: int, c: str, outcome: int, size) -> str:
        """只在链上有的份额转入（ERC-1155），接口没有任何记录。"""
        tx = self._tx()
        self._chain(tx, ts, shares={self.tokens(c)[outcome]: D(size)})
        return tx

    def conversion(self, ts: int, event_cid: str, event_slug: str, legs: dict, cash=0) -> str:
        """多结果市场的转换：接口的行 token_id 为空、usdc_size 为 0、condition_id 是整个事件的编号。
        legs：{代币: 份额净变动}；cash：返还给钱包的现金。"""
        tx = self._tx()
        self._act(ts, "CONVERSION", tx, condition_id=event_cid, event_slug=event_slug, size=0.0, usdc_size=0.0)
        self._chain(tx, ts, cash=D(cash), shares={t: D(q) for t, q in legs.items()})
        return tx

    def hidden_transfer(self, ts: int, amount) -> str:
        """只在链上有、接口没有列出的直接转账。"""
        tx = self._tx()
        self._chain(tx, ts, cash=D(amount), cp=OTHER)
        return tx

    # ------------------------------------------------------------------ 官方口径（独立于被测代码的简单算法）
    def official_positions(self) -> list[dict]:
        acc: dict[str, dict] = {}

        def a(token: str, c: str) -> dict:
            return acc.setdefault(token, {"cid": c, "bought": D(0), "cost": D(0), "proceeds": D(0), "net": D(0)})

        for r in sorted(self.activity, key=lambda r: r["timestamp"]):
            c, typ = r["condition_id"], r["type"]
            if typ == "TRADE":
                t = next((x for x in self.trades if x["transaction_hash"] == r["transaction_hash"]
                          and x["token_id"] == r["token_id"]), r)
                x = a(r["token_id"], c)
                if r["side"] == "BUY":
                    x["bought"] += D(t["size"]); x["net"] += D(t["size"]); x["cost"] += D(r["usdc_size"])
                else:
                    x["net"] -= D(t["size"]); x["proceeds"] += D(r["usdc_size"])
            elif typ in ("SPLIT", "MERGE"):
                for token in self.tokens(c):
                    x = a(token, c)
                    half = D(r["size"]) / 2
                    if typ == "SPLIT":
                        x["bought"] += D(r["size"]); x["net"] += D(r["size"]); x["cost"] += half
                    else:
                        x["net"] -= D(r["size"]); x["proceeds"] += half
            elif typ == "REDEEM":
                toks = self.tokens(c)
                token = r["token_id"] or toks[r["outcome_index"]]
                x = a(token, c)
                x["net"] -= D(r["size"]); x["proceeds"] += D(r["usdc_size"])
                if not r["token_id"]:
                    a(toks[1 - r["outcome_index"]], c)["net"] = D(0)
        last: dict[str, int] = {}
        for r in self.activity:
            for token in ([r["token_id"]] if r["token_id"] else
                          (self.tokens(r["condition_id"]) if r["condition_id"] in self.markets else [])):
                last[token] = max(last.get(token, 0), r["timestamp"])
        rows = []
        for token, x in acc.items():
            m = self.markets[x["cid"]]
            toks = self.tokens(x["cid"])
            final = D(json.loads(m["outcomePrices"])[toks.index(token)]) if m["closed"] else D("0.5")
            net = max(x["net"], D(0))
            pnl = x["proceeds"] + net * final - x["cost"]
            pnl = self.official_overrides.get(token, pnl)
            status = "CLOSED" if net == 0 else ("REDEEMABLE" if m["closed"] else "OPEN")
            rows.append({"proxy_wallet": self.wallet, "token_id": token, "condition_id": x["cid"],
                         "current_size": float(net), "total_size": float(x["bought"]), "avg_price": 0.5,
                         "entry_cost_usdc": 0.0, "entry_fees_usdc": 0.0, "total_cost_usdc": float(x["cost"]),
                         "current_price": float(final), "current_value": float(net * final),
                         "realized_pnl": float(pnl), "unrealized_pnl": 0.0, "total_pnl": float(pnl),
                         "status": status, "redeemable": status == "REDEEMABLE", "mergeable": False,
                         "negative_risk": False, "metadata": {"module": "v1_ctf"}, "slug": m["slug"],
                         "event_slug": m["slug"], "event_id": m["events"][0]["id"], "title": m["slug"],
                         "outcome": ["Up", "Down"][toks.index(token)], "outcome_index": toks.index(token),
                         "opposite_token_id": toks[1 - toks.index(token)], "end_date": "2026-06-01",
                         "first_entry_at": T0, "last_event_at": last.get(token, T0)})
        return rows

    def user_stats(self) -> dict:
        pos = self.official_positions()
        fills = [r for r in self.activity if r["type"] == "TRADE"]
        income = sum(D(r["usdc_size"]) for r in self.activity if r["type"].endswith("REBATE"))
        pnl = sum(D(p["total_pnl"]) for p in pos)
        n = self.stats_trade_count if self.stats_trade_count is not None else len(fills)
        return {"proxy_wallet": self.wallet, "trades": len({p["condition_id"] for p in pos}), "join_date": T0,
                "all_time_pnl": {"timestamp": NOW, "source_block": self.block(NOW), "position_pnl": float(pnl),
                                 "economic_pnl": float(pnl + income), "wallet_income": float(income),
                                 "realized_combo_pnl": 0.0, "realized_lp_pnl": 0.0, "fees_paid": 0.0,
                                 "trade_count": n}}

    # ------------------------------------------------------------------ HTTP
    def handler(self, request: httpx.Request) -> httpx.Response:
        url = urlparse(str(request.url))
        if request.method == "POST":
            return self._rpc(url.hostname or "", json.loads(request.content))
        q = {k: v if len(v) > 1 else v[0] for k, v in parse_qs(url.query).items()}
        self.calls.append((url.path, q))
        self.hits[url.path] += 1
        if self.hits[url.path] in self.fail_plan.get(url.path, []):
            return httpx.Response(500, json={"error": "boom"})
        if url.path == "/v2/activity":
            return self._feed(self._activity_rows(q), q, bool(q.get("sort_direction") == "ASC"))
        if url.path == "/v2/trades":
            return self._feed(self._trade_rows(q), q, False)
        if url.path == "/v2/positions":
            want_closed = q.get("status") == "CLOSED"
            rows = [p for p in self.official_positions() if (p["status"] == "CLOSED") == want_closed]
            rows.sort(key=lambda p: -p["total_pnl"])
            if self.positions_heavy is not None:      # 真实接口：每页行数越多查询越久，超过服务端超时就返回 503
                cur = q.get("cursor")                  # 游标里带着每页行数，带游标时 limit 参数不起作用
                off, limit = (int(x) for x in cur.split(":")) if cur else (0, int(q.get("limit") or 100))
                if off >= self.positions_heavy[0] and limit > self.positions_heavy[1]:
                    return httpx.Response(503, text="upstream request timeout")
            return self._paged(rows, q)
        if url.path == "/v2/user-stats":
            return httpx.Response(200, json={"data": self.user_stats() if q.get("user") == self.wallet else None})
        if url.path == "/v2/user-pnl":
            fills = sorted(r["timestamp"] for r in self.activity if r["type"] == "TRADE")
            pts = [{"timestamp": d, "source_block": self.block(d), "trade_count": sum(1 for t in fills if t <= d),
                    "realized_market_pnl": 0.0} for d in range(T0 - T0 % 86400, NOW, 86400 * 20)]
            return httpx.Response(200, json={"data": {"points": pts}})
        if url.path == "/v2/status":
            return httpx.Response(200, json={"data": {"ok": True}})
        if url.path == "/markets":
            return self._markets(q)
        if url.path in ("/book", "/last-trade-price", "/time"):
            return httpx.Response(404, json={"error": "no orderbook"})
        return httpx.Response(404, json={"error": "not found"})

    def _window(self, rows: list[dict], q: dict) -> list[dict]:
        start = int(q.get("start") or 0)
        end = int(q.get("end") or 0)
        if start == 0:
            start = NOW - 3 * 365 * 86400          # 缺省或为 0：只返回最近三年
        if end == 0:
            end = NOW + 86400
        return [r for r in rows if start <= r["timestamp"] <= end]

    def _activity_rows(self, q: dict) -> list[dict]:
        types = set(str(q["type"]).split(",")) if q.get("type") else None
        rows = [r for r in self.activity if (types is None and r["type"] != "TIP") or (types and r["type"] in types)]
        if str(q.get("exclude_deposits_withdrawals", "true")).lower() != "false":
            rows = [r for r in rows if r["type"] not in ("DEPOSIT", "WITHDRAWAL")]
        return self._window(rows, q)

    def _trade_rows(self, q: dict) -> list[dict]:
        rows = self.trades
        if str(q.get("taker_only", "true")).lower() != "false":
            rows = [r for r in rows if r["_taker"]]
        floor = D(q.get("filter_amount") or 0)
        if floor == 0:
            floor = D("0.01")                      # 默认 0.01，传 0 也一样
        rows = [r for r in rows if D(r["size"]) >= floor]
        if q.get("user"):
            rows = self._window(rows, q)
        return [{k: v for k, v in r.items() if k != "_taker"} for r in rows]

    def _feed(self, rows: list[dict], q: dict, asc: bool) -> httpx.Response:
        order = sorted(range(len(rows)), key=lambda i: (rows[i]["timestamp"], i), reverse=not asc)
        return self._paged([rows[i] for i in order], q)

    @staticmethod
    def _paged(rows: list[dict], q: dict) -> httpx.Response:
        cur = q.get("cursor")
        if cur:
            off, limit = (int(x) for x in cur.split(":"))
        else:
            off, limit = 0, int(q.get("limit") or 100)
        page = rows[off:off + limit]
        more = off + limit < len(rows)
        return httpx.Response(200, json={"data": page, "pagination": {
            "limit": limit, "offset": 0, "has_more": more, "next_cursor": f"{off + limit}:{limit}" if more else None}})

    def _markets(self, q: dict) -> httpx.Response:
        ids = q.get("condition_ids")
        limit = int(q.get("limit") or 20)
        closed = str(q.get("closed", "false")).lower() == "true"
        if q.get("slug"):
            rows = [m for m in self.markets.values() if m["slug"] == q["slug"]]
        elif ids is None:
            rows = list(self.markets.values())
        else:
            ids = ids if isinstance(ids, list) else [ids]      # 逗号拼成的一个值找不到任何市场
            rows = [self.markets[i] for i in ids if i in self.markets]
        rows = [m for m in rows if bool(m["closed"]) == closed]
        return httpx.Response(200, json=rows[:limit])

    # ------------------------------------------------------------------ JSON-RPC
    def _receipt(self, tx: str) -> dict | None:
        rec = self.chain.get(tx)
        if rec is None:
            return None
        blk, logs, li = hex(rec["block"]), [], 0

        def log(address: str, topics: list[str], data: str) -> None:
            nonlocal li
            logs.append({"address": address, "topics": topics, "data": "0x" + data, "blockNumber": blk,
                         "blockTimestamp": hex(rec["ts"]), "transactionHash": tx, "logIndex": hex(li)})
            li += 1

        cash = rec["cash"]
        if cash:
            amt = int(abs(cash) * 10 ** 6)
            frm, to = (rec["cp"], self.wallet) if cash > 0 else (self.wallet, rec["cp"])
            log(PUSD, [T_ERC20, _pad(frm), _pad(to)], _u(amt))
        for token, q in rec["shares"].items():
            if q:
                frm, to = (CTF, self.wallet) if q > 0 else (self.wallet, CTF)
                log(CTF, [T_SINGLE, _pad(EXCHANGE_V2), _pad(frm), _pad(to)],
                    _u(int(token)) + _u(int(abs(q) * 10 ** 6)))
        for f in rec["fills"]:
            buy = f["side"] == "BUY"
            maker_asset, taker_asset = (0, int(f["token"])) if buy else (int(f["token"]), 0)
            maker_amt, taker_amt = (f["cash"], f["shares"]) if buy else (f["shares"], f["cash"])
            head = [T_FILL_V1 if f["v1"] else T_FILL_V2, "0x" + "0" * 63 + "9", _pad(f["maker"]), _pad(f["taker"])]
            amounts = _u(int(maker_amt * 10 ** 6)) + _u(int(taker_amt * 10 ** 6))
            if f["v1"]:      # V1：makerAssetId, takerAssetId, makerAmountFilled, takerAmountFilled, fee
                log(f["exchange"], head, _u(maker_asset) + _u(taker_asset) + amounts + _u(0))
            else:            # V2：side, tokenId, makerAmountFilled, takerAmountFilled, fee, builder, metadata
                log(f["exchange"], head, _u(0 if buy else 1) + _u(int(f["token"])) + amounts + _u(0) + _u(0) + _u(0))
        return {"transactionHash": tx, "blockNumber": blk, "gasUsed": hex(210000),
                "effectiveGasPrice": hex(30 * 10 ** 9), "status": "0x1", "logs": logs}

    def _rpc(self, host: str, body: dict) -> httpx.Response:
        method, params = body["method"], body.get("params") or []
        self.rpc_calls.append((method, params))
        if host in self.rpc_fail_hosts:
            return httpx.Response(403, json={"error": "archive requests need a token"})
        result = None
        if method == "eth_chainId":
            result = hex(137)
        elif method == "eth_blockNumber":
            result = hex(self.block(NOW))
        elif method == "eth_getBlockByNumber":
            n = int(params[0], 16)
            result = {"number": params[0], "timestamp": hex(T0 + (n - BLOCK0) * 2)}
        elif method == "eth_getTransactionReceipt":
            result = self._receipt(params[0])
        elif method == "eth_call":
            token, block = params[0]["to"].lower(), int(params[1], 16)
            bal = sum((r["cash"] for r in self.chain.values() if r["block"] <= block), D(0)) if token == PUSD else D(0)
            result = "0x" + _u(int(bal * 10 ** 6))
        elif method == "eth_getLogs":
            f = params[0]
            lo, hi = int(f["fromBlock"], 16), int(f["toBlock"], 16)
            addr, topics = f["address"].lower(), f["topics"]
            result = []
            for tx, rec in self.chain.items():
                if not (lo <= rec["block"] <= hi):
                    continue
                for lg in self._receipt(tx)["logs"]:
                    if lg["address"].lower() != addr or lg["topics"][0] != topics[0]:
                        continue
                    if all(t is None or (i < len(lg["topics"]) and lg["topics"][i] == t)
                           for i, t in enumerate(topics)):
                        result.append(lg)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body.get("id", 1), "result": result})

"""Polygon 链上只读访问（JSON-RPC）：交易回执、转账解码、历史余额、OrderFilled 日志。

移植自 polymarket_data_crypto 的 chain.py，新增取回执、解码转账和查历史余额；日志查询改了两点：
每次最多 100 个区块；只按日志的 `maker` 字段过滤钱包（连 `taker` 字段一起查会把对手方的日志也算进来）。

- 只允许发送白名单里的只读方法（eth_call 只用来查余额）。
- 多个节点依次尝试：403、429、5xx、超时或空结果都换下一个节点重试。
  空结果不等于“链上不存在”：只有所有节点都明确返回空，才算不存在；有节点报错则记为“节点失败”。
- 不用日志里的 `fee` 字段当实付手续费：旧合约上它是退还之前的数。实付金额一律由回执的净转账得出。
"""

from __future__ import annotations

import hashlib
import json
import re
from decimal import Decimal
from typing import Any
from urllib.parse import urlparse

from pm_data.clean import D0, dec, q6
from pm_data.config import Config
from pm_data.http import ApiClient, HttpError
from pm_data.log import get_logger, log_event, redact
from pm_data.storage import Storage, utcnow_naive

log = get_logger("chain")

READ_METHODS = {"eth_chainId", "eth_blockNumber", "eth_getLogs", "eth_getBlockByNumber",
                "eth_getTransactionReceipt", "eth_call", "eth_getCode", "eth_getTransactionCount"}
SCALE = Decimal(10) ** 6            # USDC.e、pUSD、原生 USDC 和份额都是 6 位小数
BALANCE_OF = "0x70a08231"
BALANCE_OF_BATCH = "0x4e1273f4"     # balanceOfBatch(address[],uint256[])
ZERO_ADDR = "0x" + "0" * 40
DELEGATED = "0xef0100"              # EIP-7702：个人钱包借用一份合约代码，它的代码就是这个开头加合约地址，共 23 字节


class RpcError(Exception):
    pass


class NodeFailure(RpcError):
    """所有节点都没给出可用的回答（报错、限流或超时）。不等于链上不存在。
    detail：报错的原文。异常文本会截短，要判断节点说的是哪一种错误时看这个。"""

    def __init__(self, msg: str = "", detail: str | None = None):
        super().__init__(msg)
        self.detail = msg if detail is None else detail


class BalanceUnavailable(NodeFailure):
    """balanceOf 什么都没返回（0x 或空）：合约在那个区块还不存在，或节点答不出来。查不到，不等于余额为 0。"""


def _addr(topic: str) -> str:
    return "0x" + topic[-40:].lower()


def _words(data_hex: str) -> list[int]:
    h = data_hex[2:] if data_hex.startswith("0x") else data_hex
    return [int(h[i:i + 64], 16) for i in range(0, len(h) - len(h) % 64, 64)]


def _hex_int(v: Any) -> int | None:
    if v is None:
        return None
    if isinstance(v, int):
        return v
    try:
        return int(str(v), 16)
    except ValueError:
        return None


def pad_topic(address: str) -> str:
    """地址左侧补零到 32 字节（日志 topic 里的地址写法）。"""
    return "0x" + "0" * 24 + address.lower().replace("0x", "")


def host_of(url: str) -> str:
    return urlparse(url).hostname or "rpc"


def _error_text(err: Any) -> str:
    """JSON-RPC 的 error 对象写成一行，code、message、data 都留：有的节点把真正的原因写在 data 里。"""
    return redact(err if isinstance(err, str) else json.dumps(err, default=str, ensure_ascii=False))


def _http_error_text(exc: HttpError) -> str:
    """HTTP 错误的说明。4xx 的应答体里常有原因（drpc 用 HTTP 400 加 error 对象说“区块范围超限”），一并写上。"""
    body = (exc.body or "").strip()
    if exc.status_code is None or not 400 <= exc.status_code < 500 or not body or body.startswith("<"):
        return str(exc)
    try:
        doc = json.loads(body)
    except ValueError:
        doc = body
    return f"{exc}: {_error_text(doc.get('error', doc) if isinstance(doc, dict) else doc)}"


def decode_transfers(receipt: dict, cfg: Config) -> tuple[list[dict], list[dict]]:
    """回执 -> (ERC-20 转账, ERC-1155 转账)。只解码配置里列出的现金代币和份额合约。"""
    t = cfg.get("chain.topics") or {}
    cash = {cfg.contract(n): n for n in cfg.get("chain.transfer_cash_tokens", [])}
    share = {cfg.contract(n): n for n in cfg.get("chain.share_contracts", [])}
    erc20, erc1155 = [], []
    for lg in receipt.get("logs") or []:
        topics = [str(x).lower() for x in lg.get("topics") or []]
        if not topics:
            continue
        addr = str(lg.get("address") or "").lower()
        li = _hex_int(lg.get("logIndex")) or 0
        blk = _hex_int(lg.get("blockNumber"))
        tx = str(lg.get("transactionHash") or receipt.get("transactionHash") or "").lower()
        if topics[0] == t["erc20_transfer"] and addr in cash and len(topics) >= 3:
            w = _words(lg.get("data") or "0x")
            erc20.append({"tx_hash": tx, "log_index": li, "block_number": blk, "token": cash[addr],
                          "from_addr": _addr(topics[1]), "to_addr": _addr(topics[2]),
                          "amount": Decimal(w[0] if w else 0) / SCALE})
        elif topics[0] == t["erc1155_single"] and addr in share and len(topics) >= 4:
            w = _words(lg.get("data") or "0x")
            if len(w) >= 2:
                erc1155.append({"tx_hash": tx, "log_index": li, "sub_index": 0, "block_number": blk,
                                "contract": share[addr], "operator": _addr(topics[1]),
                                "from_addr": _addr(topics[2]), "to_addr": _addr(topics[3]),
                                "token_id": str(w[0]), "amount": Decimal(w[1]) / SCALE})
        elif topics[0] == t["erc1155_batch"] and addr in share and len(topics) >= 4:
            w = _words(lg.get("data") or "0x")
            if len(w) >= 2:
                ids_off, vals_off = w[0] // 32, w[1] // 32
                n = w[ids_off] if ids_off < len(w) else 0
                ids = w[ids_off + 1: ids_off + 1 + n]
                vals = w[vals_off + 1: vals_off + 1 + n]
                for j, (i_, v_) in enumerate(zip(ids, vals)):
                    erc1155.append({"tx_hash": tx, "log_index": li, "sub_index": j, "block_number": blk,
                                    "contract": share[addr], "operator": _addr(topics[1]),
                                    "from_addr": _addr(topics[2]), "to_addr": _addr(topics[3]),
                                    "token_id": str(i_), "amount": Decimal(v_) / SCALE})
    return erc20, erc1155


V2_FILL_TOPIC = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"


def decode_order_filled(lg: dict, v2_topic: str = V2_FILL_TOPIC) -> dict | None:
    """OrderFilled：topics = [topic0, orderHash, maker, taker]，data 的布局新旧合约不同：
    - V1：makerAssetId, takerAssetId, makerAmountFilled, takerAmountFilled, fee（资产编号 0 表示现金）
    - V2 / ExchangeV3：side（0 买 1 卖）, tokenId, makerAmountFilled, takerAmountFilled, fee, builder, metadata
    统一成 maker 一侧的方向、代币、份额和现金。`fee` 原样给出，实付金额不靠它算（旧合约上是退还之前的数；
    V2 上是 maker 这一侧实付的手续费，以现金计，买入时在 cash 之外另付，卖出时从 cash 里扣）。"""
    topics = [str(x).lower() for x in lg.get("topics") or []]
    if len(topics) < 4:
        return None
    w = _words(lg.get("data") or "0x")
    if len(w) < 4:
        return None
    if topics[0] == v2_topic.lower():
        buy, token = w[0] == 0, str(w[1])
    else:
        buy = w[0] == 0
        token = str(w[1] if buy else w[0])
    maker_amt, taker_amt = Decimal(w[2]) / SCALE, Decimal(w[3]) / SCALE
    v2 = topics[0] == v2_topic.lower()
    return {"order_hash": topics[1], "maker": _addr(topics[2]), "taker": _addr(topics[3]),
            "side": "BUY" if buy else "SELL", "token": token,
            "shares": taker_amt if buy else maker_amt, "cash": maker_amt if buy else taker_amt,
            "fee": Decimal(w[4]) / SCALE if len(w) > 4 else None, "v2": v2,
            "tx_hash": str(lg.get("transactionHash") or "").lower(), "log_index": _hex_int(lg.get("logIndex")),
            "block_number": _hex_int(lg.get("blockNumber")), "block_ts": _hex_int(lg.get("blockTimestamp")),
            "exchange": str(lg.get("address") or "").lower()}


# 结算类事件 -> (做了什么, 市场编号在哪, 数量是 data 的第几个字)。市场编号：("topic", n) 是第 n 个主题，("data", n) 是 data 的第 n 个字。
# 拆分、合并的数量是一侧的份额，赎回的是付出的现金。第一个主题参数是当事人：钱包自己，或者替它办的适配器合约
SETTLEMENT_EVENTS = {
    "ctf_position_split": ("split", ("topic", 3), 2), "ctf_positions_merge": ("merge", ("topic", 3), 2),
    "ctf_payout_redemption": ("redeem", ("data", 0), 2),
    "nr_position_split": ("split", ("topic", 2), 0), "nr_positions_merge": ("merge", ("topic", 2), 0),
    "nr_payout_redemption": ("redeem", ("topic", 2), 1),
    "positions_merged": ("merge", ("topic", 2), 0), "positions_redeemed": ("redeem", ("topic", 2), 1)}


def settlement_events(receipt: dict, cfg: Config) -> list[dict]:
    """回执里的拆分、合并、赎回事件，按日志先后：{"what": split / merge / redeem, "condition_id", "user", "amount"}。经过适配器的，
    同一件事会有两条：Conditional Tokens 的一条（当事人是适配器）和适配器自己的一条（当事人是钱包）。"""
    topics = cfg.get("chain.topics") or {}
    names = {str(topics[n]).lower(): n for n in SETTLEMENT_EVENTS if topics.get(n)}
    out = []
    for lg in receipt.get("logs") or []:
        tps = [str(x).lower() for x in lg.get("topics") or []]
        if not tps or tps[0] not in names:
            continue
        what, (where, n), at = SETTLEMENT_EVENTS[names[tps[0]]]
        words = _words(lg.get("data") or "0x")
        if len(tps) <= max(1, n if where == "topic" else 1) or len(words) <= max(at, n if where == "data" else 0):
            continue
        cid = tps[n] if where == "topic" else f"0x{words[n]:064x}"
        out.append({"what": what, "condition_id": cid, "user": _addr(tps[1]), "amount": Decimal(words[at]) / SCALE,
                    "log_index": _hex_int(lg.get("logIndex")) or 0, "name": names[tps[0]]})
    return out


def is_receipt(answer) -> bool:
    """节点答的是不是一张回执。有的中转服务把“限流”之类的话当成结果返回；明确说没有这笔交易的，答的是 null。"""
    return isinstance(answer, dict) and isinstance(answer.get("logs"), list)


def cash_flows(receipt: dict, cfg: Config) -> list[dict]:
    """一笔交易里钱从谁到谁：每项有 from_addr、to_addr，和 payer（钱真正来自谁）、payee（最后给了谁）。

    直接转账的 payer、payee 就是两头。经过 pUSD 合约的折成一项：充值是“付款人把 USDC.e 转给 pUSD 合约，紧接着 pUSD 由零地址铸给
    收款人”，提现是“付款人把 pUSD 交还给合约，紧接着 USDC.e 从合约存钱的地方付给收款人”，两步金额相同才算；自己换给自己的不算。
    这样的一项中间可能还隔着中转合约，再顺着往前找付款人、往后找收款人。中转合约一笔里可能服务几个人，分不清是谁的就停在它那里，不猜。
    只与一个人往来的：要有一笔同额的，还没有抵给别的收款人。与几个人往来的：最近的一笔就是同额的，而且再之前的都已经结清。
    到了零地址和配置里的合约也停，钱在那里换了性质。"""
    pusd = cfg.contract("pusd")
    known = {str(v).lower() for v in (cfg.get("chain.contracts") or {}).values()} | {ZERO_ADDR}
    moves = sorted((t for t in decode_transfers(receipt, cfg)[0] if t["from_addr"] != t["to_addr"] and t["amount"]),
                   key=lambda t: t["log_index"])
    flows, i = [], 0
    while i < len(moves):
        t, after = moves[i], moves[i + 1] if i + 1 < len(moves) else None
        minted = after and t["token"] != "pusd" and after["token"] == "pusd" and after["from_addr"] == ZERO_ADDR
        redeemed = after and t["token"] == "pusd" and after["token"] != "pusd" and after["from_addr"] != pusd
        if t["to_addr"] == pusd and (minted or redeemed) and after["amount"] == t["amount"]:
            if t["from_addr"] != after["to_addr"]:
                flows.append({"from_addr": t["from_addr"], "to_addr": after["to_addr"], "amount": t["amount"], "via_pusd": True})
            i += 2
            continue
        flows.append({"from_addr": t["from_addr"], "to_addr": t["to_addr"], "amount": t["amount"], "via_pusd": False})
        i += 1

    def end(at: int, far: str, near: str, step: int) -> str:
        """从第 at 项的 far 那一头接着找：往前（step=-1）是谁付给它的，往后（step=1）是它又付给了谁。"""
        while flows[at][far] not in known:
            here, amount = flows[at][far], flows[at]["amount"]
            rest = [k for k in range(at + step, -1 if step < 0 else len(flows), step) if here in (flows[k][near], flows[k][far])]
            same = [k for k in rest if flows[k][near] == here and flows[k]["amount"] == amount]
            if not same:
                break
            if len({flows[k][far] for k in rest if flows[k][near] == here}) == 1:
                used = [k for k in rest[:rest.index(same[-1])] if flows[k][far] == here and flows[k]["amount"] == amount]
                clear = len(used) < len(same)
            else:
                clear = rest[0] == same[0] and not sum(flows[k]["amount"] * (1 if flows[k][near] == here else -1) for k in rest[1:])
            if not clear:
                break
            at = same[0]
        return flows[at][far]

    for i, f in enumerate(flows):
        f["payer"] = end(i, "from_addr", "to_addr", -1) if f["via_pusd"] else f["from_addr"]
        f["payee"] = end(i, "to_addr", "from_addr", 1) if f["via_pusd"] else f["to_addr"]
    return flows


def wallet_net(receipt: dict, wallet: str, cfg: Config) -> dict:
    """一笔交易对本钱包的净影响：现金净额（三种现金代币合计，以及只算 USDC.e+pUSD 的合计）、
    每个代币的份额净额、对手方、是否含 OrderFilled、是否经过 Router。"""
    wallet = wallet.lower()
    erc20, erc1155 = decode_transfers(receipt, cfg)
    core = set(cfg.get("chain.cash_tokens", []))
    cash_all, cash_core = D0, D0
    cash_in, cash_out = D0, D0
    counter: dict[str, Decimal] = {}
    for tr in erc20:
        if tr["to_addr"] == wallet and tr["from_addr"] != wallet:
            cash_all += tr["amount"]
            cash_in += tr["amount"]
            if tr["token"] in core:
                cash_core += tr["amount"]
            counter[tr["from_addr"]] = counter.get(tr["from_addr"], D0) + tr["amount"]
        elif tr["from_addr"] == wallet and tr["to_addr"] != wallet:
            cash_all -= tr["amount"]
            cash_out += tr["amount"]
            if tr["token"] in core:
                cash_core -= tr["amount"]
            counter[tr["to_addr"]] = counter.get(tr["to_addr"], D0) - tr["amount"]
    shares: dict[str, Decimal] = {}
    for tr in erc1155:
        if tr["to_addr"] == wallet and tr["from_addr"] != wallet:
            shares[tr["token_id"]] = shares.get(tr["token_id"], D0) + tr["amount"]
        elif tr["from_addr"] == wallet and tr["to_addr"] != wallet:
            shares[tr["token_id"]] = shares.get(tr["token_id"], D0) - tr["amount"]
    topics = cfg.get("chain.topics") or {}
    of = {topics.get("order_filled_v1"), topics.get("order_filled_v2")}
    router = cfg.contract("router")
    fills, has_router = [], False
    for lg in receipt.get("logs") or []:
        tps = [str(x).lower() for x in lg.get("topics") or []]
        if str(lg.get("address") or "").lower() == router or any(router[2:] in x for x in tps[1:]):
            has_router = True
        if tps and tps[0] in of:
            d = decode_order_filled(lg, str(topics.get("order_filled_v2") or V2_FILL_TOPIC))
            if d and wallet in (d["maker"], d["taker"]):
                fills.append(d)
    return {"cash": q6(cash_all), "cash_core": q6(cash_core), "cash_in": q6(cash_in), "cash_out": q6(cash_out),
            "shares": {k: q6(v) for k, v in shares.items() if v != 0}, "counterparties": counter,
            "order_fills": fills, "router": has_router,
            "block_number": _hex_int(receipt.get("blockNumber")),
            "gas_used": _hex_int(receipt.get("gasUsed")),
            "gas_price": _hex_int(receipt.get("effectiveGasPrice"))}


class ChainCollector:
    def __init__(self, cfg: Config, client: ApiClient, storage: Storage | None = None):
        self.cfg, self.client, self.storage = cfg, client, storage
        self.urls = cfg.rpc_urls()
        self.history_urls = cfg.history_call_urls()
        self.node_failures = 0
        self.requests = 0
        self._block_ts: dict[int, int] = {}

    # ------------------------------------------------------------------ JSON-RPC
    def rpc(self, method: str, params: list, urls: list[str] | None = None, strict_empty: bool = False,
            rate_group: str = "rpc", timeout: float | None = None) -> Any:
        """依次问各个节点。返回第一个非空结果；全部明确返回空时返回 None；
        没有非空结果且有节点出错时抛出 NodeFailure。strict_empty：前面的节点出过错时，后面节点返回的空列表
        也不算数（备用节点可能只支持近期区块，它的“没有日志”不可信）。"""
        if method not in READ_METHODS:
            raise RpcError(f"RPC 方法 {method} 不在只读白名单里")
        urls = urls or self.urls
        errors, empties = [], 0
        for url in urls:
            self.requests += 1
            try:
                res = self.client.request("POST", url, json_body={"jsonrpc": "2.0", "id": 1, "method": method,
                                                                  "params": params},
                                          rate_group=rate_group, source="rpc", endpoint=method, max_retries=1,
                                          timeout=timeout, archive=False)
            except HttpError as exc:
                errors.append(f"{host_of(url)}: {_http_error_text(exc)}")
                continue
            body = res.payload if isinstance(res.payload, dict) else {}
            if body.get("error"):
                errors.append(f"{host_of(url)}: {_error_text(body['error'])}")
                continue
            if "result" not in body:                       # 既没有结果也没有报错：不是“明确返回空”
                errors.append(f"{host_of(url)}: 应答里既没有 result 也没有 error")
                continue
            result = body.get("result")
            if result is None:
                empties += 1
                continue
            if strict_empty and errors and result == []:
                continue
            return result
        if errors:
            self.node_failures += 1
            raise NodeFailure("; ".join(e[:200] for e in errors)[:400], "; ".join(errors))
        return None

    def block_number(self) -> int:
        return int(self.rpc("eth_blockNumber", []), 16)

    def chain_id(self) -> int:
        return int(self.rpc("eth_chainId", []), 16)

    def block_timestamp(self, number: int) -> int | None:
        """区块时间。先看内存和库里存过的（表 chain_block_times），都没有才取区块头，取到的存进库里。"""
        number = int(number)
        if number not in self._block_ts:
            self._load_block_times([number])
        if number not in self._block_ts:
            blk = self.rpc("eth_getBlockByNumber", [hex(number), False])
            if not blk:
                return None
            self.remember_block_times({number: int(blk["timestamp"], 16)})
        return self._block_ts[number]

    def _load_block_times(self, numbers: list[int]) -> None:
        if self.storage is None:
            return
        want = [int(n) for n in numbers if int(n) not in self._block_ts]
        for i in range(0, len(want), 5000):
            part = want[i:i + 5000]
            for blk, ts in self.storage.rows(
                    f"SELECT block_number, ts FROM chain_block_times WHERE block_number IN ({','.join('?' * len(part))})",
                    part):
                self._block_ts[int(blk)] = int(ts)

    def remember_block_times(self, times: dict[int, int]) -> None:
        """把从别处得到的区块时间（区块头、区块浏览器的 timeStamp）记下来并存进库里，以后不用再取。"""
        new = {int(b): int(t) for b, t in times.items() if t is not None and int(b) not in self._block_ts}
        if not new:
            return
        self._block_ts.update(new)
        if self.storage is not None:
            now = utcnow_naive()
            self.storage.insert_rows("chain_block_times", [{"block_number": b, "ts": t, "fetched_at_utc": now}
                                                           for b, t in new.items()],
                                     ignore_existing=True, key=("block_number",))

    def block_timestamps(self, numbers: list[int]) -> tuple[dict[int, int | None], int]:
        """一批区块的时间。返回 ({区块: 时间}, 这次向节点取了多少个区块头)。"""
        numbers = sorted({int(n) for n in numbers})
        self._load_block_times(numbers)
        fetched = 0
        out: dict[int, int | None] = {}
        for n in numbers:
            if n not in self._block_ts:
                fetched += 1
            out[n] = self.block_timestamp(n)
        return out, fetched

    # ------------------------------------------------------------------ 地址是什么
    def stored_address_facts(self, address: str) -> dict[str, Any] | None:
        """以前问到过、存在本地的；没有就是 None，不问节点。"""
        if self.storage is None:
            return None
        rows = self.storage.rows("SELECT code_bytes, delegated, sent FROM chain_address_facts WHERE address = ?", [address.lower()])
        return dict(zip(("code_bytes", "delegated", "sent"), rows[0])) if rows else None

    def address_facts(self, address: str) -> dict[str, Any]:
        """一个地址在链上是什么：{"code_bytes": 合约代码几个字节（0 是没有代码）, "delegated": 是不是 EIP-7702 委托（个人钱包借用一份
        合约代码）, "sent": 自己发出过几笔交易（合约不查，为 None）}。问到的存在本地，以后不再问。节点答不出来、或答的不是
        十六进制数（有的中转服务把“限流”两个字当成结果返回），抛 NodeFailure。"""
        address = address.lower()
        have = self.stored_address_facts(address)
        if have:
            return have
        code = self.rpc("eth_getCode", [address, "latest"])
        if not isinstance(code, str) or not re.fullmatch(r"0x(0|([0-9a-fA-F]{2})*)", code):
            raise NodeFailure(f"节点没有给出 {address} 的代码")
        size = (len(code) - 2) // 2
        delegated = size == 23 and code.lower().startswith(DELEGATED)
        sent = None
        if not size or delegated:
            sent = self.rpc("eth_getTransactionCount", [address, "latest"])
            if not isinstance(sent, str) or not re.fullmatch(r"0x[0-9a-fA-F]+", sent):
                raise NodeFailure(f"节点没有给出 {address} 发出的交易数")
            sent = int(sent, 16)
        facts = {"code_bytes": size, "delegated": delegated, "sent": sent}
        if self.storage is not None:
            self.storage.insert_rows("chain_address_facts", [{"address": address, **facts, "fetched_at_utc": utcnow_naive()}],
                                     ignore_existing=True, key=("address",))
        return facts

    # ------------------------------------------------------------------ 回执
    def stored_receipt(self, tx_hash: str) -> dict | None:
        """存在本地的回执；没有就是 None，不问节点。"""
        if self.storage is None:
            return None
        rows = self.storage.rows("SELECT receipt_json FROM raw_rpc_receipts WHERE tx_hash = ?", [tx_hash.lower()])
        rec = json.loads(rows[0][0]) if rows else None
        return rec if is_receipt(rec) else None             # 1.0.0 会把不是回执的回答也存下来

    def receipt(self, tx_hash: str, use_cache: bool = True, wallet: str | None = None) -> dict | None:
        """取一笔交易的回执（先查本地已存的）。None 表示所有节点都明确返回空。节点失败抛 NodeFailure。
        wallet 给出时，解码出的转账只把涉及这个钱包的行存进 chain_erc20_transfers、chain_erc1155_transfers
        （一个回执里绝大多数转账是别人之间的）。"""
        tx_hash = tx_hash.lower()
        have = self.stored_receipt(tx_hash) if use_cache else None
        if have:
            return have
        rec, used = None, None
        errors = []
        for url in self.urls:
            try:
                rec = self.rpc("eth_getTransactionReceipt", [tx_hash], urls=[url])
            except NodeFailure as exc:
                errors.append(str(exc))
                continue
            if rec is not None and not is_receipt(rec):
                errors.append(f"{host_of(url)} 答的不是回执")
                rec = None
            if rec:
                used = url
                break
        if not rec:
            if errors:
                self.node_failures += 1
                raise NodeFailure("; ".join(errors)[:400])
            return None
        self._store_receipt(tx_hash, rec, used, wallet)
        return rec

    def _store_receipt(self, tx_hash: str, rec: dict, url: str | None, wallet: str | None = None) -> None:
        if self.storage is None:
            return
        text = json.dumps(rec, sort_keys=True)
        blk = _hex_int(rec.get("blockNumber"))
        ts = None
        for lg in rec.get("logs") or []:
            ts = _hex_int(lg.get("blockTimestamp"))
            if ts is not None:
                break
        erc20, erc1155 = decode_transfers(rec, self.cfg)
        if wallet:
            w = wallet.lower()
            erc20 = [t for t in erc20 if w in (t["from_addr"], t["to_addr"])]
            erc1155 = [t for t in erc1155 if w in (t["from_addr"], t["to_addr"])]
        with self.storage.lock:                # 一个事务：回执存下之后不会再解码，中间被杀不能只存一半
            if self.stored_receipt(tx_hash) is None:        # 存着一份不是回执的：先删掉，不然新取的写不进去
                self.storage.execute("DELETE FROM raw_rpc_receipts WHERE tx_hash = ?", [tx_hash])
            self.storage.execute("BEGIN TRANSACTION")
            try:
                self.storage.insert_rows("raw_rpc_receipts", [{
                    "tx_hash": tx_hash, "block_number": blk, "block_ts": ts, "gas_used": _hex_int(rec.get("gasUsed")),
                    "effective_gas_price": _hex_int(rec.get("effectiveGasPrice")),
                    "receipt_sha256": hashlib.sha256(text.encode()).hexdigest(), "receipt_json": text,
                    "rpc_host": host_of(url) if url else None, "fetched_at_utc": utcnow_naive()}],
                    ignore_existing=True, key=("tx_hash",))
                self.storage.insert_rows("chain_erc20_transfers", erc20, ignore_existing=True,
                                         key=("tx_hash", "log_index"))
                self.storage.insert_rows("chain_erc1155_transfers", erc1155, ignore_existing=True,
                                         key=("tx_hash", "log_index", "sub_index"))
                self.storage.execute("COMMIT")
            except BaseException:
                self.storage.execute("ROLLBACK")
                raise

    def receipt_block(self, tx_hash: str) -> tuple[int | None, int | None]:
        """(区块号, 区块时间)。"""
        rec = self.receipt(tx_hash)
        if not rec:
            return None, None
        blk = _hex_int(rec.get("blockNumber"))
        ts = None
        for lg in rec.get("logs") or []:
            ts = _hex_int(lg.get("blockTimestamp"))
            if ts is not None:
                break
        if ts is None and blk is not None:
            ts = self.block_timestamp(blk)
        return blk, ts

    # ------------------------------------------------------------------ 历史余额
    def token_balance_at(self, token_address: str, wallet: str, block: int, strict: bool = False,
                         urls: list[str] | None = None) -> Decimal:
        """某个区块末尾的余额。节点什么都没返回（0x 或空）时：默认按 0 算；strict=True 时抛 BalanceUnavailable——要拿余额当证据时，
        “查不到”不能当成 0。urls：只问这几个节点。"""
        data = BALANCE_OF + "0" * 24 + wallet.lower().replace("0x", "")
        res = self.rpc("eth_call", [{"to": token_address, "data": data}, hex(int(block))], urls=urls or self.history_urls)
        if res in (None, "0x", ""):
            if strict:
                raise BalanceUnavailable(f"balanceOf 在区块 {int(block):,} 上什么都没返回（合约当时还不存在，或节点答不出来）")
            return D0
        return Decimal(int(res, 16)) / SCALE

    def erc1155_balances_at(self, contract: str, wallet: str, token_ids: list[str], block: int,
                            batch: int = 200) -> dict[str, Decimal]:
        """balanceOfBatch：一个钱包在某个区块末尾持有的若干代币的份额。每次最多 batch 个；节点拒绝时把这一批
        减半重试（有的节点限制 eth_call 的数据长度），减到 1 个仍失败才抛 NodeFailure。"""
        out: dict[str, Decimal] = {}
        ids = [str(t) for t in token_ids]
        who = "0" * 24 + wallet.lower().replace("0x", "")
        i, size = 0, max(1, int(batch))
        while i < len(ids):
            chunk = ids[i:i + size]
            n = len(chunk)
            data = (BALANCE_OF_BATCH + f"{64:064x}" + f"{64 + 32 * (n + 1):064x}" + f"{n:064x}" + who * n
                    + f"{n:064x}" + "".join(f"{int(t):064x}" for t in chunk))
            try:
                res = self.rpc("eth_call", [{"to": contract, "data": data}, hex(int(block))], urls=self.history_urls)
                w = _words(res or "0x")
                if len(w) < 2 + n or w[1] != n:
                    raise NodeFailure(f"balanceOfBatch 返回的长度不对（要 {n} 个）")
            except NodeFailure:
                if size == 1:
                    raise
                size = max(1, size // 2)
                continue
            for t, v in zip(chunk, w[2:2 + n]):
                out[t] = Decimal(v) / SCALE
            i += n
        return out

    def cash_balance_at(self, wallet: str, block: int) -> Decimal:
        """交易用的两种币（USDC.e + pUSD）在某个区块末尾的余额之和。不加原生 USDC。有一种查不到就抛 NodeFailure。"""
        total = D0
        for name in self.cfg.get("chain.cash_tokens", []):
            total += self._cash_token_at(name, wallet, block)
        return q6(total)

    def _cash_token_at(self, name: str, wallet: str, block: int) -> Decimal:
        """一种币的余额。节点答 0x 时分两种情形：合约那时可能还没有部署的，就是 0；已经在用了的，是这个节点答不出来，逐个节点再问，
        都答不出来就是查不到，不能当成 0（既会报出找不到原因的差额，也会把漏掉的一笔盖住）。"""
        token = self.cfg.contract(name)
        try:
            return self.token_balance_at(token, wallet, block, strict=True)
        except BalanceUnavailable:
            if not self._in_use(name, block):
                return D0
        for url in self.history_urls:
            try:
                return self.token_balance_at(token, wallet, block, strict=True, urls=[url])
            except NodeFailure:
                continue
        raise BalanceUnavailable(f"{name} 的 balanceOf 在区块 {int(block):,} 上什么都没返回，节点答不出来，不等于 0")

    def _in_use(self, name: str, block: int) -> bool:
        """到这个区块为止，这种币是不是一定已经在用了：库里存过不晚于它的一笔这种币的转账，或者一笔交易的回执（pUSD 是换用新合约时
        才有的，只看那之后的交易）。没有这样的证据时，合约可能还没有部署。"""
        since = self.cfg.ts("fees.v2_cutover") if name == "pusd" else 0
        first = None if self.storage is None else self.storage.one(
            "SELECT MIN(block_number) FROM (SELECT block_number FROM chain_erc20_transfers WHERE token = ? UNION ALL "
            "SELECT block_number FROM raw_rpc_receipts WHERE COALESCE(block_ts, 0) >= ?)", [name, since])
        return first is not None and first <= int(block)

    # ------------------------------------------------------------------ 日志
    def get_logs(self, address: str, topics: list, from_block: int, to_block: int) -> list[dict]:
        """eth_getLogs，按配置的上限（100 块）切片。"""
        step = int(self.cfg.get("chain.getlogs_max_blocks", 100))
        out: list[dict] = []
        lo = int(from_block)
        while lo <= to_block:
            hi = min(int(to_block), lo + step - 1)
            res = self.rpc("eth_getLogs", [{"address": address, "topics": topics, "fromBlock": hex(lo),
                                            "toBlock": hex(hi)}], strict_empty=True)
            if res is None:                                # 没有日志时应当是空列表；null 说明节点没有答出来
                raise NodeFailure(f"eth_getLogs 没有返回列表（区块 {lo:,}–{hi:,}）")
            out.extend(res)
            lo = hi + 1
        return out

    def maker_fills(self, exchange: str, topic0: str, wallet: str, from_block: int, to_block: int) -> list[dict]:
        """某个交易所合约上，日志 `maker` 字段等于本钱包的 OrderFilled（挂单和吃单都在这个字段里出现）。"""
        logs = self.get_logs(self.cfg.contract(exchange), [topic0, None, pad_topic(wallet)], from_block, to_block)
        v2 = str(self.cfg.get("chain.topics.order_filled_v2") or V2_FILL_TOPIC)
        return [d for d in (decode_order_filled(lg, v2) for lg in logs) if d]

    def any_transfers(self, wallet: str, from_block: int, to_block: int) -> list[dict]:
        """区块范围内进出本钱包的现金代币转账（现金余额核对二分到最后时，用来找出造成差额的交易）。"""
        t0 = self.cfg.get("chain.topics.erc20_transfer")
        out: list[dict] = []
        for name in self.cfg.get("chain.cash_tokens", []):
            addr = self.cfg.contract(name)
            for topics in ([t0, pad_topic(wallet)], [t0, None, pad_topic(wallet)]):
                for lg in self.get_logs(addr, topics, from_block, to_block):
                    tps = [str(x).lower() for x in lg.get("topics") or []]
                    w = _words(lg.get("data") or "0x")
                    out.append({"tx_hash": str(lg.get("transactionHash")).lower(), "token": name,
                                "block_number": _hex_int(lg.get("blockNumber")),
                                "block_ts": _hex_int(lg.get("blockTimestamp")),
                                "log_index": _hex_int(lg.get("logIndex")),
                                "from_addr": _addr(tps[1]), "to_addr": _addr(tps[2]),
                                "amount": Decimal(w[0] if w else 0) / SCALE})
        seen, uniq = set(), []
        for r in sorted(out, key=lambda r: (r["block_number"] or 0, r["log_index"] or 0)):
            k = (r["tx_hash"], r["log_index"])
            if k not in seen:
                seen.add(k)
                uniq.append(r)
        return uniq


def role_from_fill(fill: dict, wallet: str, exchanges: set[str]) -> str:
    """V1、V2、ExchangeV3 同一规则：日志里 maker 等于本钱包时，如果 taker 字段是交易所合约，本钱包是吃单方；
    否则是挂单方。"""
    if fill["maker"] == wallet.lower():
        return "taker" if fill["taker"] in exchanges else "maker"
    return "unknown"


def fill_side(fill: dict) -> tuple[str, str, Decimal, Decimal]:
    """maker 一侧的 (方向, 代币, 日志份额, 日志现金)。"""
    return fill["side"], fill["token"], fill["shares"], fill["cash"]

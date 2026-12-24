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
                "eth_getTransactionReceipt", "eth_call"}
SCALE = Decimal(10) ** 6            # USDC.e、pUSD、原生 USDC 和份额都是 6 位小数
BALANCE_OF = "0x70a08231"
ZERO_ADDR = "0x" + "0" * 40


class RpcError(Exception):
    pass


class NodeFailure(RpcError):
    """所有节点都没给出可用的回答（报错、限流或超时）。不等于链上不存在。"""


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
    统一成 maker 一侧的方向、代币、份额和现金。`fee` 不使用（旧合约上是退还之前的数）。"""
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
    return {"order_hash": topics[1], "maker": _addr(topics[2]), "taker": _addr(topics[3]),
            "side": "BUY" if buy else "SELL", "token": token,
            "shares": taker_amt if buy else maker_amt, "cash": maker_amt if buy else taker_amt,
            "tx_hash": str(lg.get("transactionHash") or "").lower(), "log_index": _hex_int(lg.get("logIndex")),
            "block_number": _hex_int(lg.get("blockNumber")), "block_ts": _hex_int(lg.get("blockTimestamp")),
            "exchange": str(lg.get("address") or "").lower()}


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
    def rpc(self, method: str, params: list, urls: list[str] | None = None, strict_empty: bool = False) -> Any:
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
                                          rate_group="rpc", source="rpc", endpoint=method, max_retries=1,
                                          archive=False)
            except HttpError as exc:
                errors.append(f"{host_of(url)}: {exc}")
                continue
            body = res.payload if isinstance(res.payload, dict) else {}
            if body.get("error"):
                errors.append(f"{host_of(url)}: {redact(json.dumps(body['error'], default=str))[:160]}")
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
            raise NodeFailure("; ".join(errors)[:400])
        return None

    def block_number(self) -> int:
        return int(self.rpc("eth_blockNumber", []), 16)

    def chain_id(self) -> int:
        return int(self.rpc("eth_chainId", []), 16)

    def block_timestamp(self, number: int) -> int | None:
        if number not in self._block_ts:
            blk = self.rpc("eth_getBlockByNumber", [hex(int(number)), False])
            if not blk:
                return None
            self._block_ts[number] = int(blk["timestamp"], 16)
        return self._block_ts[number]

    # ------------------------------------------------------------------ 回执
    def receipt(self, tx_hash: str, use_cache: bool = True) -> dict | None:
        """取一笔交易的回执（先查本地已存的）。None 表示所有节点都明确返回空。节点失败抛 NodeFailure。"""
        tx_hash = tx_hash.lower()
        if use_cache and self.storage is not None:
            rows = self.storage.rows("SELECT receipt_json FROM raw_rpc_receipts WHERE tx_hash = ?", [tx_hash])
            if rows:
                return json.loads(rows[0][0])
        rec, used = None, None
        errors = []
        for url in self.urls:
            try:
                rec = self.rpc("eth_getTransactionReceipt", [tx_hash], urls=[url])
            except NodeFailure as exc:
                errors.append(str(exc))
                continue
            if rec:
                used = url
                break
        if not rec:
            if errors:
                self.node_failures += 1
                raise NodeFailure("; ".join(errors)[:400])
            return None
        self._store_receipt(tx_hash, rec, used)
        return rec

    def _store_receipt(self, tx_hash: str, rec: dict, url: str | None) -> None:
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
        with self.storage.lock:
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
    def token_balance_at(self, token_address: str, wallet: str, block: int) -> Decimal:
        data = BALANCE_OF + "0" * 24 + wallet.lower().replace("0x", "")
        res = self.rpc("eth_call", [{"to": token_address, "data": data}, hex(int(block))], urls=self.history_urls)
        if res in (None, "0x", ""):          # 合约当时还没部署：按 0 算
            return D0
        return Decimal(int(res, 16)) / SCALE

    def cash_balance_at(self, wallet: str, block: int) -> Decimal:
        """交易用的两种币（USDC.e + pUSD）在某个区块末尾的余额之和。不加原生 USDC。"""
        total = D0
        for name in self.cfg.get("chain.cash_tokens", []):
            total += self.token_balance_at(self.cfg.contract(name), wallet, block)
        return q6(total)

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
            out.extend(res or [])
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

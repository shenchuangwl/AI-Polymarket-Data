"""链上重建（chain-recover）：只凭链上日志，重建一个钱包的全部交易，再与链上余额和官方数字核对。

依据的方法（“链上是唯一真相”）分四步：
STEP 1 交易索引：取到提到这个钱包的全部交易（来源见 collectors/etherscan.py 和 collectors/logscan.py）。
STEP 2 事件提取：提到钱包的原始日志全部存下来（区块浏览器来源可以选存回执里的全部日志）；解码 ERC-20 转账、
       ERC-1155 转账、OrderFilled、授权。
STEP 3 交易重建：按交易哈希分组，先算钱包在这笔交易里的现金净额和每个代币的份额净额，再分类。
STEP 4 校验：链上余额恒等式、成交笔数和盈亏对官方、与接口账本逐交易对照、交叉核对、内容指纹。

这个文件的前半部分是纯函数（解码、净额、分类、成交行、盈亏），不访问网络，便于测试；
后半部分的 ChainRecovery 把四步串起来并写出文件。
"""

from __future__ import annotations

import heapq
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from pm_data.clean import D0, D1, dec, q6
from pm_data.collectors.chain import SCALE, ZERO_ADDR, _addr, _hex_int, _words, decode_order_filled, pad_topic
from pm_data.config import Config
from pm_data.pnl import INCOME_TYPES, Event, run_ledger, value_holdings
from pm_data.pnl_recon import OFFICIAL_TOL, settled_by, stats_gap

MICRO = Decimal("0.000001")
PRICE_Q = Decimal("0.0000000001")
# 进成交表的类别；NOOP（授权、建钱包、数量为 0 的赎回调用）只写进 all_transactions.jsonl
ROW_TYPES = ("BUY", "SELL", "REDEEM", "SPLIT", "MERGE", "DEPOSIT", "WITHDRAWAL", "REWARD", "TRANSFER_IN",
             "TRANSFER_OUT", "OTHER")
ROW_FIELDS = ("tx_hash", "block_number", "timestamp_utc", "log_index", "wallet", "type", "token_id", "condition_id",
              "slug", "outcome", "outcome_index", "shares", "usdc", "price", "fee_usdc", "role", "counterparty",
              "realized_pnl_fifo", "position_after", "source")
EVIDENCE = {"ctf_payout_redemption": "redeem", "nr_payout_redemption": "redeem", "positions_redeemed": "redeem",
            "ctf_positions_merge": "merge", "nr_positions_merge": "merge", "positions_merged": "merge",
            "ctf_position_split": "split",
            "nr_position_split": "split", "nr_positions_converted": "convert"}
EXCHANGE_NAMES = ("ctf_exchange_v1", "neg_risk_exchange_v1", "ctf_exchange_v2", "neg_risk_exchange_v2", "exchange_v3")
# 链上持仓清单 positions_onchain.csv 的列和状态
HOLDING_FIELDS = ("token_id", "condition_id", "slug", "outcome", "shares", "balance_of", "equal", "resolved",
                  "final_price", "mark_price", "mark_source", "value", "status", "to_block")
H_OPEN, H_WON, H_LOST, H_UNKNOWN = "未结算", "已结算获胜未赎回", "已结算失败", "查不到市场"
NO_STATS_IDLE = "链上没有任何成交，官方没有这个钱包的统计是正常的"


# ============================================================================ 上下文
@dataclass
class Ctx:
    """分类要用到的地址和事件签名（都来自配置）。"""
    wallet: str
    pad: str
    cash: dict[str, str]              # 现金合约地址 -> 名称（pusd、usdc_e）
    share: dict[str, str]             # 份额合约地址 -> 名称
    exchanges: set[str]
    topic_name: dict[str, str]        # topic0 -> 配置里的名字
    redeem_contracts: set[str]
    burn_sinks: set[str]
    reward_senders: dict[str, str]    # 付款地址 -> 官方的类别名
    v2_topic: str


def _addresses(cfg: Config, key: str) -> list[str]:
    """配置 chain.recover.<key> 里的一组地址：可以写合约名（chain.contracts 里的键），也可以直接写地址。认不出来的报错：
    悄悄忽略的话，交易会被归错类。"""
    out = []
    for it in cfg.get(f"chain.recover.{key}") or []:
        s = f"0x{it:040x}" if isinstance(it, int) else str(it).strip()        # YAML 把不带引号的 0x… 读成整数
        a = s.lower() if s.lower().startswith("0x") and len(s) == 42 else cfg.contract(s)
        if not a:
            raise RecoverUsageError(f"配置 chain.recover.{key} 里的 {s} 不是地址，chain.contracts 里也没有这个名字")
        out.append(a)
    return out


def _payers(cfg: Config) -> dict[str, str]:
    """配置 chain.recover.reward_senders：付款地址 -> 官方的类别名。类别写成空的，表示去掉这个地址。"""
    conf = cfg.get("chain.recover.reward_senders") or {}
    kinds = list(conf.values()) if isinstance(conf, dict) else [None]
    wrong = [k for k in kinds if k and k not in INCOME_TYPES]
    if not isinstance(conf, dict) or wrong:
        raise RecoverUsageError("配置 chain.recover.reward_senders 要写成“地址: 类别”，类别只能是 "
                                + "、".join(sorted(INCOME_TYPES)) + (f"（现在有 {wrong[0]}）" if wrong else ""))
    return {a: k for a, k in zip(_addresses(cfg, "reward_senders"), kinds) if k}


def make_ctx(cfg: Config, wallet: str) -> Ctx:
    wallet = wallet.lower()
    topics = {k: str(v).lower() for k, v in (cfg.get("chain.topics") or {}).items()}
    return Ctx(
        wallet=wallet, pad=pad_topic(wallet),
        cash={cfg.contract(n): n for n in cfg.get("chain.cash_tokens", []) if cfg.contract(n)},
        share={cfg.contract(n): n for n in cfg.get("chain.share_contracts", []) if cfg.contract(n)},
        exchanges={cfg.contract(n) for n in EXCHANGE_NAMES if cfg.contract(n)},
        topic_name={v: k for k, v in topics.items()},
        redeem_contracts=set(_addresses(cfg, "redeem_contracts")),
        burn_sinks={*_addresses(cfg, "burn_sinks"), ZERO_ADDR}, reward_senders=_payers(cfg),
        v2_topic=topics.get("order_filled_v2", ""))


# ============================================================================ STEP 2：解码（纯函数）
def normalize_log(lg: dict) -> dict:
    """节点返回的日志（十六进制字段）或数据库里的一行 -> 统一的写法。"""
    if "tx_hash" in lg:
        topics = lg.get("topics")
        if topics is None:
            import json
            topics = json.loads(lg.get("topics_json") or "[]")
        return {"tx_hash": lg["tx_hash"], "block_number": int(lg["block_number"]), "tx_index": lg.get("tx_index"),
                "log_index": int(lg["log_index"]), "address": str(lg.get("address") or "").lower(),
                "topics": [str(t).lower() for t in topics], "data": str(lg.get("data") or "0x"),
                "block_ts": lg.get("block_ts")}
    return {"tx_hash": str(lg.get("transactionHash") or "").lower(), "block_number": _hex_int(lg.get("blockNumber")),
            "tx_index": _hex_int(lg.get("transactionIndex")), "log_index": _hex_int(lg.get("logIndex")),
            "address": str(lg.get("address") or "").lower(),
            "topics": [str(t).lower() for t in lg.get("topics") or []], "data": str(lg.get("data") or "0x"),
            "block_ts": _hex_int(lg.get("blockTimestamp"))}


def decode_log(lg: dict, ctx: Ctx) -> dict:
    """一条日志 -> {'kind': …}。认识的：ERC-20 转账、ERC-1155 单笔和批量转账、OrderFilled（新旧合约）、授权。
    其他事件类型标 other:<topic0>（配置里有名字的带上 name），原文照旧保存。
    OrderFilled 必须由配置里的交易所合约发出才算成交：别的合约发出同样签名的事件，按“其他事件”保留原文。"""
    topics = lg["topics"]
    if not topics:
        return {"kind": "other:"}
    t0, addr = topics[0], lg["address"]
    name = ctx.topic_name.get(t0)
    if name == "erc20_transfer" and len(topics) == 3:
        w = _words(lg["data"])
        raw = w[0] if w else 0
        cash = addr in ctx.cash
        return {"kind": "erc20_transfer", "cash": cash, "token": ctx.cash.get(addr, addr), "from": _addr(topics[1]),
                "to": _addr(topics[2]), "amount": Decimal(raw) / SCALE if cash else None, "raw": raw}
    if name in ("erc1155_single", "erc1155_batch") and len(topics) >= 4:
        w = _words(lg["data"])
        items: list[tuple[str, Decimal]] = []
        if name == "erc1155_single" and len(w) >= 2:
            items = [(str(w[0]), Decimal(w[1]) / SCALE)]
        elif name == "erc1155_batch" and len(w) >= 2:
            ids_off, vals_off = w[0] // 32, w[1] // 32
            n = w[ids_off] if ids_off < len(w) else 0
            ids, vals = w[ids_off + 1: ids_off + 1 + n], w[vals_off + 1: vals_off + 1 + n]
            items = [(str(i), Decimal(v) / SCALE) for i, v in zip(ids, vals)]
        return {"kind": name, "share": addr in ctx.share, "contract": ctx.share.get(addr, addr),
                "operator": _addr(topics[1]), "from": _addr(topics[2]), "to": _addr(topics[3]), "items": items}
    if name in ("order_filled_v1", "order_filled_v2") and addr in ctx.exchanges:
        fill = decode_order_filled({"topics": topics, "data": lg["data"], "transactionHash": lg["tx_hash"],
                                    "logIndex": lg["log_index"], "blockNumber": lg["block_number"],
                                    "blockTimestamp": lg.get("block_ts"), "address": addr}, ctx.v2_topic)
        if fill is not None:
            return {"kind": "order_filled", "fill": fill}
    if name == "erc20_approval":
        return {"kind": "approval"}
    if name == "erc1155_approval_for_all":
        return {"kind": "approval_for_all"}
    return {"kind": f"other:{t0}", "name": name}


# ============================================================================ STEP 3：按交易重建（纯函数）
def tx_effect(tx: str, logs: list[dict], ctx: Ctx) -> dict:
    """一笔交易对钱包的影响：现金净额、每个代币的份额净额、钱包参与的 OrderFilled、分类用的证据。
    只看提到钱包的日志（主题位置 1–3 里有钱包地址），所以两种来源算出的结果相同。"""
    w = ctx.wallet
    cash_by: dict[str, Decimal] = defaultdict(lambda: D0)
    cash_cp: dict[str, Decimal] = defaultdict(lambda: D0)       # 对手地址 -> 现金净额（正数是转给钱包）
    shares: dict[str, Decimal] = defaultdict(lambda: D0)
    first_li: dict[str | None, int] = {}
    token_contracts: dict[str, str] = {}
    share_dests: set[str] = set()
    share_srcs: set[str] = set()
    own, other, evidence, kinds = [], [], set(), Counter()
    other_tokens = 0
    for lg in logs:
        d = decode_log(lg, ctx)
        kinds[d["kind"]] += 1
        li = lg["log_index"]
        mine = ctx.pad in lg["topics"][1:4]
        if d["kind"] == "erc20_transfer":
            if not d["cash"]:
                other_tokens += int(w in (d["from"], d["to"]))
                continue
            if d["from"] == d["to"]:
                continue
            if d["to"] == w:
                cash_by[d["token"]] += d["amount"]
                cash_cp[d["from"]] += d["amount"]
                first_li.setdefault(None, li)
            elif d["from"] == w:
                cash_by[d["token"]] -= d["amount"]
                cash_cp[d["to"]] -= d["amount"]
                first_li.setdefault(None, li)
        elif d["kind"] in ("erc1155_single", "erc1155_batch"):
            if not d["share"] or d["from"] == d["to"]:
                other_tokens += int(not d["share"] and w in (d["from"], d["to"]))
                continue
            for token, amount in d["items"]:
                if w in (d["from"], d["to"]):
                    token_contracts.setdefault(token, lg["address"])
                if d["to"] == w:
                    shares[token] += amount
                    share_srcs.add(d["from"])
                    first_li.setdefault(token, li)
                elif d["from"] == w:
                    shares[token] -= amount
                    share_dests.add(d["to"])
                    first_li.setdefault(token, li)
        elif d["kind"] == "order_filled":
            f = d["fill"]
            if f["maker"] == w:
                own.append(f)
            elif f["taker"] == w:
                other.append(f)
        elif mine:
            ev = EVIDENCE.get(d.get("name") or "")
            if ev:
                evidence.add(ev)
            if lg["address"] in ctx.redeem_contracts:
                evidence.add("redeem")
    if share_dests & ctx.redeem_contracts:
        evidence.add("redeem")
    first = logs[0]
    eff = {
        "tx_hash": tx, "block_number": first["block_number"], "tx_index": first.get("tx_index"),
        "block_ts": next((lg["block_ts"] for lg in logs if lg.get("block_ts") is not None), None),
        "first_log_index": min(lg["log_index"] for lg in logs), "log_count": len(logs),
        "contracts": sorted({lg["address"] for lg in logs}), "kinds": dict(kinds),
        "cash": q6(sum(cash_by.values(), D0)), "cash_by_token": {k: q6(v) for k, v in cash_by.items() if v != 0},
        "cash_counterparties": {k: q6(v) for k, v in cash_cp.items() if v != 0},
        "shares": {k: q6(v) for k, v in shares.items() if v != 0}, "tokens_touched": sorted(shares),
        "share_dests": share_dests, "share_srcs": share_srcs, "first_li": first_li,
        "token_contracts": token_contracts,
        "own_fills": own, "other_fills": other, "evidence": evidence, "other_token_transfers": other_tokens,
    }
    eff["type"] = classify(eff, ctx)
    return eff


def classify(e: dict, ctx: Ctx) -> str:
    """每个交易哈希一类。只凭这笔交易里提到钱包的日志：
    成交（有钱包参与的 OrderFilled，且份额有变化）-> BUY / SELL；现金和份额都没变 -> NOOP；
    有成交、净份额为 0、现金不为 0（同一笔交易里对同一个代币一买一卖，例如自成交）-> 净现金为正记 SELL，
    为负记 BUY，成交表里是一行份额为 0 的记录，净现金计入已实现盈亏；
    只有现金 -> DEPOSIT / WITHDRAWAL（付款地址都是发返佣、奖励、利息的地址时记 REWARD）；
    份额只出不进、现金不为负 -> 有赎回的证据是 REDEEM，有合并的证据或“两个以上代币等量转出、现金等于这个数量”
    是 MERGE，都去了销毁地址的也是 REDEEM（没有证据的，refine_types 再用市场信息分一次）；
    现金转出、两个以上代币等量转入 -> SPLIT；
    只有份额 -> TRANSFER_IN / TRANSFER_OUT；归不进去的 -> OTHER（在 notes 里逐笔列出）。"""
    s, c = e["shares"], e["cash"]
    has_fill = bool(e["own_fills"] or e["other_fills"])
    if has_fill and s:
        signs = {q > 0 for q in s.values()}
        return "BUY" if signs == {True} else ("SELL" if signs == {False} else "BUY+SELL")
    if c == 0 and not s:
        return "NOOP"
    if has_fill:
        return "SELL" if c > 0 else "BUY"            # 买卖相抵：净现金就是这笔交易的盈亏
    if not s:
        if c < 0:
            return "WITHDRAWAL"
        senders = {a for a, v in e["cash_counterparties"].items() if v > 0}
        paid_out = any(v < 0 for v in e["cash_counterparties"].values())
        return "REWARD" if senders and senders <= ctx.reward_senders.keys() and not paid_out else "DEPOSIT"
    pos, neg = [q for q in s.values() if q > 0], [q for q in s.values() if q < 0]
    ev = e["evidence"]
    if neg and not pos and c >= 0:
        if "redeem" in ev:
            return "REDEEM"
        if "merge" in ev or (len(neg) >= 2 and len(set(neg)) == 1 and abs(c + neg[0]) <= MICRO):
            return "MERGE"
        if e["share_dests"] <= ctx.burn_sinks:
            return "REDEEM"
        return "TRANSFER_OUT" if c == 0 else "OTHER"
    if pos and not neg:
        if c < 0 and ("split" in ev or (len(pos) >= 2 and len(set(pos)) == 1)):
            return "SPLIT"
        return "TRANSFER_IN" if c == 0 else "OTHER"
    return "OTHER"


def tx_effects(logs: list[dict], ctx: Ctx) -> list[dict]:
    """全部日志 -> 每笔交易一个结果，按链上的先后排列（区块，再按交易在区块里的位置）。"""
    by_tx: dict[str, list[dict]] = defaultdict(list)
    for lg in logs:
        by_tx[lg["tx_hash"]].append(lg)
    out = []
    for tx, ls in by_tx.items():
        ls.sort(key=lambda x: x["log_index"])
        out.append(tx_effect(tx, ls, ctx))
    # 日志序号在整个区块内连续编号，所以按（区块, 第一条日志的序号）排就是交易的先后
    out.sort(key=lambda e: (e["block_number"], e["first_log_index"], e["tx_hash"]))
    return out


def refine_types(effects: list[dict], meta: dict[str, dict]) -> None:
    """合并和赎回经过同一个合约。有点名钱包的合并、赎回事件时以事件为准；没有的（第一版适配器、模块合约）用市场信息再分一次：
    每个市场都是两侧等量转出、现金正好等于这些数量、那时都还没有结算的，是合并；其余的是赎回。有代币查不到市场的保持原样。"""
    for e in effects:
        if e["type"] not in ("MERGE", "REDEEM") or e["evidence"] & {"merge", "redeem"}:
            continue
        sides: dict[str | None, list[Decimal]] = defaultdict(list)
        settled = False
        for t, q in e["shares"].items():
            m = meta.get(t) or {}
            sides[m.get("condition_id")].append(q)
            at = m.get("closed_time")
            settled = settled or (at is not None and e["block_ts"] is not None
                                  and at.replace(tzinfo=timezone.utc).timestamp() <= e["block_ts"])
        if None in sides:
            continue
        pairs = all(len(qs) == 2 and qs[0] == qs[1] for qs in sides.values())
        whole = abs(e["cash"] + sum((qs[0] for qs in sides.values()), D0)) <= MICRO
        e["type"] = "MERGE" if pairs and whole and not settled else "REDEEM"


def reward_kinds(rows: list[dict]) -> dict[str, Decimal]:
    """REWARD 各行的现金，按付款地址对应的官方类别（TAKER_REBATE、MAKER_REBATE、REWARD、YIELD 等）合计。"""
    out: dict[str, Decimal] = defaultdict(lambda: D0)
    for r in rows:
        for kind, v in (r.get("_kinds") or {}).items():
            out[kind] += v
    return dict(sorted(out.items()))


def flat_fill_tokens(e: dict) -> list[str]:
    """有成交、净份额为 0 的交易（买卖相抵）成交过的代币，按日志先后；别的交易返回空列表。"""
    fills = e["own_fills"] or e["other_fills"]
    if e["shares"] or e["type"] not in ("BUY", "SELL") or not fills:
        return []
    return list(dict.fromkeys(f["token"] for f in sorted(fills, key=lambda f: f["log_index"] or 0)))


def _split_exact(total: Decimal, weights: list[Decimal]) -> list[Decimal]:
    """把 total 按权重分成若干份（6 位小数），零头给权重最大的一份：合计恰好等于 total。"""
    if not weights:
        return []
    s = sum(weights, D0)
    if s == 0:
        weights, s = [D1] * len(weights), Decimal(len(weights))
    parts = [q6(total * x / s) for x in weights]
    parts[max(range(len(weights)), key=lambda i: weights[i])] += total - sum(parts, D0)
    return parts


def _ts_text(ts: int | None) -> str | None:
    return None if ts is None else datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _price(usdc: Decimal, shares: Decimal) -> Decimal | None:
    return None if shares == 0 else (abs(usdc) / abs(shares)).quantize(PRICE_Q)


def build_rows(effects: list[dict], ctx: Ctx, meta: dict[str, dict]) -> list[dict]:
    """每笔交易的结果 -> 成交表的行。一笔交易涉及多个代币时每个代币一行，共用交易哈希。
    `shares` 和 `usdc` 都从钱包的角度带符号（转入为正），所以表的现金列合计就是全部交易的现金净额，
    份额列按代币合计就是净持仓。meta：代币 -> 标签和结算价（只用来贴标签，以及把赎回的现金分给各个代币）。"""
    rows: list[dict] = []
    for e in effects:
        typ = e["type"]
        if typ == "NOOP":
            continue
        base = {"tx_hash": e["tx_hash"], "block_number": e["block_number"],
                "timestamp_utc": _ts_text(e["block_ts"]), "wallet": ctx.wallet, "source": "chain",
                "_ts": e["block_ts"], "_first_log_index": e["first_log_index"], "_approx": False}
        s, c = e["shares"], e["cash"]
        tokens = sorted(s, key=lambda t: (e["first_li"].get(t, 0), t))
        cp_cash = e["cash_counterparties"]
        own, other = e["own_fills"], e["other_fills"]
        if not s and flat_fill_tokens(e):
            # 有成交、净份额为 0（买卖相抵）：每个成交过的代币一行，份额是 0，现金是这笔交易的净现金
            tokens = flat_fill_tokens(e)
        elif not s:                                  # 只有现金：充值、提现、返佣
            by_kind: dict[str, Decimal] = defaultdict(lambda: D0)
            for a, v in cp_cash.items() if typ == "REWARD" else ():
                by_kind[ctx.reward_senders[a]] += v
            rows.append({**base, "_kinds": dict(by_kind), "type": typ, "token_id": None, "shares": D0, "usdc": c, "price": None,
                         "fee_usdc": None, "role": None, "log_index": e["first_li"].get(None, e["first_log_index"]),
                         "counterparty": next(iter(cp_cash)) if len(cp_cash) == 1 else None})
            continue
        if typ in ("BUY", "SELL", "BUY+SELL"):
            # 多个代币时，现金先按本钱包自己的订单（OrderFilled 里 maker 是钱包）估，零头按比例摊，合计不变
            est = []
            for t in tokens:
                v = D0
                for f in own:
                    if f["token"] == t:
                        fee = (f.get("fee") or D0) if f.get("v2") else D0
                        v += -(f["cash"] + fee) if f["side"] == "BUY" else (f["cash"] - fee)
                est.append(v)
            if len(tokens) == 1:
                usdc = [c]
            elif any(est):
                usdc = [a + b for a, b in zip(est, _split_exact(c - sum(est, D0), [abs(x) for x in est]))]
            else:
                usdc = _split_exact(c, [abs(s.get(t, D0)) for t in tokens])
            for t, u in zip(tokens, usdc):
                mine = [f for f in own if f["token"] == t]
                roles = {("taker" if f["taker"] in ctx.exchanges else "maker") for f in mine}
                role = roles.pop() if len(roles) == 1 else ("taker" if not mine and other else None)
                cps = {f["taker"] for f in mine} if role == "maker" else {f["maker"] for f in other}
                fees = [f["fee"] for f in mine if f.get("v2") and f.get("fee") is not None]
                sh = s.get(t, D0)
                side = ("BUY" if sh > 0 else "SELL") if sh != 0 else ("SELL" if u >= 0 else "BUY")
                rows.append({**base, "type": side, "token_id": t, "shares": sh, "usdc": u,
                             "price": _price(u, sh), "fee_usdc": sum(fees, D0) if fees else None, "role": role,
                             "counterparty": next(iter(cps)) if len(cps) == 1 else None,
                             "log_index": mine[0]["log_index"] if mine else e["first_li"].get(t),
                             "_approx": len(tokens) > 1, "_own_fills": len(mine)})
            continue
        approx = False
        if typ == "REDEEM":
            finals = [(meta.get(t) or {}).get("final_price") for t in tokens]
            if all(f is not None for f in finals):
                weights = [abs(s[t]) * f for t, f in zip(tokens, finals)]
                approx = len(tokens) > 1 and abs(sum(weights, D0) - c) > MICRO * len(tokens)
            else:
                # 有代币查不到结算价：查得到的按结算价，查不到的先当作赢的一侧，再按比例缩放到实收现金
                weights = [abs(s[t]) * (f if f is not None else D1) for t, f in zip(tokens, finals)]
                approx = len(tokens) > 1
            usdc = _split_exact(c, weights) if sum(weights, D0) > 0 else _split_exact(c, [abs(s[t]) for t in tokens])
        elif typ in ("SPLIT", "MERGE"):
            usdc = _split_exact(c, [abs(s[t]) for t in tokens])      # 一笔里可以有几个市场，份额各不相同
        elif typ in ("TRANSFER_IN", "TRANSFER_OUT"):
            usdc = [D0] * len(tokens)
        else:                                        # OTHER：现金记在第一行
            usdc = [c] + [D0] * (len(tokens) - 1)
            approx = True
        dests = e["share_dests"] if typ in ("REDEEM", "MERGE", "TRANSFER_OUT") else e["share_srcs"]
        for t, u in zip(tokens, usdc):
            rows.append({**base, "type": typ, "token_id": t, "shares": s[t], "usdc": u,
                         "price": _price(u, s[t]) if typ in ("REDEEM", "SPLIT", "MERGE") else None,
                         "fee_usdc": None, "role": None, "log_index": e["first_li"].get(t),
                         "counterparty": next(iter(dests)) if len(dests) == 1 else None, "_approx": approx})
    for r in rows:
        m = meta.get(r["token_id"] or "") or {}
        r.update(condition_id=m.get("condition_id"), slug=m.get("slug"), outcome=m.get("outcome"),
                 outcome_index=m.get("outcome_index"), realized_pnl_fifo=None, position_after=None)
    return rows


# ============================================================================ 盈亏（现有的 pnl.py 引擎）
def compute_pnl(rows: list[dict], meta: dict[str, dict], marks: dict[str, tuple] | None = None,
                dust: Decimal = MICRO) -> dict[str, Any]:
    """按链上的先后把成交表喂给账本引擎（FIFO，Decimal），把已实现盈亏和成交后的持仓写回每一行，
    再给剩余持仓估值：已结算的按结算价（已结算未赎回），未结算的按给定的市价（未实现），都没有就标出来。
    marks：代币 -> (价格, 来源, 时间)。不推断“未列出的拆分”：链上的份额进出是全的。"""
    marks = marks or {}
    events: list[Event] = []
    conv: dict[str, dict] = {}
    for i, r in enumerate(rows):
        typ, tok = r["type"], r["token_id"]
        if tok is None:
            continue                                  # 充值、提现、返佣：不动持仓
        base = dict(ts=int(r.get("_ts") or 0), tx=r["tx_hash"], token=tok, ref=r["tx_hash"], pos=i)
        qty = abs(r["shares"])
        if typ in ("BUY", "SELL") and qty == 0:
            # 买卖相抵、净份额为 0 的成交：净现金（可正可负）就是已实现盈亏
            events.append(Event(kind="SELL", qty=D0, usdc=r["usdc"], **base))
        elif typ in ("BUY", "SPLIT"):
            events.append(Event(kind="BUY", qty=qty, usdc=-r["usdc"], **base))
        elif typ == "SELL":
            events.append(Event(kind="SELL", qty=qty, usdc=r["usdc"], **base))
        elif typ in ("REDEEM", "MERGE"):
            events.append(Event(kind="CTF_REDEEM", qty=qty, usdc=r["usdc"], **base))
        elif typ in ("TRANSFER_IN", "TRANSFER_OUT"):
            events.append(Event(kind="ERC1155_TRANSFER", qty=qty, sign=1 if typ == "TRANSFER_IN" else -1, **base))
        else:                                         # OTHER：按转换处理（换出份额的成本转给换入的份额）
            cv = conv.setdefault(r["tx_hash"], {"legs": [], "cash": D0, "pos": i, "ts": base["ts"]})
            cv["legs"].append((tok, r["shares"]))
            cv["cash"] += r["usdc"]
    for tx, cv in conv.items():
        events.append(Event(kind="CONVERSION", ts=cv["ts"], tx=tx, usdc=abs(cv["cash"]),
                            sign=1 if cv["cash"] >= 0 else -1, legs=cv["legs"], ref=tx, pos=cv["pos"]))
    out = run_ledger(events, {}, infer_splits=False, dust=dust)
    realized: dict[tuple, Decimal] = defaultdict(lambda: D0)
    position: dict[tuple, Decimal] = {}
    for er in out.rows:
        key = (er["tx_hash"], er["token_id"])
        realized[key] += er["realized_fifo"]
        if er["token_id"]:
            position[key] = er["position_after"]
    first_of_tx: dict[str, dict] = {}
    for r in rows:
        if r["token_id"] is None:
            continue
        key = (r["tx_hash"], r["token_id"])
        r["realized_pnl_fifo"] = q6(realized.get(key, D0))
        r["position_after"] = q6(position[key]) if key in position else None
        first_of_tx.setdefault(r["tx_hash"], r)
    for (tx, tok), v in realized.items():             # 转换里返还现金超过成本的部分：记在这笔交易的第一行
        if tok is None and tx in first_of_tx:
            first_of_tx[tx]["realized_pnl_fifo"] += q6(v)
    by_token: dict[str, dict] = {}
    tot: dict[str, Decimal] = defaultdict(lambda: D0)
    missing = 0
    for tok, book in out.books.items():
        st = out.stats.get(tok)
        if st is None:
            continue
        m = meta.get(tok) or {}
        final = m.get("final_price") if m.get("resolved", m.get("final_price") is not None) else None
        qty = book.qty
        val = {"status": "closed", "value": D0, "settled_fifo": D0, "unrealized_fifo": D0}
        mark, mark_src, mark_time = None, None, None
        if qty > dust:
            if final is None and tok in marks and marks[tok][0] is not None and D0 <= marks[tok][0] <= D1:
                mark, mark_src, mark_time = marks[tok][0], marks[tok][1], marks[tok][2]
            val = value_holdings(book, final, mark)
            if val["status"] == "price_missing":
                missing += 1
                tot["price_missing_cost"] += book.fifo_cost
            elif final is not None:
                mark, mark_src = final, m.get("final_source") or "gamma_outcome_prices"
            tot["holdings_value"] += val["value"] if val["value"] is not None else D0
            tot["holdings_cost"] += book.fifo_cost
        total = st.realized_fifo + val["settled_fifo"] + val["unrealized_fifo"]
        tot["realized"] += st.realized_fifo
        tot["settled_unredeemed"] += val["settled_fifo"]
        tot["unrealized"] += val["unrealized_fifo"]
        by_token[tok] = {"realized": st.realized_fifo, "settled_unredeemed": val["settled_fifo"],
                         "unrealized": val["unrealized_fifo"], "total": total, "net_position": q6(book.position),
                         "held": qty if qty > dust else D0, "status": val["status"],
                         "value": val["value"] if qty > dust else D0, "cost": book.fifo_cost if qty > dust else D0,
                         "mark_price": mark, "mark_source": mark_src, "mark_time": mark_time}
    tot["realized"] += out.totals["conversion_realized_fifo"]
    return {"realized": q6(tot["realized"]), "settled_unredeemed": q6(tot["settled_unredeemed"]),
            "unrealized": q6(tot["unrealized"]),
            "total": q6(tot["realized"] + tot["settled_unredeemed"] + tot["unrealized"]),
            "holdings_value": q6(tot["holdings_value"]), "holdings_cost": q6(tot["holdings_cost"]),
            "price_missing": missing, "price_missing_cost": q6(tot["price_missing_cost"]),
            "negative_positions": int(out.counts["negative_position"]),
            "anomalies": [a for a in out.anomalies if a["kind"] == "negative_position"], "by_token": by_token}


# ============================================================================ 四步串起来
SOURCES = ("etherscan", "rpc-logs", "both")
CSV_QUOTED = ("tx_hash", "wallet", "token_id", "condition_id", "counterparty")


class RecoverUsageError(Exception):
    """参数或配置不对（例如没有密钥却指定了区块浏览器来源）。命令行里退出码为 2。"""


def f6(v: Any) -> str:
    return "" if v is None else format(q6(Decimal(v)), "f")


def _plain(v: Any) -> str:
    """数字原样写出，不用科学计数法，去掉多余的零。"""
    if v is None:
        return ""
    if isinstance(v, Decimal):
        s = format(v, "f")
        return s.rstrip("0").rstrip(".") if "." in s else s
    return str(v)


def csv_line(names: tuple | list, row: dict, fmt: dict | None = None) -> str:
    cells = []
    for n in names:
        v = row.get(n)
        s = "" if v is None else ((fmt or {}).get(n) or _plain)(v)
        if s != "" and (n in CSV_QUOTED or any(ch in s for ch in ',"\n\r')):
            s = '"' + s.replace('"', '""') + '"'
        cells.append(s)
    return ",".join(cells)


def sha256_path(path) -> str:
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# 成交表里只取决于链上数据的列。市场标签（condition_id、slug、outcome）来自 Gamma，可能后补；逐行的现金在一笔赎回
# 烧掉几个代币时要按结算价分，结算价后补会改变它（每笔交易的现金合计不变）；已实现盈亏和成交后的持仓跟着成本走。
CORE_FIELDS = ("tx_hash", "block_number", "type", "token_id", "shares", "fee_usdc")


def core_fingerprint(csv_path, limit: int | None = None, kinds: list | None = None) -> tuple[str, int] | None:
    """成交表核心内容的 SHA-256 和行数：每行的交易哈希、区块、类别、代币、份额、手续费，加上每笔交易的现金净额。
    limit：只算前这么多行（上一次运行的范围）。kinds：给了列表就不把类别算进去，改为逐行放进这个列表（比较“除了类别是不是都相同”用）。
    文件不存在或读不了返回 None。"""
    import csv
    import sys
    import hashlib
    h = hashlib.sha256()
    n, tx, cash = 0, None, D0

    def close() -> None:
        if tx is not None:
            h.update(f"cash|{tx}|{format(q6(cash), 'f')}\n".encode())
    try:
        with open(csv_path, encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                if limit is not None and n >= limit:
                    break
                if r["tx_hash"] != tx:
                    close()
                    tx, cash = r["tx_hash"], D0
                cash += Decimal(r["usdc"] or "0")
                if kinds is not None:
                    kinds.append(sys.intern(r["type"]))
                h.update(("|".join(r[c] or "" for c in CORE_FIELDS if kinds is None or c != "type") + "\n").encode())
                n += 1
    except (OSError, KeyError, ValueError, ArithmeticError):
        return None
    close()
    return h.hexdigest(), n


def resolve_source(cfg: Config, source: str | None) -> str:
    """来源：有 ETHERSCAN_API_KEY 时默认用区块浏览器，没有时默认用免密钥的日志扫描。来源写错、要密钥而没有密钥、
    配置 chain.recover.raw_events 写错，都抛 RecoverUsageError。不访问网络：命令一开始就可以调用。"""
    has_key = bool(cfg.env("ETHERSCAN_API_KEY"))
    raw_mode = str(cfg.get("chain.recover.raw_events", "wallet")).lower()
    if raw_mode not in ("wallet", "full"):
        raise RecoverUsageError(f"配置 chain.recover.raw_events 只能是 wallet 或 full（现在是 {raw_mode!r}）")
    if source is None:
        return "etherscan" if has_key else "rpc-logs"
    if source not in SOURCES:
        raise RecoverUsageError(f"--source 只能是 {'、'.join(SOURCES)}")
    if source in ("etherscan", "both") and not has_key:
        raise RecoverUsageError("没有区块浏览器的密钥：把 ETHERSCAN_API_KEY 写进当前目录的 .env（参考 .env.example），"
                                "或者改用 --source rpc-logs（免密钥）")
    return source


class ChainRecovery:
    def __init__(self, cfg: Config, storage, chain, gamma=None, data=None, client=None, mark_fn=None,
                 run_id: str = "", version: str = "", say=None):
        from pm_data.collectors.logscan import LogScanner
        self.cfg, self.storage, self.chain, self.gamma, self.data = cfg, storage, chain, gamma, data
        self.client, self.mark_fn, self.run_id, self.version = client, mark_fn, run_id, version
        self.say = say or (lambda msg="": None)
        self.scanner = LogScanner(cfg, chain, storage)
        self._explorer = None
        self._gas: dict[str, tuple] = {}             # 这次运行里从回执得到的 (gas_used, gas_price)
        self._balances: dict[str, Decimal] | None = None      # 余额恒等式查到的各代币 balanceOf；没有查到是 None

    @property
    def explorer(self):
        if self._explorer is None:
            from pm_data.collectors.etherscan import EtherscanCollector
            self._explorer = EtherscanCollector(self.cfg, self.client, self.storage)
        return self._explorer

    def out_dir(self, wallet: str):
        d = self.storage.root / "chain_recovery" / wallet
        d.mkdir(parents=True, exist_ok=True)
        return d

    def resolve_source(self, source: str | None) -> str:
        """有 ETHERSCAN_API_KEY 时默认用区块浏览器，没有时默认用免密钥的日志扫描。
        （默认用区块浏览器而交易又很多时，run() 会在取回执之前报参数错误，见 chain.etherscan.max_txs_default。）"""
        return resolve_source(self.cfg, source)

    def check_key(self, wallet: str) -> None:
        """用一次最小的账户接口请求确认区块浏览器接受这个密钥（不接受抛 EtherscanKeyError）。
        pm-data run --chain 在命令开头调用：密钥不对不必等接口流程全做完才知道。"""
        self.explorer.call("txlist", wallet, 0, 0, offset=1)

    def _block_ts(self, number: int) -> int | None:
        """一个区块的时间；所有节点都答不出来时返回 None（调用方要当成“不知道”处理）。"""
        from pm_data.collectors.chain import NodeFailure
        try:
            return self.chain.block_timestamp(number)
        except NodeFailure:
            return None

    # ------------------------------------------------------------------ STEP 2：取日志
    def _scan_logs(self, wallet: str, lo: int, hi: int) -> list[dict]:
        rows = self.storage.dicts(
            "SELECT tx_hash, block_number, tx_index, log_index, address, topics_json, data, block_ts FROM chain_logs "
            "WHERE wallet = ? AND block_number BETWEEN ? AND ? ORDER BY block_number, log_index, tx_hash",
            [wallet, lo, hi])
        return [normalize_log(r) for r in rows]

    def _free_space(self) -> None:
        """剩余磁盘空间低于 storage.min_free_gb 就停下（抛 DiskSpaceError），不把盘写满。"""
        from pm_data.http import ensure_free_space
        ensure_free_space(self.storage.root, float(self.cfg.get("storage.min_free_gb", 0) or 0))

    def _receipt_logs(self, txs: list[str], ctx: Ctx, keep_all: bool = False) -> tuple[list[dict], dict]:
        """逐个交易哈希取回执（带缓存），日志取自回执。返回 (日志, 统计)。
        回执一笔一笔处理：keep_all=False 时只留提到钱包的日志（钱包地址出现在 topics 里，或日志由钱包合约自己
        发出），其余的看过就丢，不进内存。一个回执里绝大多数日志是同一笔交易里别人之间的转账和成交。"""
        logs: list[dict] = []
        info = {"missing": [], "failed_status": 0, "receipts": 0, "gas": {}, "logs_seen": 0, "log_counts": {}}
        for i, tx in enumerate(txs):
            if i % 500 == 0:
                self._free_space()                    # 回执要进数据库：隔一阵看一眼剩余空间
            rec = self.chain.receipt(tx, wallet=ctx.wallet)
            if rec is None:
                info["missing"].append(tx)
                continue
            info["receipts"] += 1
            if _hex_int(rec.get("status")) == 0:
                info["failed_status"] += 1
            info["gas"][tx] = (_hex_int(rec.get("gasUsed")), _hex_int(rec.get("effectiveGasPrice")))
            raw = rec.get("logs") or []
            info["logs_seen"] += len(raw)
            kept = 0
            for lg in raw:
                if not keep_all and str(lg.get("address") or "").lower() != ctx.wallet and \
                        ctx.pad not in [str(t).lower() for t in lg.get("topics") or []]:
                    continue
                n = normalize_log({**lg, "transactionHash": lg.get("transactionHash") or tx,
                                   "blockNumber": lg.get("blockNumber") or rec.get("blockNumber")})
                if n["log_index"] is not None and n["block_number"] is not None:
                    logs.append(n)
                    kept += 1
            if raw and not kept:
                info["log_counts"][tx] = len(raw)     # 有日志，但没有一条提到钱包
        logs.sort(key=lambda x: (x["block_number"], x["log_index"], x["tx_hash"]))
        return logs, info

    def _fill_timestamps(self, logs: list[dict], known: dict[int, int] | None = None) -> tuple[int, int]:
        """日志里没带区块时间的（多数节点会带）补上：先用已经知道的（区块浏览器账户接口每一行自带 timeStamp），
        再用库里存过的，都没有才取区块头，取到的存进库里（表 chain_block_times）。
        返回 (这次取了多少个区块头, 多少个区块的时间来自区块浏览器)。"""
        blocks = sorted({lg["block_number"] for lg in logs if lg.get("block_ts") is None})
        if not blocks:
            return 0, 0
        ts: dict[int, int | None] = {b: known[b] for b in blocks if known and known.get(b) is not None}
        from_explorer = len(ts)
        if ts:
            self.chain.remember_block_times(ts)
        rest = [b for b in blocks if b not in ts]
        fetched = 0
        if rest:
            got, fetched = self.chain.block_timestamps(rest)
            ts.update(got)
        for lg in logs:
            if lg.get("block_ts") is None:
                lg["block_ts"] = ts.get(lg["block_number"])
        return fetched, from_explorer

    # ------------------------------------------------------------------ 标签和结算价（不是成交数据来源）
    def _meta(self, tokens: set[str]) -> dict[str, dict]:
        """这些代币的标签和结算价。只读要的那些行：dim_tokens 里可能有几十万个别的钱包的代币。"""
        out: dict[str, dict] = {}
        ids = sorted(tokens)
        for i in range(0, len(ids), 5000):
            for r in self.storage.dicts(
                    "SELECT t.token_id, t.condition_id, t.outcome_index, t.outcome, t.resolved, t.final_price, m.slug, "
                    "m.event_slug, m.neg_risk, m.closed, m.closed_time FROM dim_tokens t LEFT JOIN dim_markets m "
                    "USING (condition_id) WHERE t.token_id IN (SELECT unnest(?))", [ids[i:i + 5000]]):
                ok = bool(r["resolved"]) and r["final_price"] is not None
                out[r["token_id"]] = {**r, "resolved": ok, "final_price": r["final_price"] if ok else None,
                                      "final_source": "gamma_outcome_prices" if ok else None}
        return out

    def load_meta(self, effects: list[dict], wallet: str | None = None) -> tuple[dict[str, dict], dict]:
        """给出现过份额变化的代币找市场标签和结算价：先用库里已有的，缺的按代币从 Gamma 补；
        还持有且未结算的市场再刷新一次（可能刚结算）。Gamma 查不到的代币标签留空，不影响金额和份额。
        库里的标签只读一遍，之后只重读刚补回来或刚刷新过的那几个代币。"""
        net: dict[str, Decimal] = defaultdict(lambda: D0)
        for e in effects:
            for t, q in e["shares"].items():
                net[t] += q
            for t in flat_fill_tokens(e):             # 买卖相抵的成交：净份额是 0，标签照样要
                net[t] += D0
        tokens = set(net)
        info = {"tokens": len(tokens), "fetched": 0, "missing": [], "refreshed_markets": 0, "error": None}
        meta = self._meta(tokens)
        try:
            lacking = tokens - set(meta)
            if self.gamma is not None and lacking:
                res = self.gamma.markets_by_tokens(sorted(lacking))
                info["fetched"], info["missing"] = res["fetched"], res["missing"]
                meta.update(self._meta(lacking))
            held_open = sorted({m["condition_id"] for t, m in meta.items()
                                if net[t] > MICRO and not m["resolved"] and m.get("condition_id")})
            if self.gamma is not None and held_open:
                self.gamma.markets_by_conditions(held_open)
                info["refreshed_markets"] = len(held_open)
                again = set(held_open)
                meta.update(self._meta({t for t, m in meta.items() if m.get("condition_id") in again}))
        except Exception as exc:  # noqa: BLE001 - 标签取不到不影响金额和份额，记下来继续
            from pm_data.log import redact
            info["error"] = redact(f"{type(exc).__name__}: {exc}")[:200]
        info["missing"] = sorted(tokens - set(meta))
        # 官方持仓里标了可赎回的代币：current_price 就是结算价（与接口账本的做法相同，作为备用）。
        # 只看这个钱包自己的持仓记录
        where, params = ("wallet = ? AND ", [wallet]) if wallet else ("", [])
        for r in self.storage.dicts(f"SELECT token_id, status, redeemable, current_price FROM api_positions WHERE {where}"
                                    "status_query = 'OPEN' AND current_price IS NOT NULL", params):
            m = meta.get(r["token_id"])
            if m is not None and not m["resolved"] and (r["redeemable"] or r["status"] == "REDEEMABLE"):
                m.update(resolved=True, final_price=r["current_price"], final_source="positions_redeemable")
        return meta, info

    def load_marks(self, wallet: str, meta: dict[str, dict], effects: list[dict]) -> dict[str, tuple]:
        """还持有、还没结算的代币的市价：官方持仓里的当前价 -> 盘口中间价或最近成交价 -> 历史价格。"""
        net: dict[str, Decimal] = defaultdict(lambda: D0)
        for e in effects:
            for t, q in e["shares"].items():
                net[t] += q
        need = [t for t, q in net.items() if q > MICRO and not (meta.get(t) or {}).get("resolved")]
        if not need:
            return {}
        marks: dict[str, tuple] = {}
        pos = {r[0]: (r[1], r[2]) for r in self.storage.rows(
            "SELECT token_id, current_price, snapshot_at_utc FROM api_positions WHERE wallet = ? AND status_query = "
            "'OPEN' AND current_price IS NOT NULL AND NOT COALESCE(redeemable, FALSE)", [wallet])}
        from pm_data.storage import utcnow_naive
        for t in sorted(need):
            if t in pos:
                marks[t] = (pos[t][0], "data_api_positions", pos[t][1])
            elif self.mark_fn is not None:
                price, src = self.mark_fn(t)
                if price is not None:
                    marks[t] = (price, src, utcnow_naive())
        return marks

    # ------------------------------------------------------------------ 写文件
    @staticmethod
    def _write_raw(path, logs: list[dict]) -> int:
        import json
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            for lg in logs:
                fh.write(json.dumps({"block_number": lg["block_number"], "log_index": lg["log_index"],
                                     "tx_hash": lg["tx_hash"], "tx_index": lg.get("tx_index"),
                                     "address": lg["address"], "topics": lg["topics"], "data": lg["data"],
                                     "block_timestamp": lg.get("block_ts")}, sort_keys=True) + "\n")
        return len(logs)

    @staticmethod
    def _write_transactions(path, effects: list[dict], found_by: dict[str, list], empty: list[dict]) -> int:
        import json
        lines = []
        for e in effects:
            lines.append((e["block_number"], e["first_log_index"], e["tx_hash"], {
                "tx_hash": e["tx_hash"], "block_number": e["block_number"],
                "timestamp_utc": _ts_text(e["block_ts"]), "log_count": e["log_count"], "contracts": e["contracts"],
                "type": e["type"], "cash": f6(e["cash"]), "tokens": len(e["shares"]),
                "own_order_fills": len(e["own_fills"]), "found_by": sorted(found_by.get(e["tx_hash"], []))}))
        for x in empty:                               # 账户接口列出、回执里没有日志（或没有一条提到钱包）的交易
            lines.append((x["block_number"] or 0, -1, x["tx_hash"], {
                "tx_hash": x["tx_hash"], "block_number": x["block_number"], "timestamp_utc": _ts_text(x.get("ts")),
                "log_count": x.get("log_count", 0), "contracts": [], "type": "NOOP", "cash": f6(D0), "tokens": 0,
                "own_order_fills": 0,
                "found_by": sorted(found_by.get(x["tx_hash"], []))}))
        lines.sort(key=lambda x: x[:3])
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            for *_, doc in lines:
                fh.write(json.dumps(doc, sort_keys=True, ensure_ascii=False) + "\n")
        return len(lines)

    def _write_trades(self, d, rows: list[dict]) -> None:
        fmt = {k: f6 for k in ("shares", "usdc", "fee_usdc", "realized_pnl_fifo", "position_after")}
        csv_path = d / "polymarket_trades_full.csv"
        with open(csv_path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(",".join(ROW_FIELDS) + "\n")
            for r in rows:
                fh.write(csv_line(ROW_FIELDS, r, fmt) + "\n")
        # Parquet 由同一份 CSV 转出：全部按文本读入，再把数值列转成定点小数，代币编号仍是字符串
        cast = {"block_number": "BIGINT", "log_index": "INTEGER", "outcome_index": "INTEGER",
                "shares": "DECIMAL(38,6)", "usdc": "DECIMAL(38,6)", "price": "DECIMAL(38,10)",
                "fee_usdc": "DECIMAL(38,6)", "realized_pnl_fifo": "DECIMAL(38,6)", "position_after": "DECIMAL(38,6)"}
        cols = ", ".join(f"CAST(NULLIF({c}, '') AS {cast[c]}) AS {c}" if c in cast else f"NULLIF({c}, '') AS {c}"
                         for c in ROW_FIELDS)
        src, dst = str(csv_path).replace("'", "''"), str(d / "polymarket_trades_full.parquet").replace("'", "''")
        self.storage.execute(f"COPY (SELECT {cols} FROM read_csv('{src}', header = true, all_varchar = true)) "
                             f"TO '{dst}' (FORMAT PARQUET)")

    def _write_holdings(self, d, effects: list[dict], meta: dict[str, dict], marks: dict[str, tuple], hi: int) -> dict:
        """链上持仓清单：重建的净额或链上 balanceOf 不为 0 的代币各一行（positions_onchain.csv）。balanceOf 查不到时那一栏
        留空，不写成 0；两者不相等时不给价值。返回写进摘要的几个数。"""
        net: dict[str, Decimal] = defaultdict(lambda: D0)
        for e in effects:
            for t, q in e["shares"].items():
                net[t] += q
        bal = self._balances
        rows = []
        for t in {t for t, q in net.items() if q6(q) != 0} | {t for t, v in (bal or {}).items() if q6(v) != 0}:
            m, shares = meta.get(t) or {}, q6(net.get(t, D0))
            chain_bal = None if bal is None else q6(bal.get(t, D0))
            equal = None if chain_bal is None else chain_bal == shares
            final = m.get("final_price") if m.get("resolved") else None
            mark = marks.get(t) if final is None else None
            price = final if final is not None else (mark[0] if mark else None)
            rows.append({"token_id": t, "condition_id": m.get("condition_id"), "slug": m.get("slug"),
                         "outcome": m.get("outcome"), "shares": shares, "balance_of": chain_bal,
                         "equal": None if equal is None else ("true" if equal else "false"),
                         "resolved": "true" if final is not None else ("false" if m else None), "final_price": final,
                         "mark_price": mark[0] if mark else None, "mark_source": mark[1] if mark else None,
                         "value": None if price is None or equal is False else q6(shares * price),
                         "status": (H_WON if final > 0 else H_LOST) if final is not None else (H_OPEN if m else H_UNKNOWN),
                         "to_block": hi})
        rows.sort(key=lambda r: (r["condition_id"] or "", r["token_id"]))
        fmt = {k: f6 for k in ("shares", "balance_of", "value")}
        with open(d / "positions_onchain.csv", "w", encoding="utf-8", newline="\n") as fh:
            fh.write(",".join(HOLDING_FIELDS) + "\n")
            for r in rows:
                fh.write(csv_line(HOLDING_FIELDS, r, fmt) + "\n")
        return {"rows": len(rows), "value": f6(sum((r["value"] or D0 for r in rows), D0)),
                "mismatched": sum(1 for r in rows if r["equal"] == "false"),
                "by_status": dict(sorted(Counter(r["status"] for r in rows).items()))}

    # ------------------------------------------------------------------ STEP 4 的各项
    def _balance_identity(self, wallet: str, effects: list[dict], hi: int) -> dict:
        """只依赖链：全部交易的现金净额合计 = 扫描终点区块上的 balanceOf；每个出现过的代币的份额净额合计 =
        balanceOfBatch。起始余额按 0（恒等式对每个代币都成立，也就说明起点之前没有余额）。"""
        from pm_data.collectors.chain import BalanceUnavailable, NodeFailure
        cash: dict[str, Decimal] = defaultdict(lambda: D0)
        shares: dict[str, Decimal] = {}
        contract_of: dict[str, str] = {}
        for e in effects:
            for k, v in e["cash_by_token"].items():
                cash[k] += v
            for t in e["tokens_touched"]:
                shares[t] = shares.get(t, D0) + e["shares"].get(t, D0)
            contract_of.update(e["token_contracts"])
        out = {"id": "balance_identity", "title": "链上余额恒等式", "block": hi, "tokens_checked": len(shares),
               "cash_net": f6(sum(cash.values(), D0)), "diffs": []}
        self._balances = None
        try:
            bal_cash = {}
            for n in self.cfg.get("chain.cash_tokens", []):
                try:                                  # “查不到”不能当成余额为 0：净额恰好是 0 的代币会因此蒙混过关
                    bal_cash[n] = self.chain.token_balance_at(self.cfg.contract(n), wallet, hi, strict=True)
                except BalanceUnavailable as exc:
                    out.update(status="not_checked", unavailable=True,
                               detail=f"没有核对：{n} 的余额查不到（{str(exc)[:160]}），不能当成 0")
                    return out
            bal_sh: dict[str, Decimal] = {}
            by_contract: dict[str, list[str]] = defaultdict(list)
            for t in sorted(shares):
                by_contract[contract_of[t]].append(t)
            batch = int(self.cfg.get("chain.recover.balance_batch", 200))
            for contract, toks in sorted(by_contract.items()):
                bal_sh.update(self.chain.erc1155_balances_at(contract, wallet, toks, hi, batch))
        except NodeFailure as exc:
            out.update(status="not_checked", unavailable=True, detail=f"没有核对：节点查不到区块 {hi:,} 的余额（{str(exc)[:160]}）")
            return out
        self._balances = bal_sh
        out["cash_balance"] = f6(sum(bal_cash.values(), D0))
        for name in sorted(set(cash) | set(bal_cash)):
            a, b = q6(cash.get(name, D0)), q6(bal_cash.get(name, D0))
            if a != b:
                out["diffs"].append({"what": name, "net": f6(a), "balance": f6(b), "diff": f6(a - b)})
        held = 0
        for t in sorted(shares):
            a, b = q6(shares[t]), q6(bal_sh.get(t, D0))
            held += int(b != 0)
            if a != b:
                out["diffs"].append({"what": f"token:{t}", "net": f6(a), "balance": f6(b), "diff": f6(a - b)})
        out["tokens_held"] = held
        if out["diffs"]:
            out.update(status="failed", detail=(
                f"未通过：{len(out['diffs'])} 项不相等（现金净额合计 {out['cash_net']}，链上余额 {out['cash_balance']}）。"
                f"起点区块之前如果已有余额，要用更早的 --from-block；这一段可能被节点漏掉了：用 --force 重扫，"
                f"或换一个节点（配置 chain.logs_scan.nodes）"))
        else:
            out.update(status="passed", detail=(
                f"通过：区块 {hi:,} 上现金净额合计 {out['cash_net']} = pUSD + USDC.e 余额 {out['cash_balance']}；"
                f"{len(shares):,} 个代币的份额净额都等于 balanceOfBatch（其中 {held:,} 个还有余额）"))
        return out

    def _official(self, wallet: str) -> tuple[dict, str | None]:
        """官方统计（/v2/user-stats），每次运行现取。返回 (统计, 取不到的原因)。"""
        from pm_data.dq import latest_user_stats
        if self.data is None:
            return latest_user_stats(self.storage, wallet), None
        try:
            return self.data.user_stats(wallet), None
        except Exception as exc:  # noqa: BLE001 - 取不到官方统计只影响对照，照常写出重建结果
            from pm_data.log import redact
            return {}, redact(f"{type(exc).__name__}: {exc}")[:200]

    def _leaderboard(self, wallet: str) -> tuple[dict, str | None]:
        """这个钱包在官方总榜上的 pnl、volume，每次运行现取。取不到只是核对报告里少一个数，不影响别的。"""
        if self.data is None or not hasattr(self.data, "leaderboard_user"):
            return {}, None
        try:
            return self.data.leaderboard_user(wallet), None
        except Exception as exc:  # noqa: BLE001
            from pm_data.log import redact
            return {}, redact(f"{type(exc).__name__}: {exc}")[:200]

    def _ensure_positions(self, wallet: str, effects: list[dict], meta: dict[str, dict] | None = None) -> dict[str, Any]:
        """逐市场对比要用官方 /v2/positions 的两半：OPEN（还持有的）和 CLOSED（已平仓的）。库里没有、或者读取时间早于链上
        最后一笔交易的那一半现取一次；两半各取各的，一半取不到不影响另一半。
        没有新交易，快照也会变旧：读完官方持仓之后市场才结算，那里还按市价记着，链上重建已经按结算价估值。钱包还持有的代币，
        meta 里（Gamma）已经结算、快照里却没有，就把 OPEN 那一半重取一次；取不到时它算旧快照。重取之后不在 OPEN 里了的，是扫描
        终点之后平了仓，记录挪到了 CLOSED：那一半也重取。
        返回 {"OPEN": {"have", "fresh", "at"}, "CLOSED": {…}, "unsettled": 重取之后官方仍按没有结算记着的代币,
        "moved": 挪到了 CLOSED、那一半却没有重取到的代币, "error": 取不到的原因或 None}。have：库里有这一半的全部记录（取全过、
        但一条都没有也算）；fresh：读取时间不早于链上最后一笔交易，快照里也没有上面说的两种代币；at：读取时间（UTC，不带时区），
        翻页要几分钟时按最先取到的那一页算。"""
        from pm_data.storage import utcnow_naive
        net: dict[str, Decimal] = defaultdict(lambda: D0)
        for e in effects:
            for t, q in e["shares"].items():
                net[t] += q
        held = {t for t, q in net.items() if q > MICRO}
        finals = {t: m["final_price"] for t, m in (meta or {}).items() if t in held and m.get("resolved")}

        def opened() -> dict[str, tuple]:
            """快照里没平的那一半：代币 -> (价格, 官方是不是已经标成可赎回)。"""
            return {r[0]: (r[1], r[2]) for r in self.storage.rows(
                "SELECT token_id, current_price, COALESCE(redeemable, FALSE) OR COALESCE(status, '') = 'REDEEMABLE' FROM "
                "api_positions WHERE wallet = ? AND status_query = 'OPEN'", [wallet])}

        def unsettled() -> set[str]:
            """快照里还当作没有结算、价格也不是结算价的代币。官方已经标成可赎回的不算：那里的价格就是它认的结算价。"""
            return {t for t, (price, done) in opened().items() if t in finals and not done and price != finals[t]} \
                if finals else set()
        last = max((e["block_ts"] or 0 for e in effects if e["type"] != "NOOP"), default=0)
        fresh = lambda at: at is not None and last <= at.replace(tzinfo=timezone.utc).timestamp()      # noqa: E731
        rows = {r[0]: r[1] for r in self.storage.rows(
            "SELECT status_query, MIN(snapshot_at_utc) FROM api_positions WHERE wallet = ? AND status_query IN "
            "('OPEN', 'CLOSED') GROUP BY 1", [wallet])}
        # 一半一条记录都没有时，要分清是“取过，确实没有”还是“没取到”：fetch 取全持仓后会在 wallet_runs 里记一行
        done = self.storage.one("SELECT MAX(finished_at_utc) FROM wallet_runs WHERE wallet = ? AND command = 'positions' "
                                "AND status = 'complete'", [wallet])
        out: dict[str, Any] = {"error": None, "unsettled": set(), "moved": set()}
        was, moved = set(opened()), set()
        for status in ("OPEN", "CLOSED"):
            at = rows.get(status) or done
            st = out[status] = {"have": at is not None, "at": at,
                                "fresh": fresh(at) and not (unsettled() if status == "OPEN" else moved)}
            if st["fresh"] or self.data is None:
                continue
            begun = utcnow_naive()
            try:
                self.data.positions(wallet, status)
                st.update(have=True, fresh=True, at=begun)
                if status == "OPEN":
                    moved = (was - set(opened())) & held
            except Exception as exc:  # noqa: BLE001 - 取不到只影响逐市场对比，报告里写明缺了哪一半
                from pm_data.log import get_logger, log_event, redact
                out["error"] = redact(f"{type(exc).__name__}: {exc}")[:160]
                log_event(get_logger("chain_recover"), "official positions unavailable", wallet=wallet,
                          status_query=status, err=out["error"])
        if out["OPEN"]["fresh"]:
            out["unsettled"] = unsettled()
        if not out["CLOSED"]["fresh"]:
            out["moved"] = moved
        return out

    def _trade_count(self, effects: list[dict], rows: list[dict], stats: dict, err: str | None, hi: int,
                     cutoff: dict | None = None, idle: bool = False) -> dict:
        """成交笔数对官方。链上有两种数法，都列出来，并写明官方数字对应哪一种。
        官方统计只算到它的截止点：链上也只数到那里（cutoff 见 _cutoff；没有截止区块时按截止时刻数）。
        idle：链上没有任何成交，官方没有它的统计是正常的；否则官方统计为空按接口不可用算。"""
        own = sum(len(e["own_fills"]) for e in effects)
        named = own + sum(len(e["other_fills"]) for e in effects)
        logical = sum(1 for r in rows if r["type"] in ("BUY", "SELL"))
        atp = stats.get("all_time_pnl") or {}
        out = {"id": "trade_count", "title": "成交笔数对官方 Predictions（/v2/user-stats 的 trade_count）",
               "own_order_fills": own, "order_filled_naming_wallet": named, "logical_trades": logical,
               "official": atp.get("trade_count"), "official_markets": stats.get("trades"),
               "official_source_block": atp.get("source_block")}
        base = (f"钱包自己的订单成交（OrderFilled 里 maker 是钱包）{own:,} 条；提到钱包的 OrderFilled 共 {named:,} 条"
                f"（多出来的是被它吃掉的对手订单）；逻辑交易（每笔交易每个代币一行）{logical:,} 笔")
        if err:
            out.update(status="not_checked", unavailable=True, detail=f"没有核对：官方统计取不到（{err}）。{base}")
            return out
        gap = stats_gap(stats) if atp.get("trade_count") is None else (cutoff or {}).get("empty")
        if gap:
            out.update(status="not_checked", unavailable=not idle, detail="没有核对：" + (
                NO_STATS_IDLE if idle else f"官方统计为空（/v2/user-stats 有应答，但{gap}）") + f"。{base}")
            return out
        official, cut = int(atp["trade_count"]), atp.get("source_block")
        at_cut, note = len(self._covered_fills(effects, stats, cutoff)), ""       # 官方统计只算到它的截止点：链上也只数到那里
        if at_cut != own:
            note = (f"；官方统计截止于区块 {int(cut):,}，那时链上是 {at_cut:,} 条" if cut is not None else
                    f"；官方统计没有给出截止区块，按它的截止时刻数，那时链上是 {at_cut:,} 条")
        out["own_order_fills_at_cutoff"] = at_cut
        if cutoff and not cutoff.get("computable", True) and at_cut != official:
            out.update(status="not_checked", unavailable=True, detail=(
                f"没有核对：官方统计没有给出截止区块，也没有截止时刻，无法把链上的成交数到同一时刻。"
                f"官方 {official:,}；{base}"))
            return out
        if cut is not None and int(cut) > hi and at_cut < official:
            # 官方比链上多出来的成交可能就在扫描终点之后：这不是“核对过了”，要把扫描做到最新区块再比
            out.update(status="not_checked", needs_review=True, scan_short=True, detail=(
                f"没有核对：扫描终点早于官方统计（官方截止于区块 {int(cut):,}，扫描终点是 {hi:,}，这之间的成交不在"
                f"扫描范围里）。重新执行以扫到最新区块。官方 {official:,}；{base}"))
            return out
        which = [name for name, n in (("钱包自己的订单成交条数", at_cut), ("逻辑交易数", logical)) if n == official]
        out["official_matches"] = which
        ok = at_cut == official
        out.update(status="passed" if ok else "failed", detail=(
            f"{'通过' if ok else '未通过'}：官方 {official:,}；{base}{note}。"
            + (f"官方数字对应的是{'，也等于'.join(which)}" if which else "官方数字与两种数法都不相等")))
        return out

    @staticmethod
    def _covered_fills(effects: list[dict], stats: dict, cutoff: dict | None) -> list[dict]:
        """钱包自己的成交里，官方统计覆盖到的那些：有截止区块的按区块，没有的按截止时刻，两个都没有就是全部。"""
        cut = (stats.get("all_time_pnl") or {}).get("source_block")
        if cut is not None:
            return [f for e in effects if e["block_number"] <= int(cut) for f in e["own_fills"]]
        if cutoff and cutoff.get("basis") == "time":
            return [f for e in effects if e["block_ts"] is None or e["block_ts"] <= cutoff["ts"] for f in e["own_fills"]]
        return [f for e in effects for f in e["own_fills"]]

    def _count_reason(self, wallet: str, checks: list[dict], effects: list[dict], stats: dict, cutoff: dict | None) -> None:
        """成交笔数与官方不同，而原因已经知道时写明：由“未通过”改成待人工复核（退出码仍是 4），known 是原因。两种原因都要先有链上余额
        恒等式成立（转账日志一条不少），而且逐笔交易的成交条数与接口账本相同（成交日志也不少：余额看不出少了它们）。
        - 官方比链上少，少的不超过 1 笔或链上笔数的 total_error_pct（取较大的）：官方少记（official_undercounts）。少得更多，或者官方是
          0，就是官方的数不对，不是漏了几笔；
        - 官方比链上多，多出来的正好是接口重复列出、已按回执剔除的那几笔：官方把重复的行也算进去了（official_counts_repeats）。
        官方的成交份额、成交额要跟着少（多）、而且少得够 N 笔才算坐实（certain）；没有接口账本可以对照、官方统计覆盖到的成交里有没对照过的，
        或者份额、成交额对不上时，只写“可能”。"""
        from pm_data.build.trades import api_verdicts, dropped_rows
        by = {c["id"]: c for c in checks}
        count, api = by["trade_count"], by["chain_vs_api"]
        if count["status"] != "failed" or by["balance_identity"]["status"] != "passed":
            return
        have, said = count["own_order_fills_at_cutoff"], int(count["official"])
        more = said - have
        if not more:
            return
        if api.get("fills_unequal"):
            fewer = int(api.get("fills_fewer") or 0)
            count["detail"] += (f"。有 {api['fills_unequal']:,} 笔交易，链上数到的成交条数与接口账本不同（见 chain_vs_api.csv）：" + "；".join(
                ([f"{fewer:,} 笔是链上少，可能是节点漏了成交日志，加 --force 从头取一遍再看"] if fewer else [])
                + ([f"{api['fills_unequal'] - fewer:,} 笔是链上多，可能是接口把同一笔交易里的几条成交合成了一行，从头取一遍也不会变"]
                   if api["fills_unequal"] > fewer else [])) + "。")
            return
        doubts = [] if api.get("both") else ["没有接口账本可以对照"]
        listed_txs = {r[0] for r in self.storage.rows("SELECT DISTINCT tx_hash FROM ledger_full WHERE wallet = ?", [wallet])}
        fills, loose = self._covered_fills(effects, stats, cutoff), 0          # loose：官方覆盖到、接口账本里却没有的成交
        if api.get("both"):
            loose = sum(len(self._covered_fills([e], stats, cutoff)) for e in effects if e["tx_hash"] not in listed_txs)
            if loose:
                doubts.append(f"有 {loose:,} 笔成交不在接口账本里（多半是晚于它的截止时刻），没有对照过")
        atp = stats.get("all_time_pnl") or {}
        repeats = [] if more < 0 else [
            r for r in dropped_rows(api_verdicts(self.storage, wallet)) if r["type"] == "TRADE" and r["in_trades"]
            and ((cutoff or {}).get("ts") is None or r["ts"] <= cutoff["ts"])]         # 官方那时还没有统计到的，它不可能多算
        extra = self._repeated_totals(wallet, repeats, effects)
        for name, key, field in (("成交份额", "volume", "shares"), ("成交额", "volume_usdc", "cash")):
            v = dec(atp.get(key))
            gap = None if v is None else v - sum((f[field] for f in fills), D0)
            least = sum(heapq.nsmallest(-more, (f[field] for f in fills)), D0)
            if gap is None:
                doubts.append(f"官方没有给出{name}")
            elif abs(gap) <= OFFICIAL_TOL or (gap > 0) != (more > 0):
                doubts.append(f"官方的{name}却不比链上{'多' if more > 0 else '少'}")
            elif more < 0 and -gap < least - OFFICIAL_TOL:
                doubts.append(f"官方的{name}只少 {f6(-gap)}，不到最小的 {-more:,} 笔的合计 {f6(least)}")
            elif more < 0 and -gap > (most := sum(heapq.nlargest(-more, (f[field] for f in fills)), D0)) + OFFICIAL_TOL:
                doubts.append(f"官方的{name}少了 {f6(-gap)}，超过最大的 {-more:,} 笔的合计 {f6(most)}，不只是少记了这几笔")
            elif more > 0 and abs(gap - extra[field]) > OFFICIAL_TOL:
                doubts.append(f"官方的{name}多 {f6(gap)}，而那几行合计是 {f6(extra[field])}")
        maybe, doubt = "可能是" if doubts else "", f"（{'；'.join(doubts)}）" if doubts else ""
        proof = "链上余额恒等式成立" + ("" if not api.get("both") else (
            "，对照过的交易成交条数都与接口账本相同" if loose else "，逐笔交易的成交条数与接口账本相同"))
        whole = bool(api.get("both")) and not loose          # 每一笔都对照过，才说得出“没有漏”
        if more < 0:
            if not said or -more > max(D1, have * Decimal(str(self.cfg.get("reconcile.total_error_pct", 1))) / 100):
                return
            known = "official_undercounts"
            # 接口漏掉、由链上补回的成交不在官方的列表里
            listed = api["status"] == "passed" and not self.storage.count(
                "chain_extra_events", "wallet = ? AND kind = 'FILL'", [wallet])
            why = (f"{maybe}官方少记了 {-more:,} 笔{doubt}。{proof}：链上数到的每一笔都是真的" + ("，也没有漏" if whole else "")
                   + ("，官方自己的成交列表同样有这些笔" if listed and whole else ""))
        else:
            if len(repeats) != more:
                return
            known = "official_counts_repeats"
            count["repeats"] = {k: f6(v) for k, v in extra.items()}
            why = (f"官方多出来的 {more:,} 笔，正好是接口重复列出（或链上不存在）、已按链上回执剔除的 {len(repeats):,} 笔：{maybe}官方把它们也算"
                   f"进去了{doubt}。{proof}" + ("，链上的数没有漏" if whole else ""))
        count.update(status="not_checked", needs_review=True, known=known, certain=not doubts, by=abs(more), why=why,
                     detail="待人工复核：" + why + "。" + count["detail"].removeprefix("未通过："))

    def _repeated_totals(self, wallet: str, repeats: list[dict], effects: list[dict]) -> dict[str, Decimal]:
        """接口重复列出的几行合计多少份额、成交额（份额 × 价格，不含手续费）和手续费：官方要是多算了一遍，多的就是这些。
        链上有同一笔成交的，取链上的数（旧合约的手续费取接口账本的：日志里的是退还之前的数）；没有的由接口那一行算。"""
        mine = {(e["tx_hash"], str(f["token"]), f["side"], f["shares"]): f for e in effects for f in e["own_fills"]}
        paid = {(r[0], str(r[1]), r[2]): r[3] or D0 for r in self.storage.rows(
            "SELECT tx_hash, token_id, side, fee_usdc FROM fact_trades WHERE query_wallet = ? AND tx_hash IN (SELECT UNNEST(?))",
            [wallet, sorted({r["tx_hash"] for r in repeats})])}
        out = {"shares": D0, "cash": D0, "fees": D0}
        for r in repeats:
            f = mine.get((r["tx_hash"], str(r["token_id"]), r["side"], r["size"]))
            cash = f["cash"] if f else q6(r["size"] * (r["price"] or D0))
            fee = f["fee"] or D0 if f and f.get("v2") else paid.get((r["tx_hash"], str(r["token_id"]), r["side"]))
            out["shares"] += r["size"]
            out["cash"] += cash
            out["fees"] += abs(r["usdc"] - cash) if fee is None else fee
        return out

    @staticmethod
    def _as_of(effects: list[dict], rows: list[dict], meta: dict[str, dict], marks: dict[str, tuple],
               keep) -> dict[str, Any]:
        """成交表截到某一刻的那一份：keep(区块, 时间) 说明留哪些交易。盈亏重算一遍。compute_pnl 会把已实现盈亏和成交后的
        持仓写回每一行，所以这里用副本，不动成交表。"""
        part = [dict(r) for r in rows if keep(r["block_number"], r.get("_ts"))]
        return {"rows": part, "pnl": compute_pnl(part, meta, marks),
                "effects": [e for e in effects if keep(e["block_number"], e["block_ts"])]}

    def _cutoff(self, effects: list[dict], rows: list[dict], meta: dict[str, dict], marks: dict[str, tuple],
                stats: dict, hi: int, pnl: dict) -> dict[str, Any]:
        """官方统计的截止点，以及链上算到那里的数字。

        官方的 all_time_pnl 只统计到它的 source_block。这之后钱包在链上还有交易时，把成交表截到那个区块重算一遍
        盈亏（applied=True），核对时拿这一份去比；没有 source_block 时按截止时刻截；两个都没有就算不到截止点
        （computable=False）。later：截止之后动了资金或份额的交易数。scan_short：官方截止晚于扫描终点。
        uncertain：截止时还持有、当时可能还没结算的份额合计。官方当时按市价给它们估值，这里重算不出来；一份的价值在 0 和
        1 之间，所以最多造成这么多差额。截止之后没有交易的钱包同样有这个问题（市价一直在变），也要算。
        fills、covered：链上的成交笔数，以及其中在截止点之前、官方统计覆盖到的（算不到截止点时是 None）。lag：截止点比最后一笔
        成交早多少秒，全都覆盖到时是 0，区块时间取不到时是 None。empty：官方统计有应答、却一笔成交都没有覆盖到时说明原因，
        这样的统计按“官方统计为空”处理，不拿“算到区块 0”的 0 去比官方的 0。"""
        from pm_data.clean import iso, unix
        atp = stats.get("all_time_pnl") or {}
        cut_b, cut_ts = atp.get("source_block"), unix(atp.get("timestamp"))
        if cut_b is not None:
            cut_ts = cut_ts or None                                   # 有截止区块时，时刻是 0 就是没有给
        fills = sum(len(e["own_fills"]) for e in effects)
        out: dict[str, Any] = {"block": int(cut_b) if cut_b is not None else None, "ts": cut_ts, "basis": None,
                               "computable": True, "later": 0, "applied": False, "rows": None, "effects": None,
                               "pnl": None, "uncertain": D0, "uncertain_tokens": 0,
                               "scan_short": cut_b is not None and int(cut_b) > hi,
                               "fills": fills, "covered": None, "lag": None, "empty": ""}
        live = [e for e in effects if e["type"] != "NOOP"]
        if cut_b is not None:
            out["basis"] = "block"
            keep = lambda blk, ts: blk <= int(cut_b)                  # noqa: E731
        elif cut_ts is not None and all(e["block_ts"] is not None for e in live):
            out["basis"] = "time"
            keep = lambda blk, ts: ts is None or int(ts) <= cut_ts    # noqa: E731
        else:
            out["computable"] = False
            if fills and atp.get("trade_count") is not None and int(atp["trade_count"]) == 0:
                out.update(covered=0, empty=f"没有给出截止点，成交笔数是 0，而链上有 {fills:,} 笔成交")
            return out
        after = [e for e in live if not keep(e["block_number"], e["block_ts"])]
        missed = [e["block_ts"] for e in after if e["own_fills"]]
        out["covered"] = fills - sum(len(e["own_fills"]) for e in after)
        if fills and not out["covered"]:
            where = f"区块 {int(cut_b):,}" if cut_b is not None else (f"{iso(cut_ts)} UTC" if cut_ts else "时刻 0")
            out["empty"] = f"它的截止点（{where}）之前链上没有任何成交，而链上有 {fills:,} 笔成交"
            return out
        if cut_b is not None and (cut_ts is None or any(e["block_ts"] is not None and e["block_ts"] <= cut_ts for e in after)):
            # 只给了截止区块；或者给的时刻比截止区块之后的交易还晚（区块停住了，时刻还在走）。官方的数是算到区块的，时间以区块为
            # 准。不知道截止时刻的话，早就结算、输掉没赎回的份额也会被当成“可能还没结算”
            cut_ts = out["ts"] = self._block_ts(int(cut_b))
        out["lag"] = 0 if not missed else (None if cut_ts is None or None in missed else max(missed) - cut_ts)
        out["later"] = len(after)
        if after:
            out.update(applied=True, **self._as_of(effects, rows, meta, marks, keep))
            pnl = out["pnl"]
        held = {t: v["held"] for t, v in pnl["by_token"].items() if v["held"] > 0}
        for tok, qty in held.items():
            if not settled_by(meta.get(tok), cut_ts):
                out["uncertain"] += qty
                out["uncertain_tokens"] += 1
        out["uncertain"] = q6(out["uncertain"])
        return out

    def _ledger_cut(self, wallet: str, effects: list[dict], rows: list[dict], meta: dict[str, dict],
                    marks: dict[str, tuple]) -> dict[str, Any] | None:
        """接口账本只到“现在减 10 分钟”，链上扫到最新区块：一直在交易的钱包，两边总差最近的几笔。账本截止之后链上还有
        交易时，返回链上算到账本截止时刻的那一份（later 是之后的交易数），核对报告拿它与接口账本比；没有就返回 None。"""
        end = self.storage.one("SELECT MIN(covered_to) FROM feed_state WHERE wallet = ?", [wallet])
        if end is None or not self.storage.count("ledger_full", "wallet = ?", [wallet]):
            return None
        later = sum(1 for e in effects if e["type"] != "NOOP" and e["block_ts"] is not None and e["block_ts"] > int(end))
        if not later:
            return None
        return {"later": later, **self._as_of(effects, rows, meta, marks,
                                              lambda blk, ts: ts is None or int(ts) <= int(end))}

    def _pnl_vs_official(self, pnl: dict, rewards: Decimal, stats: dict, err: str | None, cutoff: dict,
                         scan_short: bool = False, idle: bool = False) -> dict:
        """累计盈亏对官方。官方截止之后链上还有交易时，比的是链上算到官方截止区块的数（见 _cutoff）。差额超出判定标准时：
        不超过“标准 + 截止时可能还没结算的份额”的没有核对（带 unavailable，退出码 3），再大就是未通过。idle 见 _trade_count。"""
        out = {"id": "pnl_vs_official", "title": "累计盈亏对官方 All-Time PnL（position_pnl）",
               "chain_trading_pnl": f6(pnl["total"]), "chain_economic_pnl": f6(pnl["total"] + rewards)}
        atp = stats.get("all_time_pnl") or {}
        gap = stats_gap(stats) if atp.get("position_pnl") is None else cutoff.get("empty")
        if err or gap:
            out.update(status="not_checked", unavailable=bool(err) or not idle, detail="没有核对：" + (
                f"官方统计取不到（{err}）" if err else (
                    NO_STATS_IDLE if idle else f"官方统计为空（/v2/user-stats 有应答，但{gap}）")))
            return out
        from pm_data.clean import iso
        rc = self.cfg.get("reconcile") or {}
        official = dec(atp.get("position_pnl")) - dec(atp.get("realized_combo_pnl"), D0) - dec(atp.get("realized_lp_pnl"), D0)
        econ = dec(atp.get("economic_pnl"))
        applied = bool(cutoff.get("applied"))
        use = cutoff["pnl"] if applied else pnl
        diff = use["total"] - official
        small = abs(official) < Decimal(str(rc.get("small_total_usdc", 100)))
        tol = Decimal(str(rc.get("small_abs_usdc", 1))) if small else abs(official) * Decimal(str(
            rc.get("total_error_pct", 1))) / 100
        rel = None if official == 0 else diff / abs(official) * 100
        ok = abs(diff) <= tol
        out.update(official_position_pnl=f6(official), official_economic_pnl=f6(econ), diff=f6(diff),
                   relative_pct=None if rel is None else f"{rel:.4f}", tolerance=f6(tol))
        head = ""
        if applied:
            where = f"区块 {cutoff['block']:,}" if cutoff["basis"] == "block" else f"{iso(cutoff['ts'])} UTC"
            out.update(chain_trading_pnl_at_cutoff=f6(use["total"]), cutoff_block=cutoff["block"],
                       txs_after_cutoff=cutoff["later"])
            head = (f"官方统计截止于{where}，这之后钱包在链上还有 {cutoff['later']:,} 笔交易，所以拿链上算到官方截止区块的数去比"
                    f"（算到扫描终点是 {f6(pnl['total'])}）。")
        text = (head + f"链上重建的成交盈亏 {f6(use['total'])}，官方 position_pnl {f6(official)}，差额 {f6(diff)}"
                + ("" if rel is None else f"（相对 {rel:.2f}%）")
                + ("" if econ is None else f"（官方含返佣的 economic_pnl {f6(econ)} 在真实盈亏核对的“含返佣的盈亏”一项里比）")
                + f"。判定标准：差额不超过 {f6(tol)}（"
                + ("官方盈亏绝对值不到 100 USDC，按相差 ≤ 1 USDC" if small else f"总额误差 ≤ {rc.get('total_error_pct', 1)}%") + "）")
        if ok:
            out.update(status="passed", detail="通过：" + text)
        elif not cutoff.get("computable", True):
            out.update(status="not_checked", unavailable=True, detail=(
                "没有核对：官方统计没有给出截止区块，也没有截止时刻，无法把链上的数字算到同一时刻。" + text))
        elif scan_short:
            out.update(status="not_checked", needs_review=True, detail=(
                "没有核对：扫描终点早于官方统计，官方多出来的成交不在扫描范围里。重新执行以扫到最新区块。" + text))
        elif cutoff["uncertain"] > 0 and abs(diff) <= tol + cutoff["uncertain"]:
            out.update(status="not_checked", unavailable=True, uncertain_shares=f6(cutoff["uncertain"]), detail=(
                f"没有核对：官方截止时钱包还持有 {cutoff['uncertain_tokens']:,} 个代币共 {f6(cutoff['uncertain'])} 份，"
                f"当时可能还没有结算。官方按当时的市价给它们估值，这里重算不出来，最多造成 {f6(cutoff['uncertain'])} "
                f"的差额" + (f"（其中 {use['price_missing']} 个现在也取不到市价）" if use["price_missing"] else "")
                + "。等这些市场结算、官方统计更新之后重新执行。" + text))
        else:
            out.update(status="failed", detail="未通过：" + (
                f"差额超过判定标准加上截止时可能还没结算的 {f6(cutoff['uncertain'])} 份（一份的估值最多差 1 USDC）。"
                if cutoff["uncertain"] > 0 else "") + text)
        return out

    def _compare_api(self, wallet: str, d, effects: list[dict], hi_ts: int | None,
                     lo_ts: int | None = None, bounded: bool = False) -> tuple[dict, set[str] | None, set[str]]:
        """与官方接口账本逐交易对照。返回 (这一项的结论, 两边不相等或只在一边有的交易, 手续费差一个最小单位、算相等的交易)；没有做
        对照时第二个是 None。
        现金相差多少仍算相等，只看接口的小数位数能造成多少：每行最多 0.000001（金额只有 6 位小数），旧合约的成交再加 份额 ×
        0.0000000001（价格只有 10 位小数）。旧合约上按费率表算手续费的卖出，算出来的数可能刚好跨过截断点，所以再差一个最小单位也算
        相等，单独计数（fee_step，现金差合计 fee_step_cash）；这类卖出里占得多时提示检查费率表。rounding_cash：算相等的交易，现金差的
        绝对值合计。fills_unequal：现金和份额之外，两边数到的成交条数不同的交易（只计数，不影响这一项的结论），其中 fills_fewer 是链上
        数到的少。
        hi_ts、lo_ts：扫描终点和起点区块的时间。晚于终点、早于起点的接口交易不在这次扫描的范围里：单独计数，
        不算“接口有、链上没有”，也不写进 chain_tx_checks。有早于起点的接口交易时，这一项只核对了一部分。
        bounded：扫描的起点不是创世块。终点的时间取不到、或者有起点而起点的时间取不到时，只在接口里出现的交易分不清是不在
        范围里还是链上没有：计入 range_unknown，不写 missing_onchain，这一项记“没有核对”，按接口不可用算。"""
        from pm_data.build.trades import PRICE_STEP, FeeRules, apply_chain_checks, proxy_wallets
        out = {"id": "chain_vs_api", "title": "与官方接口账本的逐交易对照", "both": 0, "api_only": 0,
               "chain_only_nonzero": 0, "chain_only_noop": 0, "mismatch": 0, "fee_step": 0, "fills_unequal": 0, "fills_fewer": 0,
               "after_api_cutoff": 0, "after_scan_end": 0, "before_scan_start": 0, "range_unknown": 0, "partial": False, "examples": {}}
        path = d / "chain_vs_api.csv"
        names = ("tx_hash", "presence", "block_number", "timestamp_utc", "chain_type", "api_types", "chain_cash",
                 "api_cash", "cash_diff", "cash_equal", "shares_equal", "max_share_diff", "tokens", "note")

        def skip(reason: str) -> tuple[dict, None, set]:
            path.write_text(",".join(names) + "\n", encoding="utf-8")
            out.update(status="not_checked", detail=f"没有做：{reason}")
            return out, None, set()
        if not self.storage.count("ledger_full", "wallet = ?", [wallet]):
            return skip("数据库里没有这个钱包的接口账本（先执行 pm-data run，或用 pm-data run --chain 一次做完）")
        if proxy_wallets(self.storage, wallet) != [wallet]:
            return skip("这个账户名下有多个钱包，接口账本是合在一起的，不能与单个地址的链上记录逐笔对照")
        span = self.storage.rows("SELECT MAX(covered_from), MIN(covered_to) FROM feed_state WHERE wallet = ?", [wallet])
        if span and span[0][0] is not None and int(span[0][0]) > 1:
            return skip("接口账本只拉取了时间窗口，不是全部历史")
        api_end = int(span[0][1]) if span and span[0][1] is not None else None
        api_cash = {r[0]: (r[1] or D0, r[2], r[3]) for r in self.storage.rows(
            "SELECT tx_hash, SUM(cash_delta), MIN(ts), string_agg(DISTINCT event_type, '+' ORDER BY event_type) "
            "FROM ledger_full WHERE wallet = ? AND tx_hash IS NOT NULL GROUP BY 1", [wallet])}
        api_sh: dict[str, dict[str, Decimal]] = defaultdict(dict)
        for tx, tok, q in self.storage.rows(
                "SELECT tx_hash, token_id, SUM(share_delta) FROM ledger_full WHERE wallet = ? AND tx_hash IS NOT NULL "
                "AND token_id IS NOT NULL GROUP BY 1, 2 HAVING SUM(share_delta) <> 0", [wallet]):
            api_sh[tx][tok] = q
        n_fills = dict(self.storage.rows("SELECT tx_hash, COUNT(*) FROM fact_trades WHERE query_wallet = ? GROUP BY 1",
                                         [wallet]))
        no_hash = self.storage.count("ledger_full", "wallet = ? AND tx_hash IS NULL", [wallet])
        rules = FeeRules.from_config(self.cfg)
        n_cash = dict(self.storage.rows("SELECT tx_hash, COUNT(*) FROM ledger_full WHERE wallet = ? AND tx_hash IS NOT NULL "
                                        "AND cash_delta <> 0 GROUP BY 1", [wallet]))
        legacy = {r[0]: (r[1], r[2]) for r in self.storage.rows(
            "SELECT tx_hash, SUM(COALESCE(gross_size, token_amount)), SUM(CASE WHEN fee_basis <> 'schedule' THEN 0 WHEN ts < ? "
            "THEN CAST(? AS DECIMAL(38, 6)) ELSE CAST(? AS DECIMAL(38, 6)) END) FROM fact_trades WHERE query_wallet = ? AND ts < ? "
            "GROUP BY 1", [rules.decimals_change, *rules.steps, wallet, rules.v2_cutover])}
        lines, results = [], {}
        rounding_cash, step_cash, unequal, steps, scheduled = D0, D0, set(), set(), 0
        seen = set()
        early: list[str] = []
        for e in effects:
            tx = e["tx_hash"]
            seen.add(tx)
            base = {"tx_hash": tx, "block_number": e["block_number"], "timestamp_utc": _ts_text(e["block_ts"]),
                    "chain_type": e["type"], "chain_cash": e["cash"], "tokens": len(e["shares"])}
            if tx not in api_cash:
                zero = e["cash"] == 0 and not e["shares"]
                if not zero and api_end is not None and e["block_ts"] is not None and e["block_ts"] > api_end:
                    out["after_api_cutoff"] += 1
                    lines.append({**base, "presence": "chain_only", "note": "晚于接口账本的截止时刻，不算接口漏掉"})
                    continue
                key = "chain_only_noop" if zero else "chain_only_nonzero"
                out[key] += 1
                if not zero:
                    unequal.add(tx)
                out["examples"].setdefault(key, []).append(
                    {"tx_hash": tx, "type": e["type"], "cash": f6(e["cash"]),
                     "shares": {t: f6(q) for t, q in e["shares"].items()}})
                lines.append({**base, "presence": "chain_only",
                              "note": "不动资金和份额（NOOP）" if zero else "接口漏掉：链上有、接口没有、金额或份额不为 0"})
                continue
            a_cash, a_ts, a_types = api_cash[tx]
            cash_diff = q6(e["cash"] - a_cash)
            toks = set(e["shares"]) | set(api_sh.get(tx, {}))
            sh_diff = max((abs(e["shares"].get(t, D0) - api_sh.get(tx, {}).get(t, D0)) for t in toks), default=D0)
            v1_shares, fee_unit = legacy.get(tx, (D0, D0))
            slack = MICRO * max(1, n_cash.get(tx, 0)) + v1_shares * PRICE_STEP
            ok_cash, ok_sh = abs(cash_diff) <= slack + fee_unit, sh_diff <= MICRO
            stepped = ok_cash and abs(cash_diff) > slack
            n_own, n_api = len(e["own_fills"]), n_fills.get(tx, 0)
            out["both"] += 1
            scheduled += int(fee_unit > 0)
            out["fills_unequal"] += int(n_own != n_api)
            out["fills_fewer"] += int(n_own < n_api)
            if ok_cash and ok_sh:
                rounding_cash += abs(cash_diff)
                if stepped:
                    steps.add(tx)
                    step_cash += abs(cash_diff)
            else:
                unequal.add(tx)
                out["mismatch"] += 1
                out["examples"].setdefault("mismatch", []).append(
                    {"tx_hash": tx, "type": e["type"], "cash_diff": f6(cash_diff), "max_share_diff": f6(sh_diff)})
            lines.append({**base, "presence": "both", "api_types": a_types, "api_cash": a_cash, "cash_diff": cash_diff,
                          "cash_equal": "true" if ok_cash else "false", "shares_equal": "true" if ok_sh else "false",
                          "max_share_diff": sh_diff, "note": "；".join(
                              (["旧合约卖出的手续费差一个最小单位，算相等"] if stepped else [])
                              + ([f"两边数到的成交条数不同：链上 {n_own}，接口 {n_api}"] if n_own != n_api else [])) or None})
            one = len(e["own_fills"]) == 1 and n_fills.get(tx) == 1
            results[tx] = {"status": "verified_chain" if ok_cash and ok_sh else "mismatch_amount",
                           "detail": None if ok_cash and ok_sh else f"chain-recover: cash_diff={cash_diff}; "
                                                                    f"share_diff={sh_diff}",
                           "block": e["block_number"], "block_ts": e["block_ts"],
                           "maker": e["own_fills"][0]["maker"] if one else None,
                           "taker": e["own_fills"][0]["taker"] if one else None,
                           "event_index": e["own_fills"][0]["log_index"] if one else None,
                           "shift": bool(a_ts is not None and e["block_ts"] is not None and int(a_ts) != int(e["block_ts"]))}
        for tx in sorted(set(api_cash) - seen):
            a_cash, a_ts, a_types = api_cash[tx]
            row = {"tx_hash": tx, "presence": "api_only", "timestamp_utc": _ts_text(a_ts), "api_types": a_types,
                   "api_cash": a_cash, "tokens": len(api_sh.get(tx, {}))}
            if hi_ts is not None and a_ts is not None and int(a_ts) > hi_ts:
                out["after_scan_end"] += 1
                lines.append({**row, "note": "晚于扫描终点，不在这次扫描的范围里"})
                continue
            if lo_ts is not None and a_ts is not None and int(a_ts) < lo_ts:
                out["before_scan_start"] += 1
                early.append(tx)
                lines.append({**row, "note": "早于扫描起点，不在这次扫描的范围里（没有对照）"})
                continue
            if hi_ts is None or (bounded and lo_ts is None):
                out["range_unknown"] += 1
                lines.append({**row, "note": "扫描起点或终点的区块时间取不到，分不清是不在扫描范围里还是链上没有（没有对照）"})
                continue
            out["api_only"] += 1
            unequal.add(tx)
            out["examples"].setdefault("api_only", []).append({"tx_hash": tx, "types": a_types, "cash": f6(a_cash)})
            lines.append({**row, "note": "接口有、链上没有"})
            results[tx] = {"status": "missing_onchain", "detail": "chain-recover: 链上的记录里没有这笔交易",
                           "block": None, "block_ts": None, "maker": None, "taker": None, "event_index": None,
                           "shift": False}
        fmt = {k: f6 for k in ("chain_cash", "api_cash", "cash_diff", "max_share_diff")}
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(",".join(names) + "\n")
            for ln in lines:
                fh.write(csv_line(names, ln, fmt) + "\n")
        for k in out["examples"]:
            out["examples"][k] = out["examples"][k][:20]
        out["ledger_rows_without_tx_hash"], out["rounding_cash"] = no_hash, f6(rounding_cash)
        out["fee_step"], out["fee_step_cash"] = len(steps), f6(step_cash)
        self._save_tx_checks(wallet, results, getattr(self, "_gas", None), drop=early)
        apply_chain_checks(self.storage, wallet)
        ok = out["api_only"] == 0 and out["chain_only_nonzero"] == 0 and out["mismatch"] == 0
        # 起点晚于钱包的第一笔交易：范围之内没有问题也只核对了一部分，不能算通过；分不清在不在范围里的同样
        unknown = out["range_unknown"]
        out["partial"] = bool(early or unknown)
        out["status"] = "failed" if not ok else ("not_checked" if early or unknown else "passed")
        if out["status"] == "not_checked" and unknown:
            out["unavailable"] = True
        head = "未通过" if not ok else ("没有核对（部分）" if early or unknown else "通过")
        out["detail"] = (
            f"{head}：" + (f"起点晚于钱包的第一笔交易，更早的部分没有对照（{len(early):,} 笔接口交易早于扫描起点）。" if early else "")
            + (f"扫描起点或终点的区块时间取不到，{unknown:,} 笔只在接口里出现的交易分不清是不在扫描范围里还是链上没有，没有对照；"
               f"节点恢复后重新执行。" if unknown else "") + ("扫描范围之内：" if early else "")
            + f"两边都有 {out['both']:,} 笔，其中现金或份额不相等 {out['mismatch']:,} 笔"
            + (f"（另有 {len(steps):,} 笔旧合约的卖出，手续费按费率表算，与链上差一个最小单位，合计 {f6(step_cash)}，算相等"
               + (f"。这类卖出一共 {scheduled:,} 笔，占 {len(steps) / scheduled:.0%}：价格的零头造成不了这么多，检查配置 fees.rate_terms、"
                  f"fees.fee_decimals" if len(steps) >= 3 and len(steps) > scheduled * 0.05 else "") + "）" if steps else "")
            + (f"（{out['fills_unequal']:,} 笔两边数到的成交条数不同）" if out["fills_unequal"] else "") + "；"
            f"接口有、链上没有 {out['api_only']:,} 笔；链上有、接口没有 {out['chain_only_nonzero'] + out['chain_only_noop']:,} 笔"
            f"（接口漏掉的 {out['chain_only_nonzero']:,} 笔，不动资金和份额的 NOOP {out['chain_only_noop']:,} 笔）"
            + (f"；另有 {out['after_api_cutoff']:,} 笔晚于接口账本的截止时刻" if out["after_api_cutoff"] else "")
            + (f"；{out['after_scan_end']:,} 笔接口交易晚于扫描终点" if out["after_scan_end"] else "")
            + (f"；接口账本里有 {no_hash:,} 行没有交易哈希（推断出来的拆分），无法逐笔对照" if no_hash else ""))
        return out, unequal, steps

    def _save_tx_checks(self, wallet: str, results: dict[str, dict], gas: dict | None = None,
                        drop: list[str] | None = None) -> None:
        """逐交易的对照结果存进 chain_tx_checks（重新 build 时自动套用）。已有的 gas 等字段保留。
        drop：这次不在扫描范围里的接口交易。以前的版本会把早于扫描起点的交易记成 missing_onchain：
        这样的旧记录在这里清掉，事实表里的标记也改回 api_only。"""
        from pm_data.storage import utcnow_naive
        stale = "status = 'missing_onchain' AND detail LIKE 'chain-recover:%'"
        for i in range(0, len(drop or []), 500):
            part = list(drop[i:i + 500])
            marks_ = ",".join("?" * len(part))
            with self.storage.lock:
                self.storage.execute(f"DELETE FROM chain_tx_checks WHERE query_wallet = ? AND {stale} AND tx_hash IN "
                                     f"({marks_})", [wallet] + part)
                for table in ("fact_trades", "fact_activity"):
                    self.storage.execute(
                        f"UPDATE {table} SET recon_status = 'api_only', recon_detail = NULL WHERE query_wallet = ? AND "
                        f"recon_status = 'missing_onchain' AND recon_detail LIKE 'chain-recover:%' AND tx_hash IN "
                        f"({marks_})", [wallet] + part)
        if not results and not gas:
            return
        gas = gas or {}
        old = {r["tx_hash"]: r for r in self.storage.dicts("SELECT * FROM chain_tx_checks WHERE query_wallet = ?",
                                                           [wallet])}
        now = utcnow_naive()
        rows = []
        for tx, r in results.items():
            o = old.pop(tx, None) or {}
            g = gas.get(tx) or (o.get("gas_used"), o.get("gas_price"))
            rows.append({"query_wallet": wallet, "tx_hash": tx, "status": r["status"], "detail": r["detail"],
                         "block_number": r["block"] if r["block"] is not None else o.get("block_number"),
                         "block_ts": r["block_ts"] if r["block_ts"] is not None else o.get("block_ts"),
                         "gas_used": g[0], "gas_price": g[1], "maker": r["maker"] or o.get("maker"),
                         "taker": r["taker"] or o.get("taker"),
                         "event_index": r["event_index"] if r["event_index"] is not None else o.get("event_index"),
                         "timestamp_shift": bool(r["shift"]), "checked_at_utc": now})
        for tx, o in old.items():
            if tx in gas and o.get("gas_used") is None:
                o = {**o, "gas_used": gas[tx][0], "gas_price": gas[tx][1]}
            rows.append(o)
        with self.storage.lock:                      # 一个事务：中间被杀，原来的整份还在（gas 只在这里存着）
            self.storage.execute("BEGIN TRANSACTION")
            try:
                self.storage.execute("DELETE FROM chain_tx_checks WHERE query_wallet = ?", [wallet])
                self.storage.insert_rows("chain_tx_checks", rows)
                self.storage.execute("COMMIT")
            except BaseException:
                self.storage.execute("ROLLBACK")
                raise

    @staticmethod
    def _previous(d) -> tuple[dict | None, tuple | None, tuple | None]:
        """上一次运行的摘要、它那张成交表的核心指纹，以及不含类别的指纹和逐行的类别（类别变了时说得出哪几笔）。要在这次写文件
        之前调用：逐行的类别从还没被覆盖的成交表现读，旧版本的摘要里没有指纹，也从它现算（文件要与摘要里记的 SHA-256 相符，否则不可信：
        上一次写完成交表、没写摘要就中断了）。"""
        import json
        try:
            prev = json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None, None, None
        if not isinstance(prev, dict):
            return None, None, None
        path = d / "polymarket_trades_full.csv"
        old = (prev.get("fingerprints") or {}).get("polymarket_trades_full.csv")
        try:
            same = old is not None and sha256_path(path) == old
        except OSError:
            same = False
        kinds: list[str] = []
        loose = core_fingerprint(path, kinds=kinds) if same else None
        cf = prev.get("content_fingerprint") or {}
        core = (str(cf["trades_core"]), int(cf["rows"])) if cf.get("trades_core") and cf.get("rows") is not None else (
            core_fingerprint(path) if same else None)
        if loose is None and cf.get("trades_core_without_type") and cf.get("rows") is not None:
            return prev, core, (str(cf["trades_core_without_type"]), int(cf["rows"]), None)
        return prev, core, loose and (*loose, kinds)

    @staticmethod
    def _fingerprint(d, key: dict, n_logs: int, n_rows: int, prev: dict | None = None,
                     prev_core: tuple | None = None, prev_loose: tuple | None = None) -> dict:
        """两个输出文件的 SHA-256，以及成交表的核心指纹（trades_core，见 core_fingerprint）。与上一次比较：
        来源和区块范围都相同时，原始日志必须完全相同，成交表的核心内容必须相同；起点相同、终点往后走了时，
        上一次范围里的内容应当原样留在两个文件的开头，比较这一段。成交表只有标签、结算价这类后补的列变了
        不算失败；原始日志没有变、只有交易的类别变了（后来取到了市场信息，或者配置里补了付款地址）也不算，写明是哪几笔。上一次运行的交叉核对或余额恒等式没有通过，或者（日志取自回执的来源）有取不到的回执时，它取到的日志
        本身就不全，内容不作为基准。"""
        import hashlib
        names = ("raw_chain_events.jsonl", "polymarket_trades_full.csv")
        raw_name, csv_name = names
        fps = {n: sha256_path(d / n) for n in names}
        core = core_fingerprint(d / csv_name) or ("", 0)
        out = {"id": "fingerprint", "title": "内容指纹（SHA-256）", **fps, "trades_core": core[0],
               "trades_core_without_type": (core_fingerprint(d / csv_name, kinds=[]) or ("",))[0], "compared_with_previous": False}
        text = "；".join(f"{n} {v}" for n, v in fps.items()) + f"；成交表核心内容 {core[0]}"
        old = (prev or {}).get("fingerprints") or {}
        same_start = bool(prev) and all(prev.get(k) == key[k] for k in ("wallet", "source", "from_block")) \
            and set(old) == set(names) and (key["source"] == "rpc-logs" or (
                prev.get("raw_events") or "full") == key.get("raw_events", "full"))
        bad_prev = [c for c in (prev or {}).get("failed_checks") or [] if c in ("cross_check", "balance_identity")]
        no_receipt = int((((prev or {}).get("step2") or {}).get("receipts") or {}).get("missing") or 0) \
            if key["source"] != "rpc-logs" else 0
        if same_start and (bad_prev or no_receipt):
            why = "、".join(([f"{'、'.join(bad_prev)} 没有通过"] if bad_prev else [])
                           + ([f"有 {no_receipt} 笔交易取不到回执"] if no_receipt else []))
            out.update(status="passed", detail=(
                f"已写出（上一次运行{why}，它取到的日志不全，内容不作为基准，没有比较）。{text}"))
            return out
        fix = ("。上一份摘要 chain_recovery.json 保留不动，这一次的另存为 chain_recovery.failed.json，下一次仍然与上一份比；"
               "确认这次的结果是对的，就删掉 chain_recovery.json 再执行一次")

        def trades_same(head_rows: int | None) -> tuple[bool, bool]:
            """成交表与上一次是否相同：(核心内容相同, 整个文件逐字节相同)。head_rows：只比开头这么多行。"""
            if head_rows is None:
                if fps[csv_name] == old[csv_name]:
                    return True, True
                return prev_core is not None and prev_core == core, False
            h = hashlib.sha256()
            with open(d / csv_name, "rb") as fh:
                for _ in range(head_rows + 1):
                    h.update(fh.readline())
            if h.hexdigest() == old[csv_name]:
                return True, True
            return prev_core is not None and prev_core == core_fingerprint(d / csv_name, head_rows), False

        def relabelled(head_rows: int | None) -> str:
            """成交表除了类别都没有变时，说明哪几笔的类别变了；不是这种情形返回空。"""
            import csv
            if prev_loose is None:
                return ""
            kinds: list[str] = []
            now = core_fingerprint(d / csv_name, head_rows, kinds)
            if now is None or now != prev_loose[:2]:
                return ""
            cause = "。后来取到了市场信息，或者改了配置（例如 chain.recover.reward_senders）时会这样"
            if prev_loose[2] is None:
                return "原始日志没有变，成交表里除了类别也没有变；上一次运行的成交表已经不在（中途中断过），说不出是哪几笔变了" + cause
            moved: dict[tuple[str, str], dict[str, None]] = {}
            with open(d / csv_name, encoding="utf-8", newline="") as fh:
                for r, was, is_now in zip(csv.DictReader(fh), prev_loose[2], kinds):
                    if was != is_now:
                        moved.setdefault((was, is_now), {})[r["tx_hash"]] = None
            return "原始日志没有变，成交表里除了类别也没有变；类别变了的：" + "；".join(
                f"{len(txs):,} 笔由 {was} 变成 {is_now}（{'、'.join(f'`{t}`' for t in list(txs)[:3])}{'…' if len(txs) > 3 else ''}）"
                for (was, is_now), txs in moved.items()) + cause
        label_note = "成交表里只有市场标签、结算价和按结算价分摊的列变了，核心内容（交易、类别、代币、份额、现金、手续费、区块）没有变"
        if same_start and prev.get("to_block") == key["to_block"]:
            out["compared_with_previous"] = True
            core_ok, exact = trades_same(None)
            changed = ([raw_name] if old[raw_name] != fps[raw_name] else []) + ([] if core_ok else [csv_name])
            if changed == [csv_name] and (why := relabelled(None)):
                out.update(status="passed", detail=f"通过：{why}。{text}")
            elif changed:
                out.update(status="failed", detail=(
                    f"未通过：同样的来源和区块范围，{'、'.join(changed)} 的内容与上一次不同{fix}。{text}"))
            else:
                out.update(status="passed", detail=(
                    "通过：与上一次同样范围的结果" + ("完全相同" if exact else f"相同（{label_note}）") + f"。{text}"))
            return out
        try:
            heads = {raw_name: int(prev["step2"]["logs"]), csv_name: int(prev["step3"]["rows"])}
            extended = same_start and int(prev["to_block"]) < key["to_block"]
        except (KeyError, TypeError, ValueError):
            heads, extended = {}, False
        if extended:
            out["compared_with_previous"] = True
            h = hashlib.sha256()
            with open(d / raw_name, "rb") as fh:
                for _ in range(heads[raw_name]):
                    h.update(fh.readline())
            core_ok, exact = trades_same(heads[csv_name])
            changed = ([raw_name] if h.hexdigest() != old[raw_name] else []) + ([] if core_ok else [csv_name])
            if changed == [csv_name] and (why := relabelled(heads[csv_name])):
                out.update(status="passed", detail=f"通过：上一次的范围（到区块 {int(prev['to_block']):,}）里，{why}。{text}")
            elif changed:
                out.update(status="failed", detail=(
                    f"未通过：上一次的范围（到区块 {int(prev['to_block']):,}）里，{'、'.join(changed)} 的内容与上一次不同"
                    f"{fix}。{text}"))
            else:
                out.update(status="passed", detail=(
                    f"通过：上一次的范围（到区块 {int(prev['to_block']):,}）里的内容原样在两个文件的开头，没有变化"
                    + ("" if exact else f"（{label_note}）")
                    + f"；这次新增日志 {n_logs - heads[raw_name]:,} 条、成交表 {n_rows - heads[csv_name]:,} 行。{text}"))
            return out
        out.update(status="passed", detail=f"已写出（没有同样起点的上一次结果可比；重复执行一次即可比较）。{text}")
        return out

    # ------------------------------------------------------------------ 两个来源逐交易比对（--source both）
    @staticmethod
    def _compare_sources(primary: list[dict], other: list[dict], empty: list[dict]) -> dict:
        """区块浏览器来源（回执）与日志扫描：交易哈希集合和每笔交易的净额。只在一边出现、且不动资金和份额的
        算 NOOP；不为 0 的算差异。两边都有的，现金净额和各代币的份额净额必须逐笔相等。"""
        a = {e["tx_hash"]: e for e in primary}
        b = {e["tx_hash"]: e for e in other}
        out = {"both": 0, "mismatch": [], "only_explorer_noop": len(empty), "only_explorer_nonzero": [],
               "only_scan_noop": 0, "only_scan_nonzero": []}
        for tx in sorted(set(a) | set(b)):
            ea, eb = a.get(tx), b.get(tx)
            if ea and eb:
                out["both"] += 1
                if ea["cash"] != eb["cash"] or ea["shares"] != eb["shares"]:
                    out["mismatch"].append({"tx_hash": tx, "explorer_cash": f6(ea["cash"]), "scan_cash": f6(eb["cash"])})
                continue
            e, side = (ea, "explorer") if ea else (eb, "scan")
            if e["cash"] == 0 and not e["shares"]:
                out[f"only_{side}_noop"] += 1
            else:
                out[f"only_{side}_nonzero"].append({"tx_hash": tx, "type": e["type"], "cash": f6(e["cash"]),
                                                    "tokens": len(e["shares"])})
        out["passed"] = not (out["mismatch"] or out["only_explorer_nonzero"] or out["only_scan_nonzero"])
        return out

    # ------------------------------------------------------------------ 主流程
    def run(self, wallet: str, source: str | None = None, from_block: int | None = None, to_block: int | None = None,
            force: bool = False, with_receipts: bool = False) -> dict[str, Any]:
        """四步依次执行，每步用 say 报告结果，文件写进 <数据目录>/chain_recovery/<钱包>/。
        返回摘要（同时写成 chain_recovery.json；内容指纹未通过时写成 chain_recovery.failed.json，上一份保留）；
        `exit_code`：全部通过 0，节点或接口不可用 3，任何校验未通过 4，没有未通过但真实盈亏核对“待人工复核” 4。
        节点全部失败时抛 NodeFailure（已完成的进度保留，重新执行会接着做）。"""
        import json
        from pm_data.collectors.chain import NodeFailure
        from pm_data import pnl_recon
        wallet = wallet.lower()
        explicit = source is not None                 # 使用者自己写了来源，还是只是默认值
        source = self.resolve_source(source)
        ctx = make_ctx(self.cfg, wallet)
        ls = self.cfg.get("chain.logs_scan") or {}
        raw_mode = str(self.cfg.get("chain.recover.raw_events", "wallet")).lower()
        self._free_space()
        reused = False
        if from_block is None and not force:
            # 没写起点：沿用这个钱包上一次的起点（只扫新增的区块）；从没扫过才用配置里的默认起点
            names = ["rpc-logs", "etherscan"] if source == "both" else [source]
            marks_ = ",".join("?" * len(names))
            prev = self.storage.one(f"SELECT MIN(start_block) FROM chain_scan_state WHERE wallet = ? AND source IN "
                                    f"({marks_})", [wallet] + names)
            if prev is None:
                # 这个来源还没做过（例如刚配了密钥，默认来源从日志扫描换成了区块浏览器）：沿用另一个来源的起点，
                # 不回到配置里的默认起点
                prev = self.storage.one("SELECT MIN(start_block) FROM chain_scan_state WHERE wallet = ?", [wallet])
            if prev is not None:
                from_block, reused = int(prev), True
        lo = int(from_block if from_block is not None else ls.get("start_block", 0))
        conf = int(ls.get("confirmations", 64))
        if to_block is None:
            hi = self.chain.block_number() - conf
        else:
            hi = int(to_block)
            try:                                      # 终点不能超过已确认的最新区块：还没出的区块不能记成“已经取过”
                confirmed = self.chain.block_number() - conf
            except NodeFailure:
                confirmed = None                      # 节点问不到就不拦；真要取数时同样会报节点不可用
            if confirmed is not None and hi > confirmed:
                raise RecoverUsageError(f"--to-block {hi:,} 超过了已确认的最新区块 {confirmed:,}"
                                        f"（最新区块减去 {conf} 个确认）")
        if hi < lo:
            raise RecoverUsageError(f"终点区块 {hi:,} 比起点 {lo:,} 还早")
        d = self.out_dir(wallet)
        say = self.say
        say(f"链上重建 {wallet}：来源 {source}，区块 {lo:,} 至 {hi:,}" + ("（起点沿用上一次的）" if reused else ""))
        key = {"wallet": wallet, "source": source, "from_block": lo, "to_block": hi, "raw_events": raw_mode}
        res: dict[str, Any] = {**key, "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                               "pm_data_version": self.version, "run_id": self.run_id}

        # ---------------------------------------------------------------- STEP 1 交易索引
        step1: dict[str, Any] = {"source": source}
        found_by: dict[str, set] = defaultdict(set)
        scan_logs: list[dict] = []
        acct: list[dict] = []
        cross = None
        if source in ("rpc-logs", "both"):
            st = self.scanner.scan(wallet, lo, hi, force=force)
            step1["rpc_logs"] = st
            say(f"STEP 1 交易索引（按钱包地址扫描日志）：请求 {st['requests']:,} 次（其中失败 {st['failed_requests']:,} 次），"
                f"日志 {st['logs']:,} 条，交易 {st['txs']:,} 笔；节点 {'、'.join(st['hosts']) or '（没有新的区块要扫）'}"
                + ("；接着上次的断点" if st["resumed"] else ""))
            cross = self.scanner.verify_coverage(wallet, lo, hi)
            say(f"  交叉核对：{cross['note']}")
            scan_logs = self._scan_logs(wallet, lo, hi)
            by_pos: Counter = Counter()
            for lg in scan_logs:
                for i in (1, 2, 3):
                    if len(lg["topics"]) > i and lg["topics"][i] == ctx.pad:
                        found_by[lg["tx_hash"]].add(f"topic{i}")
                        by_pos[i] += 1
            st["logs_by_position"] = {i: by_pos[i] for i in (1, 2, 3)}
        if source in ("etherscan", "both"):
            st = self.explorer.index(wallet, lo, hi, force=force)
            step1["etherscan"] = st
            acct = self.explorer.transactions(wallet, lo, hi)
            for a in acct:
                found_by[a["tx_hash"]].update(a["actions"])
            say("STEP 1 交易索引（区块浏览器账户接口）：请求 " + f"{st['requests']:,} 次；"
                + "，".join(f"{k} {v['rows']:,} 行" for k, v in st["actions"].items())
                + f"；合并去重后 {len(acct):,} 笔交易" + ("；接着上次的断点" if st.get("resumed") else ""))
            limit = int(self.cfg.get("chain.etherscan.max_txs_default", 50000))
            if not explicit and len(acct) > limit:
                # 只是因为配置了密钥才默认走这条路：交易这么多时不闷头取回执，也不悄悄换来源，让使用者自己定
                raise RecoverUsageError(
                    f"这个钱包在区块浏览器上有 {len(acct):,} 笔交易，超过了 chain.etherscan.max_txs_default（{limit:,}）。"
                    f"交易很多，逐笔取回执要很久：明确写 --source etherscan 继续，或用 --source rpc-logs"
                    f"（pm-data run --chain 里对应的是 --chain-source）")

        # ---------------------------------------------------------------- STEP 2 事件提取
        step2: dict[str, Any] = {}
        empty: list[dict] = []
        self._gas = {}
        missing_receipts: list[str] = []
        receipt_gaps: list = []
        if source == "rpc-logs":
            logs = scan_logs
            if with_receipts:
                rlogs, rinfo = self._receipt_logs(sorted({lg["tx_hash"] for lg in logs}), ctx)
                self._gas, missing_receipts = rinfo["gas"], rinfo["missing"]
                seen = {(lg["tx_hash"], lg["log_index"]) for lg in logs}
                named = {(lg["tx_hash"], lg["log_index"]) for lg in rlogs if ctx.pad in lg["topics"][1:4]}
                receipt_gaps = sorted(named ^ seen)
                step2["receipts"] = {"fetched": rinfo["receipts"], "missing": len(missing_receipts),
                                     "failed_status": rinfo["failed_status"], "log_set_differences": len(receipt_gaps)}
        else:
            logs, rinfo = self._receipt_logs([a["tx_hash"] for a in acct], ctx, keep_all=raw_mode == "full")
            self._gas, missing_receipts = rinfo["gas"], rinfo["missing"]
            with_logs, gone = {lg["tx_hash"] for lg in logs}, set(missing_receipts)
            empty = [{**a, "log_count": rinfo["log_counts"].get(a["tx_hash"], 0)} for a in acct
                     if a["tx_hash"] not in with_logs and a["tx_hash"] not in gone]
            step2["receipts"] = {"fetched": rinfo["receipts"], "missing": len(missing_receipts),
                                 "failed_status": rinfo["failed_status"],
                                 "without_logs": sum(1 for x in empty if not x["log_count"]),
                                 "without_wallet_logs": sum(1 for x in empty if x["log_count"]),
                                 "logs_seen": rinfo["logs_seen"]}
        step2["raw_events"] = "wallet" if source == "rpc-logs" else raw_mode
        # 区块浏览器账户接口的每一行自带 timeStamp：日志没带区块时间时先用它，不逐区块取区块头
        block_times = {int(a["block_number"]): int(a["ts"]) for a in acct
                       if a.get("block_number") is not None and a.get("ts") is not None}
        step2["blocks_without_timestamp"], step2["block_times_from_explorer"] = \
            self._fill_timestamps(logs, block_times)
        prev, *prev_marks = self._previous(d)         # 上一次的摘要和成交表指纹：要在覆盖文件之前读
        self._free_space()                            # 写大文件之前看一眼剩余空间
        step2["logs"] = self._write_raw(d / "raw_chain_events.jsonl", logs)
        effects = tx_effects(logs, ctx)
        kinds: Counter = Counter()
        for e in effects:
            kinds.update(e["kinds"])
        step2["kinds"] = dict(sorted(kinds.items(), key=lambda kv: (-kv[1], kv[0])))
        step2["contracts"] = len({a for e in effects for a in e["contracts"]})
        known = sum(v for k, v in kinds.items() if not k.startswith("other:"))
        kept = "不过滤"
        if source != "rpc-logs":
            kept = (f"回执里共 {step2['receipts']['logs_seen']:,} 条，只留提到钱包的" if raw_mode == "wallet"
                    else "回执里的全部日志，不过滤")
        say(f"STEP 2 事件提取：原始日志 {step2['logs']:,} 条（{kept}）-> raw_chain_events.jsonl；"
            f"认识的事件 {known:,} 条，其他事件 {step2['logs'] - known:,} 条（原文保留）"
            + (f"；回执 {step2['receipts']['fetched']:,} 个" if "receipts" in step2 else ""))

        # ---------------------------------------------------------------- STEP 3 交易重建
        meta, meta_info = self.load_meta(effects, wallet)
        refine_types(effects, meta)
        rows = build_rows(effects, ctx, meta)
        marks = self.load_marks(wallet, meta, effects)
        pnl = compute_pnl(rows, meta, marks)
        self._free_space()
        self._write_trades(d, rows)
        by_type = Counter(e["type"] for e in effects)
        by_type["NOOP"] += len(empty)
        n_tx = self._write_transactions(d / "all_transactions.jsonl", effects, found_by, empty)
        others = [e for e in effects if e["type"] == "OTHER"]
        sums: dict[str, Decimal] = defaultdict(lambda: D0)
        n_rows: Counter = Counter()
        for r in rows:
            sums[r["type"]] += r["usdc"]
            n_rows[r["type"]] += 1
        ts_all = [e["block_ts"] for e in effects if e["block_ts"] is not None]
        step1["txs"] = n_tx
        step3 = {"txs": n_tx, "by_type": {k: v for k, v in sorted(by_type.items()) if v}, "rows": len(rows),
                 "rows_by_type": dict(sorted(n_rows.items())), "usdc_by_type": {k: f6(v) for k, v in sorted(sums.items())},
                 "rewards_by_kind": {k: f6(v) for k, v in reward_kinds(rows).items()},
                 "tokens": len({t for e in effects for t in e["shares"]}), "first_tx_utc": _ts_text(min(ts_all, default=None)),
                 "last_tx_utc": _ts_text(max(ts_all, default=None)), "first_block": effects[0]["block_number"] if effects else None,
                 "last_block": effects[-1]["block_number"] if effects else None,
                 "other": [{"tx_hash": e["tx_hash"], "cash": f6(e["cash"]), "tokens": len(e["shares"])} for e in others[:50]],
                 "approx_rows": sum(1 for r in rows if r.get("_approx")), "labels": meta_info,
                 "zero_share_rows": sum(1 for r in rows if r["token_id"] and r["shares"] == 0),
                 "duplicate_rows": len(rows) - len({(r["tx_hash"], r["token_id"]) for r in rows}),
                 "other_token_transfers": sum(e["other_token_transfers"] for e in effects),
                 "marks": {t: {"price": _plain(v[0]), "source": v[1], "as_of_utc": str(v[2]) if v[2] else None}
                           for t, v in sorted(marks.items())}}
        old_txs = {e["tx_hash"]: n for e in effects if (n := sum(1 for f in e["own_fills"] if not f.get("v2")))}
        old_paid = pnl_recon.old_fees(self.storage, wallet, old_txs, pnl_recon.ledger_numbers(self.storage, wallet)) if old_txs else None
        say("STEP 3 交易重建：" + f"{n_tx:,} 笔交易 -> " + "、".join(f"{k} {v:,}" for k, v in step3["by_type"].items())
            + f"；成交表 {len(rows):,} 行 -> polymarket_trades_full.csv / .parquet")
        say(f"  盈亏（FIFO）{f6(pnl['total'])}：已实现 {f6(pnl['realized'])}，已结算未赎回 {f6(pnl['settled_unredeemed'])}，"
            f"未实现 {f6(pnl['unrealized'])}；手续费 {f6(sum((r['fee_usdc'] or D0 for r in rows), D0) + (old_paid[0] if old_paid else D0))}"
            f"{pnl_recon.old_fees_text(sum(old_txs.values()), old_paid)}（已含在成交金额里），返佣奖励 {f6(sums['REWARD'])}")

        # ---------------------------------------------------------------- STEP 4 校验
        hi_ts, lo_ts = self._block_ts(hi), self._block_ts(lo)      # 各取各的：一个取不到不影响另一个
        stats, stats_err = self._official(wallet)
        checks: list[dict] = []
        problems = []
        if pnl["negative_positions"]:
            problems.append(f"{pnl['negative_positions']} 处卖出、赎回或转出的份额多于账上的份额（起点区块之前可能已有持仓）")
        if missing_receipts:
            problems.append(f"{len(missing_receipts)} 笔交易取不到回执（所有节点都明确返回空）")
        if receipt_gaps:
            problems.append(f"回执里提到钱包的日志与扫描结果有 {len(receipt_gaps)} 条不同")
        if step3["duplicate_rows"]:
            problems.append(f"成交表有 {step3['duplicate_rows']} 行重复")
        warn = []
        if others:
            warn.append(f"{len(others)} 笔交易归不进任何一类（记为 OTHER，按转换处理，在下文逐笔列出）")
        if step3["approx_rows"]:
            warn.append(f"{step3['approx_rows']} 行的现金是按比例分到各个代币的（合计仍等于这笔交易的现金净额）")
        if meta_info["missing"]:
            warn.append(f"{len(meta_info['missing'])} 个代币在 Gamma 查不到市场，标签留空")
        if pnl["price_missing"]:
            warn.append(f"{pnl['price_missing']} 个未结算的持仓取不到价格（成本 {f6(pnl['price_missing_cost'])}），没有估值")
        checks.append({"id": "self_check", "title": "重建自检（数量、时间范围、金额合计、重复、负持仓）",
                       "status": "failed" if problems else "passed", "problems": problems, "warnings": warn,
                       "detail": ("未通过：" + "；".join(problems)) if problems else (
                           f"通过：{n_tx:,} 笔交易，{len(rows):,} 行，时间 {step3['first_tx_utc']} 至 {step3['last_tx_utc']}（UTC），"
                           f"没有重复行，没有负持仓" + ("。提示：" + "；".join(warn) if warn else ""))})
        checks.append(self._balance_identity(wallet, effects, hi))
        holdings = self._write_holdings(d, effects, meta, marks, hi)
        cutoff = self._cutoff(effects, rows, meta, marks, stats, hi, pnl)
        idle = pnl_recon.nothing_traded(effects, pnl)
        checks.append(self._trade_count(effects, rows, stats, stats_err, hi, cutoff, idle))
        checks.append(self._pnl_vs_official(pnl, sums["REWARD"], stats, stats_err, cutoff,
                                            scan_short=bool(checks[-1].get("scan_short")), idle=idle))
        api, unequal, stepped = self._compare_api(wallet, d, effects, hi_ts, lo_ts, bounded=lo > 0)
        checks.append(api)
        self._count_reason(wallet, checks, effects, stats, cutoff)
        cc: dict[str, Any] = {"id": "cross_check", "title": "交叉核对"}
        if source == "etherscan":
            cc.update(status="not_checked", detail="没有做：这次只用了区块浏览器一个来源。用 --source both 可以与免密钥的"
                                                   "日志扫描逐交易比对")
        else:
            cc.update(status=cross["status"], unavailable=cross.get("unavailable", False), detail=(
                {"passed": "通过：", "failed": "未通过：", "not_checked": ""}[cross["status"]] + cross["note"]),
                diffs=cross["diffs"][:50], windows=cross["windows"], node=cross["node"],
                empty_windows=cross.get("empty_windows", 0), first_log=cross.get("first_log"),
                rolled_back_to=cross.get("rolled_back_to"))
        if source == "both":
            cmp_src = self._compare_sources(effects, tx_effects(scan_logs, ctx), empty)
            cc["sources"] = {k: (v[:50] if isinstance(v, list) else v) for k, v in cmp_src.items()}
            text = (f"两个来源逐交易比对：两边都有 {cmp_src['both']:,} 笔，净额不相等 {len(cmp_src['mismatch'])} 笔；"
                    f"只在区块浏览器 {cmp_src['only_explorer_noop'] + len(cmp_src['only_explorer_nonzero'])} 笔"
                    f"（其中动了资金或份额的 {len(cmp_src['only_explorer_nonzero'])} 笔），只在日志扫描 "
                    f"{cmp_src['only_scan_noop'] + len(cmp_src['only_scan_nonzero'])} 笔"
                    f"（其中动了资金或份额的 {len(cmp_src['only_scan_nonzero'])} 笔）")
            if not cmp_src["passed"] or cross["status"] == "failed":
                cc.update(status="failed", detail="未通过：" + text + "。第二个节点：" + cross["note"])
            else:
                cc.update(status="passed", unavailable=False, detail="通过：" + text + "。第二个节点：" + cross["note"])
        checks.append(cc)
        checks.append(self._fingerprint(d, key, step2["logs"], len(rows), prev, *prev_marks))
        res.update(step1=step1, step2=step2, step3=step3, to_block_ts=hi_ts,
                   pnl={k: (f6(v) if isinstance(v, Decimal) else v) for k, v in pnl.items()
                        if k not in ("by_token", "anomalies")},
                   positions_onchain=holdings,
                   official_stats=stats, fingerprints={n: checks[-1][n] for n in ("raw_chain_events.jsonl",
                                                                                 "polymarket_trades_full.csv")},
                   content_fingerprint={"trades_core": checks[-1]["trades_core"],
                                        "trades_core_without_type": checks[-1]["trades_core_without_type"], "rows": len(rows),
                                        "columns": list(CORE_FIELDS) + ["每笔交易的现金净额"]})
        positions = self._ensure_positions(wallet, effects, meta)
        board, board_err = self._leaderboard(wallet)
        # 只留数字：排行榜的应答里还有账户名、头像之类，不写进摘要
        res["official_leaderboard"] = {k: board.get(k) for k in ("pnl", "volume", "rank_pnl", "rank_volume") if k in board}
        recon = pnl_recon.reconcile(self.cfg, self.storage, wallet, d, rows=rows, effects=effects, pnl=pnl, meta=meta,
                                    marks=marks, stats=stats, stats_err=stats_err, checks=checks, to_block=hi,
                                    stats_fresh=self.data is not None, leaderboard=board, leaderboard_err=board_err,
                                    unequal=unequal, stepped=stepped, cutoff=cutoff, to_block_ts=hi_ts, from_block_ts=lo_ts,
                                    ledger_cut=self._ledger_cut(wallet, effects, rows, meta, marks), positions=positions)
        # 结论是“通过（网页数字待人工复核）”或“待人工复核”时这一项不算通过，也不算未通过；
        # 官方数字或余额取不到时算“不可用”。有未解释的差异就是未通过，不因为同时还缺别的数据而变轻
        review = recon["verdict"] == pnl_recon.V_REVIEW
        r_status = "passed" if recon["verdict"] == pnl_recon.V_PASS else (
            "failed" if recon["unexplained"] else (
                "not_checked" if recon["unavailable"] or review or recon["verdict"] == pnl_recon.V_PENDING else "failed"))
        checks.append({"id": "pnl_reconciliation", "title": "真实盈亏核对（pnl_reconciliation.md）",
                       "status": r_status, "unavailable": recon["unavailable"], "needs_review": review,
                       "verdict": recon["verdict"], "detail": recon["summary"]})
        res["reconciliation"] = {k: recon[k] for k in ("verdict", "summary", "consistent", "differing", "unexplained",
                                                       "no_reason", "not_checked", "markets_over_threshold",
                                                       "closed_market_diffs",
                                                       "page_provided", "page_embedded", "page_expired",
                                                       "rounding_consistent", "reference_only", "official_positions",
                                                       "official_coverage", "official_missing")}
        say(f"  链上持仓：{holdings['rows']:,} 个代币还有份额（"
            + ("、".join(f"{k} {v:,}" for k, v in holdings["by_status"].items()) or "没有")
            + f"），价值合计 {holdings['value']} -> positions_onchain.csv")
        say("STEP 4 校验：")
        label = {"passed": "通过", "failed": "未通过", "not_checked": "没有核对"}
        for i, c in enumerate(checks):
            shown = "待人工复核" if c["status"] == "not_checked" and c.get("needs_review") else label[c["status"]]
            say(f"  [{shown}] {i} {c['title']}：{c['detail']}")
        failed = [c["id"] for c in checks if c["status"] == "failed"]
        unavailable = [c["id"] for c in checks if c["status"] == "not_checked" and c.get("unavailable")]
        # 待人工复核：没有哪一项未通过，但有的项目要人看过才能下结论（不算全部通过，退出码 4）
        in_review = [c["id"] for c in checks if c["status"] == "not_checked" and c.get("needs_review")]
        res["checks"] = checks
        res["status"] = "failed" if failed else ("unavailable" if unavailable else (
            "needs_review" if in_review else "passed"))
        res["exit_code"] = 4 if failed else (3 if unavailable else (4 if in_review else 0))
        res["failed_checks"], res["unavailable_checks"], res["review_checks"] = failed, unavailable, in_review
        (d / "reconstruction_notes.md").write_text(self._notes(res, others, pnl), encoding="utf-8")
        doc = json.dumps(res, ensure_ascii=False, indent=2, default=str)
        if "fingerprint" in failed:
            # 内容与上一次不同：上一份摘要保留不动（下一次仍然与它比，问题不会自己消失），这一次的另存
            (d / "chain_recovery.failed.json").write_text(doc, encoding="utf-8")
            say("  内容指纹未通过：上一份摘要 chain_recovery.json 保留不动，这一次的摘要另存为 chain_recovery.failed.json")
        else:
            (d / "chain_recovery.json").write_text(doc, encoding="utf-8")
            (d / "chain_recovery.failed.json").unlink(missing_ok=True)
        res["dir"] = str(d)                           # 只给调用方用，不写进摘要文件（里面不放本机路径）
        verdict = {"passed": "全部通过", "failed": "有未通过的项目（" + "、".join(failed) + "）",
                   "unavailable": "有项目因为节点或接口不可用没有核对（" + "、".join(unavailable) + "）",
                   "needs_review": "没有未通过的项目，但有项目待人工复核（" + "、".join(in_review) + "）"}[res["status"]]
        say(f"结论：{verdict}。真实盈亏核对：{recon['verdict']}")
        return res

    # ------------------------------------------------------------------ reconstruction_notes.md
    def _notes(self, res: dict, others: list[dict], pnl: dict) -> str:
        label = {"passed": "通过", "failed": "**未通过**", "not_checked": "没有核对"}
        shown = lambda c: "**待人工复核**" if c["status"] == "not_checked" and c.get("needs_review") else label[c["status"]]   # noqa: E731
        source_text = {
            "rpc-logs": "免密钥的日志扫描：用 eth_getLogs 按“钱包地址出现在日志的索引主题里”扫描全部区块（主题位置 1、2、3 各一遍，"
                        "不限定合约和事件）",
            "etherscan": "区块浏览器账户接口（Etherscan V2，chainid=137）：txlist、txlistinternal、tokentx、token1155tx "
                         "四个接口按区块范围分段取交易清单，再逐个交易哈希取回执，日志取自回执",
            "both": "两个来源都做：区块浏览器账户接口加回执（重建以它为准），以及免密钥的日志扫描（用来逐交易比对）"}
        s1, s2, s3 = res["step1"], res["step2"], res["step3"]
        verdict = {"passed": "全部通过", "failed": "有未通过的项目", "unavailable": "有项目因为节点或接口不可用没有核对",
                   "needs_review": "没有未通过的项目，但有项目待人工复核"}
        L = ["# 链上重建记录", "", f"- 钱包：`{res['wallet']}`",
             f"- 生成时间（UTC）：{res['generated_at_utc']}（运行时间只写在这里和 chain_recovery.json 里，不进其他输出文件）",
             f"- pm-data 版本：{res['pm_data_version']}", f"- 来源：`{res['source']}`。{source_text[res['source']]}",
             f"- 区块范围：{res['from_block']:,} 至 {res['to_block']:,}"
             + (f"（终点区块的时间 {_ts_text(res['to_block_ts'])} UTC）" if res.get("to_block_ts") else ""),
             f"- 结论：**{verdict[res['status']]}**；真实盈亏核对：**{res['reconciliation']['verdict']}**"
             f"（见 pnl_reconciliation.md）", "",
             "## 校验结果", "", "| # | 项目 | 结论 | 说明 |", "|---|---|---|---|"]
        for i, c in enumerate(res["checks"]):
            L.append(f"| {i} | {c['title']} | {shown(c)} | {c['detail']} |")
        L += ["", "第 1 项只依赖链；第 2、3 项对的是官方统计（每次运行现取）；第 4 项对的是官方接口账本；"
                  "第 5 项对的是另一个节点或另一个来源；第 6 项保证同样的输入得到同样的输出。",
              "第 5 项向第二个节点查三样：有日志的窗口、本地没有日志的窗口、最早一条日志之前的区块。"
              "单个节点对某一段只返回空列表时，靠后两样发现。", ""]

        L += ["## STEP 1 交易索引", ""]
        if "rpc_logs" in s1:
            st = s1["rpc_logs"]
            L += [f"- 节点：{'、'.join(st['hosts']) or '这次没有新的区块要扫（全部来自上次的进度）'}；请求 {st['requests']:,} 次，"
                  f"其中失败 {st['failed_requests']:,} 次（限流、5xx、连接错误按原跨度退避重试；范围太大、结果太多、"
                  f"超时把跨度减半重试，连续成功后恢复；减到 1 个区块仍失败才换节点）",
                  f"- 范围内提到钱包的日志 {st['logs']:,} 条，涉及交易 {st['txs']:,} 笔"
                  + ("；这次接着上次的断点扫" if st["resumed"] else ""),
                  "- 各主题位置命中的日志：" + "，".join(f"位置 {p} {n:,} 条" for p, n in sorted(
                      st["logs_by_position"].items())) + "（一条日志可以同时命中两个位置）。这次新扫的："
                  + "；".join(f"位置 {p} {v['segments']} 段、{v['logs']:,} 条" for p, v in sorted(st["positions"].items())),
                  "- 位置 1 命中 ERC-20 的 from；位置 2 命中 ERC-20 的 to、ERC-1155 的 from、OrderFilled 的 maker；"
                  "位置 3 命中 ERC-1155 的 to、OrderFilled 的 taker"]
        if "etherscan" in s1:
            st = s1["etherscan"]
            L += [f"- 区块浏览器账户接口：请求 {st['requests']:,} 次；" + "，".join(
                f"{k} {v['rows']:,} 行" for k, v in st["actions"].items()),
                  f"- 每段 {st['block_span']:,} 个区块；某一段返回满 {st['page_size']:,} 行就对半拆开重取"
                  f"（这次拆了 {st['splits']} 次）；“No transactions found”是正常的空结果，不重试",
                  f"- 每个非空的段取完后再确认一次后面没有别的行，核对没有被截断（这次 {st.get('confirm_requests', 0):,} 次）"
                  + (f"；“最早的一行在哪个区块”的探测超时了 {st['probe_timeouts']} 次，这几个接口从起点一段一段取"
                     if st.get("probe_timeouts") else "")]
        L += [f"- 交易清单：all_transactions.jsonl，{s1['txs']:,} 行（每个交易哈希一行，写明类别和它是被哪一路找到的）", ""]

        how = "一条不过滤"
        if res["source"] != "rpc-logs":
            how = ("只留提到钱包的（钱包地址出现在 topics 里，或日志由钱包合约自己发出；配置 chain.recover.raw_events: "
                   f"wallet），回执里一共 {s2['receipts']['logs_seen']:,} 条" if s2.get("raw_events") == "wallet"
                   else "回执里的全部日志，一条不过滤（配置 chain.recover.raw_events: full）")
        L += ["## STEP 2 事件提取", "",
              f"- 原始日志 {s2['logs']:,} 条，{how}，按（区块、日志序号）排序写进 raw_chain_events.jsonl；"
              f"涉及合约 {s2['contracts']} 个"]
        if "receipts" in s2:
            r = s2["receipts"]
            L.append(f"- 回执 {r['fetched']:,} 个（本地有缓存的不重复取），取不到 {r['missing']} 个，执行失败的 {r['failed_status']} 个"
                     + (f"，没有日志的 {r['without_logs']} 个" if "without_logs" in r else "")
                     + (f"，有日志但没有一条提到钱包的 {r['without_wallet_logs']} 个" if r.get("without_wallet_logs") else "")
                     + (f"，与扫描结果不同的日志 {r['log_set_differences']} 条" if "log_set_differences" in r else ""))
        if s2.get("block_times_from_explorer"):
            L.append(f"- {s2['block_times_from_explorer']} 个区块的日志没带区块时间，用区块浏览器账户接口自带的 timeStamp")
        if s2["blocks_without_timestamp"]:
            L.append(f"- {s2['blocks_without_timestamp']} 个区块的日志没带区块时间，另取区块头补上（已存进库里，下次不用再取）")
        L += ["", "| 事件 | 条数 |", "|---|---|"]
        names = {v: k for k, v in (self.cfg.get("chain.topics") or {}).items()}
        for k, v in s2["kinds"].items():
            shown = k if not k.startswith("other:") else f"其他：`{k[6:]}`" + (
                f"（{names[k[6:]]}）" if k[6:] in names else "")
            L.append(f"| {shown} | {v:,} |")
        L += ["", "认识并解码的：ERC-20 转账、ERC-1155 单笔和批量转账、OrderFilled（新旧合约）、授权。其他事件原文保留，"
                  "类型标 `other:<topic0>`；配置里有名字的（括号里）只用来给交易分类。", ""]

        L += ["## STEP 3 交易重建", "",
              f"- 交易 {s3['txs']:,} 笔，区块 {s3['first_block'] or 0:,} 至 {s3['last_block'] or 0:,}，时间 {s3['first_tx_utc']} 至 "
              f"{s3['last_tx_utc']}（UTC）；出现过份额变化的代币 {s3['tokens']:,} 个",
              f"- 成交表 {s3['rows']:,} 行（NOOP 不进表）；零份额的行 {s3['zero_share_rows']}，重复的行 {s3['duplicate_rows']}",
              "", "| 类别 | 交易数 | 成交表行数 | 现金合计（转入为正） |", "|---|---|---|---|"]
        for k, v in s3["by_type"].items():
            L.append(f"| {k} | {v:,} | {s3['rows_by_type'].get(k, 0):,} | {s3['usdc_by_type'].get(k, '—')} |")
        p = res["pnl"]
        L += ["", f"- 盈亏（FIFO）：已实现 {p['realized']}，已结算未赎回 {p['settled_unredeemed']}，未实现 {p['unrealized']}，"
                  f"合计 {p['total']}；剩余持仓估值 {p['holdings_value']}（成本 {p['holdings_cost']}）",
              "- 手续费：新合约（V2）上手续费已经含在成交的现金净额里（买入多付、卖出少收），成交表的 fee_usdc 只作展示，"
              "不再另扣。旧合约（V1）日志里的 fee 是退还之前的数，不可靠，fee_usdc 留空"]
        if s3["marks"]:
            L.append("- 未结算持仓的市价：" + "；".join(
                f"`{t[:10]}…` {m['price']}（{m['source']}，{m['as_of_utc']}）" for t, m in list(s3["marks"].items())[:20]))
        hold = res["positions_onchain"]
        L.append(f"- 链上持仓：{hold['rows']:,} 个代币还有份额"
                 + ("（" + "、".join(f"{k} {v:,} 个" for k, v in hold["by_status"].items()) + "）" if hold["rows"] else "")
                 + f"，价值合计 {hold['value']}，见 positions_onchain.csv")
        lab = s3["labels"]
        L += [f"- 市场标签：{lab['tokens']:,} 个代币，这次从 Gamma 按代币补了 {lab['fetched']:,} 个，查不到 "
              f"{len(lab['missing'])} 个" + (f"；取标签时出错：{lab['error']}" if lab.get("error") else ""), ""]

        L += ["## STEP 4 的细节", ""]
        bal = next(c for c in res["checks"] if c["id"] == "balance_identity")
        if bal.get("diffs"):
            L += ["余额恒等式不相等的项目：", "", "| 项目 | 净额合计 | 链上余额 | 差 |", "|---|---|---|---|"]
            L += [f"| {x['what']} | {x['net']} | {x['balance']} | {x['diff']} |" for x in bal["diffs"][:50]]
            L.append("")
        api = next(c for c in res["checks"] if c["id"] == "chain_vs_api")
        ex = api.get("examples") or {}
        if api.get("before_scan_start"):
            L += [f"起点晚于钱包的第一笔交易，更早的部分没有对照：{api['before_scan_start']:,} 笔接口交易早于扫描起点"
                  f"（区块 {res['from_block']:,}），它们不在这次扫描的范围里，不算“接口有、链上没有”，在 "
                  f"chain_vs_api.csv 里标“早于扫描起点”。要对照全部历史，用更早的 --from-block。", ""]
        for key, title in (("api_only", "接口有、链上没有的交易（必须为 0）"),
                           ("chain_only_nonzero", "接口漏掉的交易：链上有、接口没有，金额或份额不为 0"),
                           ("mismatch", "两边都有、但现金或份额不相等的交易"),
                           ("chain_only_noop", "链上有、接口没有、不动资金和份额的交易（NOOP）")):
            if ex.get(key):
                L += [f"{title}（共 {api[key]} 笔，最多列 20 笔；全部在 chain_vs_api.csv）：", ""]
                names = {"type": "类别", "types": "接口里的类别", "cash": "现金", "cash_diff": "现金相差",
                         "max_share_diff": "份额最多相差"}
                for x in ex[key]:
                    extra = "，".join(f"{names.get(k, k)} {v}" for k, v in x.items()
                                     if k not in ("tx_hash", "shares") and v not in (None, ""))
                    L.append(f"- `{x['tx_hash']}`：{extra}")
                L.append("")
        cc = next(c for c in res["checks"] if c["id"] == "cross_check")
        if cc.get("diffs"):
            L += ["交叉核对里只在一个节点出现的日志"
                  + (f"（本地漏了日志，扫描断点已经回退到区块 {cc['rolled_back_to']:,}，下一次执行会从那里重扫）"
                     if cc.get("rolled_back_to") is not None else "") + "：", ""]
            L += [f"- `{x['tx_hash']}` 日志序号 {x['log_index']}：只在 {x['only_on']}（窗口 {x['window'][0]}–{x['window'][1]}）"
                  for x in cc["diffs"]]
            L.append("")
        src = cc.get("sources") or {}
        for key, title in (("mismatch", "两个来源净额不相等的交易"), ("only_explorer_nonzero", "只在区块浏览器来源出现、动了资金或份额的交易"),
                           ("only_scan_nonzero", "只在日志扫描出现、动了资金或份额的交易")):
            if src.get(key):
                L += [f"{title}：", ""] + [f"- `{x['tx_hash']}`" for x in src[key]] + [""]
        if others:
            L += ["归不进任何一类的交易（OTHER）：", ""]
            L += [f"- `{e['tx_hash']}`：现金 {f6(e['cash'])}，代币 {len(e['shares'])} 个" for e in others[:50]]
            L.append("")
        if pnl.get("anomalies"):
            L += ["份额不够的地方（负持仓）：", ""]
            L += [f"- `{a['tx_hash']}` 代币 `{str(a['token_id'])[:12]}…`：{a['detail']}" for a in pnl["anomalies"][:20]]
            L.append("")

        L += ["## 数据来源与假设", "",
              "1. 成交数据只来自链上日志。不用 Polymarket 的 activity、trades 接口取成交；这些接口只在第 4 项里作为对照。"
              "下单和撤单在链下撮合，不上链：链上只有成交，所以“下单记录”只能看到成交了的部分，没有成交的挂单和撤单看不到。",
              "2. 市场信息（condition_id、slug、outcome）只用来给代币贴标签，来自 Gamma 的市场元数据，不是成交数据来源。"
              "Gamma 查不到的代币标签留空，不影响金额和份额。另有一处用到结算价：一笔赎回同时烧掉几个代币时，"
              "按结算价把实收现金分给各个代币（合计不变）。",
              "3. 现金只算 pUSD 和 USDC.e（配置 chain.cash_tokens）；原生 USDC 要先换成 USDC.e 才能交易，不算现金。"
              "份额合约见配置 chain.share_contracts。现金和份额都是 6 位小数。",
              "4. 每笔交易先算钱包的净变化：现金净额 = 转入钱包的金额合计 − 钱包转出的金额合计；每个代币的份额净额同理。"
              "分类只看这笔交易里提到钱包的日志，所以两种来源算出的结果相同。",
              "5. 成交表里 shares 和 usdc 都从钱包的角度带符号（转入为正）：usdc 列的合计就是当前现金余额，"
              "shares 列按代币合计就是当前持仓，可以直接验算。price = |现金| ÷ |份额|（含手续费的实际成交价）。"
              "还有份额的代币另外列在 positions_onchain.csv 里，每个一行，重建的净额与链上 balanceOf 并排。",
              "6. 已实现盈亏按链上的先后（区块、交易在区块里的位置）用 FIFO 计算；未赎回的持仓，已结算的按 Gamma 的"
              "结算结果估值，未结算的按取价时刻的市价估值（来源和时间写在上文）。充值、提现不算盈亏；返佣奖励单列。",
              "7. 余额恒等式假设起点区块之前余额为 0：恒等式对现金和每个代币都成立，本身就说明了这一点。",
              "8. 合约地址取自官方文档，付返佣和奖励的地址（配置 chain.recover.reward_senders）由真实钱包的交易与官方记录"
              "逐笔对照得到，不保证以后齐全。Polymarket 换了地址以后，"
              "赎回会被归成 OTHER 或 TRANSFER_OUT（盈亏不变，类别变），返佣会被记成充值（含返佣的盈亏少这一笔，"
              "充值多这一笔）。有接口账本对照时，这类差异会在 pnl_reconciliation.md 里列出；没有接口账本时，官方统计给出的返佣比链上多会标“未解释”"
              "（退出码 4），并提示先执行 pm-data run --chain；赎回归类变了没有这样的提示，"
              "看到 OTHER、TRANSFER_OUT 或来历不明的小额充值，先查这两处配置。", "",
              "## 边界情况", "",
              "- 一笔交易吃多个挂单：链上是钱包自己的一条 OrderFilled（合计）加每个对手订单一条，重建成一笔逻辑交易，"
              "价格取均价。钱包作为挂单方、同一笔交易里几个挂单都成交时，也合成一笔逻辑交易（每个代币一行）。",
              "- 赎回：份额转给赎回合约（一条批量转账，市场的两个代币都列出，没有的那一侧数量是 0），现金从零地址铸给"
              "钱包。只烧掉输的一侧时现金是 0，仍然是赎回。两侧数量都是 0 的赎回调用不动资金和份额，记为 NOOP。",
              "- 两侧数量相同的赎回与合并，净变化一模一样，经过的还是同一个适配器合约：以点名钱包的事件为准；没有这样的事件时"
              "（第一版适配器），市场那时还没有结算的算合并，否则算赎回。这只影响同一个市场内两个代币之间怎样分现金，"
              "不影响这个市场的盈亏合计。",
              "- 返佣、奖励、持仓利息在链上只是一笔普通转账，只能按付款地址认：付款地址在配置 chain.recover.reward_senders 里的"
              "记 REWARD，其余现金转入一律记 DEPOSIT。与接口账本对照时，类别不同但金额相同的交易会在 "
              "pnl_reconciliation.md 里列出原因。",
              "- 提现在链上是 pUSD 转出、USDC.e 转入又转出：现金净额为负，记 WITHDRAWAL。钱包内 pUSD 与 USDC.e 互换"
              "净额为 0，记 NOOP。",
              "- 只有授权、建钱包的交易，现金和份额净额都是 0：写进 all_transactions.jsonl，不进成交表。",
              "- 同一笔交易里对同一个代币一买一卖、净份额为 0（例如自成交）：成交表里是一行份额为 0 的记录，净现金为正"
              "记 SELL、为负记 BUY，这笔净现金计入已实现盈亏。",
              "- OrderFilled 必须由配置里的交易所合约（chain.contracts 里的五个交易所）发出才算成交；别的合约发出同样"
              "签名的事件按“其他事件”保留原文，不参与分类。",
              "- 日志扫描看不到没有任何日志提到钱包的交易（执行失败的交易、只转原生币的交易）。它们不动现金代币和"
              "份额；用区块浏览器来源时会出现在交易清单里，记为 NOOP。",
              "- 超大钱包：日志很多，时间按日志条数增长；提到钱包的日志和重建结果放在内存里。区块浏览器来源要逐笔取"
              "回执（每笔一次节点请求），回执里只留提到钱包的日志。Tenderly 公共节点不可用时退回 drpc"
              "（一次只能查 100 个区块），会很慢。",
              "- 与接口账本对照时，份额的容差是 0.000001；现金的容差是接口里这笔交易的每一行 0.000001，旧合约（V1）的成交再加 "
              "份额 × 0.0000000001（价格只有 10 位小数）。旧合约按费率表算手续费的卖出，差一个最小单位（0.0001 或 0.00001）也算相等，"
              "单独计数。都以链上的数为准。", "",
              "## 合约地址和事件签名", "",
              "都在配置 chain.contracts、chain.recover 里：", "",
              "- 合并、赎回经过的合约：名字和地址取自官方文档，两个第一版适配器（_v0）由链上合约代码和当天的交易确认；"
              "付返佣、奖励、持仓利息的地址：由真实钱包的交易与官方接口的记录逐笔对照得到。",
              "- 事件签名：授权（Approval、ApprovalForAll），Conditional Tokens 的 PositionSplit、PositionsMerge、"
              "PayoutRedemption，NegRisk Adapter 的 PositionSplit、PositionsMerge、PayoutRedemption、PositionsConverted，"
              "适配器的 PositionsRedeemed、PositionsMerged，以及 OrdersMatched、Wrapped、Unwrapped。全部由事件签名的 "
              "keccak256 算得，签名写在配置的注释里，并且都与真实钱包的链上日志核对过。",
              "- 自动赎回合约发出的事件 `0xb434294b…` 和建钱包的事件 `0x7441de0a…` 不知道签名，按 other 保留原文。", ""]
        return "\n".join(L)

"""账本与盈亏引擎（阶段 C）。金额和份额全程用 Decimal。

移植自 polymarket_data_crypto 的 pnl.py（FIFO 与平均成本同时计算、现金流恒等式、未列出的拆分的推断），
并修正了旧数据代码的错误：

- 已结算但未赎回的持仓按结算结果估值（赢为 1，输为 0），不再记为 0，也不用 0.5 之类的默认值。
- 赎回以数量和结算结果为准：输的一侧赎回得到 0 也是赎回。`token_id` 为空的赎回，按条件编号加
  outcome_index 找到被赎回的代币，并把同一市场另一侧的余额清零（同一笔交易烧掉了它，接口却没有那一行）。
- 拆分和合并对市场的两个代币同时有效。
- 手续费已体现在成交的实际收付里，单独列示，不再从盈亏里扣第二次。
- 充值、提现和转账是资金进出，不算盈亏；奖励、返佣和账户收益单独列示，不并入成交盈亏。

净持仓 = 买入 + 拆分 + 转入 − 卖出 − 合并 − 赎回 − 转出；总盈亏 = 已实现 + 未实现。
自检恒等式：总盈亏 = 非外部现金流合计 + 剩余持仓估值。
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Iterable

from pm_data.clean import D0, D1, q6

HALF = Decimal("0.5")
EXTERNAL = {"DEPOSIT", "WITHDRAWAL", "ERC20_TRANSFER"}
INCOME_TYPES = {"REWARD", "MAKER_REBATE", "TAKER_REBATE", "REFERRAL_REWARD", "YIELD"}
# 同一秒内事件的先后：先入金和取得份额，再卖出、合并、赎回，最后出金
ORDER = {"DEPOSIT": 0, "ERC20_TRANSFER_IN": 1, "ERC1155_TRANSFER_IN": 2, "CTF_SPLIT": 3, "BUY": 4, "CONVERSION": 5,
         "SELL": 6, "CTF_MERGE": 7, "CTF_REDEEM": 8, "REWARD": 9, "FEE": 10, "UNKNOWN": 11,
         "ERC1155_TRANSFER_OUT": 12, "ERC20_TRANSFER_OUT": 13, "WITHDRAWAL": 14}
HOLD_BUCKETS = [(60, "<1m"), (300, "1-5m"), (900, "5-15m"), (3600, "15-60m"), (86400, "1-24h")]


@dataclass
class Event:
    ts: int
    kind: str                       # BUY SELL CTF_SPLIT CTF_MERGE CTF_REDEEM CONVERSION DEPOSIT WITHDRAWAL
    #                                 ERC20_TRANSFER ERC1155_TRANSFER REWARD FEE UNKNOWN
    tx: str | None = None
    cid: str | None = None
    token: str | None = None
    qty: Decimal = D0               # 份额数量（正数；方向由 kind 决定）
    usdc: Decimal = D0              # 现金数量（正数；方向由 kind 决定；转账类用 sign）
    price: Decimal | None = None
    fee: Decimal | None = None
    outcome_index: int | None = None
    subtype: str = ""
    ref: str = ""
    sign: int = 1                   # ERC20_TRANSFER / ERC1155_TRANSFER / UNKNOWN：+1 流入，-1 流出
    legs: list | None = None        # CONVERSION：[(token, 份额净变动)]，现金净额放在 usdc×sign
    flags: str = ""
    seq: int = 0
    pos: int | None = None          # 链上的先后（区块、交易序号排出的序号）；给出时同一秒内严格按它排

    def order_key(self) -> tuple:
        if self.pos is not None:
            return (self.ts, -1, self.pos, "", self.seq)
        k = self.kind
        if k in ("ERC20_TRANSFER", "ERC1155_TRANSFER"):
            k += "_IN" if self.sign > 0 else "_OUT"
        return (self.ts, ORDER.get(k, 11), self.tx or "", self.cid or "", self.seq)


class TokenBook:
    """一个代币的持仓批次（FIFO）和平均成本。"""

    __slots__ = ("lots", "avg_qty", "avg_cost_total", "position")

    def __init__(self) -> None:
        self.lots: deque = deque()          # [数量, 单位成本, 取得时间]
        self.avg_qty = D0
        self.avg_cost_total = D0
        self.position = D0                  # 真实的累计余额（可能为负，用来发现缺数据）

    @property
    def qty(self) -> Decimal:
        return sum((l[0] for l in self.lots), D0)

    @property
    def fifo_cost(self) -> Decimal:
        return sum((l[0] * l[1] for l in self.lots), D0)

    @property
    def avg_unit(self) -> Decimal:
        return self.avg_cost_total / self.avg_qty if self.avg_qty > 0 else D0

    def add(self, qty: Decimal, cost_total: Decimal, ts: int, avg_cost_total: Decimal | None = None) -> None:
        """avg_cost_total：平均成本口径下的成本（转换时两种口径换出的成本不同）；不给就与 FIFO 相同。"""
        self.position += qty
        if qty <= 0:
            return
        self.lots.append([qty, cost_total / qty, ts])
        self.avg_qty += qty
        self.avg_cost_total += cost_total if avg_cost_total is None else avg_cost_total

    def remove(self, qty: Decimal, ts: int) -> tuple[Decimal, Decimal, Decimal, list]:
        """移出 qty。返回（配上的数量, FIFO 成本, 平均成本, 被平掉的批次片段）。"""
        self.position -= qty
        held = self.qty
        matched = qty if qty <= held else held
        need, fifo_cost, pieces = matched, D0, []
        while need > 0 and self.lots:
            lot = self.lots[0]
            take = lot[0] if lot[0] <= need else need
            fifo_cost += take * lot[1]
            pieces.append((take, lot[1], lot[2], ts))
            lot[0] -= take
            need -= take
            if lot[0] <= 0:
                self.lots.popleft()
        avg_cost = matched * self.avg_unit
        self.avg_qty -= matched
        self.avg_cost_total -= avg_cost
        if self.avg_qty <= 0:
            self.avg_qty, self.avg_cost_total = D0, D0
        return matched, fifo_cost, avg_cost, pieces


@dataclass
class TokenStats:
    bought: Decimal = D0
    sold: Decimal = D0
    split: Decimal = D0
    merged: Decimal = D0
    redeemed: Decimal = D0
    transfer_in: Decimal = D0
    transfer_out: Decimal = D0
    buy_cost: Decimal = D0
    sell_proceeds: Decimal = D0
    redeem_proceeds: Decimal = D0
    merge_proceeds: Decimal = D0
    split_cost: Decimal = D0
    fees: Decimal = D0
    realized_fifo: Decimal = D0
    realized_avg: Decimal = D0
    first_ts: int | None = None
    last_ts: int | None = None


@dataclass
class LedgerOutput:
    rows: list[dict] = field(default_factory=list)          # ledger_full
    closings: list[dict] = field(default_factory=list)      # 每次平仓一行
    lots: list[tuple] = field(default_factory=list)         # (持有秒数, 数量, 盈亏)
    anomalies: list[dict] = field(default_factory=list)
    books: dict[str, TokenBook] = field(default_factory=dict)
    stats: dict[str, TokenStats] = field(default_factory=dict)
    token_cid: dict[str, str] = field(default_factory=dict)
    totals: dict[str, Decimal] = field(default_factory=lambda: defaultdict(lambda: D0))
    counts: dict[str, int] = field(default_factory=lambda: defaultdict(int))


def infer_unlisted_splits(events: list[Event], cond_tokens: dict[str, list[str]], skip: set[str] | None = None,
                          tol: Decimal = Decimal("0.000001")) -> list[Event]:
    """活动接口没有列出的拆分：从“卖出或赎回了、却从没取得过”的份额倒推。

    只看有两个结果、代币已知的市场。按时间跟踪每个代币的余额；两侧都出现过缺口时，说明至少有
    min(缺口) 份完整的“一组”是在接口之外取得的：在第一次出现缺口之前补一条 1 USDC 一组的拆分
    （subtype 为 SPLIT:inferred）。只有一侧缺口的不处理（留作异常）。多结果（neg risk）市场跳过：
    那里的缺口多半来自转换。"""
    out: list[Event] = []
    by_cid: dict[str, list[Event]] = defaultdict(list)
    for e in events:
        if e.cid and e.kind in ("BUY", "SELL", "CTF_SPLIT", "CTF_MERGE", "CTF_REDEEM"):
            by_cid[e.cid].append(e)
    for cid, evs in by_cid.items():
        toks = [str(t) for t in (cond_tokens.get(cid) or [])]
        if len(toks) != 2 or (skip and cid in skip):
            continue
        bal = {t: D0 for t in toks}
        low = {t: D0 for t in toks}
        first_short = None
        for e in sorted(evs, key=Event.order_key):
            tok = e.token
            if e.kind == "BUY" and tok in bal:
                bal[tok] += e.qty
            elif e.kind == "SELL" and tok in bal:
                bal[tok] -= e.qty
            elif e.kind == "CTF_SPLIT":
                for t in ([tok] if tok in bal else toks):
                    bal[t] += e.qty
            elif e.kind == "CTF_MERGE":
                for t in ([tok] if tok in bal else toks):
                    bal[t] -= e.qty
            elif e.kind == "CTF_REDEEM":
                t = tok if tok in bal else (toks[e.outcome_index] if e.outcome_index in (0, 1) else None)
                if t:
                    bal[t] -= e.qty
                    if tok is None:      # token_id 为空的赎回：另一侧同时被烧掉，不算缺口
                        other = toks[1 - toks.index(t)]
                        if bal[other] > 0:
                            bal[other] = D0
            for t in toks:
                if bal[t] < low[t] - tol:
                    low[t] = bal[t]
                    if first_short is None:
                        first_short = e.ts
        sets = min(-low[t] for t in toks)
        if sets > tol and first_short is not None:
            out.append(Event(ts=first_short - 1, kind="CTF_SPLIT", cid=cid, qty=sets, usdc=sets,
                             subtype="SPLIT:inferred", ref=f"inferred:{cid}", flags="inferred_split"))
    return out


def run_ledger(events: Iterable[Event], cond_tokens: dict[str, list[str]] | None = None,
               neg_risk: set[str] | None = None, infer_splits: bool = True,
               dust: Decimal = Decimal("0.000001"), final: dict[str, Decimal] | None = None) -> LedgerOutput:
    """处理一个钱包的一批事件（通常是若干个市场）。cond_tokens：条件编号 -> 代币列表（按 outcome_index）。
    final：已知的结算价，代币 -> 每份得多少。"""
    cond_tokens = cond_tokens or {}
    final = final or {}
    events = list(events)
    out = LedgerOutput()
    if infer_splits and cond_tokens:
        extra = infer_unlisted_splits(events, cond_tokens, skip=neg_risk)
        for e in extra:
            out.anomalies.append({"kind": "inferred_split", "severity": "info", "condition_id": e.cid,
                                  "token_id": None, "tx_hash": None, "ts": e.ts, "amount": e.qty,
                                  "detail": "活动接口没有列出这笔拆分，由两侧的份额缺口倒推（1 USDC 一组）"})
        events += extra
    events.sort(key=Event.order_key)
    books: dict[str, TokenBook] = defaultdict(TokenBook)
    stats: dict[str, TokenStats] = defaultdict(TokenStats)
    token_cid = out.token_cid
    T = out.totals
    pend: dict[tuple, dict] = {}          # (tx, cid, kind) -> 合并中的平仓

    def touch(tok: str, cid: str | None, ts: int) -> TokenStats:
        st = stats[tok]
        if st.first_ts is None:
            st.first_ts = ts
        st.last_ts = ts
        if cid:
            token_cid[tok] = cid
        return st

    def row(e: Event, etype: str, token: str | None, cash: Decimal, shares: Decimal, r_fifo: Decimal = D0,
            r_avg: Decimal = D0, category: str = "trading", flags: str = "", price: Decimal | None = None) -> None:
        out.rows.append({"ts": e.ts, "event_type": etype, "subtype": e.subtype, "tx_hash": e.tx,
                         "condition_id": e.cid or (token_cid.get(token) if token else None), "token_id": token,
                         "cash_delta": cash, "share_delta": shares, "price": e.price if price is None else price,
                         "fee_usdc": e.fee,
                         "realized_fifo": r_fifo, "realized_avg": r_avg,
                         "position_after": books[token].position if token else None, "category": category,
                         "evidence_ref": e.ref, "flags": ",".join(x for x in (e.flags, flags) if x)})
        if category != "external":
            T["non_external_cash"] += cash

    def close(e: Event, kind: str, cid: str | None, pnl_f: Decimal, pnl_a: Decimal, qty: Decimal,
              proceeds: Decimal, pieces: list, merge_key: bool) -> None:
        if qty == 0 and proceeds == 0 and pnl_f == 0:
            return                                  # 0 份的合并或赎回不算一次平仓
        unit_proceeds = proceeds / qty if qty > 0 else D0
        for take, unit, opened, closed_ts in pieces:
            out.lots.append((closed_ts - opened, take, take * (unit_proceeds - unit)))
        if merge_key and e.tx:
            k = (e.tx, cid, kind)
            c = pend.get(k)
            if c is None:
                c = pend[k] = {"ts": e.ts, "tx_hash": e.tx, "condition_id": cid, "kind": kind, "pnl_fifo": D0,
                               "pnl_avg": D0, "qty": D0, "proceeds": D0, "_hold": D0, "_hq": D0}
                out.closings.append(c)
        else:
            c = {"ts": e.ts, "tx_hash": e.tx, "condition_id": cid, "kind": kind, "pnl_fifo": D0, "pnl_avg": D0,
                 "qty": D0, "proceeds": D0, "_hold": D0, "_hq": D0}
            out.closings.append(c)
        c["pnl_fifo"] += pnl_f
        c["pnl_avg"] += pnl_a
        c["qty"] += qty
        c["proceeds"] += proceeds
        for take, unit, opened, closed_ts in pieces:
            c["_hold"] += take * (closed_ts - opened)
            c["_hq"] += take

    def shortfall(e: Event, tok: str, want: Decimal, matched: Decimal, what: str) -> str:
        if want - matched > dust:
            out.anomalies.append({"kind": "negative_position", "severity": "error", "condition_id": e.cid,
                                  "token_id": tok, "tx_hash": e.tx, "ts": e.ts, "amount": want - matched,
                                  "detail": f"{what} {want} 份，账上只有 {matched} 份（缺少更早的买入、拆分或转入）"})
            out.counts["negative_position"] += 1
            return "short"
        return ""

    for e in events:
        k = e.kind
        if k == "BUY":
            st = touch(e.token, e.cid, e.ts)
            books[e.token].add(e.qty, e.usdc, e.ts)
            st.bought += e.qty
            st.buy_cost += e.usdc
            st.fees += e.fee or D0
            T["fees"] += e.fee or D0
            out.counts["fills"] += 1
            row(e, "TRADE_FILL", e.token, -e.usdc, e.qty)
        elif k == "SELL":
            st = touch(e.token, e.cid, e.ts)
            matched, fc, ac, pieces = books[e.token].remove(e.qty, e.ts)
            flag = shortfall(e, e.token, e.qty, matched, "卖出")
            rf, ra = e.usdc - fc, e.usdc - ac
            st.sold += e.qty
            st.sell_proceeds += e.usdc
            st.realized_fifo += rf
            st.realized_avg += ra
            st.fees += e.fee or D0
            T["fees"] += e.fee or D0
            out.counts["fills"] += 1
            close(e, "SELL", e.cid, rf, ra, e.qty, e.usdc, pieces, merge_key=False)
            row(e, "TRADE_FILL", e.token, e.usdc, -e.qty, rf, ra, flags=flag)
        elif k == "CTF_SPLIT":
            toks = [e.token] if e.token else [str(t) for t in (cond_tokens.get(e.cid) or [])]
            if not toks:
                out.anomalies.append({"kind": "unknown_token_id", "severity": "error", "condition_id": e.cid,
                                      "token_id": None, "tx_hash": e.tx, "ts": e.ts, "amount": e.qty,
                                      "detail": "拆分的市场没有代币元数据，无法入账"})
                row(e, "UNKNOWN", None, -e.usdc, D0, flags="split_without_tokens")
                out.counts["unknown"] += 1
                continue
            share = q6(e.usdc / len(toks))
            for i, t in enumerate(toks):
                part = e.usdc - share * (len(toks) - 1) if i == len(toks) - 1 else share
                st = touch(t, e.cid, e.ts)
                books[t].add(e.qty, part, e.ts)
                st.split += e.qty
                st.split_cost += part
                row(e, "CTF_SPLIT", t, -part, e.qty)
        elif k == "CTF_MERGE":
            toks = [e.token] if e.token else [str(t) for t in (cond_tokens.get(e.cid) or [])]
            if not toks:
                out.anomalies.append({"kind": "unknown_token_id", "severity": "error", "condition_id": e.cid,
                                      "token_id": None, "tx_hash": e.tx, "ts": e.ts, "amount": e.qty,
                                      "detail": "合并的市场没有代币元数据，无法入账"})
                row(e, "UNKNOWN", None, e.usdc, D0, flags="merge_without_tokens")
                out.counts["unknown"] += 1
                continue
            share = q6(e.usdc / len(toks))
            for i, t in enumerate(toks):
                part = e.usdc - share * (len(toks) - 1) if i == len(toks) - 1 else share
                st = touch(t, e.cid, e.ts)
                matched, fc, ac, pieces = books[t].remove(e.qty, e.ts)
                flag = shortfall(e, t, e.qty, matched, "合并")
                st.merged += e.qty
                st.merge_proceeds += part
                st.realized_fifo += part - fc
                st.realized_avg += part - ac
                close(e, "MERGE", e.cid, part - fc, part - ac, e.qty, part, pieces, merge_key=True)
                row(e, "CTF_MERGE", t, part, -e.qty, part - fc, part - ac, flags=flag)
        elif k == "CTF_REDEEM":
            toks = [str(t) for t in (cond_tokens.get(e.cid) or [])]
            tok = e.token
            cleared_other = False
            if not tok and e.subtype == "COMBO_REDEEM":
                # 组合投注的赎回没有代币编号：把这一注名下的份额全部清掉，现金记一次
                held_toks = [t for t in toks if books[t].position > 0]
                cash_left = e.usdc
                for t in held_toks or toks[:1]:
                    st = touch(t, e.cid, e.ts)
                    held = books[t].position if books[t].position > 0 else D0
                    m2, fc2, ac2, p2 = books[t].remove(held, e.ts)
                    st.redeemed += held
                    st.redeem_proceeds += cash_left
                    st.realized_fifo += cash_left - fc2
                    st.realized_avg += cash_left - ac2
                    close(e, "REDEEM", e.cid, cash_left - fc2, cash_left - ac2, held, cash_left, p2, merge_key=True)
                    row(e, "CTF_REDEEM", t, cash_left, -held, cash_left - fc2, cash_left - ac2,
                        category="settlement", flags="combo")
                    cash_left = D0
                if not toks:
                    row(e, "CTF_REDEEM", None, e.usdc, D0, e.usdc, e.usdc, category="settlement", flags="combo")
                    T["combo_untracked_redeem"] += e.usdc
                out.counts["redeems"] += 1
                continue
            if not tok:
                held = [(t, books[t].position) for t in toks if books[t].position > 0]
                if e.outcome_index is not None and 0 <= e.outcome_index < len(toks):
                    tok = toks[e.outcome_index]
                    cleared_other = True
                elif (len(toks) == 2 and held and abs(sum(q for _, q in held) / 2 - e.usdc) <= len(held) * dust
                      and all(final.get(t, HALF) == HALF for t in toks)):
                    # 按 50/50 作废的市场：接口给的 outcome_index 是 999、没有代币编号，size 填的是现金。一次赎回烧掉两侧的全部持仓，
                    # 每份得 0.5（每侧不到最小单位的零头舍去）。现金正好是持仓的一半、已知的结算价也不是别的数，才这样入账；
                    # 对不上的照旧记成无法识别，不猜
                    cash_left = e.usdc
                    for i, (t, q) in enumerate(held):
                        part = cash_left if i == len(held) - 1 else q6(q / 2)
                        cash_left -= part
                        st = touch(t, e.cid, e.ts)
                        _, fc, ac, pieces = books[t].remove(q, e.ts)
                        st.redeemed += q
                        st.redeem_proceeds += part
                        st.realized_fifo += part - fc
                        st.realized_avg += part - ac
                        close(e, "REDEEM", e.cid, part - fc, part - ac, q, part, pieces, merge_key=True)
                        row(e, "CTF_REDEEM", t, part, -q, part - fc, part - ac, category="settlement", flags="voided_half")
                    out.counts["redeems"] += 1
                    continue
                else:
                    out.anomalies.append({"kind": "unknown_token_id", "severity": "error", "condition_id": e.cid,
                                          "token_id": None, "tx_hash": e.tx, "ts": e.ts, "amount": e.qty,
                                          "detail": "赎回行没有 token_id，市场元数据里也找不到对应的代币"})
                    row(e, "UNKNOWN", None, e.usdc, D0, flags="redeem_without_token")
                    out.counts["unknown"] += 1
                    continue
            st = touch(tok, e.cid, e.ts)
            matched, fc, ac, pieces = books[tok].remove(e.qty, e.ts)
            flag = shortfall(e, tok, e.qty, matched, "赎回")
            st.redeemed += e.qty
            st.redeem_proceeds += e.usdc
            st.realized_fifo += e.usdc - fc
            st.realized_avg += e.usdc - ac
            close(e, "REDEEM", e.cid, e.usdc - fc, e.usdc - ac, e.qty, e.usdc, pieces, merge_key=True)
            row(e, "CTF_REDEEM", tok, e.usdc, -e.qty, e.usdc - fc, e.usdc - ac, category="settlement",
                flags=",".join(x for x in (flag, "token_from_outcome_index" if cleared_other else "") if x))
            if cleared_other:
                for other in toks:
                    if other == tok:
                        continue
                    held = books[other].position
                    if held > 0:
                        st2 = touch(other, e.cid, e.ts)
                        m2, fc2, ac2, p2 = books[other].remove(held, e.ts)
                        st2.redeemed += held
                        st2.realized_fifo -= fc2
                        st2.realized_avg -= ac2
                        close(e, "REDEEM", e.cid, -fc2, -ac2, held, D0, p2, merge_key=True)
                        row(e, "CTF_REDEEM", other, D0, -held, -fc2, -ac2, category="settlement",
                            flags="other_side_cleared")
            out.counts["redeems"] += 1
        elif k == "CONVERSION":
            legs = e.legs or []
            cost_f = cost_a = D0
            gains = [(t, q) for t, q in legs if q > 0]
            given = [(t, -q) for t, q in legs if q < 0]
            for t, q in given:
                st = touch(t, token_cid.get(t), e.ts)
                matched, fc, ac, pieces = books[t].remove(q, e.ts)
                flag = shortfall(e, t, q, matched, "转换")
                cost_f += fc
                cost_a += ac
                st.transfer_out += q
                row(e, "CONVERSION", t, D0, -q, flags=flag, price=fc / q)
            cash = e.usdc * e.sign
            # 换出份额的成本先由返还的现金抵掉，剩下的平均分给得到的每个代币，官方也是这样分的。
            # 现金超过成本的部分是已实现盈利，得到的代币成本记 0；什么代币都没得到时，现金与成本的差全部是已实现盈亏
            left_f, left_a = cost_f - cash, cost_a - cash
            gain_f, gain_a = (max(-left_f, D0), max(-left_a, D0)) if gains else (-left_f, -left_a)
            for t, q in gains:
                each_f, each_a = max(left_f, D0) / len(gains), max(left_a, D0) / len(gains)
                st = touch(t, token_cid.get(t), e.ts)
                books[t].add(q, each_f, e.ts, avg_cost_total=each_a)
                st.transfer_in += q
                row(e, "CONVERSION", t, D0, q, price=each_f / q)
            row(e, "CONVERSION", None, cash, D0, gain_f, gain_a, flags="cash_leg")
            if gain_f or gain_a:
                # 平均记到换出的每个代币上（除不尽的零头归最后一个）：逐市场的盈亏、平仓记录和每日曲线加起来才等于总额
                onto = given or gains
                rest = [gain_f, gain_a, cash]
                for n, (t, q) in zip(range(len(onto), 0, -1), onto):
                    part = [x if n == 1 else q6(x / n) for x in rest]
                    rest = [x - y for x, y in zip(rest, part)]
                    stats[t].realized_fifo += part[0]
                    stats[t].realized_avg += part[1]
                    close(e, "CONVERSION", token_cid.get(t), part[0], part[1], q, part[2], [], merge_key=True)
                if not onto:
                    T["conversion_realized_fifo"] += gain_f
                    T["conversion_realized_avg"] += gain_a
            out.counts["conversions"] += 1
        elif k in ("DEPOSIT", "WITHDRAWAL", "ERC20_TRANSFER"):
            sgn = 1 if k == "DEPOSIT" else (-1 if k == "WITHDRAWAL" else e.sign)
            T["external_in" if sgn > 0 else "external_out"] += e.usdc
            T[{"DEPOSIT": "deposits", "WITHDRAWAL": "withdrawals"}.get(k, "transfers_in" if sgn > 0
                                                                        else "transfers_out")] += e.usdc
            row(e, k, None, e.usdc * sgn, D0, category="external")
        elif k == "ERC1155_TRANSFER":
            st = touch(e.token, e.cid, e.ts)
            if e.sign > 0:
                books[e.token].add(e.qty, D0, e.ts)
                st.transfer_in += e.qty
                row(e, k, e.token, D0, e.qty, flags="zero_cost_basis")
            else:
                matched, fc, ac, pieces = books[e.token].remove(e.qty, e.ts)
                flag = shortfall(e, e.token, e.qty, matched, "转出")
                st.transfer_out += e.qty
                st.realized_fifo -= fc
                st.realized_avg -= ac
                row(e, k, e.token, D0, -e.qty, -fc, -ac, flags=flag)
        elif k == "REWARD":
            T["income"] += e.usdc
            row(e, "REWARD", None, e.usdc, D0, category="income")
        elif k == "FEE":
            T["commission"] += e.usdc
            row(e, "FEE", None, -e.usdc, D0, category="fee")
        else:
            out.counts["unknown"] += 1
            if "conversion_unresolved" in e.flags:
                out.anomalies.append({"kind": "conversion_unresolved", "severity": "error", "condition_id": e.cid,
                                      "token_id": None, "tx_hash": e.tx, "ts": e.ts, "amount": D0,
                                      "detail": "转换要按链上回执的净转账入账，还没有取回执（执行 verify-chain）"})
                row(e, "UNKNOWN", None, D0, D0, category="unknown")
                continue
            out.anomalies.append({"kind": "unknown_event", "severity": "warn", "condition_id": e.cid,
                                  "token_id": e.token, "tx_hash": e.tx, "ts": e.ts, "amount": e.usdc,
                                  "detail": f"无法识别的活动类型 {e.subtype or k}，原样保留，不参与计算"})
            row(e, "UNKNOWN", e.token, D0, D0, category="unknown")
    for c in out.closings:
        hq = c.pop("_hq")
        hold = c.pop("_hold")
        c["hold_seconds_wavg"] = float(hold / hq) if hq > 0 else None
    out.books, out.stats = dict(books), dict(stats)
    return out


def hold_bucket(seconds: int) -> str:
    for limit, name in HOLD_BUCKETS:
        if seconds < limit:
            return name
    return ">1d"


def value_holdings(book: TokenBook, final_price: Decimal | None, mark: Decimal | None) -> dict[str, Any]:
    """剩余持仓的估值：已结算的按结算价（多数是 1 和 0，偶尔 0.5），未结算的按给定的市价；都没有就不估值。"""
    q = book.qty
    fifo_cost, avg_cost = book.fifo_cost, book.avg_unit * q
    if final_price is not None:
        val = q * final_price
        return {"status": "resolved_unredeemed", "value": val, "settled_fifo": val - fifo_cost,
                "settled_avg": val - avg_cost, "unrealized_fifo": D0, "unrealized_avg": D0}
    if mark is not None:
        val = q * mark
        return {"status": "open", "value": val, "settled_fifo": D0, "settled_avg": D0,
                "unrealized_fifo": val - fifo_cost, "unrealized_avg": val - avg_cost}
    return {"status": "price_missing", "value": None, "settled_fifo": D0, "settled_avg": D0, "unrealized_fifo": D0,
            "unrealized_avg": D0}

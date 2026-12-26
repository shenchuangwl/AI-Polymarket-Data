"""链上核对（只读，免密钥公共节点即可）：

0. 同一笔交易在接口里有两个出块时刻（链重组留下的）：逐笔取回执判断哪些行是真的，多出来的由 build 剔除。
   只在回执里没有它们的位置时才剔除；拿不准的一行不动，照实报告。
1. 补齐官方成交接口已知的空洞：钱包的交易时间跨过空洞时，用 eth_getLogs 查旧交易所合约上 `maker` 字段
   等于本钱包的 OrderFilled，去掉接口里已有的交易，其余逐笔取回执，用净转账得到实付现金和实收份额。
2. 现金余额核对：把钱包的全部现金流水按时间累加，结果应当等于它在同一时刻的链上余额
   （USDC.e + pUSD）。缺少任何一笔买入、卖出、合并或赎回，都会在这里露出来。差额逐处定位并归类：
   ① 漏掉的成交或拆分、合并、赎回（从回执补回）② 接口没有列出的直接转账（ERC20_TRANSFER，不算盈亏）
   ③ 充值、提现行的金额与净变动不符 ④ 第三方应用另收的佣金 ⑤ 旧合约上卖出的手续费记错了（按回执改正）。
   归不进去的标 unexplained。
3. 抽样与链上回执核对：把与本钱包有关的现金转账和份额转账分别求净额，与接口中同一交易的全部行合计比较。

取不到回执时换节点重试；仍取不到的记为“节点失败”单独计数，不算“链上不存在”。
"""

from __future__ import annotations

import json
import math
import random
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from decimal import ROUND_FLOOR, Decimal
from itertools import combinations, product
from typing import Any, Callable, Iterable

from pm_data.build.trades import (API_VERDICTS, DUPLICATE, NO_SUCH_TX, NOISE, NOT_ONCHAIN, TIME_CHECK, api_rows_of, api_verdicts,
                                  dropped_rows, multi_time_txs, pair_rows, proxy_wallets, rows_mark)
from pm_data.clean import D0, dec, q6, ts_utc, unix
from pm_data.collectors.chain import (ChainCollector, NodeFailure, _hex_int, decode_transfers, fill_side, is_receipt, role_from_fill,
                                      settlement_events, wallet_net)
from pm_data.config import Config, iso_unix
from pm_data.dq import MANY_WALLETS, count_check, feeds_end, locate_by_date, owe
from pm_data.incremental import now_unix
from pm_data.log import get_logger, log_event
from pm_data.pnl import INCOME_TYPES
from pm_data.storage import Storage, utcnow_naive

log = get_logger("verify_chain")

CENT, MICRO = Decimal("0.01"), Decimal("0.000001")
MAX_LEGACY_FEE = Decimal("0.1")      # 旧合约规定手续费不超过成交额的 10%
MAX_ABSENT = 20                      # “节点说没有”的活动多过这么多组，是节点的问题，不是这几笔交易的问题
CLOSE_LOOK = 32                      # 差额散在很多处、每处都小于容差时，范围缩到这么多组活动就逐组细看
RETIMED_PASSES = 5                   # 发现接口给错时刻的交易后，按区块时间重新核对，最多这么多遍
AROUND = 45                          # 查不到回执的交易，在接口给的时刻前后各这么多个区块（约一分钟）里，逐块比较余额与转账日志
WIDE = 2000                          # 它可能在的范围：接口给的时刻前后各这么多个区块（约 50 分钟），转账日志里都不能有它
CHANGES_PNL = ("missed_fill", "missed_ctf_event", "fee_from_receipt", "not_onchain")       # 不入账，盈亏就是错的：只抽样的钱包，抽到了也要入账
KNOWN_TYPES = {"TRADE", "SPLIT", "MERGE", "REDEEM", "CONVERSION", "DEPOSIT", "WITHDRAWAL", "TIP", *INCOME_TYPES}


def _essence(rec: dict) -> tuple:
    """回执里决定资金和份额的部分（区块号和全部日志）。各节点附带的其他字段不一定相同，不比。"""
    return _hex_int(rec.get("blockNumber")), [
        (_hex_int(lg.get("logIndex")), str(lg.get("address")).lower(), [str(t).lower() for t in lg.get("topics") or []],
         str(lg.get("data")).lower()) for lg in rec.get("logs") or []]


def _shares_of(r: dict) -> Decimal:
    """官方活动接口的一行让（每一边的）份额变了多少。"""
    size, kind = dec(r.get("size"), D0), str(r.get("type") or "").upper()
    more = kind == "SPLIT" or kind == "TRADE" and str(r.get("side")).upper() == "BUY"
    return size if more else -size if kind in ("TRADE", "MERGE") else D0


def _row_key(r: dict) -> tuple:
    """接口的一行除时刻以外的全部内容。"""
    return tuple(r[k] for k in ("feed", "type", "side", "token_id", "condition_id", "outcome_index", "size", "usdc_size",
                                "price"))


class ChainVerifier:
    def __init__(self, cfg: Config, storage: Storage, chain: ChainCollector, wallet: str, run_id: str = ""):
        self.cfg, self.storage, self.chain, self.qw, self.run_id = cfg, storage, chain, wallet, run_id
        self.wallets = proxy_wallets(storage, wallet)
        self.exchanges = {cfg.contract(n) for n in ("ctf_exchange_v1", "neg_risk_exchange_v1", "ctf_exchange_v2",
                                                    "neg_risk_exchange_v2", "exchange_v3")}
        self.tol = dec(cfg.get("chain.cash_check.tolerance_usdc", "0.05"))
        self.tol_sell = dec(cfg.get("chain.cash_check.legacy_taker_sell_extra", "0.0001"))
        self.max_commission = dec(cfg.get("chain.commission_scan.max_usdc", "25"))     # 一笔超过它的转出不是第三方应用的佣金
        self.ledger: tuple[str, list] = ("ledger_full", [])     # 现金余额核对用的账本，见 _by_block_time
        self.logged_txs: set[str] = set()                       # 查转账日志时见过的交易：它们一定在链上
        self.logs_missing = False                               # 有的区块余额变了，节点却给不出转账日志
        self.shifted: dict[str, tuple[int, int]] = {}           # 接口给的时刻不是区块时间的交易：(接口给的, 区块时间)
        self.nearby: set[str] = set()                           # 正在看的这一段差额里见到的、账本里有的交易
        self.balances: dict[int, Decimal] = {}                  # 查过的余额：{区块: 余额}
        self._later: tuple[str | None, str, list[dict]] | None = None       # 账本截止之后的动作，见 _read_later

    # ================================================================== 0. 同一笔交易在接口里有两个出块时刻
    def resolve_api_duplicates(self) -> dict[str, Any]:
        """逐笔取回执，判断同一笔交易在两个（或更多）时刻的行哪些是真的，结论存进 chain_extra_events，由 build 剔除多出来的
        （接口原样的行不删）。每次都重新判断；这次取不到可靠的回执时，以前的结论照旧有效。
        changed：剔除的行与上次不同，要重新 build。findings：这次新剔除的，写进现金余额核对的结果。"""
        before = api_verdicts(self.storage, self.qw)
        keys = multi_time_txs(self.storage, self.qw)
        rows = api_rows_of(self.storage, self.qw, (tx for _, tx in keys))
        out: dict[str, Any] = {"changed": False, "findings": [],
                               "listed": {k: sorted({r["ts"] for r in rows[k]}) for k in keys}}
        for key in keys:
            wallet, tx = key
            old = before.get(key)
            try:
                v = self._judge_times(wallet, tx, rows[key])
            except NodeFailure as exc:
                if old is not None and old["status"] not in ("pending", "unresolved"):
                    continue
                v = {"status": "pending", "note": str(exc), "drop": []}
            if set(v["drop"]) != set(old["drop"] if old else ()):
                out["changed"] = True
                owe(self.storage, self.qw, "checking")
                out["findings"] += self._forget_derived(wallet, tx, v)       # 先作废、再存判断：反过来，中间被杀就再也不会作废了
            self._save_verdict(wallet, tx, rows[key], v)
        for wallet, tx in before.keys() - set(keys):
            # 以前按“链上没有这笔交易”剔除的：现在有节点给得出回执了，就撤回
            try:
                back = before[(wallet, tx)]["drop"] and self._agreed_receipt(tx) is not None
            except NodeFailure:
                continue
            if back:
                owe(self.storage, self.qw, "checking")
                self._drop_events(wallet, tx, API_VERDICTS)
                out["changed"] = True
        return out

    def duplicates_report(self, listed: dict[tuple[str, str], list[int]]) -> dict[str, Any]:
        """写进 verify_chain.json 的一项：在接口里有几个时刻的交易（listed）现在各是什么结论，剔除了几行。"""
        verdicts = api_verdicts(self.storage, self.qw)
        rows = Counter(r["kind"] for r in dropped_rows(verdicts))
        n = Counter(v["status"] for v in verdicts.values())
        return {"txs": len(listed), "dropped_rows": rows[DUPLICATE], "not_onchain_rows": rows[NOT_ONCHAIN],
                "real_txs": n["real"] + n["settled"], "unresolved_txs": n["unresolved"], "pending_txs": n["pending"],
                "items": [{"wallet": w, "tx_hash": tx, "listed_ts": listed.get((w, tx)), "status": v["status"],
                           "block_ts": v["mined"], "dropped_ts": sorted(v["drop"]), "note": v["note"]}
                          for (w, tx), v in verdicts.items()]}

    def _agreed_receipt(self, tx: str) -> dict | None:
        """要凭它剔除接口的行、改正手续费，所以不只听一个节点的：每个节点都问一遍，给得出回执的几个必须一致。全部明确回答没有时返回
        None；没有人给得出、其中又有节点出错，或两个节点说得不一样，抛 NodeFailure。"""
        if not self.chain.urls:
            raise NodeFailure("没有配置节点")
        found, failed = [], False
        for url in self.chain.urls:
            try:
                rec = self.chain.rpc("eth_getTransactionReceipt", [tx], urls=[url])
            except NodeFailure:
                failed = True
                continue
            if rec is not None and not is_receipt(rec):
                failed = True
            elif rec and rec.get("blockNumber") is not None:
                found.append(rec)
        if not found:
            if failed:
                raise NodeFailure("取不到回执")
            return None
        if any(_essence(r) != _essence(found[0]) for r in found[1:]):
            raise NodeFailure("两个节点给出的回执不一致")
        return found[0]

    def _judge_times(self, wallet: str, tx: str, rows: list[dict]) -> dict[str, Any]:
        """一笔在接口里有几个时刻的交易：哪些时刻的行是真的。只认回执里本钱包的净额：
        - 某一个时刻的行单独就凑得出 -> 它是真的，其余时刻的行是重复的（几个都凑得出时留离区块时间最近的，等于区块时间的
          自然最近）；
        - 几个时刻合起来才凑得出 -> 都是真的；都凑不出来 -> 一行不动。
        几种取法都凑得出时，对得最严的优先，其次是拆分不比日志里多的；这样取要是会落下真的行（见 left_out），就换下一种。多出来的行小到在
        容差之内，留不留都凑得出：分不清就不动。"""
        times, fine = sorted({r["ts"] for r in rows}), NOISE * len(rows)
        rec = self._agreed_receipt(tx)
        if rec is None:
            raise NodeFailure(NO_SUCH_TX)
        blk = _hex_int(rec["blockNumber"])
        mined = next((t for t in (_hex_int(lg.get("blockTimestamp")) for lg in rec.get("logs") or []) if t is not None), None)
        if mined is None:
            try:
                mined = self.chain.block_timestamp(blk)
            except NodeFailure:
                pass
        if mined is None:
            raise NodeFailure("取不到区块时间")
        net, base = wallet_net(rec, wallet, self.cfg), {"mined": mined, "block": blk, "drop": []}
        moves = decode_transfers(rec, self.cfg)[1]
        came: dict[str, Decimal] = defaultdict(lambda: D0)       # 日志里每个代币一共转进来多少份
        for m in moves:
            came[m["token_id"]] += m["amount"] if m["to_addr"] == wallet else D0
        said = f"接口把这笔交易列在 {len(times)} 个时刻（{'、'.join(map(str, times))}），链上区块 {blk}，区块时间 {mined}"

        def part(ts: Iterable[int]) -> list[dict]:
            return [r for r in rows if r["ts"] in ts]

        def grade(ts: tuple[int, ...]) -> tuple[int, bool] | None:
            """只留这几个时刻的行，与回执对得有多严：0 分毫不差；1 算上接口不显示的几项（见 _off_by）才分毫不差；2 差不到一分；
            None 对不上。第二项：拆分是不是比日志里多（多拆的又合并掉了，净额看不出来）。"""
            off = self._off_by(wallet, part(ts), net)
            return None if off is None or off[1] > CENT else (0 if off[0] <= fine else 1 if off[1] <= fine else 2, any(
                came[t] > 0 and q - came[t] > fine for t, q in off[2].items()))

        def more(a: tuple[int, ...], b: tuple[int, ...]) -> bool:
            """取 a 比取 b 多出了行，而且不是照抄 b 里有的。"""
            have = Counter(map(_row_key, part(b)))
            return any(Counter(map(_row_key, part([t]))) - have for t in a)

        def left_out(keep: tuple[int, ...]) -> str:
            """只留这几个时刻，会不会落下真的行：另有一种取法对得一样严，又多出了行；或者其余的行在回执的日志里另有对应的。"""
            if any(grades[c][0] <= grades[keep][0] and more(c, keep) for c in able):
                return "另有一种取法一样凑得出，行却不同"
            rest = part([t for t in times if t not in keep])
            return "其余的行在回执的日志里也找得到" if self._logged(wallet, part(keep), rest, net, moves) else ""

        types = {r["type"] for r in rows}
        if "CONVERSION" in types and len(types) > 1:
            return {**base, "status": "unresolved",
                    "note": f"{said}。转换的行没有金额，同一笔交易里又有别的活动，分不出各是多少：一行没有剔除"}
        sizes = range(1, len(times) + 1) if len(times) <= 5 else (1, 2, len(times))
        choices = sorted((c for n in sizes for c in combinations(times, n)),
                         key=lambda c: (len(c), sum(abs(t - mined) for t in c), c))
        grades = {c: g for c in choices if (g := grade(c)) is not None}
        able = sorted(grades, key=grades.get)                                   # 严的在前；一样严的，次序同 choices
        if not able:
            return {**base, "status": "unresolved",
                    "note": f"{said}。哪个时刻的行都凑不出回执里本钱包的净额，合起来也凑不出：一行没有剔除"}
        keep = next((c for c in able if not left_out(c)), None)
        drop = [t for t in times if keep is None or t not in keep]
        doubt = (left_out(able[0]) if keep is None else
                 "差额太小，分不出哪一行是多的" if grades[keep][0] == 2 and any(more(keep, c) for c in able) else
                 "其中的拆分比回执的日志里多，又与真的列在同一个时刻，剔不掉" if grades[keep][1] else
                 "其余的行里有没见过的类型" if {r["type"] for r in part(drop)} - KNOWN_TYPES else "")
        if doubt:
            return {**base, "status": "unresolved", "note": f"{said}。留下一部分就凑得出净额，但{doubt}：一行没有剔除"}
        if not drop:
            return {**base, "status": "real", "note": f"{said}。这些行合起来与回执一致，都是真的：一行没有剔除"}
        return {**base, "status": "duplicate", "drop": drop,
                "note": f"{said}，回执里只有一次。留下时刻 {'、'.join(map(str, keep))} 的行"}

    def _off_by(self, wallet: str, rows: list[dict], net: dict) -> tuple[Decimal, Decimal, dict[str, Decimal]] | None:
        """这几行要是都入账，本钱包的现金和份额与回执差多少（现金、每个代币里最大的那个差）：(原样比的, 放行之后的, 拆分得来的份额)。算不出来
        （没有要入账的行、两个成交接口在这里对不上、没见过的类型、没有市场元数据）返回 None。三处放行都是接口不显示、与真假无关的：旧合约收费期
        卖出的手续费；赎回时另一侧一起被烧掉的余额；同一笔交易里另付给第三方的佣金。"""
        fills, other = pair_rows(rows)
        types = {r["type"] for r in other}
        if not (fills or other) or any(a is None or t is None for a, t in fills) or \
                ("CONVERSION" in types and (fills or len(types) > 1)):
            return None
        cash, fee_max, shares, minted, burnt = D0, D0, defaultdict(lambda: D0), defaultdict(lambda: D0), set()
        for a, t in fills:
            sign, gross = (1 if a["side"] == "BUY" else -1), q6(a["size"] * a["price"])
            legacy = a["ts"] < self.cfg.ts("fees.v2_cutover")
            cash -= sign * (gross if legacy or a["usdc_size"] is None else a["usdc_size"])
            shares[a["token_id"]] += sign * t["size"]
            if legacy and sign < 0 and a["ts"] >= self.cfg.ts("fees.fee_start"):
                fee_max += gross * MAX_LEGACY_FEE
        for r in other:
            typ, size, usdc = r["type"], r["size"] or D0, r["usdc_size"] or D0
            pair = self._tokens_of(r["condition_id"], net) if typ in ("SPLIT", "MERGE", "REDEEM") else []
            if typ in ("SPLIT", "MERGE"):
                if len(pair) != 2:
                    return None
                sign = 1 if typ == "SPLIT" else -1
                cash -= sign * (usdc or size)
                for tok in pair:
                    shares[tok] += sign * (size or usdc)
                    minted[tok] += (size or usdc) if sign > 0 else D0
            elif typ == "REDEEM":
                cash += usdc
                oi = r["outcome_index"]
                tok = r["token_id"] or (pair[oi] if len(pair) == 2 and oi in (0, 1) else None)
                if tok and not r["is_combo"]:
                    shares[tok] -= size
                burnt |= (set(pair) - {tok}) if tok and not r["is_combo"] else set(net["shares"])
            elif typ == "CONVERSION":              # 份额不看（接口不列代币）；接口没写金额时按回执入账，有几行也只入一次
                cash = cash + usdc if usdc or size else net["cash_core"]
            elif typ == "DEPOSIT" or typ in INCOME_TYPES:
                cash += usdc or (D0 if typ == "DEPOSIT" else size)
            elif typ == "WITHDRAWAL":
                cash -= usdc
            elif typ == "TIP" and (r["side"] or "").upper() in ("IN", "OUT"):
                cash += (usdc or size) * (1 if r["side"].upper() == "IN" else -1)
            else:
                return None
        d = net["cash_core"] - cash
        ways = [abs(d), abs(min(D0, d + fee_max)) if d < 0 else abs(d)]
        if fills:
            ways += [abs(d - sum(x.values(), D0)) for x in self._outside(wallet, net)]
        plain, worst = abs(d), min(ways)
        if types != {"CONVERSION"}:
            for tok in shares.keys() | net["shares"].keys():
                x = net["shares"].get(tok, D0) - shares.get(tok, D0)
                plain = max(plain, abs(x))
                if not (x < 0 and tok in burnt):
                    worst = max(worst, abs(x))
        return plain, worst, minted

    def _outside(self, wallet: str, net: dict, both: bool = False, traders: bool = False) -> list[dict[str, Decimal]]:
        """有成交的一笔交易里，本钱包付给外面的地址的现金 {地址: 金额}（付出为负；both=True 时收到的也算）。已知的合约不算；对手方也不算
        （新合约上买卖双方可以直接付款），除非 traders=True。新合约的手续费也可以直接付给收费地址，那一笔已经算在成交里：有付款正好等于
        日志里的手续费时，另给出一份去掉它的。"""
        known = self.exchanges | {str(v).lower() for v in (self.cfg.get("chain.contracts") or {}).values()}
        if not traders:
            known |= {f[x] for f in net["order_fills"] for x in ("maker", "taker")}
        out = {a: v for a, v in net["counterparties"].items() if a not in known and (v < 0 or both and v)}
        fees = [f["fee"] or D0 for f in net["order_fills"] if f["maker"] == wallet and f["v2"]]
        return [out, *({k: v for k, v in out.items() if k != a} for a, x in out.items() if -x in {*fees, sum(fees, D0)})]

    def _payees(self, wallet: str, net: dict, both: bool = False) -> list[dict[str, Decimal]]:
        """成交之外的现金可能是与谁的往来，像的排在前面：外面的地址全部加起来，去掉直接付的手续费，单独一个；最后才连对手方也算上。"""
        return [x for traders in (False, True) for some in [self._outside(wallet, net, both, traders)]
                for x in (*some, *({a: v} for a, v in some[0].items()))]

    def _tokens_of(self, condition: str | None, net: dict) -> list[str]:
        """一个市场的两个代币（按结果的序号）。没有它的元数据时：回执里恰好有两个查不到归属的代币，就是它们。"""
        toks = [r[0] for r in self.storage.rows("SELECT token_id FROM dim_tokens WHERE condition_id = ? ORDER BY "
                                                "outcome_index", [condition])]
        if toks:
            return toks
        free = [t for t in net["shares"] if not self.storage.count("dim_tokens", "token_id = ?", [t])]
        return free if len(free) == 2 else []

    def _logged(self, wallet: str, kept: list[dict], rest: list[dict], net: dict, moves: list[dict]) -> bool:
        """要剔除的行里，有没有哪一行在回执的日志里另有对应的（先划掉留下的行对应的）：成交看成交日志；拆分、合并看两个代币的份额转账
        （moves）。"""
        left = [(f["side"], f["token"], f["shares"]) for f in net["order_fills"] if f["maker"] == wallet]
        left += [("SPLIT" if m["to_addr"] == wallet else "MERGE", m["token_id"], m["amount"]) for m in moves
                 if wallet in (m["from_addr"], m["to_addr"])]

        def strike(row: dict) -> bool:
            want = [(row["side"], row["token_id"])] if row["type"] == "TRADE" else \
                [(row["type"], t) for t in self._tokens_of(row["condition_id"], net)]
            size = row["size"] or row["usdc_size"] or D0
            same = [next((x for x in left if x[:2] == w and abs(x[2] - size) <= NOISE), None) for w in want]
            if not same or None in same:
                return False
            for x in same:
                left.remove(x)
            return True
        for row in kept:
            if row["feed"] == "activity" and row["type"] in ("TRADE", "SPLIT", "MERGE"):
                strike(row)
        return any(strike(row) for row in rest if row["feed"] == "activity" and row["type"] in ("TRADE", "SPLIT", "MERGE"))

    def _save_verdict(self, wallet: str, tx: str, rows: list[dict], v: dict[str, Any]) -> None:
        """一笔交易的判断整个换掉：一行结论，再加每个要剔除的时刻一行。"""
        self._drop_events(wallet, tx, API_VERDICTS)
        common = {"wallet": wallet, "tx_hash": tx, "note": v["note"], "found_by": rows_mark(rows),
                  "block_number": v.get("block"), "created_at_utc": utcnow_naive()}
        self.storage.insert_rows("chain_extra_events", [
            {**common, "kind": TIME_CHECK, "ts": v.get("mined"), "log_index": 0, "category": v["status"]},
            *({**common, "kind": DUPLICATE, "ts": t, "log_index": i, "category": "api_duplicate"}
              for i, t in enumerate(v["drop"]))])

    def _drop_events(self, wallet: str, tx: str, kinds: tuple[str, ...]) -> None:
        self.storage.execute(f"DELETE FROM chain_extra_events WHERE wallet = ? AND tx_hash = ? AND kind IN "
                             f"({','.join('?' * len(kinds))})", [wallet, tx, *kinds])

    def _forget_derived(self, wallet: str, tx: str, v: dict[str, Any]) -> list[dict]:
        """这笔交易要剔除的行变了：以前按旧账本推算出来的手续费、转换、差额行和抽样核对结果都作废，后面几步会重新得出。
        返回新剔除的行造成的差额（重新 build 之前账本里还有它们的现金）。"""
        self._drop_events(wallet, tx, ("FEE_FIX", "CONVERSION_LEG", "ERC20_TRANSFER", "COMMISSION"))
        self.storage.execute("DELETE FROM chain_tx_checks WHERE query_wallet = ? AND tx_hash = ?", [self.qw, tx])
        booked = dict(self.storage.rows("SELECT ts, SUM(cash_delta) FROM ledger_full WHERE wallet = ? AND tx_hash = ? "
                                        "GROUP BY 1", [self.qw, tx]))
        return [{"category": "api_duplicate", "amount": str(q6(-(booked.get(t) or D0))), "ts": t, "tx_hash": tx,
                 "block_number": v["block"], "note": v["note"]} for t in v["drop"]]

    def settle_unresolved(self) -> None:
        """凑不出回执、一行没动的那几笔：后面几步（手续费、转换、补回转账）做完之后，账本里这笔交易的现金和份额已经与回执
        逐项相同的，记为对上了；其余照旧是问题。"""
        for (wallet, tx), v in api_verdicts(self.storage, self.qw).items():
            if v["status"] != "unresolved":
                continue
            try:
                rec = self.chain.receipt(tx)
            except NodeFailure:
                continue
            if rec and self._ledger_equals(tx, wallet_net(rec, wallet, self.cfg)):
                self._save_verdict(wallet, tx, v["rows"], {**v, "status": "settled", "drop": [],
                                                           "note": v["note"] + "；账本里这笔交易的现金和份额与回执逐项相同"})

    def _ledger_equals(self, tx: str, net: dict) -> bool:
        led = self.storage.rows("SELECT token_id, SUM(share_delta), SUM(cash_delta), COUNT(*) FILTER (WHERE event_type = "
                                "'TRADE_FILL') FROM ledger_full WHERE wallet = ? AND tx_hash = ? GROUP BY 1", [self.qw, tx])
        shares = {r[0]: r[1] or D0 for r in led if r[0]}
        n_fills = sum(r[3] for r in led)
        return (abs(net["cash_core"] - sum((r[2] or D0 for r in led), D0)) <= Decimal("0.000001") + self.tol_sell * n_fills
                and all(abs(net["shares"].get(t, D0) - shares.get(t, D0)) <= NOISE * max(1, n_fills)
                        for t in shares.keys() | net["shares"].keys()))

    # ================================================================== 1. 已知空洞
    def fill_known_gaps(self, gaps: list[dict] | None = None) -> dict[str, Any]:
        """对配置里的每个空洞：如果钱包的交易时间跨过它，就从链上补回缺的成交。返回每个空洞补回的笔数。"""
        gaps = gaps if gaps is not None else (self.cfg.get("chain.api_gaps") or [])
        span = self.storage.rows("SELECT MIN(ts), MAX(ts) FROM api_trades WHERE wallet = ?", [self.qw])[0]
        out: dict[str, Any] = {"checked": [], "recovered": 0, "log_queries": 0}
        if span[0] is None:
            return out
        pad = int(self.cfg.get("chain.getlogs_pad_blocks", 8))
        for g in gaps:
            g_start, g_end = iso_unix(g["start"]), iso_unix(g["end"])
            if span[0] > g_end or span[1] < g_start:
                continue
            n = 0
            for w in self.wallets:
                n += self.recover_fills(w, g["exchange"], self.cfg.get(f"chain.topics.{g['topic']}"),
                                        int(g["from_block"]) - pad, int(g["to_block"]) + pad,
                                        found_by=f"known_gap:{g['name']}")
            out["checked"].append({"gap": g["name"], "recovered": n})
            out["recovered"] += n
        return out

    def recover_fills(self, wallet: str, exchange: str, topic0: str, from_block: int, to_block: int,
                      found_by: str) -> int:
        """区块范围内 `maker` 字段等于本钱包的 OrderFilled 里，接口没有的交易：逐笔取回执补成成交行。"""
        fills = self.chain.maker_fills(exchange, topic0, wallet, from_block, to_block)
        if not fills:
            return 0
        have = {r[0] for r in self.storage.rows(
            "SELECT DISTINCT tx_hash FROM api_trades WHERE wallet = ? UNION SELECT DISTINCT tx_hash FROM "
            "chain_extra_events WHERE wallet = ? AND kind = 'FILL'", [self.qw, wallet])}
        by_tx: dict[str, list[dict]] = defaultdict(list)
        for f in fills:
            if f["tx_hash"] not in have:
                by_tx[f["tx_hash"]].append(f)
        rows = [r for tx, fl in by_tx.items() for r in self._fills_from_receipt(wallet, tx, found_by, fl[0].get("block_ts"))]
        if rows:
            owe(self.storage, self.qw, "recovered")           # 补回之后笔数就相等了：没有核对过余额的，不能当成完整
            return self.storage.insert_rows("chain_extra_events", rows, ignore_existing=True,
                                            key=("wallet", "kind", "tx_hash", "log_index"))
        return 0

    def _beside_fills(self, fills: list[dict], net: dict) -> dict[str, Decimal] | None:
        """本钱包的几笔成交（日志）能不能说明这笔交易的净额：份额要正好是它们的；现金除了它们，只能另有一笔与外面某个地址的往来，返回
        {地址: 金额}（多半是第三方应用另收的佣金，付出为负）。旧合约的手续费日志里说不准（写的是退还之前的数，退还的另从别的合约转来），买入
        少收的份额、卖出少收的现金在 MAX_LEGACY_FEE 以内都算。说明不了（同一笔里还有拆分、赎回等）返回 None：净额不能全算成交的。"""
        sign, fine = {"BUY": 1, "SELL": -1}, MICRO * (len(fills) + 1)
        shares, slack = defaultdict(lambda: D0), defaultdict(lambda: D0)
        cash = cash_slack = D0
        for f in fills:
            side, token, n, usdc = fill_side(f)
            shares[token] += sign[side] * n
            cash -= sign[side] * usdc + (f["fee"] or D0 if f["v2"] else D0)
            if not f["v2"] and side == "BUY":
                slack[token] += n * MAX_LEGACY_FEE
            elif not f["v2"]:
                cash_slack += usdc * MAX_LEGACY_FEE
        if any(not -fine <= shares[t] - net["shares"].get(t, D0) <= slack[t] + fine for t in shares.keys() | net["shares"].keys()):
            return None

        def fits(beside: dict[str, Decimal], slack: Decimal) -> bool:
            return -fine <= cash + sum(beside.values(), D0) - net["cash_core"] <= slack + fine
        if fits({}, D0):
            return {}
        payees = self._payees(fills[0]["maker"], net, both=all(f["v2"] for f in fills))
        return next((x for x in (*payees, {}) if fits(x, cash_slack)), None)

    def _fills_from_receipt(self, wallet: str, tx: str, found_by: str, ts: int | None = None) -> list[dict]:
        """接口没有的一笔交易里本钱包的全部 OrderFilled -> 成交行，说明不了净额的不补。实付现金和实收份额取回执的净转账（已扣过手续费，
        不再套公式），分到每一笔见 _by_fill。成交价由日志里的两个数量相除。"""
        rec = self.chain.receipt(tx)
        if not rec:
            return []
        net = wallet_net(rec, wallet, self.cfg)
        fills = [f for f in net["order_fills"] if f["maker"] == wallet]
        beside = self._beside_fills(fills, net) if fills else None
        if beside is None:
            return []
        net["cash"] = net["cash_core"] - sum(beside.values(), D0)
        blk = net["block_number"]
        ts = ts or (self.chain.block_timestamp(blk) if blk else None)
        for f in fills:
            f["side"], f["token"], f["log_shares"], f["log_cash"] = fill_side(f)
        got, rows = self._by_fill(fills, net), []
        for x in fills:
            shares, cash = got[x["log_index"]]
            price = x["log_cash"] / x["log_shares"] if x["log_shares"] > 0 else None
            fee = (x["log_shares"] - shares) * (price or D0) + cash - x["log_cash"] if x["side"] == "BUY" else x["log_cash"] - cash
            rows.append({
                "wallet": wallet, "kind": "FILL", "tx_hash": tx, "block_number": blk, "ts": ts,
                "log_index": x["log_index"], "token_id": x["token"], "condition_id": None, "side": x["side"],
                "role": role_from_fill(x, wallet, self.exchanges), "maker": x["maker"], "taker": x["taker"],
                "token_amount": shares, "usdc_amount": cash, "price": price,
                "fee_usdc": q6(fee) if fee > 0 else D0, "counterparty": None, "category": "missed_fill",
                "note": "接口空洞，从链上补回", "found_by": found_by, "created_at_utc": utcnow_naive()})
        # 往来的行只对接口现在的样子有效：接口后来列出了这一笔（可能连同其中的提现），就作废，由核对重新归类
        mark = rows_mark(api_rows_of(self.storage, self.qw, [tx])[(wallet, tx)]) if beside else None
        for i, (cp, v) in enumerate(sorted(beside.items(), key=lambda x: (x[1], x[0]))):
            app = v < 0                          # 在成交的同一笔交易里付给第三方的，与接口列出的成交同一条规则：不看金额，都是佣金
            rows.append({"wallet": wallet, "kind": "COMMISSION" if app else "ERC20_TRANSFER", "tx_hash": tx, "block_number": blk, "ts": ts, "api_rows": mark,
                         "log_index": 2 if app and i == 0 else 200 + i, "side": "OUT" if v < 0 else "IN", "usdc_amount": abs(v), "counterparty": cp,
                         "category": "third_party_commission" if app else "direct_transfer",
                         "note": "第三方应用佣金" if app else "接口没有列出的直接转账", "found_by": found_by, "created_at_utc": utcnow_naive()})
        return rows

    def _by_fill(self, fills: list[dict], net: dict) -> dict[int, tuple[Decimal, Decimal]]:
        """一笔交易里的每一笔成交各是多少：从日志里的数量出发，再把它们与净额的差（手续费）摊回去，合计与净额分毫不差。份额的差从这个代币的
        买入里扣；现金的差按日志里的手续费摊，日志没写就按成交额（旧合约的买入不付现金手续费）。返回 {日志序号: (份额, 现金)}。"""
        sign = {"BUY": 1, "SELL": -1}
        out = {x["log_index"]: [x["log_shares"], x["log_cash"]] for x in fills}
        for token in {x["token"] for x in fills}:
            mine = [x for x in fills if x["token"] == token]
            lack = sum((sign[x["side"]] * x["log_shares"] for x in mine), D0) - net["shares"].get(token, D0)
            mine = [x for x in mine if x["side"] == "BUY"] or mine
            for x, part in zip(mine, self._share_out(lack, [x["log_shares"] for x in mine])):
                out[x["log_index"]][0] -= sign[x["side"]] * part
        pays = [x for x in fills if x["v2"] or x["side"] == "SELL"] or fills
        lack = -sum((sign[x["side"]] * x["log_cash"] for x in fills), D0) - net["cash"]
        logged = [x["fee"] or D0 for x in pays]
        for x, part in zip(pays, self._share_out(lack, logged if any(logged) else [x["log_cash"] for x in pays])):
            out[x["log_index"]][1] += sign[x["side"]] * part
        return {i: (q6(shares), q6(cash)) for i, (shares, cash) in out.items()}

    # ================================================================== 2. 现金余额核对
    def _by_block_time(self) -> tuple[str, list]:
        """现金余额核对用的账本：(SQL 来源, 参数)。接口给的时刻与最终的区块时间不同的交易（见 resolve_api_duplicates、_align_unexplained）按区块
        时间算，否则中间几秒的余额对不上；没有这样的交易时就是 ledger_full。"""
        moved = {tx: v["mined"] for (_, tx), v in api_verdicts(self.storage, self.qw).items()
                 if v["mined"] is not None and {r["ts"] for r in v["rows"]} - set(v["drop"]) != {v["mined"]}}
        moved.update((tx, mined) for tx, (_, mined) in self.shifted.items())
        if not moved:
            return "ledger_full", []
        return ("(SELECT l.* REPLACE (COALESCE(m.mined, l.ts) AS ts) FROM ledger_full l LEFT JOIN (SELECT UNNEST(?) AS tx, "
                "UNNEST(?) AS mined) m ON m.tx = l.tx_hash)", [list(moved), list(moved.values())])

    def _groups(self, wallet: str) -> list[dict]:
        """按秒合成的现金流水组：时间、累计现金、组内一笔交易的哈希、累计的旧合约吃单卖出笔数。"""
        cut, (src, args) = self.cfg.ts("fees.v2_cutover"), self.ledger
        rows = self.storage.rows(
            "WITH g AS (SELECT ts, SUM(cash_delta) AS cash, MAX(tx_hash) AS tx, COUNT(*) FILTER (WHERE "
            "event_type = 'TRADE_FILL' AND share_delta < 0 AND fee_usdc > 0 AND ts < ?) AS n_sell "
            f"FROM {src} WHERE wallet = ? GROUP BY ts), "
            # 先累计、再筛：没有交易哈希的行（推断出来的拆分）也要计入累计现金，只是不能拿来定位区块
            "c AS (SELECT ts, SUM(cash) OVER (ORDER BY ts) AS cum, tx, SUM(n_sell) OVER (ORDER BY ts) AS n FROM g) "
            "SELECT ts, cum, tx, n FROM c WHERE tx IS NOT NULL ORDER BY ts", [cut, *args, self.qw])
        return [{"ts": r[0], "cum": r[1] or D0, "tx": r[2], "n_sell": int(r[3] or 0)} for r in rows]

    def _tx_cash(self, after: int, upto: int) -> dict[str, Decimal]:
        """账本里 (after, upto] 这段时间的每笔交易：{交易: 现金合计}。"""
        src, args = self.ledger
        return {r[0]: r[1] or D0 for r in self.storage.rows(
            f"SELECT tx_hash, SUM(cash_delta) FROM {src} WHERE wallet = ? AND ts > ? AND ts <= ? AND tx_hash IS NOT NULL "
            f"GROUP BY 1 ORDER BY 1", [*args, self.qw, after, upto])}

    def _group_block(self, g: dict) -> tuple[int | None, str]:
        """一组活动（同一秒）在哪个区块、是哪一笔交易说的：看其中一笔的回执；所有节点都说没有这一笔时，换同一秒的另一笔。"""
        tx, blk = g["tx"], self.chain.receipt_block(g["tx"])[0]
        others = iter([] if blk is not None else self._tx_cash(g["ts"] - 1, g["ts"]))
        while blk is None and (other := next(others, None)) is not None:
            tx, blk = other, self.chain.receipt_block(other)[0]
        return blk, tx

    def _balance(self, wallet: str, block: int) -> Decimal:
        """一个区块末尾的现金余额。按区块时间重新核对时，前一遍查过的不再查。"""
        if not self.shifted or block not in self.balances:
            self.balances[block] = self.chain.cash_balance_at(wallet, block)
        return self.balances[block]

    def _in_ledger(self, txs: Iterable[str]) -> set[str]:
        """这几笔里账本已经有的（不管记在什么时刻）。"""
        return {r[0] for r in self.storage.rows("SELECT DISTINCT tx_hash FROM ledger_full WHERE wallet = ? AND tx_hash IN "
                                                "(SELECT UNNEST(?))", [self.qw, sorted(txs)])}

    def _align_unexplained(self, found: list[dict]) -> None:
        """这一段里有解释不了的差额时：见到的交易（nearby）里，接口给的时刻不是区块时间的记下来（链重组之后接口有时留着旧的时刻）。
        余额是按区块取的，这样的交易在两个时刻之间会显得多了或少了一笔钱；cash_check 随后把它们排到区块时间上再核对一遍。"""
        if not any(f["category"] == "unexplained" for f in found):
            return
        src, args = self.ledger
        for tx, first, last in self.storage.rows(
                f"SELECT tx_hash, MIN(ts), MAX(ts) FROM {src} WHERE wallet = ? AND tx_hash IN (SELECT UNNEST(?)) GROUP BY 1 "
                f"ORDER BY 1", [*args, self.qw, sorted(self.nearby)]):
            try:
                mined = self.chain.receipt_block(tx)[1]
            except NodeFailure:
                continue
            if mined and tx not in self.shifted and (first, last) != (mined, mined) and abs(mined - first) < 86400:
                self.shifted[tx] = (last if first == mined else first, mined)      # 列了两个时刻的，写不对的那一个

    def _slack(self, a: dict, b: dict) -> Decimal:
        """两个时间点之间允许的差额变化。"""
        return self.tol + self.tol_sell * abs(b["n_sell"] - a["n_sell"])

    def _fine(self, a: dict, b: dict) -> Decimal:
        """细看时的容差：只放过旧合约卖出手续费的尾差。"""
        return Decimal("0.000001") + self.tol_sell * abs(b["n_sell"] - a["n_sell"])

    def cash_check(self, window: tuple[int, int] | None = None, recover: bool = True) -> dict[str, Any]:
        """返回 {'status', 'points', 'findings', ...}。status：passed / explained / failed / not_applicable /
        api_gap / unavailable。recover=True 时把找到的漏单和未列出的转账写进 chain_extra_events
        （调用方随后重新执行 build 再核对一次）。"""
        req0, sampled, left = self.chain.requests, [], RETIMED_PASSES
        while (out := self._cash_pass(window, recover, sampled, again=left > 1)) is None:
            left -= 1
        if self.shifted:
            out["rpc_requests"] = self.chain.requests - req0
            out["time_shifts"] = [{"tx_hash": tx, "listed_ts": listed, "block_ts": mined}
                                  for tx, (listed, mined) in sorted(self.shifted.items(), key=lambda x: (x[1][1], x[0]))]
        return out

    def _cash_pass(self, window: tuple[int, int] | None, recover: bool, sampled: list[int], again: bool) -> dict[str, Any] | None:
        """核对一遍。again=True 时，解释不了差额而发现有交易的时刻要改的，返回 None：什么都不存，由调用方再核对一遍。
        sampled：第一遍抽了哪些时刻，再核对时还看它们。"""
        shifted = len(self.shifted)
        out: dict[str, Any] = {"status": "passed", "points": 0, "findings": [], "max_abs_diff": "0",
                               "window": list(window) if window else None, "rpc_requests": 0}
        if len(self.wallets) != 1:
            out.update(status="unavailable", note=MANY_WALLETS)
            return out
        wallet = self.wallets[0]
        self.ledger = self._by_block_time()
        groups = self._groups(wallet)
        if window:
            groups = [g for g in groups if window[0] <= g["ts"] <= window[1]]
        if not groups:
            out.update(status="not_applicable", note="没有带交易哈希的现金流水")
            return out
        req0 = self.chain.requests
        cache: dict[int, dict] = {}
        absent: set[int] = set()                     # 这几组活动的交易，所有节点都说没有

        def point(i: int) -> dict | None:
            """第 i 组活动之后，链上余额与账本之差。这一组的交易所有节点都说没有时返回 None，差额由它前后两组来看。"""
            if i in absent:
                return None
            if i not in cache:
                g = groups[i]
                blk, tx = self._group_block(g)
                if blk is None:
                    # 一天之内的可能只是节点还没同步到；时间窗口的第一组是基准，它前面没有可比的
                    if now_unix() - int(g["ts"]) < 86400 or (window and i == 0) or len(absent) >= MAX_ABSENT:
                        raise NodeFailure(f"取不到交易 {g['tx']} 的回执")
                    absent.add(i)
                    return None
                bal = self._balance(wallet, blk)
                cache[i] = {"i": i, "ts": g["ts"], "block": blk, "tx": tx, "balance": bal, "cum": q6(g["cum"]),
                            "diff": q6(bal - g["cum"]), "n_sell": g["n_sell"]}
            return cache[i]

        def differs(a: dict, b: dict) -> bool:
            return abs(b["diff"] - a["diff"]) > self._slack(a, b)

        def nearest(order: Iterable[int]) -> dict | None:
            """按这个顺序，第一组能用的（交易在链上查得到的）。"""
            return next((p for p in map(point, order) if p is not None), None)

        n_mid = int(self.cfg.get("chain.cash_check.points", 20))
        last = len(groups) - 1
        times = [g["ts"] for g in groups]
        state = self.storage.build_state(self.qw) or {}

        def between(spans: Iterable[Iterable[int]], upto: int) -> list[tuple[int, int]]:
            """这几段时间在哪几组活动之间，到第 upto 组为止。第一组之前、最后一组之后的，每次都看，不在内。"""
            return [(lo, hi) for lo, hi in ((max(bisect_right(times, x) - 1, 0), min(bisect_left(times, y), upto)) for x, y in spans) if lo < hi]
        again_at: list[tuple[int, int]] = []                   # 以前查出过说不清的差额：在哪几组活动之间，这次一定要再看
        if state.get("cash_open") == "failed":                 # 没有记下在哪里的（1.0.0 的结论）：与没有核对过的一样，照常抽样
            again_at = between(json.loads(state.get("cash_open_at") or "null") or [], last)
        idx = sorted({0, last} | ({max(bisect_right(times, t) - 1, 0) for t in sampled} if sampled else
                                  {round(last * k / (n_mid + 1)) for k in range(1, n_mid + 1)}) | {i for s in again_at for i in s})
        sampled[:] = sampled or [times[i] for i in idx]
        try:
            pts = [p for p in map(point, idx) if p is not None]
            if absent:                               # 首尾两组有查不到的：往里各找一组能用的
                ends = [nearest(range(last + 1)), nearest(range(last, -1, -1))]
                if ends[0] is None:
                    raise NodeFailure(f"取不到交易 {groups[0]['tx']} 的回执")
                pts = sorted({p["i"]: p for p in pts + ends}.values(), key=lambda p: p["i"])
            segments: list[tuple[dict, dict, bool]] = []       # 相邻的两组活动，差额在它们之间变了；最后一项：是不是要细看的
            spread: list[tuple[dict, dict]] = []               # 差额散在里面很多处、每处都小于容差的范围
            max_locate = int(self.cfg.get("chain.cash_check.max_locate", 20))
            full = int(self.cfg.get("chain.cash_check.max_locate_full", 400))
            guess = 0                                          # 抽样时估计一共有多少处

            def middle(a: dict, b: dict) -> dict | None:
                at = (a["i"] + b["i"]) // 2
                return nearest(j for k in range(b["i"] - a["i"]) for j in (at + k, at - k) if a["i"] < j < b["i"])

            def locate(a: dict, b: dict, one: bool = False, stands_for: int = 1) -> None:
                """在 a、b 两个时间点之间二分，找出差额发生变化的相邻两组活动。one=True 时每段只找一处，stands_for 是它代表几处：
                每次两半都有差额、只往其中一半里找，就翻一倍。"""
                nonlocal guess
                if len(segments) > max_locate:
                    return
                mid = middle(a, b)
                if mid is None:                      # 中间没有别的活动，或者中间的在链上都查不到
                    segments.append((a, b, False))
                    guess += stands_for
                    return
                left, right = differs(a, mid), differs(mid, b)
                if left:
                    locate(a, mid, one, stands_for * (2 if right else 1))
                if right and not (one and left):
                    locate(mid, b, one, stands_for)
                if not (left or right):              # 两半都在容差之内，合起来却超过了
                    guess += stands_for
                    look_closely(a, b, one)

            def look_closely(a: dict, b: dict, one: bool) -> None:
                """往变化大的那一半里找，只剩不多几组时逐组看，再小的变化也算。"""
                spread.append((a, b))
                while b["i"] - a["i"] > CLOSE_LOOK and (mid := middle(a, b)) is not None:
                    a, b = max((a, mid), (mid, b), key=lambda s: abs(s[1]["diff"] - s[0]["diff"]))
                near = [a, *(p for p in map(point, range(a["i"] + 1, b["i"])) if p is not None), b]
                small = [(x, y, True) for x, y in zip(near, near[1:]) if abs(y["diff"] - x["diff"]) > self._fine(x, y)]
                segments.extend(small if not one else sorted(small, key=lambda s: -abs(s[1]["diff"] - s[0]["diff"]))[:1])

            changed, base = [], pts[0]
            for a, b in zip(pts, pts[1:]):
                if differs(a, b):
                    changed.append((a, b))
                elif differs(base, b):               # 每一段都在容差之内，一路累计下来却超过了
                    changed.append((base, b))
                else:
                    continue
                base = b

            def look(upto: int, sampling: bool = False, rest: bool = True) -> list[dict]:
                """segments 里的每一处逐个归类；没有全部定位（到 upto 为止）的、散在很多处的（spread），看合起来还差多少。sampling：这个钱包
                只抽样，找到的又多半是佣金时，没看到的那些同样当作佣金。rest=False：只看找到的，没有看到的由调用方写明。"""
                got: list[dict] = []
                seen_tx: set = set()
                found: list[tuple[int, Decimal]] = []          # 细看找到的：(在第几组活动, 金额)
                for a, b, fine in segments[:max_locate]:
                    new = [f for f in self._explain_segment(wallet, a, b, fine)
                           if not f.get("tx_hash") or f["tx_hash"] not in seen_tx]
                    seen_tx.update(f["tx_hash"] for f in new if f.get("tx_hash"))      # 同一笔交易可以有两项（手续费和佣金）
                    got += placed(new, a["ts"], b["ts"])
                    found += [(b["i"], dec(f["amount"])) for f in new if fine]
                paid = {f["counterparty"] for f in got if f.get("counterparty")}       # 同一个应用收的，在别处抽到的一起数
                kin = [f for f in sample + alone if f.get("counterparty") in paid and f["tx_hash"] not in seen_tx]
                if not rest or sampling and any(self._mostly_commissions(got + kin)):
                    return got
                if len(segments) > max_locate:
                    got += placed([{"category": "unexplained", "amount": D0, "ts": None, "tx_hash": None, "block_number": None,
                                    "note": f"差额超过 {max_locate} 处，没有全部定位", "_rows": []}], segments[max_locate][0]["ts"], upto)
                for a, b in spread:
                    gap = b["diff"] - a["diff"] - sum((x for i, x in found if a["i"] < i <= b["i"]), D0)
                    if abs(gap) > self._slack(a, b):
                        got += placed([{"category": "unexplained", "amount": q6(gap), "ts": b["ts"], "tx_hash": None,
                                        "block_number": b["block"], "_rows": [],
                                        "note": f"从 {ts_utc(a['ts'])} 到 {ts_utc(b['ts'])}（UTC）累计差这么多，散在很多处，"
                                                f"每处都小于容差，没有全部找到是哪几笔"}], a["ts"], b["ts"])
                return got

            def placed(found: list[dict], since: int, upto: int) -> list[dict]:
                """记下是在哪一段时间里找到的：归不了类的、找到了却没有入账的，下次还要看这一段。"""
                for f in found:
                    f["_between"] = [since, upto]
                return found
            findings: list[dict] = []
            sample: list[dict] = []                            # 差额处处都有的钱包：抽样找到的
            alone: list[dict] = []                             # 和另外逐处看的那几段里找到的
            # 全历史：第一组之前也算一端，差额应当是 0
            first = pts[0]
            if window is None and abs(first["diff"]) > self.tol:
                findings += self._before_first(wallet, first)
                odd = first["diff"] - sum((dec(f["amount"]) for f in findings), D0)
                if abs(odd) > self.tol and not any(f["category"] == "api_gap" for f in findings):
                    findings.append({"category": "unexplained", "amount": q6(odd), "ts": first["ts"], "tx_hash": None,
                                     "block_number": first["block"], "_rows": [],
                                     "note": "到第一组活动为止链上余额就与账本不同，找不到对应的转账"})
                self._align_unexplained(findings)
                placed(findings, 0, first["ts"])
            # 最后一组活动之后也算一段，余额不应再变：看到数据流的截止时刻为止（拉取那一刻减 10 分钟）。这之后的成交还没有拉取，本来就
            # 不在账本里；隔几天才来核对时，不能把它们当成接口漏掉的
            tail: list[dict] = []
            last_pt = pts[-1]
            rest = groups[last]["cum"] - groups[last_pt["i"]]["cum"]      # 最后几组节点说没有的活动，账本里的现金
            head = self._feeds_block(last_pt)
            if head > last_pt["block"]:
                bal_head = self._balance(wallet, head)
                if abs(bal_head - last_pt["balance"] - rest) > self.tol:
                    tail = self._bisect_blocks(wallet, last_pt["block"], head, last_pt["balance"], bal_head,
                                               last_pt["ts"])
                    left = bal_head - last_pt["balance"] - rest - sum((dec(f["amount"]) for f in tail), D0)
                    if last_pt["i"] < last and abs(left) > self.tol:
                        tail += self._absent_tail(wallet, last_pt, groups[last]["ts"], left)
                    elif not tail:
                        tail = [{"category": "unexplained", "amount": q6(bal_head - last_pt["balance"]),
                                 "ts": None, "tx_hash": None, "block_number": head,
                                 "note": "最后一组活动之后链上余额变了，但找不到对应的转账", "_rows": []}]
            findings += placed(tail, last_pt["ts"], max(feeds_end(self.storage, self.qw) or 0, last_pt["ts"] + 1))
            sampled, too_many, one_address = 0, False, False
            spans: list[tuple[tuple[int, int], bool]] = []     # 只抽样时另外逐处看的几段：(哪几组活动之间, 是不是上次说不清的)
            if len(changed) > max_locate // 2:
                # 差额处处都有：每段先只定位一处（相当于均匀抽样）。多数是第三方应用的佣金才不再逐处定位
                for a, b in changed:
                    locate(a, b, one=True)
                sampled = len(segments[:max_locate])
                for a, b, fine in segments[:max_locate]:
                    sample += placed(self._explain_segment(wallet, a, b, fine), a["ts"], b["ts"])
                too_many, one_address = self._mostly_commissions(sample)
                too_many = too_many or (one_address and guess > 2 * full)
                if not too_many:
                    segments.clear()
                    spread.clear()
            if not too_many:
                max_locate = full
                for a, b in changed:
                    locate(a, b)
                # 多数是转给同一个地址的，只是金额大、不算佣金：逐笔定位入账；多到定位不完时，与佣金一样只抽样
                too_many = one_address and len(segments) > max_locate
            if too_many:
                # 抽样不一定抽得到的，单独逐处找：上次说不清的那几处，和官方笔数说明不了有没有漏的那几段。一段一段分开看：前面一段佣金多到
                # 看不完，不能连带后面的也不看。时间窗口要看的是全部，抽样时就估得出看不完的，不去看
                out["rechecked"], max_locate, endless = True, full, bool(window) and guess > full
                spans = [(s, True) for s in again_at]
                spans += [(s, False) for s in between(self._uncounted(window, times[last_pt["i"]]), last_pt["i"]) if not endless]
                for (i, j), again_here in spans:
                    a, b = nearest(range(i, -1, -1)), nearest(range(j, last + 1))
                    if not (a and b):
                        out["rechecked"] = out["rechecked"] and not again_here
                        continue
                    segments.clear()
                    spread.clear()
                    if again_here or b["i"] - a["i"] > full:
                        locate(a, b)
                    else:                                      # 不长的一段每一组都看：对半找时，漏掉的一笔可能正好与佣金的合计抵消
                        near = [p for p in map(point, range(a["i"], b["i"] + 1)) if p is not None]
                        segments.extend((x, y, False) for x, y in zip(near, near[1:]) if differs(x, y))
                    seen = {f["tx_hash"] for f in alone if f.get("tx_hash")}
                    alone += [{**f, "_again": again_here} for f in look(times[j], sampling=True, rest=again_here)
                              if not f.get("tx_hash") or f["tx_hash"] not in seen]
                    if not again_here and len(segments) > max_locate:
                        out["only_sampled"] = [a["ts"], b["ts"]]
                if endless:
                    out["only_sampled"] = [times[0], times[-1]]
                seen = {f["tx_hash"] for f in alone if f.get("tx_hash")}
                findings += [f for f in sample if f.get("tx_hash") not in seen] + alone
            else:
                findings += look(times[-1])
            if again and len(self.shifted) > shifted:
                return None
            if recover:
                findings += self._rest_of_market(wallet, findings)
        except NodeFailure as exc:
            out.update(status="unavailable", note=f"节点查不到历史余额或回执：{str(exc)[:200]}",
                       rpc_requests=self.chain.requests - req0)
            return out
        self._commissions(findings)
        out["points"] = len(cache)
        out["rpc_requests"] = self.chain.requests - req0
        out["max_abs_diff"] = str(max((abs(p["diff"] - (pts[0]["diff"] if window else D0)) for p in cache.values()),
                                      default=D0))
        out["first_diff"], out["last_diff"] = str(pts[0]["diff"]), str(pts[-1]["diff"])
        out["findings"] = [{k: (str(v) if isinstance(v, Decimal) else v) for k, v in f.items() if not k.startswith("_")}
                           for f in findings]
        self.storage.execute("DELETE FROM cash_check_points WHERE wallet = ?", [self.qw])
        self.storage.insert_rows("cash_check_points", [
            {"wallet": self.qw, "run_id": self.run_id, "ts": p["ts"], "block_number": p["block"],
             "ledger_cash": p["cum"], "chain_balance": p["balance"], "diff": p["diff"], "note": ""}
            for p in sorted(cache.values(), key=lambda p: p["ts"])])
        unexplained = [f for f in findings if f["category"] == "unexplained"]
        by_cat: dict[str, int] = defaultdict(int)
        for f in findings:
            by_cat[f["category"]] += 1
        out["findings_by_category"] = dict(by_cat)
        if unexplained:
            out["unexplained_between"] = [f.get("_between") or [0, times[-1]] for f in unexplained]

        def to_book(f: dict) -> list[dict]:
            """这一处要入账的行。只抽了样的：佣金不入账，抽到的直接转账也不入账（只是其中几处，不影响盈亏）。"""
            if too_many and f["category"] not in CHANGES_PNL and not f.get("_again"):
                return []
            return [r for r in f.get("_rows", []) if not too_many or r["kind"] != "COMMISSION"]
        rows = [r for f in findings for r in to_book(f)]
        if not recover and rows:                             # 找到了却没有入账，账还是错的：下次接着补
            out["not_booked"] = [f.get("_between") or [f["ts"] - 1, f["ts"]] for f in findings if to_book(f)]
        if recover:
            if rows or unexplained:  # 先记下“欠着”再入账：补回之后笔数就相等了，这时中断或节点不可用，不能当成核对过
                owe(self.storage, self.qw, "failed" if unexplained else "recovered", out.get("unexplained_between"))
            out["recovered_rows"] = self._store_events(rows)
            if out["recovered_rows"]:
                self.relabel_transfers()
        missing_receipt = [f for f in findings if f["category"] == "api_gap"]
        if not findings and not segments:
            out["status"] = "passed"
            if absent:
                out["note"] = f"有 {len(absent)} 处活动，节点都给不出交易的回执，但它们前后的链上余额与账本一致"
        elif unexplained:
            out["status"] = "failed"
        elif missing_receipt:
            out["status"] = "api_gap"
            out["note"] = f"{len(missing_receipt)} 处差额已定位到交易，但取不到回执，补不回来"
        elif too_many:
            # 差额很多处：抽样定位的全部归得了类。不再逐处定位，完整性以笔数、份额和按日期定位三项为准
            out["status"] = "not_applicable"
            cps = sorted({f.get("counterparty") for f in findings if f["category"] == "third_party_commission"
                          and f.get("counterparty")})
            out["commission_addresses"] = cps
            out["note"] = (f"差额处处都有，抽 {sampled} 处定位，全部归得了类（"
                           + "、".join(f"{k} {v} 处" for k, v in sorted(by_cat.items())) + "）；不再逐处定位"
                           + ("。官方笔数说明不了有没有漏的几段另外逐处看过" if spans else "")
                           + ("，差额多到没有看完" if out.get("only_sampled") else ""))
        else:
            out["status"] = "explained"
        return out

    def _uncounted(self, window: tuple[int, int] | None, end: int) -> list[tuple[int, int]]:
        """只抽样的钱包，官方笔数说明不了有没有漏的是哪几段时间（到 end 为止），[(起, 止)]：时间窗口没有笔数可比，是整个窗口；全历史是官方统计
        截止之后；笔数比官方少的，另有每日的累计笔数开始落后的那一段，漏掉的就在里面。"""
        if window:
            return [(window[0], end)]
        cnt = count_check(self.storage, self.qw)
        if (cut := cnt["official_cutoff_ts"]) is None:
            return []
        out = [(int(cut), end)]
        if cnt.get("result") == "less":
            at = locate_by_date(self.storage, self.qw, self.chain.block_timestamp)
            gap = at["first_gap"] or {"after_ts": at["last_ts"], "cutoff_ts": int(cut)}
            out.append((gap["after_ts"], gap["cutoff_ts"]))
        return out

    def scan_commission_withdrawals(self, addresses: list[str]) -> dict[str, Any]:
        """换用 V2 合约之后，第三方应用的佣金被接口记成许多小额 WITHDRAWAL：按收款地址归为佣金，单独列示，
        不算提现。逐笔取回执看收款地址，所以只在行数不超过上限时做。"""
        if not addresses or len(self.wallets) != 1:
            return {"scanned": 0, "commissions": 0}
        wallet = self.wallets[0]
        max_rows = int(self.cfg.get("chain.commission_scan.max_rows", 2500))
        rows = self.storage.rows("SELECT tx_hash, usdc_size, ts FROM fact_activity WHERE query_wallet = ? AND "
                                 "type = 'WITHDRAWAL' AND usdc_size <= ? ORDER BY ts", [self.qw, self.max_commission])
        done = {r[0] for r in self.storage.rows("SELECT tx_hash FROM chain_extra_events WHERE kind = 'OVERRIDE'")}
        rows = [r for r in rows if r[0] not in done]
        if len(rows) > max_rows:
            return {"scanned": 0, "commissions": 0, "skipped": f"小额提现 {len(rows)} 条，超过逐笔核对的上限 {max_rows}"}
        targets = {a.lower() for a in addresses}
        out_rows, total, failed = [], D0, 0
        for tx, amount, ts in rows:
            try:
                rec = self.chain.receipt(tx)
            except NodeFailure:
                failed += 1
                continue
            if not rec:
                continue
            net = wallet_net(rec, wallet, self.cfg)
            if any(cp in targets and v < 0 for cp, v in net["counterparties"].items()):
                total += amount
                out_rows.append({"wallet": wallet, "kind": "OVERRIDE", "tx_hash": tx, "block_number":
                                 net["block_number"], "ts": ts, "log_index": 0, "usdc_amount": amount,
                                 "counterparty": next(cp for cp in net["counterparties"] if cp in targets),
                                 "category": "commission", "note": "接口记成提现的第三方应用佣金（按收款地址归类）",
                                 "found_by": "commission_scan", "created_at_utc": utcnow_naive()})
        if out_rows:
            self.storage.insert_rows("chain_extra_events", out_rows)
        return {"scanned": len(rows), "commissions": len(out_rows), "commission_usdc": str(q6(total)),
                "node_failed": failed, "addresses": sorted(targets)}

    def _store_events(self, rows: list[dict]) -> int:
        """找到的行存进 chain_extra_events，返回有几行要入账（调用方随后重新构建）。上一次写下之后、还没重新构建就中断了的，
        不重复写，但照样算：它们还没有进账本。对接口行的判断、手续费按交易整个换掉。"""
        for wallet, tx in {(r["wallet"], r["tx_hash"]) for r in rows if r["kind"] in API_VERDICTS}:
            self._drop_events(wallet, tx, API_VERDICTS)
        for wallet, tx in {(r["wallet"], r["tx_hash"]) for r in rows if r["kind"] == "FEE_FIX"}:
            self._drop_events(wallet, tx, ("FEE_FIX",))
            # 以前抽样核对这笔交易的结果是按原来的手续费算的，作废
            self.storage.execute("DELETE FROM chain_tx_checks WHERE query_wallet = ? AND tx_hash = ?", [self.qw, tx])
        new = [self._merged(r) if r.get("api_rows") else r for r in rows]
        self.storage.insert_rows("chain_extra_events", [r for r in new if not r.get("api_rows") or r["usdc_amount"]],
                                 ignore_existing=True, key=("wallet", "kind", "tx_hash", "log_index"))
        return len(rows)

    def _merged(self, r: dict) -> dict:
        """附加在接口已有的交易上的一条调整：以前有过一条的换掉。已经入账的那部分并进来（新的差额是在它之上算出来的）。"""
        old = [self.qw, f"chain:{r['tx_hash']}:{r['log_index']}"]
        booked = self.storage.one("SELECT SUM(cash_delta) FROM ledger_full WHERE wallet = ? AND evidence_ref = ?", old) or D0
        self.storage.execute("DELETE FROM chain_extra_events WHERE wallet = ? AND kind = ? AND tx_hash = ? AND log_index = ?",
                             [r["wallet"], r["kind"], r["tx_hash"], r["log_index"]])
        total = booked + r["usdc_amount"] * (1 if r["side"] == "IN" else -1)
        return {**r, "side": "IN" if total > 0 else "OUT", "usdc_amount": abs(total)}

    def _before_first(self, wallet: str, first: dict) -> list[dict]:
        """第一组活动之前的余额不是 0：从它的区块往前退，直到余额为 0，再在两个区块之间二分，
        找出接口没有列出的直接转入。"""
        hi = first["block"] - 1
        self.nearby = {first["tx"]}
        if self._balance(wallet, hi) == 0:
            # 差额出在第一组自己的区块里
            return self._explain_same_block(wallet, first, first["diff"], -1)
        step, lo = 1000, hi
        while True:
            lo = max(1, hi - step)
            if self._balance(wallet, lo) == 0 or lo == 1:
                break
            step *= 2
            if step > 80_000_000:
                break
        return self._bisect_blocks(wallet, lo, hi, D0, self._balance(wallet, hi), first["ts"])

    def _explain_segment(self, wallet: str, a: dict, b: dict, fine: bool = False) -> list[dict]:
        """相邻两组活动之间差额发生了变化：先在两个区块之间按余额二分找出造成变化的交易；
        区块之间的余额没有变，说明变化出在后一组自己的区块里。fine=True：变化本身小于容差，也要逐笔看。"""
        delta = b["diff"] - a["diff"]
        lo, hi = a["block"], b["block"] - 1
        found: list[dict] = []
        self.nearby = {a["tx"]}
        if hi > lo:
            bal_lo, bal_hi = a["balance"], self._balance(wallet, hi)
            if abs(bal_hi - bal_lo) > Decimal("0.000001"):
                found = self._bisect_blocks(wallet, lo, hi, bal_lo, bal_hi, b["ts"])
        got = sum((dec(f["amount"]) for f in found), D0)
        if abs(delta - got) > (self._fine(a, b) if fine else self._slack(a, b)):
            found += self._explain_same_block(wallet, b, delta - got, a["ts"])
        self._align_unexplained(found)
        return found

    def _bisect_blocks(self, wallet: str, lo: int, hi: int, bal_lo: Decimal, bal_hi: Decimal, ts_hint: int,
                       depth: int = 0) -> list[dict]:
        """(lo, hi] 之间余额从 bal_lo 变到 bal_hi：二分找出每个发生变化的区块，再取这个区块里的转账。"""
        if abs(bal_hi - bal_lo) <= Decimal("0.000001") or depth > 60:
            return []
        if hi - lo <= 1:
            return self._classify_block(wallet, hi, ts_hint)
        mid = (lo + hi) // 2
        bal_mid = self._balance(wallet, mid)
        return (self._bisect_blocks(wallet, lo, mid, bal_lo, bal_mid, ts_hint, depth + 1)
                + self._bisect_blocks(wallet, mid, hi, bal_mid, bal_hi, ts_hint, depth + 1))

    def _classify_block(self, wallet: str, block: int, ts_hint: int) -> list[dict]:
        out = []
        logs = self.chain.any_transfers(wallet, block, block)
        txs = {t["tx_hash"] for t in logs}
        self.logged_txs |= txs
        self.logs_missing |= not txs                       # 走到这里说明余额在这个区块变了
        known = self._in_ledger(txs)                       # 账本有，只是记在别的时刻：不是漏掉的
        self.nearby |= known
        for tx in sorted(txs - known):
            out += self._classify_tx(wallet, tx, None, logs)
        return out

    def _explain_same_block(self, wallet: str, p: dict, residual: Decimal, since: int) -> list[dict]:
        """差额出在这一组活动自己的区块里：逐笔比较回执的现金净额与账本里这笔交易的现金。since：前一组能用的活动的时间，
        两组之间在链上查不到的活动也在这里看。"""
        ledger_cash = self._tx_cash(since, p["ts"])
        out: list[dict] = []
        for tx, cash in ledger_cash.items():
            out += self._classify_tx(wallet, tx, cash)
        self.nearby |= ledger_cash.keys() - {f["tx_hash"] for f in out if f["category"] == "api_gap"}
        # 同一区块里接口没有列出的其他交易（账本有、只是记在别的时刻的，不是漏掉的）
        logs = self.chain.any_transfers(wallet, p["block"], p["block"])
        logged = dict.fromkeys(t["tx_hash"] for t in logs)
        self.logged_txs |= logged.keys()
        elsewhere = self._in_ledger(logged.keys() - ledger_cash.keys())
        self.nearby |= elsewhere
        for tx in logged:
            if tx not in ledger_cash and tx not in elsewhere:
                out += self._classify_tx(wallet, tx, None, logs)
        out = self._not_onchain(wallet, out, ledger_cash, residual, p)
        got = sum((dec(f["amount"]) for f in out), D0)
        if abs(residual - got) > self.tol:
            out.append({"category": "unexplained", "amount": q6(residual - got), "ts": p["ts"], "tx_hash": None,
                        "block_number": p["block"], "note": "这个区块里找不到能解释差额的转账", "_rows": []})
        return out

    def _absent_tail(self, wallet: str, p: dict, upto: int, residual: Decimal) -> list[dict]:
        """最后几组活动（p 之后），所有节点都说没有它们的交易；链上余额也没有它们的现金（差 residual）。"""
        cash = self._tx_cash(p["ts"], upto)
        out = self._not_onchain(wallet, [f for tx, c in cash.items() for f in self._classify_tx(wallet, tx, c)], cash,
                                residual, p)
        left = residual - sum((dec(f["amount"]) for f in out), D0)
        return out + ([{"category": "unexplained", "amount": q6(left), "ts": upto, "tx_hash": None, "block_number": None,
                        "note": "最后几组活动在链上查不到，差额与它们的现金对不上", "_rows": []}] if abs(left) > self.tol else [])

    def _not_onchain(self, wallet: str, found: list[dict], ledger_cash: dict[str, Decimal], residual: Decimal,
                     near: dict) -> list[dict]:
        """定位到的交易里，所有节点都说没有、它在账本里的现金又正好等于剩下的差额：链上没有这笔交易，不入账。只有一笔对得上时是
        它；一笔都对不上、合起来才对得上时是全部；几笔都对得上、分不清是哪一笔，或者都对不上，照旧是 api_gap。
        节点也可能只是清掉了旧回执：转账日志里见过的交易一定是真的；余额变了、节点却给不出日志时，不下结论；最后还要 _no_trace。"""
        gone = {f["tx_hash"]: ledger_cash[f["tx_hash"]] for f in found if f["category"] == "api_gap"
                and abs(ledger_cash.get(f["tx_hash"]) or D0) > CENT and f["tx_hash"] not in self.logged_txs}
        left = residual - sum((dec(f["amount"]) for f in found), D0)
        if not gone or abs(left) <= CENT or self.logs_missing:
            return found
        picked = [tx for tx, c in gone.items() if abs(c + left) <= CENT]
        if not picked and abs(sum(gone.values(), D0) + left) <= CENT:
            picked = list(gone)
        elif len(picked) != 1:
            return found
        rows = api_rows_of(self.storage, self.qw, picked)
        listed = {tx: sorted({r["ts"] for r in rows[(wallet, tx)]}) for tx in picked}
        try:
            if not all(listed[tx] and self._agreed_receipt(tx) is None and self._no_trace(wallet, tx, listed[tx], near)
                       for tx in picked):
                return found
        except NodeFailure:
            return found
        out = [f for f in found if f["tx_hash"] not in picked]
        for tx in picked:
            times = listed[tx]
            note = f"所有节点都说没有这笔交易，链上余额和转账日志里也没有它的现金 {q6(gone[tx])} USDC：不入账"
            out.append({"category": "not_onchain", "amount": q6(-gone[tx]), "ts": times[0], "tx_hash": tx,
                        "block_number": None, "note": note, "_rows": [
                            {"wallet": wallet, "kind": NOT_ONCHAIN, "tx_hash": tx, "ts": t, "log_index": i,
                             "category": "not_onchain", "note": note, "found_by": rows_mark(rows[(wallet, tx)]),
                             "created_at_utc": utcnow_naive()} for i, t in enumerate(times)]})
        return out

    def _no_trace(self, wallet: str, tx: str, times: list[int], near: dict) -> bool:
        """所有节点都说没有的一笔，链上是不是真的没有。它也可能是真的：接口给的时刻差了好几分钟，钱又随即原数转走，前后的余额看不出来；
        节点也可能连日志都缺。所以对接口给的每个时刻：前后各 WIDE 个区块的转账日志里没有它，日志合计等于余额的变化；前后各 AROUND 个区块
        里，每个区块的余额都与日志相同；而且节点确实还有那时候的日志（查得到账本里别的交易，附近没有就看 near 那一笔）。缺一样就不算。
        near：附近一组已知区块的活动。"""
        def moved(logs: Iterable[dict]) -> Decimal:
            return sum((t["amount"] * ((t["to_addr"] == wallet) - (t["from_addr"] == wallet)) for t in logs), D0)
        for ts in times:
            blk = self._block_at(ts, near)
            if blk is None:
                return False
            lo, hi = max(1, blk - WIDE), blk + WIDE
            logs = self.chain.any_transfers(wallet, lo, hi)
            txs = {t["tx_hash"] for t in logs}
            if tx in txs or not (self._in_ledger(txs) or near["tx"] in {
                    t["tx_hash"] for t in self.chain.any_transfers(wallet, near["block"], near["block"])}):
                return False
            fine, balance = NOISE * (len(logs) + 1), self.chain.cash_balance_at
            if abs(balance(wallet, hi) - balance(wallet, lo - 1) - moved(logs)) > fine:
                return False
            start = balance(wallet, blk - AROUND - 1)
            for b in range(blk - AROUND, blk + AROUND + 1):
                if abs(balance(wallet, b) - start - moved(t for t in logs if blk - AROUND <= t["block_number"] <= b)) > fine:
                    return False
        return True

    def _block_at(self, ts: int, near: dict) -> int | None:
        """时间不晚于 ts 的最后一个区块。从附近一组已知区块的活动（near）和最新的区块之间找：按两头的时间推算，再看推算到的那个区块实际
        是几点，一次次缩小范围；不假定几秒出一个块。节点答不出，或者最新的区块还没有到 ts，返回 None。"""
        time = self.chain.block_timestamp
        lo, hi = near["block"], near["block"]
        t_lo = t_hi = time(lo)
        if t_lo is not None and t_lo <= ts:
            hi = max(lo, self.chain.block_number() - 20)
            t_hi = time(hi)
            if t_hi is not None and t_hi < ts:
                return None
        back = 64
        while t_lo is not None and t_lo > ts and lo > 1:       # ts 比 near 还早：往前退到不晚于它的区块
            hi, t_hi, back = lo, t_lo, max(2 * back, t_lo - ts)
            lo = max(1, lo - back)
            t_lo = time(lo)
        for n in range(200):
            if t_lo is None or t_hi is None or t_lo > ts:
                return None
            if hi - lo <= 1:
                break
            mid = (lo + hi) // 2 if n % 4 == 3 else lo + int((ts - t_lo) * (hi - lo) / max(t_hi - t_lo, 1))
            mid = min(max(mid, lo + 1), hi - 1)
            at = time(mid)
            if at is None or at <= ts:
                lo, t_lo = mid, at
            else:
                hi, t_hi = mid, at
        return hi if t_hi <= ts else lo

    def _feeds_block(self, near: dict) -> int:
        """数据流截止时刻的最后一个区块。near：最后一组已知区块的活动；截止时刻不比它晚时就是它那个区块。"""
        end = feeds_end(self.storage, self.qw)
        if end is None or end <= near["ts"]:
            return near["block"]
        blk = self._block_at(end, near)
        if blk is None:
            raise NodeFailure(f"找不到 {ts_utc(end)}（UTC）是哪个区块")
        return max(blk, near["block"])

    def _classify_tx(self, wallet: str, tx: str, ledger_cash: Decimal | None, logs: Iterable[dict] = ()) -> list[dict]:
        """一笔交易造成的差额归类。ledger_cash=None 表示账本里没有这笔交易；logs 是它那个区块的转账日志，取不到回执时现金以日志为准。"""
        rec = self.chain.receipt(tx)
        if not rec:
            mine = [t for t in logs if t["tx_hash"] == tx]
            moved = sum((t["amount"] * ((t["to_addr"] == wallet) - (t["from_addr"] == wallet)) for t in mine), D0)
            return [{"category": "api_gap", "amount": q6(moved), "ts": mine[0]["block_ts"] if mine else None, "tx_hash": tx,
                     "block_number": mine[0]["block_number"] if mine else None,
                     "note": "已定位到这笔交易，但节点明确返回空回执，补不回来", "_rows": []}]
        net = wallet_net(rec, wallet, self.cfg)
        blk = net["block_number"]
        ts = self.chain.receipt_block(tx)[1]
        chain_cash = net["cash_core"]
        base = {"ts": ts, "tx_hash": tx, "block_number": blk}
        common = {"wallet": wallet, "tx_hash": tx, "block_number": blk, "ts": ts, "found_by": "cash_check",
                  "created_at_utc": utcnow_naive()}
        if ledger_cash is None:
            if any(f["maker"] == wallet for f in net["order_fills"]):          # ① 漏掉的成交
                rows = self._fills_from_receipt(wallet, tx, "cash_check", ts)
                return [{**base, "category": "missed_fill" if rows else "unexplained", "amount": chain_cash,
                         "note": f"接口没有这笔成交，从回执补回 {len(rows)} 行" if rows else
                         "接口没有这笔成交，也没有补：同一笔里还有别的事（拆分、赎回等），分不清现金和份额各是谁的", "_rows": rows}]
            if net["shares"]:               # ① 漏掉的拆分、合并或赎回
                rows, why = self._ctf_rows(common, net, rec)
                return [{**base, "category": "missed_ctf_event" if rows else "unexplained", "amount": chain_cash,
                         "note": "接口没有这笔拆分/合并/赎回，从回执补回" if rows else f"接口没有这笔拆分/合并/赎回，也没有补：{why}",
                         "_rows": rows}]
            if chain_cash == 0:
                return []
            cp = max(net["counterparties"].items(), key=lambda kv: abs(kv[1]))[0] if net["counterparties"] else None
            return [{**base, "category": "erc20_transfer", "amount": chain_cash, "counterparty": cp,
                     "note": "接口没有列出的直接转" + ("入" if chain_cash > 0 else "出"),
                     "_rows": [{**common, "kind": "ERC20_TRANSFER", "log_index": 0,
                                "side": "IN" if chain_cash > 0 else "OUT", "usdc_amount": abs(chain_cash),
                                "counterparty": cp, "category": "direct_transfer",
                                "note": "接口没有列出的直接转账"}]}]
        d = q6(chain_cash - ledger_cash)
        # 旧合约收费期的吃单卖出：链上的手续费只算到小数点后 4–5 位，每笔允许 0.0001 的尾差
        n_fills = int(self.storage.one("SELECT COUNT(*) FROM ledger_full WHERE wallet = ? AND tx_hash = ? AND "
                                       "event_type = 'TRADE_FILL'", [self.qw, tx]) or 0)
        slack = Decimal("0.000001") + self.tol_sell * n_fills
        if abs(d) <= slack:
            return []
        types = {r[0] for r in self.storage.rows("SELECT DISTINCT event_type FROM ledger_full WHERE wallet = ? AND "
                                                 "tx_hash = ?", [self.qw, tx])}
        common["api_rows"] = rows_mark(api_rows_of(self.storage, self.qw, [tx])[(wallet, tx)])
        out: list[dict] = []
        fix = self._fee_fix(wallet, tx, rec, net)   # ⑤ 旧合约上卖出的手续费记错了；剩下的差额再往下归类
        if fix:
            out.append({**base, "category": "fee_from_receipt", "amount": fix["amount"], "_rows": fix["rows"],
                        "note": f"卖出的手续费以回执为准：账本原来记 {fix['old']} USDC，链上实收 {fix['new']} USDC"})
            d = q6(d - fix["amount"])
            if abs(d) <= slack:
                return out
        booked = dict(self.storage.rows("SELECT token_id, SUM(share_delta) FROM ledger_full WHERE wallet = ? AND tx_hash = ? GROUP BY 1",
                                        [self.qw, tx])) if types & {"DEPOSIT", "WITHDRAWAL", "TRADE_FILL"} and net["shares"] else {}
        over = {t: x for t, q in net["shares"].items() if booked and abs(x := q - (booked.get(t) or D0)) > CENT}
        # 接口只列出了这笔里的一部分，没有列出的动了钱：差的现金是它的，不是充值金额不符，也不是佣金。只是少了的、没有卖过、接口一行都没有
        # 提到的份额，可能是赎回时一起烧掉的另一侧
        sold = {f["token"] for f in net["order_fills"] if f["maker"] == wallet}
        partly = any(x > 0 or t in sold or booked.get(t) for t, x in over.items())
        if partly or over and types & {"DEPOSIT", "WITHDRAWAL"} and not self._burnt_along(tx, over, booked, wallet, rec):
            return [*out, {**base, "category": "unexplained", "amount": d, "_rows": [],
                           "note": "接口只列出了这笔里的一部分，同一笔里还有成交或拆分、赎回没有列出"}]
        if types & {"DEPOSIT", "WITHDRAWAL"}:       # ③ 充值、提现行的金额与净变动不符
            what = "钱包内换币（USDC.e 与 pUSD）" if chain_cash == 0 and net["cash"] == 0 else "金额与回执净变动不符"
            return [{**base, "category": "deposit_withdrawal_mismatch", "amount": d, "note": what,
                     "_rows": [{**common, "kind": "ERC20_TRANSFER", "log_index": 1,
                                "side": "IN" if d > 0 else "OUT", "usdc_amount": abs(d),
                                "category": "deposit_withdrawal_adjustment",
                                "note": f"充值/提现行按接口金额入账，回执净变动不同：{what}"}]}]
        if types & {"TRADE_FILL"} and d < 0:
            # ④ 第三方应用在成交后另收的佣金：从本钱包转给交易所合约以外的地址
            paid = next((x for x in self._payees(wallet, net) if x and abs(sum(x.values(), D0) - d) <= max(CENT, -d * Decimal("0.02"))), {})
            parts = self._share_out(-d, [-v for v in paid.values()])
            out += [{**base, "category": "third_party_commission", "amount": -amt, "counterparty": cp, "note": "成交的同一笔交易里转给第三方地址的佣金",
                     "_rows": [{**common, "kind": "COMMISSION", "log_index": 200 + i if i else 2, "side": "OUT", "usdc_amount": amt,
                                "counterparty": cp, "category": "third_party_commission", "note": "第三方应用佣金"}]}
                    for i, (cp, amt) in enumerate(zip(paid, parts))]
            if paid:
                return out
        return [*out, {**base, "category": "unexplained", "amount": d,
                       "note": f"回执现金净额 {chain_cash} 与账本 {ledger_cash} 不符", "_rows": []}]

    def _burnt_along(self, tx: str, over: dict[str, Decimal], booked: dict[str, Decimal], wallet: str, rec: dict) -> bool:
        """接口没有提到、链上却少了的这些份额，是不是都只是赎回时另一侧一起被烧掉的余额（接口不列，不影响现金）：它的市场接口列出了赎回，得到的
        钱与回执里这个市场的赎回事件相同，而且这个市场的另一侧对得上。其余的都是接口漏了一次赎回或合并，那笔钱不能当成充值金额不符。"""
        listed = dict(self.storage.rows("SELECT condition_id, SUM(cash_delta) FROM ledger_full WHERE wallet = ? AND tx_hash = ? AND "
                                        "event_type = 'CTF_REDEEM' GROUP BY 1", [self.qw, tx]))
        events = [e for e in settlement_events(rec, self.cfg) if e["what"] == "redeem"]

        def same_money(c: str | None) -> bool:
            own = [e["amount"] for e in events if e["condition_id"] == c and e["user"] == wallet]
            paid = {e["amount"] for e in events if e["condition_id"] == c}
            if own or paid == {listed.get(c)}:
                return listed.get(c) == sum(own or paid, D0)
            # 合约一笔替几个钱包赎回、各人的金额不同：接口列出的一侧每份得了 1 USDC，另一侧就一定是 0；说不准的不算
            return bool(listed.get(c)) and listed[c] in paid and [listed[c]] == [-q for t, q in booked.items() if t and q and cond[t] == c]
        cond = self._conditions(sorted({t for t, q in booked.items() if t and q} | over.keys()))
        markets = [cond[t] for t in over]
        return len(set(markets)) == len(markets) and all(map(same_money, markets))

    def _ctf_rows(self, common: dict, net: dict, rec: dict) -> tuple[list[dict], str]:
        """接口漏掉的拆分、合并、赎回 -> (补回的行, 为什么补不了)。一笔交易可以结算几个市场，逐个市场入账：各是多少份、多少现金，按回执里
        的结算事件；各市场的现金加起来必须等于这笔交易的现金净额，多出来的只能是同一笔里另有的一次转账。哪一条对不上、分不清，就一行都
        不补：总数对、市场记错了的账，逐市场和逐周期的盈亏全是错的，却看不出来。"""
        wallet, cash = common["wallet"], net["cash_core"]
        events = settlement_events(rec, self.cfg)
        cond = self._conditions(sorted(net["shares"]))
        lost = [t for t, c in cond.items() if not c]
        named = {e["condition_id"] for e in events} - set(cond.values())
        half = [c for c in sorted({c for c in cond.values() if c}) if len(self._sides(c)) < 2]
        # 查不到是哪个市场的代币：回执里正好也只剩一个市场对不上号，就是它；但其余市场的两个代币都要已经认得，不然可能是它们的另一侧。
        # 每个市场都对得上号、只有一个市场还差一侧没有认得的，就是那一侧
        if lost and len(lost) <= 2 and len(named) == 1 and not half:
            cond.update(dict.fromkeys(lost, named.pop()))
        elif len(lost) == len(half) == 1 and not named and any(e["condition_id"] == half[0] for e in events):
            cond[lost[0]] = half[0]
        elif lost and len(cond) > 1:
            return [], "其中有代币查不到是哪个市场（Gamma 没有，或者这次没有答），分不清现金各是哪个市场的"
        markets: dict[str | None, dict[str, Decimal]] = defaultdict(dict)
        for t, c in sorted(cond.items()):
            markets[c][t] = net["shares"][t]
        plans = [self._settled(wallet, c, toks, [e for e in events if e["condition_id"] == c]) for c, toks in markets.items()]
        if None in plans:
            return [], "有市场的份额变动与回执里的结算事件对不上"
        paid = self._payouts(plans, cash, net)
        if paid is None:
            return [], "回执里的结算事件说明不了现金各是哪个市场的"
        rows, left = [], cash - sum((p - x["pair"] for x, p in zip(plans, paid)), D0)
        if left < 0 and any(q > 0 for x in plans for q in x["rest"].values()):
            return [], "收到份额的同一笔里还另外付出了现金，可能是花钱买的，成本说不清"
        legs, n = 0, 0
        for (cid, toks), plan, payout in zip(markets.items(), plans, paid):
            known = self.storage.count("dim_tokens", "condition_id = ?", [cid]) if cid else 0
            for pair in plan["legs"]:                          # 同一个市场又拆又合的各记一行：只记净额，份额合计就少于官方的
                kind = "SPLIT" if pair > 0 else "MERGE"
                row = {**common, "kind": kind, "condition_id": cid, "token_amount": abs(pair), "category": "missed_" + kind.lower(),
                       "note": "接口没有列出，从回执补回"}
                if known or len(toks) != 2:
                    rows.append({**row, "log_index": 300 + legs if legs else 3, "token_id": None, "usdc_amount": abs(pair)})
                else:                                          # 没有它的元数据，构建时不知道是哪两个代币：每个代币各记一行，成本各一半
                    half = q6(abs(pair) / 2)
                    rows += [{**row, "log_index": 400 + 2 * legs + j, "token_id": t, "usdc_amount": abs(pair) - half if j else half}
                             for j, t in enumerate(sorted(toks))]
                legs += 1
            gone = {t: -q for t, q in plan["rest"].items() if q < 0 and (plan["redeemed"] or payout > 0)}
            got = self._payout_by_side(gone, payout)
            for t, q in plan["rest"].items():
                rows.append({**common, "kind": "REDEEM" if t in gone else "ERC1155_TRANSFER", "log_index": 10 + n, "condition_id": cid,
                             "token_id": t, "side": "IN" if q > 0 else "OUT", "token_amount": abs(q), "usdc_amount": got.get(t, D0),
                             "category": "missed_redeem" if t in gone else "token_transfer_in" if q > 0 else "token_transfer_out",
                             "note": "接口没有列出，从回执补回"})
                n += 1
        if left:
            cp = next((a for a, v in net["counterparties"].items() if v == left), None)
            rows.append({**common, "kind": "ERC20_TRANSFER", "log_index": 0, "side": "IN" if left > 0 else "OUT", "usdc_amount": abs(left),
                         "counterparty": cp, "category": "direct_transfer", "note": "接口没有列出的直接转账"})
        return rows, ""

    def _payout_by_side(self, gone: dict[str, Decimal], payout: Decimal) -> dict[str, Decimal]:
        """两侧一起赎回时，钱是哪一侧的：照结算价；还没有结算价，就是份额与付款正好相等的那一侧；再分不清，记给第一个（市场的合计不变）。"""
        if len(gone) < 2 or not payout:
            return dict.fromkeys(gone, payout)
        price = {t: self.storage.one("SELECT final_price FROM dim_tokens WHERE token_id = ? AND resolved", [t]) for t in gone}
        if None not in price.values():
            by_price = {t: (n * dec(price[t])).quantize(MICRO, rounding=ROUND_FLOOR) for t, n in gone.items()}      # 合约每一侧都向下取整
            if sum(by_price.values()) == payout:
                return by_price
        same = [t for t, n in gone.items() if n == payout]
        winner = same[0] if len(same) == 1 else next(iter(gone))
        return {t: payout if t == winner else D0 for t in gone}

    @staticmethod
    def _settled(wallet: str, cid: str | None, toks: dict[str, Decimal], events: list[dict]) -> dict[str, Any] | None:
        """一个市场在这笔交易里做了什么：pair 是拆分（正）或合并（负）的净份数，legs 是其中的拆分合计、合并合计，rest 是其余每个代币的份额变动，
        redeemed 是有没有赎回，payouts 是赎回可能得到的金额（None 是说不出来）。事件的当事人是钱包自己时，金额就是它的；是适配器时，可能是几个
        钱包一起办的，只认与这个钱包的份额正好相等的。对不上返回 None。"""
        qs = list(toks.values())
        even = len(qs) == 2 and qs[0] == qs[1]
        own = [e for e in events if e["user"] == wallet]

        def total(what: str) -> Decimal:
            return sum((e["amount"] for e in own if e["what"] == what), D0)
        others = {(e["what"], e["amount"]) for e in events if e["user"] != wallet}
        redeems = [e for e in events if e["what"] == "redeem"]
        legs = [x for x in (total("split"), -total("merge")) if x]
        pair = sum(legs, D0)
        if not pair and even and (("split" if qs[0] > 0 else "merge", abs(qs[0])) in others or not events):
            pair, legs = qs[0], [qs[0]]                        # 适配器替它办的；或者这种合约不发事件，两侧等量、现金又对得上
        rest = {t: q - pair for t, q in toks.items() if q != pair} if len(qs) == 2 else dict(toks)
        if pair and (len(qs) != 2 or any(q > 0 for q in rest.values())):
            return None
        if any(q > 0 for q in rest.values()) and (redeems or len(rest) > 1 and events):
            return None
        mine, payouts = [e for e in redeems if e["user"] == wallet], None
        if mine:
            payouts = [total("redeem")]
        elif redeems or not rest or all(q > 0 for q in rest.values()):
            sizes = {-q for q in rest.values()}
            payouts = sorted({e["amount"] for e in redeems if e["amount"] in sizes or not e["amount"]}) if redeems else [D0]
        return {"pair": pair, "legs": legs, "rest": rest, "redeemed": bool(redeems), "payouts": payouts or None}

    @staticmethod
    def _payouts(plans: list[dict[str, Any]], cash: Decimal, net: dict) -> list[Decimal] | None:
        """每个市场赎回得到多少现金。要与这笔交易的现金净额相符，而且只有一种分法；分不出来返回 None。"""
        due = cash + sum((x["pair"] for x in plans), D0)          # 拆分付出、合并收回的除外，其余就是赎回得到的
        unknown = [i for i, x in enumerate(plans) if x["payouts"] is None]
        if len(unknown) > 1 or math.prod(len(x["payouts"] or [0]) for x in plans) > 4096:
            return None
        fits, exact = [], [x["payouts"] or [None] for x in plans]
        for combo in product(*exact):
            left = due - sum((p for p in combo if p is not None), D0)
            if unknown:                                        # 只有一个市场说不出来：剩下的都是它的，但不能多于它烧掉的份数
                burnt = -sum((q for q in plans[unknown[0]]["rest"].values() if q < 0), D0)
                if 0 <= left <= burnt and not net["cash_out"]:
                    fits.append([left if p is None else p for p in combo])
            elif abs(left) <= MICRO * len(plans):
                fits.append(list(combo))
        if not fits and not unknown and all(len(x) == 1 for x in exact):
            left = due - sum((x[0] for x in exact), D0)            # 每个市场都说得准，还多（少）一笔：同一笔交易里另有一次转账
            if left in net["counterparties"].values():
                fits.append([x[0] for x in exact])
        return fits[0] if len(fits) == 1 else None

    def _conditions(self, tokens: list[str]) -> dict[str, str | None]:
        """每个代币是哪个市场的。库里没有的按代币编号去问（markets_fn，取回的元数据入库）；问不到的看接口列出的成交和活动里写的是哪个；仍然
        不知道的是 None。"""
        def known() -> dict[str, str | None]:
            return {t: self.storage.one("SELECT condition_id FROM dim_tokens WHERE token_id = ? UNION ALL SELECT condition_id FROM "
                                        "api_positions WHERE token_id = ? LIMIT 1", [t, t]) for t in tokens}
        out, ask = known(), getattr(self, "markets_fn", None)
        unknown = [t for t, c in out.items() if not c]
        if unknown and ask is not None:
            ask(unknown)
            out = known()
        for t in [t for t, c in out.items() if not c]:
            out[t] = self.storage.one("SELECT condition_id FROM api_trades WHERE token_id = ? UNION ALL SELECT condition_id FROM api_activity "
                                      "WHERE token_id = ? AND condition_id <> '' LIMIT 1", [t, t])
        return out

    def _sides(self, condition: str) -> set[str]:
        """一个市场已经认得的代币（最多两个）。"""
        return {r[0] for table in ("dim_tokens", "api_positions", "api_trades", "api_activity") for r in self.storage.rows(
            f"SELECT DISTINCT token_id FROM {table} WHERE condition_id = ?", [condition]) if r[0]}

    def _paid_to(self, findings: list[dict]) -> dict[str, list[dict]]:
        """找到的直接转出（接口没有列出的），按收款地址分开。"""
        out: dict[str, list[dict]] = defaultdict(list)
        for f in findings:
            if f["category"] == "erc20_transfer" and dec(f["amount"]) < 0 and f.get("counterparty"):
                out[f["counterparty"]].append(f)
        return out

    def _small(self, transfers: list[dict]) -> list[dict]:
        return [f for f in transfers if -dec(f["amount"]) <= self.max_commission]

    def _mostly_commissions(self, sample: list[dict]) -> tuple[bool, bool]:
        """抽样定位的差额里，第三方应用的佣金是不是占到一半：在成交的同一笔交易里付的都算；直接转出的，收款地址要有 3 笔以上小额、并且
        以小额为主（它收的个别大额也是同一回事，这里一起数，名字仍是直接转出）。第二个值不看金额，只看收款地址相同满 3 笔的占没占到一半。"""
        inside = sum(1 for f in sample if f["category"] == "third_party_commission")
        app = same = inside
        for fs in self._paid_to(sample).values():
            small = len(self._small(fs))
            app += len(fs) if small >= 3 and small * 2 >= len(fs) else 0
            same += len(fs) if len(fs) >= 3 else 0
        return bool(sample) and app * 2 >= len(sample), bool(sample) and same * 2 >= len(sample)

    def _commissions(self, findings: list[dict]) -> None:
        """④：满 3 笔小额转出都给同一个地址（每笔成交后收一次）-> 归为第三方应用佣金，不算提现。只数、只归不超过
        chain.commission_scan.max_usdc 的：主人自己往外转钱也常常是同一个地址，那是直接转出。以前核对时存下的一起数。"""
        small = {cp: self._small(fs) for cp, fs in self._paid_to(findings).items()}
        if not any(small.values()):
            return
        here = {f.get("tx_hash") for f in findings}
        stored = Counter(cp for tx, cp, usdc, _ in self._stored_transfers() if usdc <= self.max_commission and tx not in here)
        for cp, fs in small.items():
            if len(fs) + stored[cp] >= 3:
                for f in fs:
                    f["category"] = "third_party_commission"
                    f["note"] = "多笔小额转出给同一个地址，归为第三方应用佣金"
                    for r in f.get("_rows", []):
                        r.update(kind="COMMISSION", category="third_party_commission", note="第三方应用佣金")

    def _stored_transfers(self) -> list[tuple]:
        """已经存下的直接转出：[(交易, 收款地址, 金额, 现在的类别)]。在成交的同一笔交易里付的佣金（log_index = 2）不在内。"""
        return self.storage.rows("SELECT tx_hash, counterparty, usdc_amount, kind FROM chain_extra_events WHERE wallet = ? AND "
                                 "log_index = 0 AND side = 'OUT' AND kind IN ('ERC20_TRANSFER', 'COMMISSION') ORDER BY ts, tx_hash",
                                 [self.wallets[0]])

    def relabel_transfers(self) -> int:
        """存下的直接转出按同一条规则重分一遍，返回改了几行（调用方要重新构建）。早先的版本不看金额，把主人转钱也归成了佣金；
        分几次核对才凑满 3 笔的，前几笔也要跟着改。金额都对得上，现金余额核对不会再看它们。"""
        rows = self._stored_transfers()
        small = Counter(cp for _, cp, usdc, _ in rows if usdc <= self.max_commission)
        wrong = [(tx, app) for tx, cp, usdc, kind in rows
                 if (app := bool(cp) and usdc <= self.max_commission and small[cp] >= 3) != (kind == "COMMISSION")]
        if wrong:
            owe(self.storage, self.qw, "checking")
        for tx, app in wrong:
            self.storage.execute(
                "UPDATE chain_extra_events SET kind = ?, category = ?, note = ? WHERE wallet = ? AND tx_hash = ? AND log_index = 0 AND "
                "side = 'OUT' AND kind IN ('ERC20_TRANSFER', 'COMMISSION')",
                [*(("COMMISSION", "third_party_commission", "第三方应用佣金") if app else
                   ("ERC20_TRANSFER", "direct_transfer", "接口没有列出的直接转账")), self.wallets[0], tx])
        return len(wrong)

    # ================================================================== 3. 抽样核对
    def sample_check(self, n: int = 60, seed: int | None = None, only_txs: list[str] | None = None) -> dict[str, Any]:
        """抽 n 笔交易（成交约占三分之二，拆分/合并/赎回约占三分之一）与链上回执核对，结果写回 recon_status。"""
        rng = random.Random(seed)
        trade_txs = [r[0] for r in self.storage.rows(
            "SELECT DISTINCT tx_hash FROM fact_trades WHERE query_wallet = ? AND source <> 'chain' ORDER BY 1",
            [self.qw])]
        other_txs = [r[0] for r in self.storage.rows(
            "SELECT DISTINCT tx_hash FROM fact_activity WHERE query_wallet = ? AND type IN ('SPLIT','MERGE','REDEEM') "
            "AND NOT COALESCE(is_combo, FALSE) ORDER BY 1", [self.qw])]
        if only_txs is not None:
            picks = list(only_txs)
        else:
            n_other = min(len(other_txs), n // 3)
            n_trade = min(len(trade_txs), n - n_other)
            picks = rng.sample(trade_txs, n_trade) + rng.sample(other_txs, n_other)
        out: dict[str, Any] = {"requested": n, "sampled": len(picks), "seed": seed, "ok": 0, "mismatch": [],
                               "node_failed": 0, "missing_onchain": 0, "role_checked": 0, "role_ok": 0,
                               "timestamp_shift": 0, "trade_txs": 0, "other_txs": 0}
        trade_set = set(trade_txs)
        for tx in picks:
            try:
                res = self.check_tx(tx)
            except NodeFailure:
                out["node_failed"] += 1
                continue
            if res["status"] == "missing_onchain":
                out["missing_onchain"] += 1
                continue
            out["trade_txs" if tx in trade_set else "other_txs"] += 1
            if res["status"] == "verified_chain":
                out["ok"] += 1
            else:
                out["mismatch"].append({"tx_hash": tx, "cash_diff": str(res["cash_diff"]),
                                        "share_diff": str(res["share_diff"]), "detail": res["detail"]})
            if res.get("role_expected"):
                out["role_checked"] += 1
                out["role_ok"] += int(res["role_expected"] == res["role_api"])
            out["timestamp_shift"] += int(bool(res.get("timestamp_shift")))
        from pm_data.build.trades import apply_chain_checks
        apply_chain_checks(self.storage, self.qw)
        checked = out["ok"] + len(out["mismatch"])
        out["checked"] = checked
        out["ok_share"] = (out["ok"] / checked) if checked else None
        return out

    def check_tx(self, tx: str) -> dict[str, Any]:
        """一笔交易：回执里本钱包的现金、份额净额 对 账本里同一交易的全部行合计。差额均 ≤ 0.01 记为一致。"""
        rec = self.chain.receipt(tx)
        if rec is None:
            self._save_check(tx, "missing_onchain", "所有节点都明确返回空")
            return {"status": "missing_onchain", "cash_diff": None, "share_diff": None, "detail": "所有节点都返回空"}
        wallet = self.wallets[0] if len(self.wallets) == 1 else None
        led = self.storage.rows("SELECT token_id, SUM(share_delta), SUM(cash_delta) FROM ledger_full WHERE "
                                "wallet = ? AND tx_hash = ? GROUP BY 1", [self.qw, tx])
        if wallet is None:
            w = self.storage.rows("SELECT wallet FROM fact_trades WHERE query_wallet = ? AND tx_hash = ? UNION ALL "
                                  "SELECT wallet FROM fact_activity WHERE query_wallet = ? AND tx_hash = ? LIMIT 1",
                                  [self.qw, tx, self.qw, tx])
            wallet = w[0][0] if w else self.qw
        net = wallet_net(rec, wallet, self.cfg)
        led_cash = sum((r[2] or D0 for r in led), D0)
        led_shares = {r[0]: r[1] for r in led if r[0] and (r[1] or D0) != 0}
        cash_diff = q6(net["cash_core"] - led_cash)
        toks = set(led_shares) | set(net["shares"])
        share_diff = max((abs(net["shares"].get(t, D0) - led_shares.get(t, D0)) for t in toks), default=D0)
        ok = abs(cash_diff) <= CENT and share_diff <= CENT
        status = "verified_chain" if ok else "mismatch_amount"
        blk, bts = self.chain.receipt_block(tx)
        api_ts = self.storage.one("SELECT MIN(ts) FROM fact_trades WHERE query_wallet = ? AND tx_hash = ?",
                                  [self.qw, tx])
        shift = bool(bts is not None and api_ts is not None and int(bts) != int(api_ts))
        detail = f"cash_diff={cash_diff}; share_diff={share_diff}" if not ok else ""
        if shift:
            detail = (detail + "; " if detail else "") + f"timestamp_shift={int(bts) - int(api_ts)}s"
        mine = [f for f in net["order_fills"] if f["maker"] == wallet]
        role_expected = role_api = None
        api_roles = self.storage.rows("SELECT role, COUNT(*) FROM fact_trades WHERE query_wallet = ? AND "
                                      "tx_hash = ? GROUP BY 1", [self.qw, tx])
        maker = taker = event_index = None
        if len(mine) == 1 and len(api_roles) == 1 and api_roles[0][1] == 1:
            role_expected, role_api = role_from_fill(mine[0], wallet, self.exchanges), api_roles[0][0]
            maker, taker, event_index = mine[0]["maker"], mine[0]["taker"], mine[0]["log_index"]
        self._save_check(tx, status, detail or None, blk, bts, net["gas_used"], net["gas_price"], maker, taker,
                         event_index, shift)
        return {"status": status, "cash_diff": cash_diff, "share_diff": share_diff, "detail": detail,
                "role_expected": role_expected, "role_api": role_api, "timestamp_shift": shift,
                "router": net["router"]}

    def _later_moves(self, conditions: list[str], diff: Decimal) -> tuple[str, str]:
        """官方的记录与账本不是同一刻的，能不能说明这几个市场的差额 diff（我方 − 官方）。只算一个数、只比一次，不去试哪几笔凑得上：
        ① 账本截止之后的成交、拆分、合并（later_fn 去官方的活动接口查；账本里已经有的不算），算进哪几笔由官方自己的记录决定：每个代币的
          last_event_at 是它更新到的最后一个动作的时刻，不晚于它的才算。做法与官方算盈亏相同：现金加上份额乘现价。
        ② 官方更新一笔刚成交的分两步，先改持有的份额（current_size），过几秒才记现金和 last_event_at：比应有的多出来（或少了）的份额，正好是
          紧接着的几笔成交，就是读在了中间，官方的数里只有这些份额的市价。
        ③ 官方读的时候市场还没有结算，我方建账时已经按结算价算：换成官方当时的价格再比；这时要先确认我方用的结算价是对的。
        返回 (结论, 说明)：none 官方的记录没有比账本新；newer 这样比，相差不超过 1 USDC、也不超过原来的一半；short 仍然对不上；unknown
        查不到或算不出。没有接上 later_fn，不知道账本截止时刻或者是哪个市场，返回 ("none", "")。"""
        if self._later is None:
            self._later = self._read_later()
        when, failed, moves = self._later
        if when is None or not any(conditions):
            return "none", ""
        if failed:
            return "unknown", f"查不到{when}有没有新的成交（{failed}），可能只是官方的记录比账本新，过一会儿再对一次"
        marks = ",".join("?" * len(conditions))
        # 转换记在整个事件名下，不写是哪个市场：同一个事件的都算进来
        events = {r[0] for r in self.storage.rows(f"SELECT DISTINCT event_slug FROM dim_markets WHERE event_slug <> '' AND condition_id IN "
                                                  f"({marks})", conditions)} if any(r.get("type") == "CONVERSION" for r in moves) else set()
        rows = [r for r in moves if r.get("condition_id") in conditions or r.get("type") == "CONVERSION" and r.get("event_slug") in events]
        held = {t: (q or D0, m, st) for t, q, m, st in self.storage.rows(
            f"SELECT token_id, net_position, mark_price, status FROM pnl_decomposition WHERE wallet = ? AND condition_id IN ({marks})",
            [self.qw, *conditions])}
        # 官方每个代币的记录，与 dq.official_positions 取同一行：(更新到的时刻, 份额, 现价, 还没有结算)
        theirs = {t: (int(at or 0), dec(q, D0), p, bool(unsettled)) for t, at, q, p, unsettled in self.storage.rows(
            f"SELECT token_id, MAX(last_event_at), SUM(current_size), MAX(current_price), bool_or(status = 'OPEN') FROM (SELECT *, "
            f"ROW_NUMBER() OVER (PARTITION BY proxy_wallet, token_id ORDER BY CASE WHEN status_query = 'OPEN' THEN 0 ELSE 1 END) AS rn "
            f"FROM api_positions WHERE wallet = ? AND status_query IN ('OPEN', 'CLOSED') AND condition_id IN ({marks})) WHERE rn = 1 "
            f"GROUP BY 1", [self.qw, *conditions])}
        # 账本里还有份额的用账本估值的价格（两边才可比），其余的用官方持仓里的现价
        price = {t: dec(o[2]) for t, o in theirs.items() if o[2] is not None} | {t: dec(m) for t, (q, m, _) in held.items() if q and m is not None}
        sides: dict[str, list[str]] = defaultdict(list)
        for c, t in self.storage.rows(f"SELECT condition_id, token_id FROM dim_tokens WHERE condition_id IN ({marks})", conditions):
            sides[c].append(t)
        size: dict[str, Decimal] = defaultdict(lambda: D0, {t: q for t, (q, _, _) in held.items()})
        waiting: dict[str, list[dict]] = defaultdict(list)
        gap, n, half = diff, 0, 0
        seen = f"{when}，这个钱包在这个市场还有 {len(rows)} 笔成交"
        for r in rows:
            toks = [str(r["token_id"])] if r.get("token_id") else sides.get(str(r.get("condition_id")), [])
            if r.get("type") != "CONVERSION" and unix(r.get("timestamp")) > max((theirs[t][0] for t in toks if t in theirs), default=0):
                if len(toks) == 1:
                    waiting[toks[0]].append(r)
                continue                                    # 官方的记录还没有更新到这一笔
            worth = self._worth(r, price, sides)
            if worth is None:
                return "unknown", f"{seen}，其中有份额转换、或者查不到价格的代币，算不出它们影响多少，再拉一次数据再看"
            gap, n = gap + worth, n + 1
            for t in toks:
                size[t] += _shares_of(r)
        for t, later in waiting.items():                    # ②
            over, moved = theirs[t][1] - size[t] if t in theirs else D0, D0
            for k, r in enumerate(later, 1):
                moved += _shares_of(r)
                if abs(over) > NOISE and abs(moved - over) <= NOISE and theirs[t][2] is not None:
                    gap, half = gap + over * dec(theirs[t][2]), half + k
                    break
        early = [(t, size[t], m, st) for t, (_, m, st) in held.items() if st == "resolved_unredeemed" and m is not None and t in theirs
                 and theirs[t][3] and theirs[t][2] is not None and abs(size[t] * (dec(m) - dec(theirs[t][2]))) > CENT]      # ③
        gap -= sum((q * (dec(m) - dec(theirs[t][2])) for t, q, m, _ in early), D0)
        fits = abs(gap) <= min(Decimal(1), abs(diff) / 2)
        if not n and not half and not (early and fits):
            return "none", f"{seen}，官方的记录还没有算进去" if rows else f"{when}没有新的成交"
        if early:
            sure, why = self._confirm_settlement(conditions, early)
            if not sure:
                return ("short" if sure is False else "unknown"), f"官方的持仓是市场结算之前读的，我方按结算价算；{why}"
        parts = [seen] if rows else []
        if half:
            parts.append(f"其中 {half} 笔官方刚改了份额、还没有记现金")
        if early:
            parts.append("官方的持仓是市场结算之前读的（按同一个价格比）")
        if n and n < len(rows):
            parts.append(f"官方的记录更新到先发生的 {n} 笔")
        parts.append(f"算进去之后{'' if fits else '仍'}与官方相差 {abs(gap):,.2f} USDC")
        return ("newer", "，".join(parts) + "：官方的记录与账本不是同一刻的（再拉一次数据就能对上）") if fits else (
            "short", "，".join(parts) + "，说明不了这个差额")

    def _read_later(self) -> tuple[str | None, str, list[dict]]:
        """账本截止之后、读官方持仓之前，这个钱包在全部市场里的动作，按时间排好；账本里已经有的不算。一次取回，每个市场都用它。
        返回 (怎么称呼这段时间，没有接上 later_fn 或不知道截止时刻时是 None；查不到的原因；动作)。"""
        fn = getattr(self, "later_fn", None)
        cut = self.storage.one("SELECT MIN(covered_to) FROM feed_state WHERE wallet = ?", [self.qw])
        if fn is None or not cut:
            return None, "", []
        read = self.storage.one("SELECT MAX(epoch(snapshot_at_utc)) FROM api_positions WHERE wallet = ?", [self.qw])
        when = f"账本截止（{ts_utc(int(cut)):%Y-%m-%d %H:%M:%S} UTC）之后"
        try:
            rows = fn(self.qw, int(cut), None if read is None else int(read))
        except Exception as exc:  # noqa: BLE001 - 查不到就不下结论
            return when, type(exc).__name__, []
        booked = {r[0] for r in self.storage.rows("SELECT DISTINCT tx_hash FROM ledger_full WHERE wallet = ? AND ts > ?", [self.qw, int(cut)])}
        return when, "", sorted((r for r in rows if str(r.get("transaction_hash") or "").lower() not in booked),
                                key=lambda r: unix(r.get("timestamp")))

    def official_newer(self, conditions: list[str], diff: Decimal) -> tuple[str, str]:
        """官方的记录与账本不是同一刻的，能不能说明这个市场的差额：(结论, 说明)，见 _later_moves。只用接口数据，不问节点，可以逐个市场都看。"""
        return self._later_moves(conditions, diff)

    @staticmethod
    def _worth(r: dict, price: dict[str, Decimal], sides: dict[str, list[str]]) -> Decimal | None:
        """官方活动接口的一行让盈亏变了多少：收付的现金，加上份额变动按现价值多少。算不出返回 None。"""
        kind, size, usdc = str(r.get("type") or "").upper(), dec(r.get("size"), D0), dec(r.get("usdc_size"), D0)
        if kind in ("SPLIT", "MERGE"):              # 每一边各 size 份，值 size：两边现价之和不是 1 的时候才有零头
            both = [price.get(t) for t in sides.get(str(r.get("condition_id")), [])]
            pair = sum(both, D0) - 1 if len(both) == 2 and None not in both else D0
            return size * pair * (1 if kind == "SPLIT" else -1)
        p = price.get(str(r.get("token_id")))
        if kind != "TRADE" or p is None:
            return None
        return size * p - usdc if str(r.get("side")).upper() == "BUY" else usdc - size * p

    def _confirm_settlement(self, conditions: list[str], residual: list[tuple]) -> tuple[bool | None, str]:
        """剩余份额的估值能否独立确认：用 /v2/tokens 的 resolved 和 final_price 与我方用的结算价比较。
        返回 (True, "")；(False, 说明) 是两边的结算价不同；(None, 说明) 是没法确认（还没有结算、查不到）。"""
        if not residual:
            return True, ""
        fn = getattr(self, "tokens_fn", None)
        if fn is None:
            return None, "没有可用的接口确认它们的结算价"
        official: dict[str, Any] = {}
        try:
            for c in conditions:
                for t in fn(c) or []:
                    official[str(t.get("token_id"))] = t
        except Exception as exc:  # noqa: BLE001 - 取不到就是不能确认
            return None, f"取不到 /v2/tokens：{type(exc).__name__}"
        known = [(official.get(str(tok)) or {}, mark, status) for tok, _, mark, status in residual]
        for o, mark, status in known:                     # 先看有没有不同的：有一个不同就是错，不必等其余的都查得到
            if o.get("resolved") and status == "resolved_unredeemed" and dec(o.get("final_price")) != dec(mark):
                return False, f"/v2/tokens 的结算价（{o.get('final_price')}）与我方用的（{mark}）不同"
        if any(not o.get("resolved") or status != "resolved_unredeemed" for o, _, status in known):
            return None, "其中有的还没有结算，或 /v2/tokens 查不到"
        return True, ""

    # ================================================================== 旧合约上卖出的手续费以回执为准
    def _fee_fix(self, wallet: str, tx: str, rec: dict, net: dict) -> dict[str, Any] | None:
        """旧合约上只有卖出的一笔交易，按回执定每笔成交的手续费。两样证据要同时成立（每笔成交允许 0.0001 的尾差）：
        ① 本钱包成交日志里 fee 的合计，减去手续费合约（这笔交易调用的合约）当场退回来的；
        ② 毛额（份额 × 价格）减去实收现金。同一笔交易里另付给第三方的佣金不是手续费，先加回实收。
        成立、与账本记的不同、几个节点的回执又一致，返回 {'rows': FEE_FIX 行, 'old', 'new', 'amount': 账本的现金要加多少}，
        否则返回 None。"""
        fills = self.storage.dicts(
            "SELECT ts, token_id, side, fill_seq, token_amount, price, usdc_amount, COALESCE(fee_usdc, 0) AS fee, source FROM "
            "fact_trades WHERE query_wallet = ? AND wallet = ? AND tx_hash = ? ORDER BY token_id, fill_seq", [self.qw, wallet, tx])
        logs = [f for f in net["order_fills"] if f["maker"] == wallet]
        others = self.storage.one("SELECT COUNT(*) FROM ledger_full WHERE wallet = ? AND tx_hash = ? AND event_type NOT IN "
                                  "('TRADE_FILL', 'FEE')", [self.qw, tx])
        if not fills or not logs or others or any(f["side"] != "SELL" for f in fills + logs) or any(f["v2"] for f in logs) or \
                any(f["ts"] >= self.cfg.ts("fees.v2_cutover") or f["source"] == "chain" for f in fills):
            return None
        sold: dict[str, Decimal] = defaultdict(lambda: D0)
        for f in fills:
            sold[f["token_id"]] += f["token_amount"]
        if len({(f["token_id"], f["fill_seq"]) for f in fills}) < len(fills) or sold.keys() != net["shares"].keys() or \
                any(abs(q + net["shares"][t]) > NOISE * len(fills) for t, q in sold.items()):
            return None
        slack, to = self.tol_sell * len(fills), str(rec.get("to") or "").lower()
        logged = sum((f["fee"] or D0 for f in logs), D0)
        back = D0 if to in self.exchanges else max(net["counterparties"].get(to, D0), D0)
        gross = [f["usdc_amount"] + f["fee"] for f in fills]
        charged = sum(gross, D0) - net["cash_core"] + sum(self._outside(wallet, net)[0].values(), D0)
        if back > logged or abs(logged - back - charged) > slack:
            return None
        total = max(charged, D0) if logged > back else D0
        new = self._share_out(total, self._logged_fees(fills, gross, logs) or gross)
        old = [f["fee"] for f in fills]
        if sum((abs(a - b) for a, b in zip(new, old)), D0) <= slack or not self._nodes_agree(tx, rec):
            return None                                    # 与账本一致（只差尾数），或者不知道该信哪个节点
        return {"old": sum(old, D0), "new": sum(new, D0), "amount": sum(old, D0) - sum(new, D0), "rows": [
            {"wallet": wallet, "kind": "FEE_FIX", "tx_hash": tx, "block_number": net["block_number"], "ts": f["ts"],
             "log_index": f["fill_seq"], "token_id": f["token_id"], "side": "SELL", "token_amount": f["token_amount"],
             "price": f["price"], "usdc_amount": fee, "fee_usdc": fee, "category": "fee_from_receipt",
             "note": f"账本原来记 {f['fee']}，回执里实收 {fee}", "found_by": "cash_check", "created_at_utc": utcnow_naive()}
            for f, fee in zip(fills, new)]}

    def _nodes_agree(self, tx: str, rec: dict) -> bool:
        """要凭这份回执改账本：再问一遍每个节点，给得出回执的都要与它一致。"""
        try:
            agreed = self._agreed_receipt(tx)
        except NodeFailure:
            return False
        return agreed is not None and _essence(agreed) == _essence(rec)

    @staticmethod
    def _logged_fees(fills: list[dict], gross: list[Decimal], logs: list[dict]) -> list[Decimal] | None:
        """每笔成交对应的那条日志里的 fee（代币和份额相同，有几条时取成交额最接近的）。不能一一对应，或日志里都是 0 时返回 None。"""
        left, out = list(logs), []
        for f, g in zip(fills, gross):
            same = [x for x in left if x["token"] == f["token_id"] and abs(x["shares"] - f["token_amount"]) <= NOISE]
            if not same:
                return None
            best = min(same, key=lambda x: abs(x["cash"] - g))
            left.remove(best)
            out.append(best["fee"] or D0)
        return out if not left and any(out) else None

    @staticmethod
    def _share_out(total: Decimal, weights: list[Decimal]) -> list[Decimal]:
        """把一个金额按比例分到每一笔，尾数归最后一笔有份的，合计分毫不差。"""
        whole, left, out = sum(weights, D0), total, []
        last = max((i for i, w in enumerate(weights) if w > 0), default=0)
        for i, w in enumerate(weights):
            part = left if i == last else q6(total * w / whole) if w > 0 else D0
            left -= part
            out.append(part)
        return out

    def _rest_of_market(self, wallet: str, findings: list[dict]) -> list[dict]:
        """一笔手续费记错，往往是整个市场都记错了（例如一直没收费的市场）：同一个市场里其余还没用回执确认过的吃单卖出，也逐笔取
        回执核对，每个市场合成一条，免得核对一轮只能改一处。笔数受 chain.fee_fix_max_txs 限制；没能核对的保持原样，写明有几笔。"""
        first = {f["tx_hash"]: f for f in findings if f["category"] == "fee_from_receipt"}
        if not first:
            return []
        todo: dict[str, dict[str, int]] = defaultdict(dict)
        market_of: dict[str, dict] = {}
        listed: set[str] = set()                           # 一笔交易卖出几个市场的：只算在第一个市场里
        for cid, tx, ts in self.storage.rows(
                "SELECT condition_id, tx_hash, MIN(ts) FROM fact_trades WHERE query_wallet = ? AND wallet = ? AND condition_id IN "
                "(SELECT condition_id FROM fact_trades WHERE query_wallet = ? AND tx_hash IN (SELECT UNNEST(?))) AND side = 'SELL' "
                "AND ts < ? AND (tx_hash IN (SELECT UNNEST(?)) OR (role = 'taker' AND ts >= ? AND fee_basis IN ('schedule', 'none'))) "
                "GROUP BY 1, 2 ORDER BY 3, 2", [self.qw, wallet, self.qw, list(first), self.cfg.ts("fees.v2_cutover"), list(first),
                                                self.cfg.ts("fees.fee_start")]):
            if tx in first:
                market_of.setdefault(cid, first[tx])
            elif tx not in listed:
                listed.add(tx)
                todo[cid][tx] = ts
        budget, out = int(self.cfg.get("chain.fee_fix_max_txs", 3000)), []
        for cid, txs in todo.items():
            fixes, failed = [], 0
            for tx, ts in list(txs.items())[:budget]:
                try:
                    rec = self.chain.receipt(tx)
                except NodeFailure:
                    rec = None
                if not rec:
                    failed += 1
                    continue
                fix = self._fee_fix(wallet, tx, rec, wallet_net(rec, wallet, self.cfg))
                if fix:
                    fixes.append((ts, tx, fix))
            over, budget = max(len(txs) - budget, 0), max(budget - len(txs), 0)
            skipped = [f"{n} 笔{why}" for n, why in ((failed, "取不到回执"), (over, "超过上限 chain.fee_fix_max_txs")) if n]
            tell = f"；这个市场另有 {'、'.join(skipped)}，没有核对" if skipped else ""
            if fixes:
                old, new = (sum((x[k] for *_, x in fixes), D0) for k in ("old", "new"))
                out.append({"category": "fee_from_receipt", "amount": old - new, "ts": fixes[0][0], "tx_hash": fixes[0][1],
                            "block_number": None, "_rows": [r for *_, x in fixes for r in x["rows"]],
                            "note": f"同一个市场里其余 {len(fixes)} 笔交易的卖出手续费也以回执为准：账本原来共记 {old} USDC，"
                                    f"链上实收 {new} USDC（时间和交易写的是第一笔）{tell}"})
            elif tell:
                market_of[cid]["note"] += tell
        return out

    # ================================================================== 手续费来源未知的成交、转换
    def resolve_unknown_fees(self, max_txs: int | None = None) -> dict[str, Any]:
        """旧合约上其他类别的吃单卖出：手续费两个接口都不显示，没有字段能判断收没收。取这笔交易的回执，
        用实收现金倒推手续费（同一交易里有多笔这样的成交时按成交额分摊），结果存表，重新 build 时套用。"""
        max_txs = int(max_txs if max_txs is not None else self.cfg.get("chain.fee_fix_max_txs", 3000))
        rows = self.storage.dicts(
            "SELECT wallet, tx_hash, token_id, side, fill_seq, token_amount, price FROM fact_trades WHERE "
            "query_wallet = ? AND fee_basis = 'unknown' ORDER BY ts, tx_hash, fill_seq", [self.qw])
        by_tx: dict[str, list[dict]] = defaultdict(list)
        for r in rows:
            by_tx[r["tx_hash"]].append(r)
        out = {"unknown_fills": len(rows), "txs": len(by_tx), "resolved": 0, "node_failed": 0, "skipped": 0}
        fixes = []
        for i, (tx, fills) in enumerate(by_tx.items()):
            if i >= max_txs:
                out["skipped"] = len(by_tx) - max_txs
                break
            try:
                rec = self.chain.receipt(tx)
            except NodeFailure:
                out["node_failed"] += 1
                continue
            if not rec:
                continue
            wallet = fills[0]["wallet"]
            net = wallet_net(rec, wallet, self.cfg)
            led = self.storage.one("SELECT COALESCE(SUM(cash_delta), 0) FROM ledger_full WHERE wallet = ? AND "
                                   "tx_hash = ?", [self.qw, tx]) or D0
            fee_total = q6(led - net["cash_core"])           # 账本按没有手续费入的账：多出来的就是手续费
            if fee_total < 0:
                continue                                     # 回执的实收比毛额还多：不是手续费问题，留给现金余额核对
            gross = sum((f["token_amount"] * f["price"] for f in fills), D0)
            left = fee_total
            for j, f in enumerate(fills):
                part = left if j == len(fills) - 1 else q6(fee_total * f["token_amount"] * f["price"] / gross)
                left -= part
                fixes.append({"wallet": wallet, "kind": "FEE_FIX", "tx_hash": tx, "block_number":
                              net["block_number"], "log_index": f["fill_seq"], "token_id": f["token_id"],
                              "side": f["side"], "usdc_amount": part, "fee_usdc": part, "category": "fee_from_receipt",
                              "note": "手续费由回执的实收现金倒推", "found_by": "resolve_unknown_fees",
                              "created_at_utc": utcnow_naive()})
                out["resolved"] += 1
        if fixes:
            owe(self.storage, self.qw, "checking")
            self.storage.insert_rows("chain_extra_events", fixes, ignore_existing=True,
                                     key=("wallet", "kind", "tx_hash", "log_index", "token_id", "side"))
        return out

    def resolve_conversions(self, event_fn=None) -> dict[str, Any]:
        """多结果市场的转换（CONVERSION）不能按接口的行记账：token_id 为空，usdc_size 是 0，condition_id 是
        整个事件的编号。取这笔交易的回执，按本钱包的净转账记下现金和每个代币的份额，供账本使用。
        event_fn(event_slug)：取整个事件的全部市场和代币（得到的代币可能属于钱包从没交易过的市场）。"""
        rows = self.storage.dicts(          # 一笔交易只取一次：接口可能把它列了几行（几个时刻）
            "SELECT a.wallet, a.tx_hash, MIN(a.ts) AS ts, LIST(DISTINCT a.event_slug) AS slugs FROM fact_activity a WHERE "
            "a.query_wallet = ? AND a.type = 'CONVERSION' AND NOT EXISTS (SELECT 1 FROM chain_extra_events x WHERE x.kind = "
            "'CONVERSION_LEG' AND x.tx_hash = a.tx_hash) GROUP BY a.wallet, a.tx_hash ORDER BY ts, a.tx_hash", [self.qw])
        out = {"conversions": len(rows), "resolved": 0, "node_failed": 0, "events": 0}
        events = set()
        legs = []
        for r in rows:
            try:
                rec = self.chain.receipt(r["tx_hash"])
            except NodeFailure:
                out["node_failed"] += 1
                continue
            if not rec:
                continue
            net = wallet_net(rec, r["wallet"], self.cfg)
            items = sorted(net["shares"].items()) or [(None, D0)]
            for i, (tok, q) in enumerate(items):
                legs.append({"wallet": r["wallet"], "kind": "CONVERSION_LEG", "tx_hash": r["tx_hash"],
                             "block_number": net["block_number"], "ts": r["ts"], "log_index": i, "token_id": tok,
                             "token_amount": q, "usdc_amount": net["cash_core"], "category": "conversion",
                             "note": "按回执的净转账", "found_by": "resolve_conversions",
                             "created_at_utc": utcnow_naive()})
            out["resolved"] += 1
            events.update(s for s in r["slugs"] or [] if s)
        if event_fn is not None:
            for slug in sorted(events):
                try:
                    event_fn(slug)
                    out["events"] += 1
                except Exception as exc:  # noqa: BLE001 - 取不到事件只影响没交易过的市场的归属
                    log_event(log, "event metadata unavailable", event=slug, err=str(exc)[:120])
        if legs:                                             # 最后才存：存下的转换下次不再看，中途被杀就再也不会去取它的元数据
            owe(self.storage, self.qw, "checking")
            self.storage.insert_rows("chain_extra_events", legs, ignore_existing=True,
                                     key=("wallet", "kind", "tx_hash", "log_index"))
        return out

    def _save_check(self, tx: str, status: str, detail: str | None, block: int | None = None,
                    block_ts: int | None = None, gas_used: int | None = None, gas_price: int | None = None,
                    maker: str | None = None, taker: str | None = None, event_index: int | None = None,
                    shift: bool = False) -> None:
        """保存一笔交易的核对结果并套用到事实表（之后重新 build 也会保留）。"""
        with self.storage.lock:
            self.storage.execute("DELETE FROM chain_tx_checks WHERE query_wallet = ? AND tx_hash = ?", [self.qw, tx])
            self.storage.insert_rows("chain_tx_checks", [{
                "query_wallet": self.qw, "tx_hash": tx, "status": status, "detail": detail, "block_number": block,
                "block_ts": block_ts, "gas_used": gas_used, "gas_price": gas_price, "maker": maker, "taker": taker,
                "event_index": event_index, "timestamp_shift": bool(shift), "checked_at_utc": utcnow_naive()}])

    # ================================================================== 4. 对账用：逐市场链上重算
    def explain_market(self, key: str, conditions: list[str], neg_risk: bool, diff: Decimal, max_txs: int | None = None
                       ) -> dict[str, Any]:
        """用这个市场全部交易的链上回执重算现金和份额。我方与链上一致 -> 官方记录的偏差（official_error）。
        账本截止之后这个钱包在这个市场又有成交，把它们算进去就与官方对上 -> 官方的记录与账本不是同一刻的（official_newer）；算进去仍对不上的不下结论。
        diff 是这个市场的差额（我方 − 官方）：每个原因都要说明得了这么大的差额才算数。
        一笔交易可能同时赎回几个市场，所以比较的是这些交易的合计，而不是单个市场。
        查不到属于哪个市场的代币（conditions 是空的，key 是 token:代币编号）只按这个代币找交易。"""
        max_txs = int(max_txs if max_txs is not None else self.cfg.get("reconcile.explain_max_txs", 1500))
        marks = ",".join("?" * len(conditions)) or "NULL"
        # 转换的账本行记在事件编号下，不在这几个市场号里：再按代币找一遍，转换的交易和份额才不会漏
        tokens = [r[0] for r in self.storage.rows(
            f"SELECT token_id FROM dim_tokens WHERE condition_id IN ({marks}) UNION SELECT token_id FROM ledger_full "
            f"WHERE wallet = ? AND condition_id IN ({marks}) AND token_id IS NOT NULL",
            [*conditions, self.qw, *conditions])] or ([] if conditions else [key.partition(":")[2]])
        toks = ",".join("?" * len(tokens)) or "NULL"
        txs = [r[0] for r in self.storage.rows(
            f"SELECT DISTINCT tx_hash FROM ledger_full WHERE wallet = ? AND (condition_id IN ({marks}) OR token_id IN "
            f"({toks})) AND tx_hash IS NOT NULL ORDER BY 1", [self.qw, *conditions, *tokens])]
        if not txs:
            later, note = self._later_moves(conditions, diff)
            if later == "newer":
                return {"verdict": "official_newer", "detail": note}
            return {"verdict": "unexplained", "detail": "我方没有这个市场的交易" + (f"；{note}" if note else "")}
        if len(txs) > max_txs:
            return {"verdict": "unexplained", "detail": f"这个市场有 {len(txs)} 笔交易，超过逐笔重算的上限 {max_txs}"}
        wallet = self.wallets[0]
        chain_cash, router, failed = D0, False, 0
        chain_shares: dict[str, Decimal] = defaultdict(lambda: D0)
        for tx in txs:
            try:
                rec = self.chain.receipt(tx)
            except NodeFailure:
                failed += 1
                continue
            if not rec:
                failed += 1
                continue
            net = wallet_net(rec, wallet, self.cfg)
            chain_cash += net["cash_core"]
            router = router or net["router"]
            for t, q in net["shares"].items():
                chain_shares[t] += q
        if failed:
            return {"verdict": "unexplained", "detail": f"{failed} 笔交易取不到回执，无法判断"}
        tmarks = ",".join("?" * len(txs))
        led = self.storage.rows(f"SELECT token_id, SUM(share_delta), SUM(cash_delta) FROM ledger_full WHERE "
                                f"wallet = ? AND tx_hash IN ({tmarks}) GROUP BY 1", [self.qw] + txs)
        led_cash = sum((r[2] or D0 for r in led), D0)
        led_shares = {r[0]: r[1] or D0 for r in led if r[0]}
        share_diff = max((abs(chain_shares.get(t, D0) - led_shares.get(t, D0))
                          for t in set(chain_shares) | set(led_shares)), default=D0)
        # 这个市场自己的代币，全部账本行合计的净份额不应为负（一笔交易可能同时涉及别的市场，那些代币不看）
        negative = [-r[0] for r in self.storage.rows(
            f"SELECT SUM(share_delta) FROM ledger_full WHERE wallet = ? AND token_id IN ({toks}) GROUP BY token_id "
            f"HAVING SUM(share_delta) < -0.01", [self.qw, *tokens])]
        cash_diff = q6(chain_cash - led_cash)
        same = abs(cash_diff) <= CENT * max(1, len(txs) // 50) and share_diff <= CENT
        if same:
            # 剩余份额的估值没有回执可对，结算价要另行确认；两边的结算价不同，就是差额的原因，不必再看别的
            residual = self.storage.rows(
                f"SELECT d.token_id, d.net_position, d.mark_price, d.status FROM pnl_decomposition d WHERE d.wallet = ? AND "
                f"(d.condition_id IN ({marks}) OR d.token_id IN ({toks})) AND ABS(d.net_position) > 0.01",
                [self.qw, *conditions, *tokens])
            confirmed, why = self._confirm_settlement(conditions, residual)
            left = f"现金和份额与链上一致，但还有 {len(residual)} 个代币有剩余份额，{why}"
            if negative:
                lost = q6(sum(negative, D0))
                no_source = (f"卖出或赎回的份额里有 {lost} 份没有来源（从别处转入，或接口漏了买入），账本按零成本算，这个市场的盈亏不能确定；"
                             f"样例交易 {txs[0]}")
                if abs(diff) <= lost + 1:
                    return {"verdict": "no_purchase_record", "detail":
                            f"{len(txs)} 笔交易的链上现金合计 {q6(chain_cash)} 与我方一致，份额一致；但{no_source}"}
                return {"verdict": "unexplained", "detail":           # 一份最多值 1 USDC
                        f"{no_source}；它们最多影响 {lost} USDC，说明不了 {abs(diff):,.2f} 的差额" + (f"；{left}" if confirmed is not True else "")}
            if confirmed is False:
                return {"verdict": "unexplained", "detail": left}
            # 官方的数可能已经包含账本截止之后的成交：算进去就对得上的，不是谁对谁错的问题
            later, late_note = self._later_moves(conditions, diff)
            if later == "newer":
                return {"verdict": "official_newer", "detail": late_note}
            if later != "none":
                return {"verdict": "unexplained", "detail": f"现金和份额与链上一致，但{late_note}"}
            if confirmed is None:
                return {"verdict": "unexplained", "detail": left}
            note = f"{len(txs)} 笔交易的链上现金合计 {q6(chain_cash)} 与我方一致，份额一致"
            if residual:
                note += f"；剩余份额的结算价已用 /v2/tokens 确认"
            if neg_risk and router:
                note += "；新一代合约上经 Router 自行赎回的多结果市场，官方的 total_pnl 不记这笔赎回"
            return {"verdict": "official_error", "detail": note + f"；样例交易 {txs[0]}"}
        return {"verdict": "ours_error", "detail": f"链上现金合计 {q6(chain_cash)}，我方 {q6(led_cash)}，相差 {cash_diff}；"
                                                  f"份额最大差 {share_diff}" + ("；有净份额为负的代币" if negative else "")}

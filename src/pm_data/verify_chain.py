"""链上核对（只读，免密钥公共节点即可）：

1. 补齐官方成交接口已知的空洞：钱包的交易时间跨过空洞时，用 eth_getLogs 查旧交易所合约上 `maker` 字段
   等于本钱包的 OrderFilled，去掉接口里已有的交易，其余逐笔取回执，用净转账得到实付现金和实收份额。
2. 现金余额核对：把钱包的全部现金流水按时间累加，结果应当等于它在同一时刻的链上余额
   （USDC.e + pUSD）。缺少任何一笔买入、卖出、合并或赎回，都会在这里露出来。差额逐处定位并归类：
   ① 漏掉的成交或拆分、合并、赎回（从回执补回）② 接口没有列出的直接转账（ERC20_TRANSFER，不算盈亏）
   ③ 充值、提现行的金额与净变动不符 ④ 第三方应用另收的佣金。归不进去的标 unexplained。
3. 抽样与链上回执核对：把与本钱包有关的现金转账和份额转账分别求净额，与接口中同一交易的全部行合计比较。

取不到回执时换节点重试；仍取不到的记为“节点失败”单独计数，不算“链上不存在”。
"""

from __future__ import annotations

import random
from collections import defaultdict
from decimal import Decimal
from typing import Any, Callable

from pm_data.build.trades import proxy_wallets
from pm_data.clean import D0, dec, q6, ts_utc
from pm_data.collectors.chain import ChainCollector, NodeFailure, fill_side, role_from_fill, wallet_net
from pm_data.config import Config, iso_unix
from pm_data.log import get_logger, log_event
from pm_data.storage import Storage, utcnow_naive

log = get_logger("verify_chain")

CENT = Decimal("0.01")


class ChainVerifier:
    def __init__(self, cfg: Config, storage: Storage, chain: ChainCollector, wallet: str, run_id: str = ""):
        self.cfg, self.storage, self.chain, self.qw, self.run_id = cfg, storage, chain, wallet, run_id
        self.wallets = proxy_wallets(storage, wallet)
        self.exchanges = {cfg.contract(n) for n in ("ctf_exchange_v1", "neg_risk_exchange_v1", "ctf_exchange_v2",
                                                    "neg_risk_exchange_v2", "exchange_v3")}
        self.tol = dec(cfg.get("chain.cash_check.tolerance_usdc", "0.05"))
        self.tol_sell = dec(cfg.get("chain.cash_check.legacy_taker_sell_extra", "0.0001"))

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
        rows = []
        for tx, fl in by_tx.items():
            rows.extend(self._fills_from_receipt(wallet, tx, fl, found_by))
        if rows:
            self.storage.insert_rows("chain_extra_events", rows)
        return len(rows)

    def _fills_from_receipt(self, wallet: str, tx: str, fills: list[dict], found_by: str) -> list[dict]:
        """一笔交易里本钱包的若干 OrderFilled -> 成交行。实付现金和实收份额取回执的净转账（已扣过手续费，
        不再套公式）；同一交易同一代币有多笔时，按日志数量的比例分摊净额。成交价由日志里的两个数量相除。"""
        rec = self.chain.receipt(tx)
        if not rec:
            return []
        net = wallet_net(rec, wallet, self.cfg)
        blk = net["block_number"]
        ts = fills[0].get("block_ts") or (self.chain.block_timestamp(blk) if blk else None)
        groups: dict[tuple, list[dict]] = defaultdict(list)
        for f in fills:
            side, token, log_shares, log_cash = fill_side(f)
            groups[(token, side)].append({**f, "side": side, "token": token, "log_shares": log_shares,
                                          "log_cash": log_cash})
        tokens_in_tx = {k[0] for k in groups}
        rows = []
        for (token, side), fl in groups.items():
            tot_shares = sum((x["log_shares"] for x in fl), D0)
            tot_cash = sum((x["log_cash"] for x in fl), D0)
            net_shares = abs(net["shares"].get(token, D0))
            # 现金净额按代币分摊：一笔交易只涉及一个代币时就是全部
            cash_abs = abs(net["cash"])
            if len(tokens_in_tx) > 1:
                all_cash = sum((sum((x["log_cash"] for x in v), D0) for v in groups.values()), D0)
                cash_abs = cash_abs * tot_cash / all_cash if all_cash > 0 else D0
            for x in fl:
                share = x["log_shares"] / tot_shares if tot_shares > 0 else D0
                shares, cash = q6(net_shares * share), q6(cash_abs * (x["log_cash"] / tot_cash if tot_cash > 0 else D0))
                price = x["log_cash"] / x["log_shares"] if x["log_shares"] > 0 else None
                fee = (x["log_shares"] - shares) * (price or D0) if side == "BUY" else x["log_cash"] - cash
                rows.append({
                    "wallet": wallet, "kind": "FILL", "tx_hash": tx, "block_number": blk, "ts": ts,
                    "log_index": x["log_index"], "token_id": token, "condition_id": None, "side": side,
                    "role": role_from_fill(x, wallet, self.exchanges), "maker": x["maker"], "taker": x["taker"],
                    "token_amount": shares, "usdc_amount": cash, "price": price,
                    "fee_usdc": q6(fee) if fee > 0 else D0, "counterparty": None, "category": "missed_fill",
                    "note": "接口空洞，从链上补回", "found_by": found_by, "created_at_utc": utcnow_naive()})
        return rows

    # ================================================================== 2. 现金余额核对
    def _groups(self, wallet: str) -> list[dict]:
        """按秒合成的现金流水组：时间、累计现金、组内一笔交易的哈希、累计的旧合约吃单卖出笔数。"""
        cut = self.cfg.ts("fees.v2_cutover")
        rows = self.storage.rows(
            "WITH g AS (SELECT ts, SUM(cash_delta) AS cash, MAX(tx_hash) AS tx, COUNT(*) FILTER (WHERE "
            "event_type = 'TRADE_FILL' AND share_delta < 0 AND fee_usdc > 0 AND ts < ?) AS n_sell "
            "FROM ledger_full WHERE wallet = ? GROUP BY ts) "
            "SELECT ts, SUM(cash) OVER (ORDER BY ts), tx, SUM(n_sell) OVER (ORDER BY ts) FROM g "
            "WHERE tx IS NOT NULL ORDER BY ts", [cut, self.qw])
        return [{"ts": r[0], "cum": r[1] or D0, "tx": r[2], "n_sell": int(r[3] or 0)} for r in rows]

    def cash_check(self, window: tuple[int, int] | None = None, recover: bool = True) -> dict[str, Any]:
        """返回 {'status', 'points', 'findings', ...}。status：passed / explained / failed / not_applicable /
        api_gap / unavailable。recover=True 时把找到的漏单和未列出的转账写进 chain_extra_events
        （调用方随后重新执行 build 再核对一次）。"""
        out: dict[str, Any] = {"status": "passed", "points": 0, "findings": [], "max_abs_diff": "0",
                               "window": list(window) if window else None, "rpc_requests": 0}
        if len(self.wallets) != 1:
            out.update(status="unavailable", note="账户名下有多个钱包，现金余额核对要逐个钱包分开做，本版本没有实现")
            return out
        wallet = self.wallets[0]
        groups = self._groups(wallet)
        if window:
            groups = [g for g in groups if window[0] <= g["ts"] <= window[1]]
        if not groups:
            out.update(status="not_applicable", note="没有带交易哈希的现金流水")
            return out
        req0 = self.chain.requests
        cache: dict[int, dict] = {}

        def point(i: int) -> dict:
            if i not in cache:
                g = groups[i]
                blk, _ = self.chain.receipt_block(g["tx"])
                if blk is None:
                    raise NodeFailure(f"取不到交易 {g['tx']} 的回执")
                bal = self.chain.cash_balance_at(wallet, blk)
                cache[i] = {"i": i, "ts": g["ts"], "block": blk, "balance": bal, "cum": q6(g["cum"]),
                            "diff": q6(bal - g["cum"]), "n_sell": g["n_sell"]}
            return cache[i]

        def differs(a: dict, b: dict) -> bool:
            return abs(b["diff"] - a["diff"]) > self.tol + self.tol_sell * abs(b["n_sell"] - a["n_sell"])

        n_mid = int(self.cfg.get("chain.cash_check.points", 20))
        last = len(groups) - 1
        idx = sorted({0, last} | {round(last * k / (n_mid + 1)) for k in range(1, n_mid + 1)})
        try:
            pts = [point(i) for i in idx]
            segments: list[tuple[dict, dict]] = []
            max_locate = int(self.cfg.get("chain.cash_check.max_locate", 20))

            def locate(a: dict, b: dict) -> None:
                if len(segments) > max_locate:
                    return
                if b["i"] - a["i"] <= 1:
                    segments.append((a, b))
                    return
                mid = point((a["i"] + b["i"]) // 2)
                if differs(a, mid):
                    locate(a, mid)
                if differs(mid, b):
                    locate(mid, b)

            for a, b in zip(pts, pts[1:]):
                if differs(a, b):
                    locate(a, b)
            findings: list[dict] = []
            # 全历史：第一组之前也算一端，差额应当是 0
            first = pts[0]
            if window is None and abs(first["diff"]) > self.tol:
                findings += self._before_first(wallet, first)
            too_many = len(segments) > max_locate
            for a, b in segments[:max_locate]:
                findings += self._explain_segment(wallet, a, b)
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
        out["findings"] = [{k: (str(v) if isinstance(v, Decimal) else v) for k, v in f.items() if k != "_rows"}
                           for f in findings]
        self.storage.execute("DELETE FROM cash_check_points WHERE wallet = ?", [self.qw])
        self.storage.insert_rows("cash_check_points", [
            {"wallet": self.qw, "run_id": self.run_id, "ts": p["ts"], "block_number": p["block"],
             "ledger_cash": p["cum"], "chain_balance": p["balance"], "diff": p["diff"], "note": ""}
            for p in sorted(cache.values(), key=lambda p: p["ts"])])
        unexplained = [f for f in findings if f["category"] == "unexplained"]
        if recover:
            rows = [r for f in findings for r in f.get("_rows", [])]
            if rows:
                self.storage.insert_rows("chain_extra_events", rows)
            out["recovered_rows"] = len(rows)
        if not segments and not findings:
            out["status"] = "passed"
        elif unexplained:
            out["status"] = "failed"
        elif too_many:
            out["status"] = "not_applicable"
            out["note"] = f"差额超过 {max_locate} 处，抽 {max_locate} 处定位，全部归得了类"
        else:
            out["status"] = "explained"
        return out

    def _before_first(self, wallet: str, first: dict) -> list[dict]:
        """第一组活动之前的余额不是 0：从它的区块往前退，直到余额为 0，再在两个区块之间二分，
        找出接口没有列出的直接转入。"""
        hi = first["block"] - 1
        if self.chain.cash_balance_at(wallet, hi) == 0:
            # 差额出在第一组自己的区块里
            return self._explain_same_block(wallet, first, first["diff"])
        step, lo = 1000, hi
        while True:
            lo = max(1, hi - step)
            if self.chain.cash_balance_at(wallet, lo) == 0 or lo == 1:
                break
            step *= 2
            if step > 80_000_000:
                break
        return self._bisect_blocks(wallet, lo, hi, D0, self.chain.cash_balance_at(wallet, hi), first["ts"])

    def _explain_segment(self, wallet: str, a: dict, b: dict) -> list[dict]:
        """相邻两组活动之间差额发生了变化：先在两个区块之间按余额二分找出造成变化的交易；
        区块之间的余额没有变，说明变化出在后一组自己的区块里。"""
        delta = b["diff"] - a["diff"]
        lo, hi = a["block"], b["block"] - 1
        found: list[dict] = []
        if hi > lo:
            bal_lo, bal_hi = a["balance"], self.chain.cash_balance_at(wallet, hi)
            if abs(bal_hi - bal_lo) > Decimal("0.000001"):
                found = self._bisect_blocks(wallet, lo, hi, bal_lo, bal_hi, b["ts"])
        got = sum((dec(f["amount"]) for f in found), D0)
        if abs(delta - got) > self.tol + self.tol_sell * abs(b["n_sell"] - a["n_sell"]):
            found += self._explain_same_block(wallet, b, delta - got)
        return found

    def _bisect_blocks(self, wallet: str, lo: int, hi: int, bal_lo: Decimal, bal_hi: Decimal, ts_hint: int,
                       depth: int = 0) -> list[dict]:
        """(lo, hi] 之间余额从 bal_lo 变到 bal_hi：二分找出每个发生变化的区块，再取这个区块里的转账。"""
        if abs(bal_hi - bal_lo) <= Decimal("0.000001") or depth > 60:
            return []
        if hi - lo <= 1:
            return self._classify_block(wallet, hi, ts_hint)
        mid = (lo + hi) // 2
        bal_mid = self.chain.cash_balance_at(wallet, mid)
        return (self._bisect_blocks(wallet, lo, mid, bal_lo, bal_mid, ts_hint, depth + 1)
                + self._bisect_blocks(wallet, mid, hi, bal_mid, bal_hi, ts_hint, depth + 1))

    def _classify_block(self, wallet: str, block: int, ts_hint: int) -> list[dict]:
        out = []
        txs = {t["tx_hash"] for t in self.chain.any_transfers(wallet, block, block)}
        known = {r[0] for r in self.storage.rows("SELECT DISTINCT tx_hash FROM ledger_full WHERE wallet = ?",
                                                 [self.qw])} if txs else set()
        for tx in sorted(txs - known):
            out += self._classify_tx(wallet, tx, None)
        return out

    def _explain_same_block(self, wallet: str, p: dict, residual: Decimal) -> list[dict]:
        """差额出在这一组活动自己的区块里：逐笔比较回执的现金净额与账本里这笔交易的现金。"""
        g_txs = [r[0] for r in self.storage.rows(
            "SELECT DISTINCT tx_hash FROM ledger_full WHERE wallet = ? AND ts = ? AND tx_hash IS NOT NULL",
            [self.qw, p["ts"]])]
        ledger_cash = {r[0]: r[1] for r in self.storage.rows(
            "SELECT tx_hash, SUM(cash_delta) FROM ledger_full WHERE wallet = ? AND ts = ? GROUP BY 1",
            [self.qw, p["ts"]])}
        out: list[dict] = []
        seen = set(g_txs)
        for tx in g_txs:
            out += self._classify_tx(wallet, tx, ledger_cash.get(tx, D0))
        # 同一区块里接口没有列出的其他交易
        for t in self.chain.any_transfers(wallet, p["block"], p["block"]):
            if t["tx_hash"] not in seen:
                seen.add(t["tx_hash"])
                out += self._classify_tx(wallet, t["tx_hash"], None)
        got = sum((dec(f["amount"]) for f in out), D0)
        if abs(residual - got) > self.tol:
            out.append({"category": "unexplained", "amount": q6(residual - got), "ts": p["ts"], "tx_hash": None,
                        "block_number": p["block"], "note": "这个区块里找不到能解释差额的转账", "_rows": []})
        return out

    def _classify_tx(self, wallet: str, tx: str, ledger_cash: Decimal | None) -> list[dict]:
        """一笔交易造成的差额归类。ledger_cash=None 表示账本里没有这笔交易。"""
        rec = self.chain.receipt(tx)
        if not rec:
            return [{"category": "unexplained", "amount": D0, "ts": None, "tx_hash": tx, "block_number": None,
                     "note": "节点明确返回空回执", "_rows": []}]
        net = wallet_net(rec, wallet, self.cfg)
        blk = net["block_number"]
        ts = self.chain.receipt_block(tx)[1]
        chain_cash = net["cash_core"]
        base = {"ts": ts, "tx_hash": tx, "block_number": blk}
        common = {"wallet": wallet, "tx_hash": tx, "block_number": blk, "ts": ts, "found_by": "cash_check",
                  "created_at_utc": utcnow_naive()}
        if ledger_cash is None:
            if net["order_fills"]:          # ① 漏掉的成交
                mine = [f for f in net["order_fills"] if f["maker"] == wallet]
                rows = self._fills_from_receipt(wallet, tx, mine, "cash_check") if mine else []
                if rows:
                    return [{**base, "category": "missed_fill", "amount": chain_cash,
                             "note": f"接口没有这笔成交，从回执补回 {len(rows)} 行", "_rows": rows}]
            if net["shares"]:               # ① 漏掉的拆分、合并或赎回
                rows = self._ctf_rows(common, net)
                return [{**base, "category": "missed_ctf_event", "amount": chain_cash,
                         "note": "接口没有这笔拆分/合并/赎回，从回执补回", "_rows": rows}]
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
        if abs(d) <= Decimal("0.000001"):
            return []
        types = {r[0] for r in self.storage.rows("SELECT DISTINCT event_type FROM ledger_full WHERE wallet = ? AND "
                                                 "tx_hash = ?", [self.qw, tx])}
        if types & {"DEPOSIT", "WITHDRAWAL"}:       # ③ 充值、提现行的金额与净变动不符
            what = "钱包内换币（USDC.e 与 pUSD）" if chain_cash == 0 and net["cash"] == 0 else "金额与回执净变动不符"
            return [{**base, "category": "deposit_withdrawal_mismatch", "amount": d, "note": what,
                     "_rows": [{**common, "kind": "ERC20_TRANSFER", "log_index": 1,
                                "side": "IN" if d > 0 else "OUT", "usdc_amount": abs(d),
                                "category": "deposit_withdrawal_adjustment",
                                "note": f"充值/提现行按接口金额入账，回执净变动不同：{what}"}]}]
        if types & {"TRADE_FILL"} and d < 0:
            # ④ 第三方应用在成交后另收的佣金：从本钱包转给交易所合约以外的地址
            outs = {a: -v for a, v in net["counterparties"].items() if v < 0 and a not in self.exchanges}
            if outs:
                cp, amt = max(outs.items(), key=lambda kv: kv[1])
                if abs(amt + d) <= CENT or amt >= -d:
                    return [{**base, "category": "third_party_commission", "amount": d, "counterparty": cp,
                             "note": "成交的同一笔交易里转给第三方地址的佣金",
                             "_rows": [{**common, "kind": "COMMISSION", "log_index": 2, "side": "OUT",
                                        "usdc_amount": abs(d), "counterparty": cp,
                                        "category": "third_party_commission", "note": "第三方应用佣金"}]}]
        return [{**base, "category": "unexplained", "amount": d,
                 "note": f"回执现金净额 {chain_cash} 与账本 {ledger_cash} 不符", "_rows": []}]

    def _ctf_rows(self, common: dict, net: dict) -> list[dict]:
        """接口漏掉的拆分、合并或赎回 -> 补回的行（按回执的净转账）。"""
        shares, cash = net["shares"], net["cash_core"]
        cond = {}
        for tok in shares:
            r = self.storage.rows("SELECT condition_id FROM dim_tokens WHERE token_id = ? UNION ALL SELECT "
                                  "condition_id FROM api_positions WHERE token_id = ? LIMIT 1", [tok, tok])
            cond[tok] = r[0][0] if r else None
        vals = list(shares.values())
        cids = set(cond.values())
        if len(vals) == 2 and len(cids) == 1 and vals[0] == vals[1]:
            kind = "SPLIT" if vals[0] > 0 else "MERGE"
            return [{**common, "kind": kind, "log_index": 3, "condition_id": cids.pop(), "token_id": None,
                     "token_amount": abs(vals[0]), "usdc_amount": abs(cash), "category": "missed_" + kind.lower(),
                     "note": "接口没有列出，从回执补回"}]
        rows, first = [], True
        for i, (tok, q) in enumerate(sorted(shares.items())):
            kind = "REDEEM" if q < 0 else "ERC1155_TRANSFER"
            rows.append({**common, "kind": kind, "log_index": 10 + i, "condition_id": cond[tok], "token_id": tok,
                         "side": "IN" if q > 0 else "OUT", "token_amount": abs(q),
                         "usdc_amount": abs(cash) if (first and q < 0) else D0,
                         "category": "missed_redeem" if q < 0 else "token_transfer_in",
                         "note": "接口没有列出，从回执补回"})
            if q < 0:
                first = False
        return rows

    @staticmethod
    def _commissions(findings: list[dict]) -> None:
        """④：许多小额转出都给同一个地址（每笔成交后收一次）-> 归为第三方应用佣金，不算提现。"""
        by_cp: dict[str, list[dict]] = defaultdict(list)
        for f in findings:
            if f["category"] == "erc20_transfer" and dec(f["amount"]) < 0 and f.get("counterparty"):
                by_cp[f["counterparty"]].append(f)
        for cp, fs in by_cp.items():
            if len(fs) >= 3:
                for f in fs:
                    f["category"] = "third_party_commission"
                    f["note"] = "多笔小额转出给同一个地址，归为第三方应用佣金"
                    for r in f.get("_rows", []):
                        r.update(kind="COMMISSION", category="third_party_commission", note="第三方应用佣金")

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
        checked = out["ok"] + len(out["mismatch"])
        out["checked"] = checked
        out["ok_share"] = (out["ok"] / checked) if checked else None
        return out

    def check_tx(self, tx: str) -> dict[str, Any]:
        """一笔交易：回执里本钱包的现金、份额净额 对 账本里同一交易的全部行合计。差额均 ≤ 0.01 记为一致。"""
        rec = self.chain.receipt(tx)
        if rec is None:
            self.storage.execute("UPDATE fact_trades SET recon_status = 'missing_onchain' WHERE query_wallet = ? "
                                 "AND tx_hash = ?", [self.qw, tx])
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
        with self.storage.lock:
            self.storage.execute(
                "UPDATE fact_trades SET recon_status = ?, recon_detail = ?, block_number = ?, gas_used = ?, "
                "gas_price = ?, maker = COALESCE(?, maker), taker = COALESCE(?, taker), "
                "event_index = COALESCE(?, event_index), event_index_source = CASE WHEN ? IS NOT NULL THEN "
                "'chain_log' ELSE event_index_source END, timestamp_utc = COALESCE(?, timestamp_utc) "
                "WHERE query_wallet = ? AND tx_hash = ?",
                ["timestamp_shift" if (ok and shift) else status, detail or None, blk, net["gas_used"],
                 net["gas_price"], maker, taker, event_index, event_index, ts_utc(bts) if bts else None, self.qw, tx])
            self.storage.execute("UPDATE fact_activity SET recon_status = ?, recon_detail = ? WHERE query_wallet = ? "
                                 "AND tx_hash = ?", [status, detail or None, self.qw, tx])
        return {"status": status, "cash_diff": cash_diff, "share_diff": share_diff, "detail": detail,
                "role_expected": role_expected, "role_api": role_api, "timestamp_shift": shift,
                "router": net["router"]}

    # ================================================================== 4. 对账用：逐市场链上重算
    def explain_market(self, key: str, conditions: list[str], neg_risk: bool, max_txs: int | None = None
                       ) -> dict[str, Any]:
        """用这个市场全部交易的链上回执重算现金和份额。我方与链上一致 -> 官方记录的偏差（official_error）。
        一笔交易可能同时赎回几个市场，所以比较的是这些交易的合计，而不是单个市场。"""
        max_txs = int(max_txs if max_txs is not None else self.cfg.get("reconcile.explain_max_txs", 1500))
        marks = ",".join("?" * len(conditions))
        txs = [r[0] for r in self.storage.rows(
            f"SELECT DISTINCT tx_hash FROM ledger_full WHERE wallet = ? AND condition_id IN ({marks}) AND "
            f"tx_hash IS NOT NULL", [self.qw] + conditions)]
        if not txs:
            return {"verdict": "unexplained", "detail": "我方没有这个市场的交易"}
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
        negative = [r[0] for r in self.storage.rows(
            f"SELECT token_id FROM ledger_full WHERE wallet = ? AND condition_id IN ({marks}) AND token_id IS NOT NULL "
            f"GROUP BY 1 HAVING SUM(share_delta) < -0.01", [self.qw] + conditions)]
        cash_diff = q6(chain_cash - led_cash)
        if abs(cash_diff) <= CENT * max(1, len(txs) // 50) and share_diff <= CENT and not negative:
            note = f"{len(txs)} 笔交易的链上现金合计 {q6(chain_cash)} 与我方一致，份额一致"
            if neg_risk and router:
                note += "；新一代合约上经 Router 自行赎回的多结果市场，官方的 total_pnl 不记这笔赎回"
            return {"verdict": "official_error", "detail": note + f"；样例交易 {txs[0]}"}
        return {"verdict": "ours_error", "detail": f"链上现金合计 {q6(chain_cash)}，我方 {q6(led_cash)}，相差 {cash_diff}；"
                                                  f"份额最大差 {share_diff}" + ("；有净份额为负的代币" if negative else "")}

"""完整性检查（每次拉取后都要做，不一致就报告，不能默默通过）。

1. 笔数：入库的成交笔数不少于官方笔数（只比不晚于官方统计截止时刻的成交）。少于官方才是没拿全；
   多于官方且份额核对里没有“官方比我方大”的代币时，记为“官方少计”。官方的笔数没法比（没有给出，或者统计截止得比
   数据流晚）不等于没有漏：与“多于官方”一样，现金余额核对通过才算完整。
2. 份额：每个代币“买入份额 + 拆分所得份额”与 /v2/positions 的 total_size 相差不超过 0.001。
   它能指出缺的是哪个市场，但只能发现缺少的买入和拆分。
3. 按日期定位：笔数少于官方时，用 /v2/user-pnl 每天的累计 trade_count 找出缺口出现在哪一天。
4. 现金余额核对：在 verify_chain.py（只依赖链上余额，最有说服力）。
5. 接口重复行：同一笔交易在接口里有两个出块时刻的，没有用链上回执判断过之前不能说完整。
"""

from __future__ import annotations

import json
from collections import Counter
from decimal import Decimal
from typing import Any

from pm_data.build.trades import DUPLICATE, NOT_ONCHAIN, TIME_CHECK, api_verdicts, dropped_rows, multi_time_txs, proxy_wallets
from pm_data.clean import D0, day, dec, iso, official_stats
from pm_data.config import Config
from pm_data.storage import Storage

STATUS_TEXT = {"complete": "完整", "official_undercount": "完整（官方少计）", "incomplete": "数据不完整",
               "window": "仅时间窗口", "no_official": "没有官方统计可比", "api_gap": "有已定位但补不回来的缺口",
               "pending_cash_check": "笔数多于官方，要等现金余额核对通过才能确认（先执行 verify-chain）"}
CASH_OK = ("passed", "explained")
CASH_SETTLED = (*CASH_OK, "api_gap", "not_applicable")       # 每一处差额都有了着落，没有欠着什么
CASH_OPEN = {"failed": "上一次现金余额核对有归不了类的差额，之后还没有重新核对通过",
             "recovered": "链上核对改过账（补回成交或转账，或者改正了手续费），之后还没有核对通过",
             "checking": "链上核对改过账，之后还没有核对完"}
CASH_OPEN_RANK = ("checking", "recovered", "failed")         # 越靠后欠得越重
MANY_WALLETS = "账户名下有多个钱包，现金余额核对要逐个钱包分开做，本版本没有实现"
# 笔数自己说明不了有没有漏的三种情形 -> (现金余额核对通过之后的结论, 怎么说, 要确认什么)
UNSETTLED = {"more": ("official_undercount", "笔数多于官方", "是官方少计"),
             "pending": ("complete", "官方统计比数据流新，笔数没法比", "没有漏"),
             "no_official": ("no_official", "官方没有给出成交笔数", "没有漏")}

# chain_extra_events 里 build 用得到的列：它们变了，账本就要重做。说明文字和写入时间不算
EVENT_COLUMNS = ("wallet", "kind", "tx_hash", "block_number", "ts", "log_index", "token_id", "condition_id", "side", "role", "maker",
                 "taker", "token_amount", "usdc_amount", "price", "fee_usdc", "category", "found_by", "api_rows")


def feeds_end(storage: Storage, wallet: str) -> int | None:
    """三个数据流共同的截止时刻（现在减 10 分钟那一刻）。官方的持仓是实时的，统计平时每小时更新一次，比它新的部分不能拿来比。"""
    v = storage.one("SELECT MIN(covered_to) FROM feed_state WHERE wallet = ?", [wallet])
    return None if v is None else int(v)


def tables_mark(storage: Storage, wallet: str) -> str:
    """成交表、活动表和账本现在是什么样（行数和现金合计）。"""
    return ":".join(str(storage.one(sql, [wallet])) for sql in (
        "SELECT COUNT(*) FROM fact_trades WHERE query_wallet = ?", "SELECT COUNT(*) FROM fact_activity WHERE query_wallet = ?",
        "SELECT COUNT(*) FROM ledger_full WHERE wallet = ?",
        "SELECT COALESCE(SUM(cash_delta), 0) FROM ledger_full WHERE wallet = ?"))


def events_mark(storage: Storage, wallet: str) -> str:
    """链上核对写下的、要由 build 入账的结论现在是什么样。每次构建做完时记下它；后来与库里的不同，就是又写下了结论、还没有
    入账。看的是结论本身，不靠写的人去标记，所以在写下之后的任何一刻被打断都认得出来。API_TIME_CHECK 只是判断的说明，不改账本。
    每行取 md5 的 64 位再相加：与存放的先后无关，也不用把几十万条结论（佣金多的钱包）一起放进内存。"""
    row = " || '|' || ".join(f"COALESCE(CAST({c} AS VARCHAR), '')" for c in EVENT_COLUMNS)
    n, total = storage.rows(f"SELECT COUNT(*), SUM(CAST(md5_number(k) % 18446744073709551616 AS HUGEINT)) FROM (SELECT {row} AS k FROM "
                            f"chain_extra_events WHERE kind <> ? AND wallet IN (SELECT UNNEST(?)))",
                            [TIME_CHECK, proxy_wallets(storage, wallet)])[0]
    return f"{n}:{total or 0}"


def fetched_window(storage: Storage, wallet: str) -> tuple[int, int] | None:
    """这个钱包已拉取的范围：从最早开始就返回 None（全历史），否则返回 (起, 止)。"""
    start, end = storage.rows("SELECT MAX(covered_from), MIN(covered_to) FROM feed_state WHERE wallet = ?", [wallet])[0]
    return None if start is None or start <= 1 else (int(start), int(end))


def owe(storage: Storage, wallet: str, what: str, at: list | None = None) -> None:
    """记下现金余额核对欠着什么（见 CASH_OPEN）、从哪个时刻起，同时把状态改成“核对没有做完”。在把链上的结论写进库之前调用：
    之后任何一刻被杀，都不会有哪条命令把这份账当成核对过的。只加重，不减轻：原来欠得更重、范围更大的，照旧；还清由 do_verify 判断。
    at：归不了类的差额在哪几段时间里，[[起, 止], …]；差额处处都有、只能抽样的钱包，下次要单独再看这几处。"""
    state, window = storage.build_state(wallet), fetched_window(storage, wallet)
    if state is None:
        return
    start = window[0] if window else 0
    places = state["cash_open_at"]
    if what == "failed" and state["cash_open"] != "failed":
        places = json.dumps(sorted(map(list, at))) if at else None
    elif what == "failed" and at:                            # 原来说不出在哪里的（1.0.0 的结论没有时刻），也从现在起记下说得出的
        places = json.dumps(sorted(map(list, {*map(tuple, at), *map(tuple, json.loads(places or "[]"))})))
    if state["cash_open"]:
        what = max(what, state["cash_open"], key=CASH_OPEN_RANK.index)
        start = min(start, state["cash_open_from"] or 0)
    storage.save_build_state(wallet, status="checking", cash_open=what, cash_open_from=start, cash_open_at=places)


def findings_since(storage: Storage, wallet: str, when) -> dict[str, int]:
    """when 之后写下的、使账本与链上现金不同的结论（接口重复的行、漏掉的成交和转账、手续费）：{类别: 条数}。"""
    return dict(storage.rows(
        "SELECT category, COUNT(*) FROM chain_extra_events WHERE created_at_utc > ? AND (found_by = 'cash_check' OR kind IN (?, ?)) "
        "AND wallet IN (SELECT UNNEST(?)) GROUP BY 1 ORDER BY 1", [when, DUPLICATE, NOT_ONCHAIN, proxy_wallets(storage, wallet)]))


def latest_user_stats(storage: Storage, wallet: str) -> dict:
    rows = storage.rows("SELECT stats_json FROM api_user_stats WHERE wallet = ? ORDER BY fetched_at_utc DESC LIMIT 1",
                        [wallet])
    return official_stats(json.loads(rows[0][0])) if rows else {}


def official_positions(storage: Storage, wallet: str) -> list[dict]:
    """官方逐代币记录：CLOSED 和 OPEN 都取，按（proxy_wallet、token_id）去重，两边都有时留 OPEN 那一行
    （CLOSED 那一行没有计入剩下的零头）。"""
    return storage.dicts(
        "SELECT * EXCLUDE (rn) FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY proxy_wallet, token_id ORDER BY "
        "CASE WHEN status_query = 'OPEN' THEN 0 ELSE 1 END) AS rn FROM api_positions WHERE wallet = ? AND "
        "status_query IN ('OPEN', 'CLOSED')) WHERE rn = 1", [wallet])


def official_token_pnl(p: dict) -> Decimal:
    """官方一行逐代币记录的净盈亏（扣掉手续费之后）。官方到结算时才把买入手续费记进已实现盈亏，所以还没结算的行
    （status 是 OPEN）的 total_pnl 没有扣；新一代合约的多结果市场（module 是 neg_risk）结算了但还没赎回时也没有扣。
    这两种行要减去 entry_fees_usdc 才能和我方比；CLOSED 的行和其他已结算的行已经扣过，不能再减。"""
    pnl = p.get("total_pnl") or D0
    if (p.get("current_size") or D0) > 0 and (p.get("status") == "OPEN" or p.get("module") == "neg_risk"):
        pnl -= p.get("entry_fees_usdc") or D0
    return pnl


def count_check(storage: Storage, wallet: str, window: tuple[int, int] | None = None,
                dropped: list[dict] | None = None, cash_ok: bool = False) -> dict[str, Any]:
    """dropped：按链上回执剔除的接口行。官方自己的笔数里可能也算了它们：只有现金余额核对证明我方没有漏（cash_ok），才这样解释。"""
    stats = latest_user_stats(storage, wallet)
    atp = stats.get("all_time_pnl") or {}
    official = atp.get("trade_count")
    cutoff = atp.get("timestamp")
    out: dict[str, Any] = {"official_trade_count": official, "official_markets": stats.get("trades"),
                           "official_cutoff_ts": cutoff}
    r = storage.rows("SELECT COUNT(*), COUNT(*) FILTER (WHERE source = 'chain'), "
                     "COUNT(DISTINCT CASE WHEN NOT is_combo THEN condition_id END) FROM fact_trades "
                     "WHERE query_wallet = ?", [wallet])[0]
    out.update(stored_fills=int(r[0]), chain_fills=int(r[1]), api_fills=int(r[0]) - int(r[1]), markets=int(r[2]))
    feeds = {f["feed"]: f for f in storage.dicts("SELECT * FROM feed_state WHERE wallet = ?", [wallet])}
    out["feed_rows"] = {k: {"returned": int(v["rows_returned"] or 0), "stored": int(v["rows_stored"] or 0),
                            "status": v["status"], "covered_from": v["covered_from"], "covered_to": v["covered_to"]}
                        for k, v in feeds.items()}
    n_act = storage.count("api_activity", "wallet = ? AND type = 'TRADE'", [wallet])
    n_all = storage.count("api_trades", "wallet = ? AND variant = 'all'", [wallet])
    out["activity_trade_rows"], out["trades_rows"] = n_act, n_all
    fake = [r for r in dropped or [] if r["type"] == "TRADE"]
    out["feeds_agree"] = n_act - sum(r["in_activity"] for r in fake) == n_all - sum(r["in_trades"] for r in fake)
    out["feeds_complete"] = bool(feeds) and all(v["status"] == "complete" for v in feeds.values())
    if window is not None:
        out["result"] = "window"
        return out
    if official is None:
        out["result"] = "no_official"
        return out
    at_cutoff = int(storage.one("SELECT COUNT(*) FROM fact_trades WHERE query_wallet = ? AND ts <= ?",
                                [wallet, int(cutoff)]) if cutoff else r[0])
    out["stored_fills_at_cutoff"] = at_cutoff
    out["diff_vs_official"] = at_cutoff - int(official)
    out["result"] = "equal" if at_cutoff == int(official) else ("more" if at_cutoff > int(official) else "less")
    lacking = int(official) - at_cutoff
    if 0 < lacking <= sum(1 for r in fake if not cutoff or r["ts"] <= int(cutoff)):
        out["official_may_count_dropped"] = lacking
        if cash_ok:
            out["result"] = "equal"
            out["note"] = (f"官方多出的 {lacking} 笔，多半是把按链上回执剔除的行也算了进去；现金余额与链上一致，就算其中有真的漏掉的，"
                           f"金额合计也不超过现金核对的容差（默认 0.05 USDC）")
    end = feeds_end(storage, wallet)
    out["feeds_end_ts"] = end
    if out["result"] == "less" and cutoff and end is not None and int(cutoff) > end:
        # 官方统计的截止时刻比数据流的截止时刻还晚：多出来的可能就是这几分钟里的成交，不能据此说我方少
        out["result"] = "pending"
        out["note"] = "官方统计截止于数据流的截止时刻之后，笔数暂时无法比较（钱包仍在交易）"
    return out


def share_check(storage: Storage, cfg: Config, wallet: str, window: tuple[int, int] | None = None,
                dropped: list[dict] | None = None) -> dict[str, Any]:
    """dropped：按链上回执剔除的接口行（现金余额核对证明我方没有漏时才给）。官方的 total_size 里可能也算了它们。"""
    tol = dec(cfg.get("pnl.share_check_tolerance", "0.001"))
    fake: dict[str, list[Decimal]] = {}
    for r in dropped or []:
        if r["shares"]:                               # 拆分的行没有代币编号：两个代币各得一份
            for tok in [r["token_id"]] if r["token_id"] else [t[0] for t in storage.rows(
                    "SELECT token_id FROM dim_tokens WHERE condition_id = ?", [r["condition_id"]])]:
                fake.setdefault(tok, []).append(r["shares"])

    def in_dropped(token: str, extra: Decimal) -> bool:
        """官方多出来的份额，是不是正好等于这个代币被剔除的某一行、或某几行的合计。"""
        rows = fake.get(token, [])
        sums = {D0}
        for x in rows:
            sums |= {s + x for s in sums}
            if len(sums) > 4096:                      # 剔除的行太多，逐种组合比不完：只认全部的合计
                sums = {sum(rows, D0)}
                break
        return any(s and abs(extra - s) <= tol for s in sums)
    ours = {r[0]: r for r in storage.rows(
        "SELECT token_id, bought_shares + split_shares, transfer_in_shares + transfer_out_shares, condition_id, slug, "
        "flags FROM pnl_decomposition WHERE wallet = ?", [wallet])}
    last_fill = {r[0]: r[1] for r in storage.rows(
        "SELECT token_id, MAX(ts) FROM fact_trades WHERE query_wallet = ? GROUP BY 1", [wallet])}
    off = official_positions(storage, wallet)
    end = feeds_end(storage, wallet)
    gaps = {r[0] for r in storage.rows("SELECT token_id FROM api_gaps WHERE wallet = ?", [wallet])}
    out: dict[str, Any] = {"tokens_official": len(off), "tokens_ours": len(ours), "compared": 0, "ok": 0,
                           "in_api_gap": 0,
                           "official_smaller": [], "ours_smaller": [], "stale": 0, "with_transfers": [],
                           "skipped_combo": 0, "only_official": [], "tolerance": str(tol)}
    seen = set()
    for p in off:
        tok = p["token_id"]
        seen.add(tok)
        if window is not None:
            fe = p.get("first_entry_at")
            if fe is None or not (window[0] <= int(fe) <= window[1]):
                continue
        # 这一行在数据流截止之后还有变动（钱包仍在交易）：官方这一行已经包含我方还没取的成交，不比
        if end is not None and max(int(p.get("last_event_at") or 0), int(p.get("first_entry_at") or 0)
                                   if ours.get(tok) is None else 0) > end:
            out["stale"] += 1
            continue
        if tok in gaps:
            out["in_api_gap"] += 1
            continue
        mine = ours.get(tok)
        if mine is None:
            if (p.get("total_size") or D0) > tol and not in_dropped(tok, p["total_size"]):
                out["only_official"].append({"token_id": tok, "slug": p.get("slug"),
                                             "official": str(p.get("total_size"))})
            continue
        if p.get("last_event_at") is not None and last_fill.get(tok) and last_fill[tok] > int(p["last_event_at"]):
            out["stale"] += 1          # 成交晚于这一行的 last_event_at：官方这一行还没更新，不比
            continue
        out["compared"] += 1
        diff = (mine[1] or D0) - (p.get("total_size") or D0)
        item = {"token_id": tok, "slug": p.get("slug") or mine[4], "condition_id": p.get("condition_id"),
                "ours": str(mine[1]), "official": str(p.get("total_size")), "diff": str(diff)}
        if (mine[2] or D0) != 0:
            out["with_transfers"].append(item)
        elif abs(diff) <= tol or in_dropped(tok, -diff):
            out["ok"] += 1
        elif diff > 0:
            out["official_smaller"].append(item)      # 官方记录偏小，不是漏数据
        else:
            out["ours_smaller"].append(item)          # 我方买入份额少于官方：缺少买入或拆分
    for tok, mine in ours.items():
        if tok not in seen and "combo" in (mine[5] or ""):
            out["skipped_combo"] += 1
    out["passed"] = not out["ours_smaller"] and not out["only_official"]
    return out


def locate_by_date(storage: Storage, wallet: str, block_time=None) -> dict[str, Any]:
    """用每日累计 trade_count 找出我方笔数开始落后的那一天（first_gap，after_ts 是前一个点的截止时刻）；last_ts 是最后一个点的截止
    时刻。block_time(区块号)->时间：每个点实际只统计到它的 source_block（可能比名义上的 00:00 早将近 1 小时）；不提供时按名义时间比较。"""
    pts = storage.dicts("SELECT ts, source_block, trade_count FROM api_user_pnl WHERE wallet = ? AND "
                        "trade_count IS NOT NULL ORDER BY ts", [wallet])
    first_gap, prev_diff, checked, last_cut = None, 0, 0, 0
    for p in pts:
        cut = p["ts"]
        if block_time is not None and p.get("source_block"):
            try:
                cut = block_time(int(p["source_block"])) or cut
            except Exception:  # noqa: BLE001 - 取不到区块时间就按名义时间
                cut = p["ts"]
        mine = int(storage.one("SELECT COUNT(*) FROM fact_trades WHERE query_wallet = ? AND ts <= ?",
                               [wallet, int(cut)]) or 0)
        diff = mine - int(p["trade_count"])
        checked += 1
        if diff < prev_diff and first_gap is None:
            first_gap = {"point_date": day(p["ts"]), "missing_before": day(p["ts"] - 86400), "cutoff_ts": int(cut),
                         "after_ts": last_cut, "ours": mine, "official": int(p["trade_count"]), "diff": diff}
        prev_diff, last_cut = min(prev_diff, diff), int(cut)
    return {"points": len(pts), "checked": checked, "first_gap": first_gap, "last_ts": last_cut}


def duplicate_problems(storage: Storage, wallet: str, verdicts: dict) -> tuple[int, list[str]]:
    """同一笔交易在接口里有两个出块时刻、还没有用链上回执查清的：一共几笔，和每种情形一句说明。"""
    kinds: Counter = Counter()
    for key in multi_time_txs(storage, wallet):
        v = verdicts.get(key) or {"status": "pending", "note": ""}
        if v["status"] in ("pending", "unresolved"):
            kinds[(v["status"], v["note"] if v["status"] == "pending" else "")] += 1
    head = "{} 笔交易在接口里有两个出块时刻，"
    return sum(kinds.values()), [head.format(n) + (
        "对照链上回执仍判断不了哪几行是真的，一行没有剔除（逐笔的说明在 verify_chain.json）" if status == "unresolved" else
        "还没有用链上回执判断哪一行是真的（" + (f"上一次没有下结论：{why}；再执行一次" if why else "先执行") + " verify-chain）")
        for (status, why), n in kinds.items()]


def nameless_tokens(storage: Storage, wallet: str) -> tuple[int, int]:
    """账本里不知道属于哪个市场的代币（从链上补回、Gamma 和官方持仓里都查不到）：(几个代币, 其中成交几笔)。回执里写明了市场编号、而查不到
    那个市场的，也算：它的周期、结算结果都不知道。"""
    n, fills = storage.rows(
        "SELECT COUNT(DISTINCT token_id), COUNT(*) FILTER (WHERE event_type = 'TRADE_FILL') FROM ledger_full WHERE wallet = ? AND "
        "token_id IS NOT NULL AND (COALESCE(condition_id, '') = '' OR token_id IN (SELECT token_id FROM chain_extra_events WHERE "
        "wallet IN (SELECT UNNEST(?)) AND token_id IS NOT NULL EXCEPT SELECT token_id FROM dim_tokens EXCEPT SELECT token_id FROM "
        "api_positions WHERE wallet = ? EXCEPT SELECT token_id FROM api_trades WHERE wallet = ?))",
        [wallet, proxy_wallets(storage, wallet), wallet, wallet])[0]
    return int(n), int(fills)


def settle_count(cnt: dict[str, Any], cash: dict | None) -> tuple[str, str, str | None]:
    """笔数自己说明不了有没有漏（见 UNSETTLED）：只有现金余额核对说得清，通过了才算完整。返回 (status, 状态文字, 要列出的问题)。
    “先执行 verify-chain”只对还没核对过的说：核对过了、用不上的，再执行多少次都一样。"""
    what, done = cnt["result"], (cash or {}).get("status") or "not_run"
    passed, short, claim = UNSETTLED[what]
    if done in CASH_OK:
        return passed, STATUS_TEXT[passed], None
    head, way = "成交" + short, "要另外确认，可以用 chain-recover 凭链上日志重建一遍"
    if what == "pending":
        head = (f"官方统计（截止 {iso(cnt['official_cutoff_ts'])} UTC）比数据流（截止 {iso(cnt['feeds_end_ts'])} UTC）新，多出 "
                f"{-cnt['diff_vs_official']} 笔，分不清是刚成交的还是接口漏掉的")
        way = "过一会儿重新执行 fetch 和 build，数据流越过官方统计的截止时刻，笔数就能比了"
    elif what == "no_official":
        head = f"{short}，笔数没有比过"
    if done == "not_run":
        return ("pending_cash_check", f"{short}，要等现金余额核对通过才能确认（先执行 verify-chain）",
                f"{head}：现金余额核对通过之前不能确认{claim}" + ("" if what == "more" else "，先执行 verify-chain")
                + (f"；或者{way}" if what == "pending" else ""))
    if what == "more" and done in ("failed", "unavailable") or what != "more" and done in ("failed", "api_gap"):
        return "incomplete", STATUS_TEXT["incomplete"], f"{head}，且现金余额核对没有通过"
    if done == "unavailable":
        return "incomplete", STATUS_TEXT["incomplete"], f"{head}，且现金余额核对没有做成（{(cash or {}).get('note') or '节点查不到'}）"
    return ("pending_cash_check", f"{short}，现金余额核对已经做过（结果 {done}），不能确认{claim}",
            f"{head}：现金余额核对已经做过，结果是 {done}，不能确认{claim}，再核对一次也一样；{way}")


def integrity(storage: Storage, cfg: Config, wallet: str, window: tuple[int, int] | None = None, pairing: dict | None = None,
              cash: dict | None = None, block_time=None, cash_fresh: bool = True, cash_open: str | None = None,
              cash_open_from: int | None = None) -> dict[str, Any]:
    """汇总完整性结论。status：complete / official_undercount / incomplete / window / no_official / api_gap / pending_cash_check。
    cash_fresh=False：现金余额核对做过之后又拉取过数据。账本没有变，它的结论对账本仍然有效；但笔数说明不了有没有漏的时候要靠它
    说明“没有漏”，那次核对说明不了后来的这一段。
    cash_open：以前的核对还欠着什么（见 CASH_OPEN），cash_open_from 是从哪个时刻起的账。补回漏掉的成交之后，笔数就与官方相等了，
    光看笔数会以为什么都齐了。欠着时不看 cash 是不是“通过”：文件可能还是上一次的，还清由 do_verify 判断。只有一种例外：欠的是更早
    开始的账，而这个时间窗口自己核对通过了，窗口里的数可以用，同时写明以前的还欠着。"""
    verdicts = api_verdicts(storage, wallet)
    dropped, cash_ok = dropped_rows(verdicts), (cash or {}).get("status") in CASH_OK
    cnt = count_check(storage, wallet, window, dropped, cash_ok)
    if (cash_ok or (cash or {}).get("status") == "api_gap") and not cash_fresh and cnt["result"] in UNSETTLED:
        cash = {"status": "not_run", "note": "上一次现金余额核对是在这次拉取之前做的，说明不了后来的成交有没有漏"}
    shr = share_check(storage, cfg, wallet, window, dropped if cash_ok else None)
    out: dict[str, Any] = {"wallet": wallet, "window": list(window) if window else None, "counts": cnt,
                           "shares": shr, "pairing": pairing or {}, "cash_check": cash or {"status": "not_run"}}
    out["unclear_double_listings"], unclear = duplicate_problems(storage, wallet, verdicts)
    problems: list[str] = list(unclear)
    if dropped:
        n = sum(1 for r in dropped if r["kind"] == DUPLICATE)
        out["duplicates"] = {"dropped_rows": n, "not_onchain_rows": len(dropped) - n}
    unpaired = int((pairing or {}).get("unpaired_activity") or 0) + int((pairing or {}).get("unpaired_trades") or 0)
    if unpaired:
        problems.append(f"两个成交接口有 {unpaired} 笔配不上")
    if not cnt.get("feeds_complete"):
        problems.append("有数据流没有拉取完成")
    if shr["ours_smaller"]:
        problems.append(f"{len(shr['ours_smaller'])} 个代币的买入份额少于官方（缺少买入或拆分）")
    if shr["only_official"]:
        problems.append(f"{len(shr['only_official'])} 个官方有记录的代币在我方没有成交")
    gaps = storage.count("api_gaps", "wallet = ?", [wallet])
    out["api_gaps"] = gaps
    cash_status = (cash or {}).get("status")
    n_unknown_fee = storage.count("fact_trades", "query_wallet = ? AND fee_basis = 'unknown'", [wallet])
    out["fee_unknown_fills"] = n_unknown_fee
    again = "先执行" if cash_status in (None, "not_run") else "再执行一次"
    if n_unknown_fee:
        # 旧合约上其他类别的吃单卖出：手续费两个接口都不显示，要以链上回执为准；没确定之前盈亏会偏高
        problems.append(f"{n_unknown_fee} 笔成交的手续费还没有用链上回执确定（{again} verify-chain）")
    n_conv = storage.count("anomalies_full", "wallet = ? AND kind = 'conversion_unresolved'", [wallet])
    if n_conv:
        problems.append(f"{n_conv} 笔转换（CONVERSION）还没有用链上回执入账（{again} verify-chain）")
    text = None                                  # 状态文字：不写就用 STATUS_TEXT 里的
    if window is not None:
        status = "incomplete" if problems else "window"
    elif cnt["result"] == "no_official" and not cnt["stored_fills"] and not cnt["official_markets"]:
        status = "incomplete" if problems else "no_official"        # 从没交易过的账户：没有什么要比的
    elif cnt["result"] == "less":
        problems.append(f"成交笔数比官方少 {-cnt['diff_vs_official']} 笔" + (
            "（官方可能算进了按链上回执剔除的行；" + ("先执行 verify-chain，现金余额核对通过才能确认）" if cash_status in (None, "not_run")
                                       else f"现金余额核对的结果是 {cash_status}，确认不了）")
            if cnt.get("official_may_count_dropped") else ""))
        out["locate"] = locate_by_date(storage, wallet, block_time)
        status = "incomplete"
    elif cnt["result"] in ("pending", "no_official"):
        others = bool(problems)
        status, text, why = settle_count(cnt, cash)
        problems += [why] if why and cnt.get("feeds_complete") else []       # 还没拉完的，先拉完再说，不提核对
        if others:
            status, text = "incomplete", None
    elif problems:
        status = "incomplete"
    elif cnt["result"] == "more":
        # 多于官方：没有哪个代币是官方比我方大，并且现金余额核对是 passed 或 explained，才记为“官方少计”
        status, text, why = settle_count(cnt, cash)
        problems += [why] if why else []
    else:
        status = "complete"
    # 全历史的“通过”说明不了窗口：那之后又查出过说不清的，可能就在窗口里
    checked_here = bool(window) and ((cash or {}).get("window") or [None])[0] == window[0]
    earlier = bool(cash_open and window and (cash_open_from or 0) < window[0] and cash_status in CASH_SETTLED and checked_here)
    out["cash_open"] = None if earlier else cash_open
    if cash_status == "failed":
        problems.append("现金余额核对有无法归类的差额")
        status, text = "incomplete", None
    elif out["cash_open"]:
        alone = (cash or {}).get("note") == MANY_WALLETS
        problems.append(f"{CASH_OPEN[cash_open]}：" + (f"{MANY_WALLETS}，再执行也一样，要人工看" if alone else f"{again} verify-chain"))
        if status in ("complete", "official_undercount", "no_official", "window"):
            status, text = ("incomplete", None) if cash_open == "failed" else ("pending_cash_check", "链上核对补回了数据，还没有核对完")
    elif earlier:
        since = f"从 {iso(cash_open_from)} UTC 起的数据" if cash_open_from else "全部历史"
        problems.append(f"以前拉取{since}时，{CASH_OPEN[cash_open]}。这次只核对了时间窗口之内，说明不了那笔账：要用更早的数据，先执行 "
                        f"fetch --since {day(cash_open_from) if cash_open_from else 'all'} --force，再执行 build 和 verify-chain")
    if gaps and not unpaired and not unclear and cash_status in ("api_gap", *CASH_OK) and \
            status in ("incomplete", "complete", "official_undercount", "no_official") and not n_unknown_fee and not n_conv and \
            not shr["ours_smaller"] and not shr["only_official"] and cnt.get("feeds_complete") and not out["cash_open"]:
        status, text = "api_gap", None          # 缺的部分已全部定位到市场：照常计算和对账，但所有输出都写明缺了什么
    sampled = (cash or {}).get("only_sampled")
    if sampled and status in ("complete", "window") and (checked_here if window else (cnt["official_cutoff_ts"] or 0) < sampled[1]):
        # 官方笔数管不到的这一段，差额（多半是第三方应用的佣金）多到没有逐处看完：漏没漏说不准，要写明
        problems.append(f"{iso(sampled[0])} 至 {iso(sampled[1])}（UTC）没有官方笔数可比，差额又多到看不完，只抽样核对过：接口漏掉的成交不一定抽得到"
                        + ("" if window else "。过一会儿重新执行 fetch 和 build，官方统计越过这一段，笔数就能比了"))
        text = STATUS_TEXT[status] + ("（有没有漏只抽样核对过）" if window else "（官方统计截止之后只抽样核对过）")
    out["unnamed_tokens"], out["unnamed_fills"] = nameless_tokens(storage, wallet)
    if out["unnamed_tokens"]:                    # 一笔不少，但不能说“完整”：总的盈亏里缺它们手里份额的价值，按市场、按周期的都可能缺
        problems.append(f"从链上补回的 {out['unnamed_tokens']} 个代币查不到是哪个市场，它们的盈亏归不到市场和周期，手里还有的没有计价"
                        f"（重新执行 pm-data build 会再问一次）")
        if status in ("complete", "official_undercount", "no_official"):
            text = "成交齐全，但有代币不知道是哪个市场"
    out["status"], out["status_text"], out["problems"] = status, text or STATUS_TEXT[status], problems
    out["complete"] = status in ("complete", "official_undercount", "window", "no_official")
    return out


def integrity_markdown(rep: dict[str, Any], manifest_hint: str = "") -> str:
    c, s, cash = rep["counts"], rep["shares"], rep.get("cash_check") or {}
    cov = c.get("feed_rows", {})
    lines = [f"# 数据完整性报告", "", f"- 钱包：`{rep['wallet']}`",
             f"- 结论：**{rep['status_text']}**" + ("（" + "；".join(rep["problems"]) + "）" if rep["problems"] else ""),
             f"- 范围：{'仅时间窗口 ' + iso(rep['window'][0]) + ' 至 ' + iso(rep['window'][1]) + '（UTC）' if rep['window'] else '全部历史'}",
             "", "## 覆盖起止与行数", "", "| 数据流 | 状态 | 覆盖起（UTC） | 覆盖止（UTC） | 接口返回行数 | 入库行数 |", "|---|---|---|---|---|---|"]
    for name, v in sorted(cov.items()):
        start = "最早" if (v["covered_from"] or 0) <= 1 else iso(v["covered_from"])
        lines.append(f"| {name} | {v['status']} | {start} | {iso(v['covered_to'])} | {v['returned']:,} | {v['stored']:,} |")
    lines += ["", "## 笔数", "",
              f"- 入库成交 {c['stored_fills']:,} 笔（接口 {c['api_fills']:,} + 链上补回 {c['chain_fills']:,}），市场 {c['markets']:,} 个",
              f"- activity 的 TRADE 行 {c['activity_trade_rows']:,}，trades 行 {c['trades_rows']:,}，两个接口"
              f"{'一致' if c['feeds_agree'] else '**不一致**'}"]
    if c.get("official_trade_count") is not None:
        lines.append(f"- 官方笔数 {int(c['official_trade_count']):,}（统计截止 {iso(c.get('official_cutoff_ts'))} UTC），"
                     f"官方市场数 {c.get('official_markets')}；截止时刻我方 {c.get('stored_fills_at_cutoff', c['stored_fills']):,} 笔，"
                     f"差 {c.get('diff_vs_official', 0):+d}"
                     + ("（官方统计比数据流新，这个差说明不了有没有漏，以现金余额核对为准）" if c.get("result") == "pending" else
                        f"（{c['note']}）" if c.get("official_may_count_dropped") and c.get("note") else ""))
    if rep.get("locate", {}).get("first_gap"):
        g = rep["locate"]["first_gap"]
        lines.append(f"- 缺口定位：{g['point_date']} 的累计笔数开始落后（我方 {g['ours']:,}，官方 {g['official']:,}），缺的成交在 {g['missing_before']}")
    lines += ["", "## 份额核对（买入 + 拆分 对 官方 total_size）", "",
              f"- 比较 {s['compared']:,} 个代币，容差 {s['tolerance']}：一致 {s['ok']:,}；官方偏小 {len(s['official_smaller'])}；"
              f"我方偏小 {len(s['ours_smaller'])}；官方有而我方没有 {len(s['only_official'])}；"
              f"有转入或转换（单独列出）{len(s['with_transfers'])}；官方行未更新而跳过 {s['stale']}"]
    for label, key in (("我方偏小（缺少买入或拆分）", "ours_smaller"), ("官方偏小（不是漏数据）", "official_smaller"),
                       ("官方有而我方没有", "only_official")):
        if s[key]:
            lines += ["", f"{label}：", "", "| 市场 | 代币 | 我方 | 官方 | 差 |", "|---|---|---|---|---|"]
            for it in s[key][:30]:
                lines.append(f"| {it.get('slug') or ''} | {it['token_id'][:12]}… | {it.get('ours', '')} | {it['official']} | {it.get('diff', '')} |")
    lines += ["", "## 现金余额核对", "", f"- 结果：`{cash.get('status', 'not_run')}`"]
    if cash.get("points") is not None:
        lines.append(f"- 核对了 {cash.get('points')} 个时间点，最大差额 {cash.get('max_abs_diff', '0')} USDC，节点请求 {cash.get('rpc_requests', 0)} 次")
    for f in cash.get("findings") or []:
        lines.append(f"  - {f.get('category')}：{f.get('amount')} USDC，{iso(f.get('ts'))} UTC，交易 `{f.get('tx_hash')}`，{f.get('note', '')}")
    lines += ["", "## 缺口、重复与异常", ""]
    dup = rep.get("duplicates") or {}
    if dup.get("dropped_rows"):
        lines.append(f"- 接口重复行：剔除 {dup['dropped_rows']} 行（同一笔交易按两个出块时刻各列了一次，链上只有一次；同一笔成交在"
                     f"两个成交接口里各多出的一行算一行，逐行的说明在 anomalies_full.csv 的 api_duplicate）")
    if dup.get("not_onchain_rows"):
        lines.append(f"- 链上不存在的交易：剔除 {dup['not_onchain_rows']} 行（所有节点都说没有这笔交易，转账日志里也没有，现金余额的差额又正好等于它；"
                     f"逐行的说明在 anomalies_full.csv 的 api_not_onchain）")
    for a in rep.get("anomaly_counts") or []:
        lines.append(f"- {a[0]}（{a[1]}）：{a[2]} 条")
    if not rep.get("anomaly_counts"):
        lines.append("- 没有异常记录")
    if rep.get("window"):
        lines += ["", "仅时间窗口：窗口之前买入、窗口内卖出或赎回的代币记为 position_opened_before_window（级别 info）。"
                      "这是预期现象，不是数据缺口；全部历史的运行里同样的情况仍然记为 negative_position（级别 error）。"]
    if manifest_hint:
        lines += ["", f"运行清单：{manifest_hint}"]
    return "\n".join(lines) + "\n"

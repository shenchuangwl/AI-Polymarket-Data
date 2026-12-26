"""钱包筛选（pm-data screen）的回归测试：重复、缺失或互相矛盾的数据不拿来下结论。SYNTHETIC TEST FIXTURE（钱包、市场和金额都是编造的）。"""
from __future__ import annotations

import json
import math
from decimal import Decimal as D
from types import SimpleNamespace

import httpx
import pytest

from pm_data.config import load_config
from pm_data.http import HttpError
from pm_data.screening import could_qualify, missing_fills, write_outputs
from tests.fixtures.fakeapi import NOW, FakeExchange, FakeRouter
from tests.test_screening import BASE, DAY, calls, profiles, tf_wallet, unknown_fee_fill
from tests.test_screening_r3 import WINDOW_START, big_wallet, fail_wallets, head_of, state_of
from tests.test_screening_review import OfficialCurve, interrupt_on, partial_lines, pm, section, three_wallets  # noqa: F401


# ============================================================================ 近 30 天口径：同一笔交易有两个出块时刻
TWICE_AT = BASE + 3 * DAY + 7200
JUDGED = ("status", "reason_codes", "recent_tier", "risk_level", "risk_flags", "integrity_status", "fills_in_window",
          "sells_in_window", "active_days", "markets_in_window", "closings", "net_profit_realized_usdc", "win_rate",
          "win_rate_by_market_full", "max_drawdown_pct", "max_drawdown_usdc", "profit_factor", "concentration", "daily_trades",
          "return_rate", "capital_efficiency", "window_gap_markets")


def listed_twice(pnls: list, side: int | None, tf: str = "5m", at: int = TWICE_AT) -> tuple[FakeExchange, str]:
    """一个超大钱包，窗口里另有一个市场两侧各买 9,000 份（0.5），赢的一侧赎回：这个市场的真实盈亏正好是 0。
    side：哪一侧的买入被接口按两个时刻各列了一次（0 赢的一侧，1 输的一侧，None 没有），链上只有一次。返回 (假交易所, 那笔交易)。"""
    ex = big_wallet(pnls)
    m = ex.market(50, f"btc-updown-{tf}-{at}")
    txs = [ex.trade(at + 10 + 2 * i, m, i, "BUY", 9000, "0.5") for i in (0, 1)]
    ex.redeem(at + 400, m, 0, 9000, 9000)
    if side is not None:
        ex.relist(txs[side], at + 14)
    return ex, txs[side or 0]


def receipts_asked(ex: FakeExchange) -> set[str]:
    return {params[0] for method, params in ex.rpc_calls if method == "eth_getTransactionReceipt"}


@pytest.mark.parametrize("pnls, side, status, tier, profit", [
    ([300] * 10, 0, "rejected", None, 3000),                          # 多算 4,500 就成了 7,500，过了折算门槛 4,109.59
    ([4800] * 10, 0, "selected", "prorated_threshold", 48000),        # 多算就成了 52,500，进了不折算的一档
    ([600] * 10, 1, "selected", "prorated_threshold", 6000)])         # 输的一侧：少算 4,500，合格的被当成盈利不够
def test_a_fill_listed_at_two_block_times_is_settled_by_receipt_before_the_recent_verdict(  # noqa: F811
        pm, pnls, side, status, tier, profit):
    """一笔交易只会在一个区块里。接口把它按两个时刻各列一次时，近 30 天口径原来两行都算，判定可能整个反过来；全历史口径早就会先核对。"""
    plain, _ = listed_twice(pnls, None)
    want = pm(plain, [plain.wallet], "--preset", "crypto5m").results[plain.wallet]
    ex, tx = listed_twice(pnls, side)
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert (r["status"], r.get("recent_tier")) == (status, tier), (r["net_profit_realized_usdc"], r["reason_codes"])
    assert D(r["net_profit_realized_usdc"]) == D(profit) and r["integrity_status"] == "window"
    assert {k: r.get(k) for k in JUDGED} == {k: want.get(k) for k in JUDGED}      # 与接口没有多列一遍时完全一样
    assert receipts_asked(ex) == {tx}                                             # 只问了这一笔的回执
    assert "两个出块时刻" in r["reason_detail"] and "剔除" in r["reason_detail"]


def fits_no_receipt() -> tuple[FakeExchange, str]:
    """一笔交易的两个时刻各有一笔独有的成交，另一笔两边都有：留哪个时刻都少一笔，全留又多一笔，都凑不出回执。"""
    ex, _ = listed_twice([300] * 10, None)
    at = TWICE_AT + 610
    m = ex.market(51, f"btc-updown-5m-{TWICE_AT + 600}")
    tx = ex.trade(at, m, 0, "BUY", 10, "0.5")
    ex.trade(at, m, 0, "BUY", 20, "0.51", tx=tx)
    ex.relist(tx, at + 2)
    ex.trade(at + 2, m, 0, "BUY", 7, "0.52", tx=tx)
    for rows in (ex.activity, ex.trades):
        rows.remove(next(r for r in rows if r["transaction_hash"] == tx and r["timestamp"] == at + 2 and r["size"] == 10.0))
    return ex, tx


@pytest.mark.parametrize("why, said", [("节点都取不到回执", "取不到回执"), ("没有配置节点", "没有配置节点"),
                                       ("哪一种取法都凑不出回执", "没有一种取法与链上回执一致")])
def test_a_double_listing_that_cannot_be_settled_sends_the_wallet_to_review(pm, why, said):      # noqa: F811
    """判断不了哪一行是多出来的：盈利是 3,000 还是 7,500 说不准，不下结论，写明是哪一种问题、怎样重做。"""
    ex, tx = fits_no_receipt() if why == "哪一种取法都凑不出回执" else listed_twice([300] * 10, 0)
    if why == "节点都取不到回执":
        ex.receipt_fail = {tx}
    res = pm(ex, [ex.wallet], "--preset", "crypto5m",
             overrides="chain: {rpc_urls: [], history_call_urls: []}\n" if why == "没有配置节点" else "")
    r = res.results[ex.wallet]
    assert res.code == 0 and r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"], r
    assert r["integrity_status"] == "incomplete" and r.get("recent_tier") is None and r.get("risk_level") is None
    detail = r["reason_detail"]
    assert "1 笔 5m 市场的交易在接口里有两个出块时刻" in detail and said in detail, detail
    assert "verify-chain" not in detail                             # 明细已经清掉了，不能叫人去执行 verify-chain
    assert ("--redo-review" in detail) is (why != "哪一种取法都凑不出回执")


def test_a_wallet_left_undecided_because_of_a_double_listing_can_be_redone_later(pm):       # noqa: F811
    """说明里写的重做办法真的管用：节点恢复之后续跑，点名重算待人工的，就按回执判定。"""
    ex, tx = listed_twice([600] * 10, 1)
    ex.receipt_fail = {tx}
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    assert res.results[ex.wallet]["status"] == "needs_review"
    ex.receipt_fail = set()
    again = pm(ex, [], "--resume", res.out_dir.name, "--redo-review", data=res.data)
    r = again.results[ex.wallet]
    assert again.code == 0 and r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == D(6000), r


@pytest.mark.parametrize("tf, at", [("15m", TWICE_AT), ("5m", (WINDOW_START - 7200) // 300 * 300)])
def test_a_double_listing_in_a_market_that_is_not_counted_does_not_hold_up_the_verdict(pm, tf, at):  # noqa: F811
    """分不清的那一笔在 15 分钟市场里，或者在窗口起点之前的回合里（只是预热期带出来的）：不计入统计，哪一行是真的都不影响结论，
    不占用人工。"""
    ex, tx = listed_twice([600] * 10, 0, tf, at)
    ex.receipt_fail = {tx}
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert receipts_asked(ex) == {tx} and r["warmup_markets_excluded"] == int(tf == "5m")
    assert r["status"] == "selected" and D(r["net_profit_realized_usdc"]) == D(6000) and not r.get("reason_detail"), r


def test_a_wallet_without_double_listings_asks_no_node(pm):                                  # noqa: F811
    ex, _ = listed_twice([600] * 10, None)
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "selected" and ex.rpc_calls == [] and not r.get("reason_detail") and r["risk_notes"] == []


# ============================================================================ v2、v1：数据不完整、又差一点达标
def old_style_wallet(shown: int, hidden: int = 0, claimed: int | None = None, per_day: int = 3, wins=lambda i: i % 5,
                     byte: int = 0xa1) -> FakeExchange:
    """v2、v1 看的钱包：每个市场买一笔、卖一笔（100 份，0.5 买，赢的 0.8 卖、输的 0.4 卖），每天 per_day 个市场。前 shown 个市场接口
    里都有，后 hidden 个只在链上有。claimed：官方统计说一共几笔成交（默认就是真实的笔数）。官方统计的截止时刻早于数据流的截止时刻。"""
    ex = FakeExchange("0x" + f"{byte:02x}" * 20, tx_base=byte * 10 ** 6)
    ex.deposit(NOW - 200 * DAY + 100, 1_000_000)
    base = (NOW - 50 * DAY) // DAY * DAY
    for i in range(shown + hidden):
        t, m = base + (i // per_day) * DAY + (i % per_day) * 3600, ex.market(1001 + i, f"some-event-{i}")
        ex.trade(t + 10, m, 0, "BUY", 100, "0.5", in_api=i < shown)
        ex.trade(t + 600, m, 0, "SELL", 100, "0.8" if wins(i) else "0.4", in_api=i < shown)
    ex.stats_trade_count = 2 * (shown + hidden) if claimed is None else claimed
    real = ex.user_stats

    def stats() -> dict:
        st = real()
        st["all_time_pnl"].update(timestamp=NOW - 7200, source_block=ex.block(NOW - 7200))
        return st
    ex.user_stats = stats
    return ex


def screened(pm, ex: FakeExchange, preset: str, conf: str = "", code: int = 0) -> dict:      # noqa: F811
    """只筛这一个钱包的结果。code：退出码（没有得到判定、原因是官方数据用不了时是 3）。"""
    res = pm(ex, [ex.wallet], "--preset", preset, overrides=conf)
    assert res.code == code, res.err
    return res.results[ex.wallet]


@pytest.mark.parametrize("preset, shown, hidden, fills, per_day", [
    ("v2", 75, 30, 210, 3),               # 接口只有 150 笔、75 笔卖出（要 200 或 80）：补上链上的 60 笔就够
    ("v1", 19, 1, 40, 1)])                # 接口里只有 19 个活跃天（要 20 个）：补上那一天就够
def test_an_incomplete_v2_or_v1_wallet_just_short_of_the_lines_is_checked_on_chain_first(     # noqa: F811
        pm, preset, shown, hidden, fills, per_day):
    """缺的补回来就达标。原来直接判不合格，还写“无论如何都不达标”；短周期预设早就会先做链上核对。"""
    whole = screened(pm, old_style_wallet(shown + hidden, per_day=per_day), preset)
    r = screened(pm, old_style_wallet(shown, hidden, per_day=per_day), preset)
    assert whole["status"] == "selected" and r["status"] == "selected" and r["reason_codes"] == [], r
    assert r["chain_check"] == "done" and r["integrity_status"] == "complete" and r["fills_in_window"] == fills
    same = ("net_profit_realized_usdc", "win_rate", "active_days", "sells_in_window", "max_drawdown_usdc")
    assert {k: r[k] for k in same} == {k: whole[k] for k in same}


def test_a_v2_win_rate_on_incomplete_data_is_not_final(pm):                                  # noqa: F811
    """笔数够，胜率 54%（要 55%），缺的 3 个市场都是赢的：补齐之后 55.3%。缺了成交，盈利、胜率、回撤都说不准，要先核对。"""
    ex = old_style_wallet(100, 3, per_day=4, wins=lambda i: i < 54 or i >= 100)
    r = screened(pm, ex, "v2")
    assert r["status"] == "selected" and r["chain_check"] == "done" and round(r["win_rate"], 4) == round(57 / 103, 4), r


@pytest.mark.parametrize("preset, shown, claimed, per_day, code, said", [
    ("v2", 75, 210, 3, "too_few_trades", ("成交 150 笔", "200", "卖出 75 笔", "80", "官方一共 210 笔")),
    ("v1", 19, 39, 1, "too_few_active_days", ("活跃天数 19", "20", "官方一共 39 笔"))])
def test_a_v2_or_v1_wallet_still_incomplete_after_the_check_needs_review(                    # noqa: F811
        pm, preset, shown, claimed, per_day, code, said):
    """官方说还有别的成交，链上也找不到：下不了结论，转人工，写明两边的数，不说“无论如何都不达标”。"""
    r = screened(pm, old_style_wallet(shown, claimed=claimed, per_day=per_day), preset)
    assert r["status"] == "needs_review" and r["reason_codes"] == [code, "data_incomplete"], r
    assert r["chain_check"] == "done" and r["integrity_status"] == "incomplete"
    detail = r["reason_detail"]
    assert "无论如何" not in detail and "可能达标" in detail and all(x in detail for x in said), detail


def test_a_v2_wallet_whose_node_is_down_is_left_for_the_next_resume(pm):                     # noqa: F811
    ex = old_style_wallet(75, 30)
    ex.rpc_fail_hosts = {"polygon.drpc.org", "polygon-bor-rpc.publicnode.com"}
    r = screened(pm, ex, "v2")
    assert r["status"] == "needs_review" and r["reason_codes"] == ["too_few_trades", "chain_check_unavailable"], r
    assert "无论如何" not in r["reason_detail"]


@pytest.mark.parametrize("preset, shown, claimed, per_day, conf, code", [
    ("v2", 75, 210, 3, "screen: {presets: {v2: {min_trades: 710, min_sells: 200}}}\n", "too_few_trades"),
    ("v1", 20, 41, 2, "", "too_few_active_days")])
def test_a_wallet_that_cannot_reach_the_lines_whatever_is_missing_is_rejected_at_once(        # noqa: F811
        pm, preset, shown, claimed, per_day, conf, code):
    """v2：缺 60 笔、门槛还差 500 笔。v1：官方说 41 笔，按它少记 15% 算也只有 49 笔，我方有 40 笔，10 个活跃天最多补到 19 天（要 20 天）。
    怎么补都不达标，这时才直接淘汰，不做链上核对，说明里写明差多少。"""
    ex = old_style_wallet(shown, claimed=claimed, per_day=per_day)
    r = screened(pm, ex, preset, conf)
    assert r["status"] == "rejected" and code in r["reason_codes"] and r["reason_codes"][-1] == "data_incomplete", r
    assert r["chain_check"] == "skipped_not_qualified" and "无论如何都不达标" in r["reason_detail"]
    assert f"成交 {2 * shown} 笔" in r["reason_detail"], r["reason_detail"]
    assert not {"eth_call", "eth_getLogs"} & {m for m, _ in ex.rpc_calls}


def test_unknown_fees_alone_never_rescue_a_v2_wallet(pm):                                    # noqa: F811
    """只有手续费还没确定：它只会让盈利更少、胜率更低，胜率已经不够的怎么补都不达标，不用做链上核对。"""
    ex = old_style_wallet(105, wins=lambda i: i % 2)
    unknown_fee_fill(ex)
    ex.stats_trade_count = 212
    r = screened(pm, ex, "v2")
    assert r["status"] == "rejected" and r["reason_codes"] == ["win_rate_below_min", "data_incomplete"], r
    assert r["chain_check"] == "skipped_not_qualified" and "手续费" in r["reason_detail"]


@pytest.mark.parametrize("preset, conf, codes", [
    ("v2", "screen: {presets: {v2: {min_win_rate: 0.9}}}\n", ["win_rate_below_min"]),
    ("v1", "screen: {presets: {v1: {min_active_days: 60}}}\n", ["too_few_active_days"])])
def test_complete_v2_and_v1_data_is_judged_as_before(pm, preset, conf, codes):              # noqa: F811
    """数据完整的：原因只有没达到的那一条，不做链上核对，也不多写说明。"""
    ex = old_style_wallet(105)
    r = screened(pm, ex, preset, conf)
    assert (r["status"], r["reason_codes"], r["chain_check"]) == ("rejected", codes, "") and "reason_detail" not in r, r
    assert not {"eth_call", "eth_getLogs"} & {m for m, _ in ex.rpc_calls}


def lack(n: int = 0, *more: str, fees: int = 0, unpaired: int = 0, cash: str = "not_run", short: bool = False) -> dict:
    """完整性报告里判定要用的几项。官方说 50 笔，按它最多少记 15% 算，实际最多 59 笔；我方有 59 − n 笔，所以最多还缺 n 笔（n = 0：两边都是
    50 笔，没有漏的迹象）。short：有代币的买入份额少于官方。unpaired 笔配不上、fees 笔手续费没确定，more 是别的问题的原文。"""
    diff = 9 - n if n else 0
    others = ["份额少于官方"] * short + ["配不上"] * bool(unpaired) + ["手续费没确定"] * bool(fees) + list(more)
    count = ["比官方少"] * (diff < 0) + ["比官方多，要等现金余额核对"] * (diff > 0 and not others)
    return {"counts": {"official_trade_count": 50, "diff_vs_official": diff, "feeds_complete": True,
                       "result": "less" if diff < 0 else "more" if diff else "equal"},
            "shares": {"ours_smaller": [{}] * short, "only_official": []}, "pairing": {"unpaired_trades": unpaired},
            "fee_unknown_fills": fees, "problems": others + count, "cash_check": {"status": cash}}


@pytest.mark.parametrize("fills, sells, integ, ok", [
    (150, 75, lack(50), True), (150, 60, lack(49), True), (150, 30, lack(49), False),            # 199 笔、79 笔卖出：两条都差一笔
    (150, 20, lack(50), True), (150, 20, lack(49), False),                                       # 卖出很少的钱包，只靠笔数够
    (150, 75, lack(5), True), (150, 75, lack(4), False), (150, 75, lack(2, unpaired=3), True),
    (150, 75, lack(0, "转换没有入账"), False),                                                    # 缺的不是成交：笔数不会多出来
    (150, 75, lack(0, short=True), True), (150, 70, lack(0, short=True), False),                 # 笔数一样、份额却少：最多还缺 9 笔
    (150, 75, lack(0, "现金余额核对有无法归类的差额", cash="failed"), True),                          # 有差额说不清：可能还有漏的
    (150, 75, lack(5, "转换没有入账", cash="passed"), False),                                      # 现金余额对得上、笔数也不比官方少：没有漏
    (300, 200, lack(1), True), (300, 200, lack(0, "转换没有入账"), True), (300, 200, lack(0, fees=9), False),
    (300, 200, lack(1, fees=9), True)])                                          # 只差手续费：胜率只会更低
def test_which_incomplete_v2_wallets_could_still_qualify(cfg, fills, sells, integ, ok):
    out = {"fills_in_window": fills, "sells_in_window": sells, "net_profit_realized_usdc": D(5000), "win_rate": 0.5,
           "max_drawdown_pct": 0.5, "active_days": 5, "markets_in_window": 9}
    assert could_qualify(cfg.get("screen.presets.v2"), out, {"window_profit": D(5000)}, integ, "v2") is ok


def test_unknown_fees_can_change_a_drawdown_either_way(cfg):
    """手续费补上之后回撤额只会更大，但峰值会变小：落到 1,000 以下的阶段不算百分比，那一次回撤就不作数了。所以只差回撤一条的先核对。"""
    out = {"fills_in_window": 300, "sells_in_window": 200, "net_profit_realized_usdc": D(5000), "win_rate": 0.9,
           "max_drawdown_pct": 0.5, "active_days": 5, "markets_in_window": 9}
    preset, q = cfg.get("screen.presets.v2"), {"window_profit": D(5000)}
    assert could_qualify(preset, out, q, lack(0, fees=9), "v2")
    assert not could_qualify(preset, {**out, "win_rate": 0.5}, q, lack(0, fees=9), "v2")


@pytest.mark.parametrize("fills, days, markets, integ, ok", [
    (20, 25, 15, lack(10), True), (19, 25, 15, lack(10), False), (40, 10, 15, lack(10), True), (40, 9, 15, lack(10), False),
    (40, 25, 2, lack(10), True), (40, 25, 1, lack(10), False), (40, 25, 1, lack(10, "转换没有入账"), True),
    (40, 25, 1, lack(0, fees=3), False)])
def test_which_incomplete_v1_wallets_could_still_qualify(cfg, fills, days, markets, integ, ok):
    out = {"fills_in_window": fills, "sells_in_window": 9, "net_profit_realized_usdc": D(5000), "win_rate": 0.5,
           "max_drawdown_pct": 0.5, "active_days": days, "markets_in_window": markets}
    assert could_qualify({**cfg.get("screen.presets.v1"), "min_markets": 12}, out, {"window_profit": D(5000)}, integ, "v1") is ok


@pytest.mark.parametrize("said, markets, positions, ours, lacking", [
    (200, 150, None, 200, 0), (200, 150, None, 199, 37), (200, 150, None, 236, 0),               # 200 ÷ 0.85 = 235.3 → 236
    (200, 150, None, 237, math.inf),                                                             # 官方少记得比 15% 还多：这个数不能用
    (200, 201, None, 200, math.inf), (200, 0, None, 200, math.inf), (200, 150, 201, 200, math.inf),   # 笔数比市场数还少
    (0, 0, None, 0, 0), (0, 0, None, 3, math.inf)])
def test_how_many_fills_may_still_be_missing(said, markets, positions, ours, lacking):
    counts = {"official_trade_count": said, "official_markets": markets, "diff_vs_official": ours - said}
    assert missing_fills({"positions_markets": positions}, {"counts": counts}) == lacking


@pytest.mark.parametrize("fills, days, integ, ok", [
    (5240, 21, lack(10), True), (5239, 21, lack(10), False), (9000, 11, lack(10), True), (9000, 10, lack(10), False),
    (5000, 21, {**lack(0, "有两个出块时刻"), "unclear_double_listings": 1}, True),              # 假的那一行单独占着一天：5,000 ÷ 20 = 250
    (4999, 21, {**lack(0, "有两个出块时刻"), "unclear_double_listings": 1}, True),               # 多算的那一行，也许正好补上了漏掉的一笔
    (4999, 21, {**lack(0, "有两个出块时刻", cash="passed"), "unclear_double_listings": 1}, True),
    (4998, 21, {**lack(0, "有两个出块时刻", cash="passed"), "unclear_double_listings": 1}, False)])   # 现金对得上：最多就缺这一笔
def test_which_incomplete_short_term_wallets_could_still_qualify(cfg, fills, days, integ, ok):
    """日均不少于 250、活跃天数大于 20。"""
    out = {"fills_in_window": fills, "net_profit_realized_usdc": D(90000), "active_days": days}
    assert could_qualify(cfg.get("screen.presets.crypto5m"), out, {"window_profit": D(90000)}, integ, "crypto5m") is ok


@pytest.mark.parametrize("name", ["crypto5m", "v2", "v1"])
def test_a_wallet_without_an_official_fill_count_may_lack_any_number_of_fills(cfg, name):
    """官方没有给出笔数：没法比，不能说“无论如何都不达标”。盈利够、笔数差得远的照样先核对。"""
    out = {"fills_in_window": 5, "sells_in_window": 2, "net_profit_realized_usdc": D(90000), "win_rate": 0.9,
           "max_drawdown_pct": 0.1, "active_days": 2, "markets_in_window": 1}
    preset, q, less = cfg.get(f"screen.presets.{name}"), {"window_profit": D(90000)}, lack(3)
    nothing = {"counts": {"result": "no_official"}, "pairing": {}, "problems": ["官方没有给出成交笔数"]}
    assert could_qualify(preset, out, q, nothing, name) and not could_qualify(preset, out, q, less, name)


# ============================================================================ 续跑旧进度：返佣点名漏掉旧行，收益率的旧算法
OLD_CODE = "1.1.0+e30d0f28bb"


def rejected_row(n: int, *more_codes: str, basis: str = "full_history", **more) -> dict:
    recent = basis != "full_history"
    return {"wallet": "0x" + f"{n:02x}" * 20, "status": "rejected", "stage": "window" if recent else "full", "basis": basis,
            "reason_codes": ["recent_profit_below_min" if recent else "profit_below_min", *more_codes],
            "net_profit_realized_usdc": D(4000 if recent else 45000), **({"recent_days": 30} if recent else {}), **more}


def income_paragraph(cfg, rows: list[dict], preset: str = "crypto5m") -> tuple[str, dict[str, dict]]:
    """“不合格”一段里说返佣的那一句，和写进 screening.json 的结果。"""
    out = write_outputs(SimpleNamespace(cfg=cfg), "RID", preset, rows, {"candidates": len(rows)})
    said = [ln for ln in section((out / "screening_report.md").read_text(encoding="utf-8"), "## 不合格").splitlines()
            if "加上返佣和奖励" in ln]
    doc = json.loads((out / "screening.json").read_text(encoding="utf-8"))
    return "\n".join(said), {r["wallet"]: r for r in doc["results"]}


def test_old_rows_without_the_rebate_column_are_not_left_out_of_the_list(cfg):
    """旧代码写的结果没有 official_income 一列。真实的那一轮续跑出总报告时，15 个加上返佣就够得着门槛的只点了 8 个。官方的经济盈亏
    减持仓盈亏就是返佣和奖励；两个缺一个的说不出来，写明有几个没有算进来。"""
    pair = dict(official_economic_pnl=D(12000), official_position_pnl=D(6000))
    rows = [rejected_row(0xb1, **pair),                                                       # 旧行：12,000 − 6,000 = 6,000
            rejected_row(0xb2, official_economic_pnl=D(12000), official_position_pnl=D(7001)),    # 4,999：还差 1
            rejected_row(0xb3, official_income=None, official_economic_pnl=D(-1000), official_position_pnl=D(-9000)),
            rejected_row(0xb4), rejected_row(0xb5, official_economic_pnl=D(12000), official_position_pnl=None),
            rejected_row(0xb6, basis="recent_30d", **pair),                                   # 全部时间的，不能当成最近 30 天的
            rejected_row(0xb7, "active_days_not_over_min"),                                   # 不只差盈利：有没有数据都不点名
            rejected_row(0xb8, official_income=D(0)),
            rejected_row(0xb9, official_income=D(5000), official_economic_pnl=D(1), official_position_pnl=D(1))]
    said, results = income_paragraph(cfg, rows)
    assert [n for n in range(0xb1, 0xba) if "0x" + f"{n:02x}" * 20 in said] == [0xb1, 0xb3, 0xb9], said
    assert "有 3 个" in said and "45,000.00 + 6,000.00 = 51,000.00" in said and "45,000.00 + 8,000.00 = 53,000.00" in said
    assert "另有 3 个没有返佣数据，没有算进来" in said
    income = {n: results["0x" + f"{n:02x}" * 20].get("official_income") for n in (0xb1, 0xb4, 0xb9)}
    assert (D(income[0xb1]), income[0xb4], D(income[0xb9])) == (6000, None, 5000)             # 报告里的数在结果文件里也有


@pytest.mark.parametrize("rows, missing", [([rejected_row(0xb4)], "另有 1 个没有返佣数据，没有算进来"),
                                           ([rejected_row(0xb8, official_income=D(0))], None)])
def test_the_rebate_paragraph_is_written_even_when_nobody_is_named(cfg, rows, missing):
    """一个都没有点名时也写：不写就分不清是没有这样的钱包，还是根本没有数据。"""
    said, _ = income_paragraph(cfg, rows)
    assert "有 0 个" in said and "0x" not in said
    assert missing in said if missing else "没有返佣数据" not in said


def as_if_written_by_old_code(res) -> None:
    """把一次筛选的进度文件改成旧代码写出来的样子：没有 official_income，收益率和资金效率的投入只算买入（数偏大）。"""
    path = res.out_dir / "run_state.json"
    state = json.loads(path.read_text(encoding="utf-8"))
    for d in (state, *state["invocations"]):
        d["code"] = OLD_CODE
    path.write_text(json.dumps(state), encoding="utf-8")
    lines = partial_lines(res)
    for ln in lines:
        r = {k: v for k, v in ln["result"].items() if k != "official_income" and not k.startswith("_")}
        r.update({k: 9.9 for k in ("return_rate", "capital_efficiency") if r.get(k) is not None}, code=OLD_CODE)
        ln.update(code=OLD_CODE, result=r)
    (res.out_dir / "partial.jsonl").write_text("".join(json.dumps(ln) + "\n" for ln in lines), encoding="utf-8")


def test_a_run_started_by_old_code_names_the_wallets_whose_rebates_make_up_the_difference(pm):       # noqa: F811
    ex = FakeExchange()
    tf_wallet(ex, [15000] * 3)
    ex.reward(BASE + 5 * DAY, 6000)
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    named = f"`{ex.wallet}` 45,000.00 + 6,000.00 = 51,000.00"
    assert res.results[ex.wallet]["status"] == "rejected" and named in res.report
    as_if_written_by_old_code(res)
    again = pm(ex, [], "--resume", res.out_dir.name, "--accept-changed-settings", data=res.data)
    r = again.results[ex.wallet]
    assert again.code == 0 and r["code"] == OLD_CODE and named in again.report and D(r["official_income"]) == D(6000)


RATIOS = ("return_rate", "capital_efficiency")


def test_ratios_computed_by_old_code_are_left_blank_not_put_next_to_new_ones(pm, monkeypatch):       # noqa: F811
    """收益率和资金效率的投入以前只算买入，现在是买入加拆分支出。沿用的旧结果和新算的放在同一份输出里，两种算法的数不能并排。"""
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    interrupt_on(monkeypatch, "full_metrics", 2)
    res = pm(router, [a, b, c], "--preset", "crypto5m")
    first = {k: res.results[c][k] for k in RATIOS}
    assert all(first.values())
    before = (res.out_dir / "run_state.json").read_text(encoding="utf-8"), (res.out_dir / "partial.jsonl").read_text(encoding="utf-8")
    same = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert {k: same.results[c][k] for k in RATIOS} == first and "收益率" not in head_of(same.report)     # 同一份代码：照旧
    assert "_invested" not in (same.out_dir / "screening.json").read_text(encoding="utf-8")
    for name, text in zip(("run_state.json", "partial.jsonl"), before):
        (res.out_dir / name).write_text(text, encoding="utf-8")
    as_if_written_by_old_code(res)
    again = pm(router, [], "--resume", res.out_dir.name, "--accept-changed-settings", data=res.data)
    assert again.code == 0 and again.results[c]["code"] == OLD_CODE and again.results[c]["status"] == "selected"
    assert {k: again.results[c][k] for k in RATIOS} == dict.fromkeys(RATIOS)
    assert all(again.results[w][k] for w in (a, b) for k in RATIOS)
    head = head_of(again.report)
    assert "1 个钱包的收益率和资金效率" in head and "留空" in head and "没有记下投入是怎样算的" in head and "评分" not in head, head


def test_a_v1_score_is_not_computed_from_ratios_of_two_algorithms(pm, monkeypatch):          # noqa: F811
    """v1 的评分在候选之间归一化，用到这两个数：旧算法的那个钱包不参加评分，其余的分数与没有它时一样。"""
    exs = [old_style_wallet(30 + 5 * i, per_day=1, byte=byte) for i, byte in enumerate((0xa1, 0xb2, 0xc3))]
    router = FakeRouter(*exs)
    wallets = [ex.wallet for ex in exs]
    two = pm(FakeRouter(*exs[:2]), wallets[:2], "--preset", "v1")
    want = {w: two.results[w]["score"] for w in wallets[:2]}
    assert all(v is not None for v in want.values())
    interrupt_on(monkeypatch, "full_metrics", 2)               # 盈利最高的 c 先算完，然后中断
    res = pm(router, wallets, "--preset", "v1")
    assert res.code == 1 and res.results[wallets[2]]["status"] == "selected"
    as_if_written_by_old_code(res)
    again = pm(router, [], "--resume", res.out_dir.name, "--accept-changed-settings", data=res.data)
    assert again.code == 0 and again.results[wallets[2]]["score"] is None
    assert {w: again.results[w]["score"] for w in wallets[:2]} == want
    assert "不参加评分" in head_of(again.report)


# ============================================================================ --max-full 0：只做快速筛
def pulled(ex: FakeExchange) -> int:
    """第二步才会发的请求（成交和活动）有几个。"""
    return len(calls(ex, "/v2/activity")) + len(calls(ex, "/v2/trades"))


@pytest.fixture
def quick_only(pm):                                                                          # noqa: F811
    """一个超大钱包和一个普通钱包，都能入选；写了 --max-full 0。返回 (Run, 路由, 超大钱包, 普通钱包)。"""
    big, plain = big_wallet([600] * 10), three_wallets()[0][1]
    router = FakeRouter(big, plain)
    return pm(router, [big.wallet, plain.wallet], "--preset", "crypto5m", "--max-full", "0"), router, big, plain


def test_max_full_zero_does_not_pull_the_large_wallets_either(quick_only):
    """说明里写的是“一个都不拉，只做快速筛”，超大钱包的窗口拉取却照做，每个几十到上百次请求。"""
    res, router, big, plain = quick_only
    r = res.results[big.wallet]
    assert res.code == 0 and pulled(big) == pulled(plain) == 0
    assert (r["status"], r["stage"], r["reason_codes"]) == ("needs_review", "quick", ["large_wallet_not_evaluated"]), r
    assert "--max-full 0" in r["reason_detail"] and "未评估，不是不合格" in r["reason_detail"]
    assert "large_wallet_max" not in r["reason_detail"]                       # 不是因为超过了那个上限
    assert res.results[plain.wallet]["reason_codes"] == ["full_history_not_run"]
    said = "--max-full 0 只做快速筛，超大钱包的窗口拉取也不做，有 1 个没有评估"
    review = section(res.report, "## 未评估或待人工")
    assert said in head_of(res.report) and said in review and said in res.out
    assert "通过的全部做窗口拉取" not in res.report and "做窗口拉取（不读持仓）" not in res.out
    assert f"pm-data screen --resume {res.out_dir.name} --max-full 个数" in review and "0 表示不限" not in review


def test_wallets_left_out_by_max_full_zero_are_evaluated_when_resumed_with_a_number(pm, quick_only):     # noqa: F811
    res, router, big, plain = quick_only
    same = pm(router, [], "--resume", res.out_dir.name, data=res.data)              # 没有重新写：沿用那次的 0
    assert same.code == 0 and pulled(big) == 0 and same.results[big.wallet]["reason_codes"] == ["large_wallet_not_evaluated"]
    more = pm(router, [], "--resume", res.out_dir.name, "--max-full", "1", data=res.data)
    assert more.code == 0 and [r["status"] for r in more.results.values()] == ["selected"] * 2
    assert "没有评估" not in more.report and "（通过的全部做窗口拉取）" in more.report


def test_a_large_wallet_named_for_redo_is_evaluated_even_with_max_full_zero(pm, quick_only, tmp_path):   # noqa: F811
    """点名重算的钱包不受个数上限影响：它的旧结果已经作废。"""
    res, router, big, plain = quick_only
    (tmp_path / "redo.txt").write_text(big.wallet + "\n", encoding="utf-8")
    again = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "redo.txt"), data=res.data)
    assert again.code == 0 and again.results[big.wallet]["status"] == "selected"
    assert again.results[plain.wallet]["reason_codes"] == ["full_history_not_run"] and pulled(plain) == 0


@pytest.mark.parametrize("args", [[], ["--max-full", "1"]])
def test_large_wallets_are_pulled_as_before_without_max_full_or_with_a_positive_number(pm, args):   # noqa: F811
    big = big_wallet([600] * 10)
    res = pm(big, [big.wallet], "--preset", "crypto5m", *args)
    assert res.results[big.wallet]["status"] == "selected" and "（通过的全部做窗口拉取）" in res.report


# ============================================================================ 排行榜候选的深度：--leaderboard-min-pnl
def someone(n: int) -> str:
    """榜上有名、官方却没有统计数据的地址（快速筛会很快淘汰它）。"""
    return "0x" + f"{n:040x}"


def boards(pnls: list, *exs: FakeExchange, month: int = 4) -> FakeRouter:
    """总榜的盈利依次是 pnls（从高到低；写成 (盈利, 第几个人) 的是指定那个人，用来造重复），最后一名是 exs 里的钱包；
    月榜另有 month 个人。"""
    router = FakeRouter(*(exs or [FakeExchange()]))
    rows = [p if isinstance(p, tuple) else (p, i) for i, p in enumerate(pnls, 1)]
    names = [someone(n) for _, n in rows[:len(rows) - len(exs)]] + [ex.wallet for ex in exs]
    router.leaderboard_rows = {
        "all": [{"user_id": w, "pnl": p, "volume": 1.0, "rank": i} for i, ((p, _), w) in enumerate(zip(rows, names), 1)],
        "month": [{"user_id": someone(900 + i), "pnl": 100.5 - i, "volume": 1.0, "rank": i} for i in range(1, month + 1)]}
    return router


def pages_read(router: FakeRouter, period: str) -> int:
    return sum(1 for p, q in router.calls if p == "/v2/leaderboard" and q["time_period"] == period)


SMALL_BOARD = "screen: {leaderboard_top: 2}\napis: {data: {page_size: 3}}\n"
DEEP = ["--preset", "crypto5m", "--leaderboard", "--leaderboard-min-pnl", "50000"]


def from_board(res, period: str) -> list[str]:
    return sorted(w for w, r in res.results.items() if f"leaderboard:{period}" in r["sources"])


def test_the_all_time_board_is_read_down_to_the_given_profit(pm):                          # noqa: F811
    """总榜翻到盈利低于 50,000 为止（正好 50,000 的也要）；翻页途中同一个人在相邻两页各出现一次，只算一个。月榜不变。"""
    router = boards([90000, 80000, (70000, 3), (70000, 3), 60000, 50000, "49999.99", 40000, 30000, 20000, 10000])
    res = pm(router, [], *DEEP, overrides=SMALL_BOARD)
    assert res.code == 0, res.err
    assert from_board(res, "all") == [someone(n) for n in (1, 2, 3, 5, 6)]
    assert from_board(res, "month") == [someone(901), someone(902)]
    assert pages_read(router, "all") == 3                                        # 到了就停：11 行的榜只翻 3 页
    want = {"month": 2, "all": 5, "top": 2, "min_pnl": "50000", "reached_min": True,
            "last": {"month": {"rank": 2, "pnl": "98.5"}, "all": {"rank": 6, "pnl": "50000"}}}
    assert state_of(res)["info"]["leaderboard"] == res.doc["info"]["leaderboard"] == want
    said = next(ln for ln in head_of(res.report).splitlines() if ln.startswith("- 排行榜候选："))
    for text in ("总榜取 5 名", "第 6 名，盈利 50,000.00", "盈利低于 50,000 为止", "月榜", "前 2 名", "第 2 名，盈利 98.50"):
        assert text in said, (text, said)
    assert said[2:] in res.out


def test_at_least_the_usual_number_of_names_is_taken(pm):                                   # noqa: F811
    """给的金额比第 leaderboard_top 名的盈利还高：至少仍取前 leaderboard_top 名。"""
    router = boards([90000, 40000, 30000, 20000])
    res = pm(router, [], *DEEP, overrides="screen: {leaderboard_top: 3}\n")
    assert from_board(res, "all") == [someone(n) for n in (1, 2, 3)] and "至少取前 3 名" in head_of(res.report)


def test_a_board_that_ends_before_the_given_profit_is_said_to_be_cut_short(pm):             # noqa: F811
    """翻到榜尾，最后一名的盈利仍不低于给的金额：接口可能没有列全，不能写成“翻到低于它为止”。"""
    res = pm(boards([90000, 80000, 70000, 60000]), [], *DEEP, overrides=SMALL_BOARD)
    board = res.doc["info"]["leaderboard"]
    assert (board["all"], board["reached_min"], board["last"]["all"]) == (4, False, {"rank": 4, "pnl": "60000"})
    assert "翻到了榜尾" in head_of(res.report) and "为止" not in next(
        ln for ln in head_of(res.report).splitlines() if ln.startswith("- 排行榜候选："))


def test_a_qualified_wallet_deep_in_the_board_is_only_found_with_the_option(pm):            # noqa: F811
    """真实的总榜上盈利不低于 50,000 的有 784 个，只取前 100 名会漏掉其中合格的。配置里写也一样；不写就与以前一样。"""
    ex = FakeExchange()
    tf_wallet(ex, [6000] * 10)
    pnls = [90000, 80000, 70000, 61000, 60000]
    plain = boards(pnls, ex)
    res = pm(plain, [], "--preset", "crypto5m", "--leaderboard", overrides=SMALL_BOARD)
    assert ex.wallet not in res.results and res.doc["info"]["leaderboard"] == {"month": 2, "all": 2}
    assert [q["limit"] for p, q in plain.calls if p == "/v2/leaderboard"] == ["2", "2"] and "排行榜候选" not in res.report
    res = pm(boards(pnls, ex), [], *DEEP, overrides=SMALL_BOARD)
    assert res.results[ex.wallet]["status"] == "selected"
    conf = SMALL_BOARD.replace("leaderboard_top: 2", "leaderboard_top: 2, leaderboard_min_pnl: 65000")
    res = pm(boards(pnls, ex), [], "--preset", "crypto5m", "--leaderboard", overrides=conf)
    assert len(from_board(res, "all")) == 3 and ex.wallet not in res.results
    res = pm(boards(pnls, ex), [], *DEEP, overrides=conf)                        # 命令行优先
    assert len(from_board(res, "all")) == 5


def test_a_board_without_any_profit_figures_cannot_be_read_down_to_a_profit(pm):            # noqa: F811
    """有一整页都没有盈利：不知道翻到哪里为止，不能把整个榜都当成候选。"""
    res = pm(boards([90000, 80000, 70000, None, "n/a", None, None]), [], *DEEP, overrides=SMALL_BOARD)
    assert res.code == 3 and "接口不可用" in res.err and "盈利" in res.err and res.out_dir is None
    res = pm(boards([90000, None, 70000, "n/a", 40000]), [], *DEEP, overrides=SMALL_BOARD)     # 个别几行没有：照样取，不停
    assert res.code == 0 and from_board(res, "all") == [someone(n) for n in (1, 2, 3, 4)]


@pytest.mark.parametrize("args, conf, said", [
    (["--leaderboard-min-pnl", "50000", "--from-markets", "1"], "", "--leaderboard 一起用"),
    *[(["--leaderboard", "--leaderboard-min-pnl", v], "", "--leaderboard-min-pnl") for v in ("0", "-5", "abc", "nan", "inf", "")],
    *[(["--leaderboard"], f"screen: {{leaderboard_min_pnl: {v}}}\n", "screen.leaderboard_min_pnl") for v in ("0", "true", "abc")]])
def test_a_profit_that_makes_no_sense_is_a_usage_error(pm, args, conf, said):               # noqa: F811
    res = pm(boards([90000]), [], "--preset", "crypto5m", *args, overrides=conf)
    assert res.code == 2 and said in res.err and res.out_dir is None, res.err


def test_the_option_only_decides_where_candidates_come_from(pm, tmp_path):                  # noqa: F811
    """不影响一个钱包怎样判定：设置标识不变，续跑时配置里改了它也不拦；续跑时在命令行上再给是参数错误（与 --leaderboard 一样）。"""
    from pm_data.screening import judging_settings, settings_id
    conf = tmp_path / "with.yaml"
    conf.write_text("screen: {leaderboard_min_pnl: 50000}\n", encoding="utf-8")
    plain, given = (judging_settings(load_config(p, env_file=tmp_path / "none.env"), "crypto5m") for p in (None, str(conf)))
    assert plain == given and settings_id(plain) == settings_id(given) and "screen.leaderboard_min_pnl" not in plain
    router = boards([90000, 80000, 70000])
    res = pm(router, [], *DEEP, overrides=SMALL_BOARD)
    assert state_of(res)["args"]["leaderboard_min_pnl"] == "50000"
    bad = pm(router, [], "--resume", res.out_dir.name, "--leaderboard-min-pnl", "50000", data=res.data, overrides=SMALL_BOARD)
    assert bad.code == 2 and "--leaderboard-min-pnl" in bad.err and "候选清单" in bad.err
    ok = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides="screen: {leaderboard_min_pnl: 7}\n")
    assert ok.code == 0 and ok.results.keys() == res.results.keys() and "- 排行榜候选：" in ok.report


# ============================================================================ 官方的数字缺失或自相矛盾：不能拿来淘汰
MISSING = "没有给出"


def official_says(ex: FakeExchange, **top) -> FakeExchange:
    """改官方统计的几个数：trades（市场数）、trade_count（成交笔数）。写成 None 的整个去掉。"""
    real = ex.user_stats

    def stats() -> dict:
        st = real()
        for k, v in top.items():
            d = st["all_time_pnl"] if k == "trade_count" else st
            d.pop(k, None)
            if v is not None:
                d[k] = v
        return st
    ex.user_stats = stats
    return ex


@pytest.mark.parametrize("value", [None, "n/a", ""])
def test_a_missing_official_market_count_does_not_reject_a_v1_wallet(pm, value):            # noqa: F811
    """原来当成 0 个市场，以 too_few_markets 淘汰。与没有给出成交笔数一样转人工，续跑时重做。"""
    r = screened(pm, official_says(old_style_wallet(25, per_day=1), trades=value), "v1", code=3)
    assert (r["status"], r["stage"], r["reason_codes"]) == ("needs_review", "quick", ["official_data_unavailable"]), r
    assert MISSING in r["reason_detail"] and "市场数" in r["reason_detail"]
    few = screened(pm, official_says(old_style_wallet(5), trades=value), "v1")               # 笔数是给了的，而且确实不够
    assert (few["status"], few["reason_codes"]) == ("rejected", ["too_few_trades"]), few


def spoiled(*which: int, value="n/a"):
    """把官方每日曲线里第几个点（从窗口起点那一个数起：0 是起点，−1 是终点）的 realized_market_pnl 换成 value。"""
    def edit(points: list[dict]) -> list[dict]:
        first = max(i for i, p in enumerate(points) if p["timestamp"] <= NOW - 180 * DAY)
        used = points[first:]
        for i in which:
            used[i]["realized_market_pnl"] = value
        return points
    return edit


@pytest.mark.parametrize("which", [(-1,), (0,), range(0, 9)])
def test_a_daily_curve_without_profit_figures_does_not_reject_a_v2_wallet(pm, which):        # noqa: F811
    """原来当成 0，窗口盈利从几千变成 0（或者多出窗口之前的全部盈利），以 profit_below_min 淘汰。"""
    ex = old_style_wallet(105)
    r = screened(pm, OfficialCurve(ex, spoiled(*which)), "v2", code=3)
    assert (r["status"], r["stage"], r["reason_codes"]) == ("needs_review", "quick", ["official_data_unavailable"]), r
    assert "realized_market_pnl" in r["reason_detail"] and r["window_profit"] is None


@pytest.mark.parametrize("base, status, code", [(5000, "selected", 0), ("n/a", "needs_review", 3)])
def test_an_older_point_does_not_stand_in_for_a_missing_start_point(pm, base, status, code):  # noqa: F811
    """窗口起点那个点没有数，更早的一个点是 9,000（起点其实是 5,000）。拿它顶替的话，窗口里从 10,000 回落到 9,300 就成了从 1,000
    回落 700（70%），会以回撤太大淘汰；按真正的起点算是 14%。"""
    curve = [(190, 9000), (181, base), (100, 10000), (90, 9300), (1, 12000)]
    ex = OfficialCurve(old_style_wallet(105), lambda points: [{"timestamp": NOW - d * DAY, "realized_market_pnl": v} for d, v in curve])
    r = screened(pm, ex, "v2", code=code)
    assert r["status"] == status and r["reason_codes"] == ([] if code == 0 else ["official_data_unavailable"]), r
    assert r["daily_drawdown_pct"] == (0.14 if code == 0 else None)


def test_an_empty_daily_curve_does_not_reject_a_v2_wallet_that_has_trades(pm):               # noqa: F811
    r = screened(pm, OfficialCurve(old_style_wallet(105), lambda points: []), "v2", code=3)
    assert (r["status"], r["reason_codes"]) == ("needs_review", ["official_data_unavailable"]), r
    assert MISSING in r["reason_detail"] and "每日曲线" in r["reason_detail"]


def test_a_gap_in_the_middle_of_the_daily_curve_changes_nothing(pm):                         # noqa: F811
    """窗口盈利只用到起点和终点两个点；中间的点用不了，只是按天的回撤少看几天，判定照旧。v1 不看这条曲线。"""
    r = screened(pm, OfficialCurve(old_style_wallet(105), spoiled(2, 3)), "v2")
    whole = screened(pm, old_style_wallet(105), "v2")
    assert r["status"] == whole["status"] == "selected" and D(r["window_profit"]) == D(whole["window_profit"]) > 0
    assert screened(pm, OfficialCurve(old_style_wallet(25, per_day=1), spoiled(-1)), "v1")["status"] == "selected"


@pytest.mark.parametrize("preset, says", [
    ("v2", dict(trade_count=5)), ("v1", dict(trade_count=5)), ("v1", dict(trades=0)), ("crypto5m", dict(trade_count=0))])
def test_official_counts_that_contradict_each_other_do_not_reject_a_wallet(pm, preset, says):  # noqa: F811
    """一个市场至少一笔成交：官方说 105 个市场、却只有 5 笔（或者有几百笔、却是 0 个市场），两个数至少有一个是错的。
    不拿它们淘汰，照常进第二步，按真实成交判定。"""
    if preset == "crypto5m":
        ex = FakeExchange()
        ex.deposit(NOW - 200 * DAY, 1_000_000)                 # 笔数比官方多：要现金余额核对通过才算完整
        tf_wallet(ex, [6000] * 10)
    else:
        ex = old_style_wallet(105)
    r = screened(pm, official_says(ex, **says), preset)
    assert r["stage"] == "full" and r["status"] == "selected" and r["reason_codes"] == [], r
    assert "自相矛盾" in r["reason_detail"]


def test_a_contradiction_does_not_hide_the_other_reasons(pm):                                # noqa: F811
    """笔数不可信，盈利是另外给出的：盈利不够照样淘汰，原因里不写笔数。没有矛盾的小笔数照旧淘汰。"""
    ex = FakeExchange()
    tf_wallet(ex, [100] * 10)
    r = screened(pm, official_says(ex, trade_count=0), "crypto5m")
    assert (r["status"], r["reason_codes"]) == ("rejected", ["profit_below_min"]) and "自相矛盾" in r["reason_detail"], r
    for preset in ("v2", "v1"):
        r = screened(pm, old_style_wallet(5), preset)
        assert r["status"] == "rejected" and "too_few_trades" in r["reason_codes"] and "reason_detail" not in r, r


@pytest.mark.parametrize("each, status, code", [(6000, "needs_review", 3), (12000, "selected", 0)])
def test_official_positions_without_a_profit_figure_do_not_reject_a_wallet(pm, each, status, code):  # noqa: F811
    """短周期预设的盈利是官方逐市场记录的合计：10 个市场里 5 个没有给出盈亏，合计就是少算的。给出的那些已经够得着门槛（5 × 12,000）
    时用不到缺的，照常进第二步按真实成交判定。"""
    ex = FakeExchange()
    tf_wallet(ex, [each] * 10)

    class HalfBlank:
        wallet = ex.wallet

        def handler(self, request: httpx.Request) -> httpx.Response:
            resp = ex.handler(request)
            if request.url.path != "/v2/positions":
                return resp
            body = json.loads(resp.content)
            for p in body["data"][::2]:
                p["total_pnl"] = None
            return httpx.Response(200, json=body)
    r = screened(pm, HalfBlank(), "crypto5m", code=code)
    assert r["status"] == status, r
    if code:
        assert (r["stage"], r["reason_codes"]) == ("quick", ["official_data_unavailable"]), r
        assert MISSING in r["reason_detail"] and "盈亏" in r["reason_detail"]
    else:
        assert (r["stage"], r["reason_codes"]) == ("full", []) and D(r["net_profit_realized_usdc"]) == 120000, r


# ============================================================================ 全部候选都因为官方数据用不了而没有判定
@pytest.fixture
def three():
    """三个都能入选的普通钱包。blank 里的钱包，官方统计不给成交笔数。返回 (路由, [a, b, c], blank)。"""
    exs, router = three_wallets()
    wallets, blank = [ex.wallet for ex in exs], set()
    for ex in exs:
        real = ex.user_stats

        def stats(ex=ex, real=real) -> dict:
            st = real()
            if ex.wallet in blank:
                st["all_time_pnl"]["trade_count"] = None
            return st
        ex.user_stats = stats
    return router, wallets, blank


NOTHING = "没有得到任何结论"


def test_when_official_data_is_missing_for_every_wallet_the_run_is_not_finished(pm, three):    # noqa: F811
    """官方接口一时对每个钱包都不给成交笔数：没有一个得到判定。原来写“筛选完成”、退出码 0，也不提示可以续跑。"""
    router, wallets, blank = three
    blank.update(wallets)
    res = pm(router, wallets, "--preset", "crypto5m")
    assert res.code == 3 and NOTHING in res.err and "筛选完成" not in res.out + res.err
    assert f"--resume {res.out_dir.name}" in res.err and "官方数据用不了" in res.err and "出错" not in res.err
    head = head_of(res.report)
    assert "3 个候选钱包全部没有得到结论" in head and f"--resume {res.out_dir.name}" in head
    assert state_of(res)["invocations"][0]["outcome"] == "failed"
    blank.clear()                                                # 官方恢复之后续跑：全部重做
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and [r["status"] for r in again.results.values()] == ["selected"] * 3
    assert "没有得到结论" not in again.report and "没有结论" not in again.out


@pytest.mark.parametrize("exc, code", [(HttpError("HTTP 503 after 3 attempts", 503), 3), (TypeError("programming error"), 1)])
def test_errors_and_missing_data_together_can_also_leave_nothing(pm, monkeypatch, three, exc, code):    # noqa: F811
    """有的出错、有的官方数据用不了，合起来一个判定都没有：也不算完成。里面有别的运行错误时退出码是 1。"""
    router, wallets, blank = three
    blank.update(wallets[1:])
    fail_wallets(monkeypatch, "quick_screen", {wallets[0]: exc})
    res = pm(router, wallets, "--preset", "crypto5m")
    assert res.code == code and NOTHING in res.err and "出错 1 个" in res.err and "官方数据用不了 2 个" in res.err, res.err


def test_a_large_wallet_without_a_usable_curve_counts_as_missing_data_too(pm):                 # noqa: F811
    big = big_wallet([600] * 10)
    res = pm(OfficialCurve(big, lambda points: points[:1]), [big.wallet], "--preset", "crypto5m")
    assert res.results[big.wallet]["reason_codes"] == ["official_recent_stats_unavailable"]
    assert res.code == 3 and NOTHING in res.err and "official_recent_stats_unavailable 1 个" in res.err


def test_when_only_some_wallets_lack_official_data_the_report_says_how_to_redo_them(pm, monkeypatch, three):  # noqa: F811
    """只有一部分这样：照常完成，报告开头和终端各写一句有几个、怎样重做。出错的另有一句，不重复数。"""
    router, wallets, blank = three
    blank.add(wallets[1])
    errors = {wallets[2]: HttpError("HTTP 500 after 3 attempts", 500)}
    fail_wallets(monkeypatch, "quick_screen", errors)
    res = pm(router, wallets, "--preset", "crypto5m")
    assert res.code == 0 and "筛选完成" in res.out and res.results[wallets[0]]["status"] == "selected"
    assert res.results[wallets[2]]["reason_codes"] == ["quick_failed", "official_data_unavailable"]
    for text in (head_of(res.report), res.out):
        line, = [ln for ln in text.splitlines() if "官方数据用不了" in ln]
        assert "1 个钱包" in line and "official_data_unavailable 1 个" in line and f"--resume {res.out_dir.name}" in line
        assert len([ln for ln in text.splitlines() if "1 个钱包出错" in ln]) == 1
    blank.clear()
    errors.clear()
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert [r["status"] for r in again.results.values()] == ["selected"] * 3 and "官方数据用不了" not in head_of(again.report)


def test_other_reasons_for_leaving_a_wallet_to_a_person_still_count_as_finished(pm):            # noqa: F811
    """转人工的原因不是官方数据用不了（这里是成交超过规模上限，v2 不做近期口径）：是一个结论，照常完成。"""
    ex = old_style_wallet(105, claimed=600_000)
    res = pm(ex, [ex.wallet], "--preset", "v2")
    assert res.code == 0 and "筛选完成" in res.out
    assert res.results[ex.wallet]["reason_codes"] == ["too_large_for_full_history"]


# ============================================================================ window_profit 在两种口径下范围不同
def test_the_report_says_which_markets_the_quick_profit_covers(pm):                          # noqa: F811
    """近期口径的快速筛只有官方的全部市场盈亏：超大钱包在 5 分钟市场赚 6,000、别的市场赚 9,000，window_profit 是 15,000。同一行的
    basis 说得清是哪一种；报告开头写明，没有评估的超大钱包那张表的表头也写明。"""
    big, other, plain = big_wallet([600] * 10), big_wallet([500] * 10, 0xd4, first_market=701), three_wallets()[0][1]
    at = BASE + 4 * DAY + 7200
    m = big.market(60, f"btc-updown-15m-{at}")
    big.trade(at + 10, m, 0, "BUY", 18000, "0.5")
    big.redeem(at + 1000, m, 0, 18000, 18000)
    res = pm(FakeRouter(big, other, plain), [big.wallet, other.wallet, plain.wallet], "--preset", "crypto5m",
             overrides="screen: {large_wallet_max: 1}\n")
    got = {w: (r["basis"], D(r["window_profit"]), r["net_profit_realized_usdc"]) for w, r in profiles(res.out_dir).items()}
    assert got[big.wallet][:2] == ("recent_30d", 15000) and D(got[big.wallet][2]) == 6000
    assert got[other.wallet] == ("recent_30d", D(5000), "") and got[plain.wallet][:2] == ("full_history", 66000)
    said, = [ln for ln in head_of(res.report).splitlines() if "window_profit" in ln]
    assert "basis" in said and "recent_30d" in said and "最近 30 天全部市场" in said and "窗口内 5m 涨跌市场" in said
    assert "| 没有评估的钱包 | 快速筛里的官方盈利（最近 30 天，全部市场） |" in section(res.report, "## 未评估或待人工")


def test_a_report_without_large_wallets_has_nothing_to_add_about_it(pm, three):              # noqa: F811
    router, wallets, _ = three
    res = pm(router, wallets, "--preset", "crypto5m", "--max-full", "1")
    assert "window_profit" not in res.report and "| 没有评估的钱包 | 快速筛里的官方盈利 |" in res.report

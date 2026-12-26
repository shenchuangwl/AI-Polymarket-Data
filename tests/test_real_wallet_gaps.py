"""用真实钱包核对时发现的缺口：未结算持仓的手续费、转换得到的份额、转换的盈利、官方没有记录的市场、
合并和赎回走同一个适配器合约、返佣的付款地址。
SYNTHETIC TEST FIXTURE：数据按真实情形构造。"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal as D

import pytest

from pm_data import chain_recover as cr
from pm_data.reconcile import official_by_market, ours_by_market, reconcile_wallet
from pm_data.verify_chain import ChainVerifier
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import T0, T_BATCH, T_SINGLE, cid

EVENT = "who-wins"


def three_way(ex, prices=(("0", "1"), ("0", "1"), ("1", "0"))):
    """一个三选一的事件（neg risk），返回三个市场的编号。"""
    ev = [{"id": "77", "slug": EVENT}]
    return [ex.market(i + 1, f"{EVENT}-{x}", prices=p, negRisk=True, events=ev)
            for i, (x, p) in enumerate(zip("abc", prices))]


def booked(ex, cfg):
    """取数、按回执记转换、重建。返回环境和汇总。"""
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").resolve_conversions(
        lambda slug: e.gamma._store([m for m in ex.markets.values() if m["events"][0]["slug"] == slug]))
    return e, run_pipeline(e, ex.wallet)[2]


def two_noes(ex, price_a="0.3", price_b="0.2", redeem=True):
    """买两个“否”各 10 份再一起转换：返还 10 USDC，得到 10 份第三个选项的“是”。"""
    a, b, c = three_way(ex)
    no_a, no_b, yes_c = ex.tokens(a)[1], ex.tokens(b)[1], ex.tokens(c)[0]
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, a, 1, "BUY", 10, price_a)
    ex.trade(T0 + 20, b, 1, "BUY", 10, price_b)
    ex.conversion(T0 + 30, cid(900), EVENT, {no_a: -10, no_b: -10, yes_c: 10}, cash=10)
    if redeem:
        ex.redeem(T0 + 900, c, 0, 10, 10)
    return a, b, c


@pytest.mark.parametrize("status,module,deducted", [
    ("OPEN", "v1_ctf", False), ("OPEN", "binary", False), ("OPEN", "neg_risk", False), ("REDEEMABLE", "neg_risk", False),
    ("REDEEMABLE", "v1_ctf", True), ("REDEEMABLE", "binary", True), ("CLOSED", "v1_ctf", True), ("CLOSED", "neg_risk", True)])
def test_when_the_official_profit_already_has_the_entry_fee_in_it(cfg, ex, status, module, deducted):
    """官方把买入手续费记进已实现盈亏的时间：结算的时候。未结算的行哪一类都还没有扣；neg_risk 结算了也不扣。"""
    c = ex.market(1, "btc-updown-15m-1780000200", prices=("0", "1"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.4")
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    e.storage.execute("UPDATE api_positions SET status = ?, status_query = ?, module = ?, current_size = ?, "
                      "entry_fees_usdc = 0.25, total_pnl = -4", [status, "CLOSED" if status == "CLOSED" else "OPEN", module,
                                                                 0 if status == "CLOSED" else 10])
    (row,) = official_by_market(e.storage, ex.wallet).values()
    assert row["official"] == (D(-4) if deducted else D("-4.25"))
    e.storage.close()


def test_a_conversion_that_pays_more_than_the_cost_shows_up_in_every_table(cfg, ex):
    """返还的现金超过换出份额的成本：多出来的是已实现盈利。逐市场表、每日曲线、平仓表与总额都要对得上。"""
    a, b, c = two_noes(ex)                                    # 花 3 + 2，转换返还 10，赎回得 10
    e, s = booked(ex, cfg)
    assert D(s["total_pnl_fifo"]) == D(15) == D(s["total_pnl_avg"]) and s["self_check_passed"], s["self_checks"]
    assert ours_by_market(e.storage, ex.wallet)["ev:" + EVENT]["ours"] == D(15)
    per = dict(e.storage.rows("SELECT condition_id, SUM(realized_fifo) FROM pnl_decomposition GROUP BY 1"))
    assert per == {a: D("2.5"), b: D("2.5"), c: D(10)}        # 平均记在换出的两个市场上
    assert e.storage.one("SELECT arg_max(realized_fifo_cum, date_utc) FROM wallet_pnl_timeseries_daily") == D(15)
    assert e.storage.rows("SELECT condition_id, pnl_fifo, pnl_avg, proceeds FROM closings WHERE kind = 'CONVERSION' "
                          "ORDER BY condition_id") == sorted([(a, D("2.5"), D("2.5"), D(5)), (b, D("2.5"), D("2.5"), D(5))])
    assert e.storage.one("SELECT SUM(realized_fifo) FROM ledger_full") == D(15)
    e.storage.close()


def test_a_conversion_of_every_option_closes_at_a_loss_too(cfg, ex):
    """三个选项的“否”全部换掉：只拿回现金（2 份 / 组），现金与成本的差就是已实现盈亏，亏损也要记。"""
    a, b, c = three_way(ex)
    ex.deposit(T0 + 1, 100)
    for i, m in enumerate((a, b, c)):
        ex.trade(T0 + 10 + i, m, 1, "BUY", 10, "0.7")
    ex.conversion(T0 + 30, cid(900), EVENT, {ex.tokens(m)[1]: -10 for m in (a, b, c)}, cash=20)
    e, s = booked(ex, cfg)
    assert D(s["total_pnl_fifo"]) == D(-1) and s["self_check_passed"], s["self_checks"]
    assert ours_by_market(e.storage, ex.wallet)["ev:" + EVENT]["ours"] == D(-1)
    assert e.storage.one("SELECT arg_max(realized_fifo_cum, date_utc) FROM wallet_pnl_timeseries_daily") == D(-1)
    e.storage.close()


@pytest.mark.parametrize("price_a,price_b,carried", [("0.7", "0.6", 3), ("0.3", "0.2", 0)])
def test_the_cost_moves_with_the_converted_shares(cfg, ex, price_a, price_b, carried):
    """带成本的持仓表和每日快照：换出的代币成本清零，得到的代币带上剩下的成本。"""
    a, b, c = two_noes(ex, price_a, price_b, redeem=False)
    e, s = booked(ex, cfg)
    last = dict(e.storage.rows("SELECT token_id, arg_max(cost_basis_fifo_usdc, seq) FROM positions_event_driven_costed "
                               "GROUP BY 1"))
    assert last == {ex.tokens(a)[1]: D(0), ex.tokens(b)[1]: D(0), ex.tokens(c)[0]: D(carried)}
    assert D(s["holdings_cost_fifo"]) == D(carried)
    assert e.storage.one("SELECT arg_max(avg_cost_usdc, date_utc) FROM positions_snapshot_daily WHERE token_id = ?",
                         [ex.tokens(c)[0]]) == D(carried) / 10
    e.storage.close()


def test_converted_shares_count_when_a_market_is_checked_on_chain(cfg, ex):
    """转换的账本行记在事件编号下。用回执核对这个事件时，转换的交易和得到的份额都要算进去，
    否则赎回的份额看起来凭空出现，会被误判成“我方与链上不一致”。"""
    a, b, c = two_noes(ex)
    ex.official_overrides[ex.tokens(c)[0]] = D(-50)           # 官方把这个事件记错了
    e, s = booked(ex, cfg)
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    res = v.explain_market("ev:" + EVENT, sorted([a, b, c]), True, D(60))
    assert res["verdict"] == "official_error", res
    assert res["detail"].startswith("4 笔交易的链上现金合计 15.000000 ")       # 两次买入、一次转换、一次赎回
    # 真的少记了一笔转换时，不能说成官方有误：赎回的份额没有来源
    e.storage.execute("DELETE FROM ledger_full WHERE event_type = 'CONVERSION'")
    assert v.explain_market("ev:" + EVENT, sorted([a, b, c]), True, D(5))["verdict"] == "no_purchase_record"
    e.storage.close()


def test_a_market_the_official_does_not_list_is_checked_on_chain(cfg, ex):
    """官方没有这个市场的记录：同样用回执核对。与链上一致时是官方漏记，单独列出，不算我方没对上。"""
    a = ex.market(1, "btc-updown-15m-1780000200", prices=("1", "0"))
    b = ex.market(2, "eth-updown-15m-1780000200", prices=("0", "1"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, a, 0, "BUY", 10, "0.5")
    ex.redeem(T0 + 900, a, 0, 10, 10)
    ex.trade(T0 + 20, b, 0, "BUY", 10, "0.4")
    e = make_env(cfg, ex)
    run_pipeline(e, ex.wallet)
    e.storage.execute("DELETE FROM api_positions WHERE condition_id = ?", [a])
    v = ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1")
    assert reconcile_wallet(e.storage, e.cfg, ex.wallet)["by_reason"] == {"only_ours": 1, "ok": 1}
    rep = reconcile_wallet(e.storage, e.cfg, ex.wallet, v.explain_market)
    assert rep["passed"] and rep["verdict"] == "官方记录有误" and rep["official_errors"] == 1
    row = e.storage.dicts("SELECT * FROM reconciliation WHERE condition_id = ?", [a])[0]
    assert row["reason"] == "official_error" and row["detail"].startswith("官方没有这个市场的记录；2 笔交易的链上现金合计")
    e.storage.close()


# ============================================================================ 链上重建的归类
# 官方文档 https://docs.polymarket.com/resources/contract-addresses 里的合约（2026-12-25 读取），以及它们的第一版
AUTO_REDEEMER = "0xa1200000d0002264c9a1698e001292d00e1b00af"
ADAPTER, ADAPTER_V0 = "0xada100db00ca00073811820692005400218fce1f", "0xada100874d00e3331d00f2007a9c336a65009718"
NEG_ADAPTER, NEG_ADAPTER_V0 = "0xada2005600dec949baf300f4c6120000bdb6eaab", "0xada200001000ef00d07553cee7006808f895c6f1"
BINARY_MODULE, NEG_MODULE = "0x1000008dd9001b968442c1000017eae6e0da00ba", "0x200000900045e3b6259600682756002200028933"


def types(ex, cfg, sent_to: dict[str, str], closed: datetime | None = datetime(2026, 5, 28, 20, 35)) -> dict[str, str]:
    """每笔交易的类别。sent_to：{交易: 份额转去的合约}；closed：市场的结算时间。"""
    logs = []
    for lg in ex.wallet_logs():
        to = sent_to.get(lg["transactionHash"])
        if to and lg["topics"][0] in (T_SINGLE, T_BATCH) and lg["topics"][2].endswith(ex.wallet[2:]):
            lg = {**lg, "topics": [*lg["topics"][:3], "0x" + "0" * 24 + to[2:]]}
        logs.append(cr.normalize_log(lg))
    effs = cr.tx_effects(logs, cr.make_ctx(cfg, ex.wallet))
    cr.refine_types(effs, {t: {"condition_id": c, "closed_time": closed} for c in ex.markets for t in ex.tokens(c)})
    return {e["tx_hash"]: e["type"] for e in effs}


def burn(ex, ts, tokens, size, cash):
    """一笔交易：几个代币各转出 size 份，收到 cash。"""
    tx = ex._tx()
    ex._chain(tx, ts, cash=D(cash), shares={t: -D(size) for t in tokens})
    return tx


@pytest.mark.parametrize("contract", [ADAPTER, NEG_ADAPTER, ADAPTER_V0, NEG_ADAPTER_V0, BINARY_MODULE])
def test_a_merge_and_a_redemption_go_through_the_same_adapter(cfg, ex, contract):
    """没有点名钱包的事件时（第一版适配器、模块合约）。T0 是 2026-05-28 20:26:40，市场 20:35 结算。两侧等量转出、现金正好是
    这个数量：结算前是合并，结算后是赎回。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    before, after = burn(ex, T0 + 60, ex.tokens(c), 5, 5), burn(ex, T0 + 3600, ex.tokens(c), 5, 5)
    one_side = burn(ex, T0 + 3700, ex.tokens(c)[:1], 7, 7)
    assert types(ex, cfg, dict.fromkeys((before, after, one_side), contract)) == {
        before: "MERGE", after: "REDEEM", one_side: "REDEEM"}
    # 查不到结算时间（市场还开着）的，按合并；自动赎回的合约只做赎回
    assert types(ex, cfg, {before: contract}, closed=None)[before] == "MERGE"
    assert types(ex, cfg, {before: AUTO_REDEEMER})[before] == "REDEEM"


def test_the_event_that_names_the_wallet_decides(cfg, ex):
    """现在的适配器会发出点名钱包的 PositionsMerged、PositionsRedeemed：以它为准，结算之后才发起的合并也认得出来。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    merge, redeem = burn(ex, T0 + 3600, ex.tokens(c), 5, 5), burn(ex, T0 + 60, ex.tokens(c), 5, 5)
    topics = cfg.get("chain.topics")
    logs = [cr.normalize_log(lg) for lg in ex.wallet_logs()]
    for tx, name in ((merge, "positions_merged"), (redeem, "positions_redeemed")):
        first = next(lg for lg in logs if lg["tx_hash"] == tx)
        logs.append({**first, "log_index": 10 ** 6, "address": ADAPTER, "data": "0x",
                     "topics": [topics[name], "0x" + "0" * 24 + ex.wallet[2:], c]})
    effs = cr.tx_effects(logs, cr.make_ctx(cfg, ex.wallet))
    cr.refine_types(effs, {t: {"condition_id": c, "closed_time": datetime(2026, 5, 28, 20, 35)} for t in ex.tokens(c)})
    assert {e["tx_hash"]: e["type"] for e in effs} == {merge: "MERGE", redeem: "REDEEM"}


def test_two_markets_redeemed_together_one_won_one_lost(cfg, ex):
    """一次赎回两个市场，份额相同，一赢一输：现金也正好等于这个数量，但它不是合并。"""
    a, b = ex.market(1, "btc-updown-15m-1780000200"), ex.market(2, "eth-updown-15m-1780000200")
    tx = burn(ex, T0 + 3600, [ex.tokens(a)[0], ex.tokens(b)[0]], 5, 5)
    assert types(ex, cfg, {tx: ADAPTER}) == {tx: "REDEEM"}


@pytest.mark.parametrize("contract", [ADAPTER, NEG_ADAPTER, ADAPTER_V0, NEG_ADAPTER_V0, BINARY_MODULE, NEG_MODULE])
def test_burning_only_losing_shares_is_a_redemption(cfg, ex, contract):
    """只烧掉输的一侧，现金是 0：仍然是赎回，不是转给别人。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    tx = burn(ex, T0 + 3600, ex.tokens(c)[1:], 5, 0)
    assert types(ex, cfg, {tx: contract}) == {tx: "REDEEM"}
    assert types(ex, cfg, {tx: "0x" + "7" * 40}) == {tx: "TRANSFER_OUT"}        # 转给不认识的地址：转出


def test_known_payers_of_rebates_rewards_and_yield(cfg, ex):
    """默认配置里的付款地址，都由真实交易与官方活动记录逐笔对照得到。不认识的付款地址照旧记成充值。"""
    payers = cfg.get("chain.recover.reward_senders")
    assert sorted(set(payers.values())) == ["MAKER_REBATE", "REWARD", "TAKER_REBATE", "YIELD"] and len(payers) == 9
    got = {}
    for i, a in enumerate(payers):
        tx = ex._tx()
        ex._chain(tx, T0 + i, cash=D("1.5"), cp=a)
        got[tx] = "REWARD"
    got[ex.deposit(T0 + 100, 20)] = "DEPOSIT"
    assert types(ex, cfg, {}) == got
    ctx = cr.make_ctx(cfg, ex.wallet)
    rows = cr.build_rows(cr.tx_effects([cr.normalize_log(lg) for lg in ex.wallet_logs()], ctx), ctx, {})
    assert cr.reward_kinds(rows) == {"TAKER_REBATE": D("1.5"), "MAKER_REBATE": D(3), "REWARD": D(6), "YIELD": D(3)}


def test_several_markets_merged_in_one_transaction(cfg, ex):
    """一次合并两个还没有结算的市场（每个市场两侧等量、现金等于两边数量之和）：是合并。市场不认识的保持原样。"""
    a, b = ex.market(1, "btc-updown-15m-1780000200"), ex.market(2, "eth-updown-15m-1780000200")
    tx = ex._tx()
    ex._chain(tx, T0 + 60, cash=D(12), shares={**{t: D(-5) for t in ex.tokens(a)}, **{t: D(-7) for t in ex.tokens(b)}})
    assert types(ex, cfg, {tx: ADAPTER}) == {tx: "MERGE"}
    assert types(ex, cfg, {tx: ADAPTER}, closed=datetime(2026, 5, 28, 20, 0)) == {tx: "REDEEM"}
    ex.markets.pop(b)                                         # 查不到其中一个市场：只看链上的样子，按赎回
    assert types(ex, cfg, {tx: ADAPTER}) == {tx: "REDEEM"}


@pytest.mark.parametrize("sign", [-1, 1])
def test_the_cash_of_a_joint_merge_or_split_follows_the_shares(cfg, ex, sign):
    """一笔交易合并（拆分）两个市场，一个 5 份、一个 7 份：现金 12 按份额分给两个市场，不是平分。总数对，逐市场的盈亏原来是错的。"""
    a, b = ex.market(1, "btc-updown-15m-1780000200"), ex.market(2, "eth-updown-15m-1780000200")
    ex._chain(ex._tx(), T0 + 60, cash=D(-12 * sign), shares={**{t: D(5 * sign) for t in ex.tokens(a)}, **{t: D(7 * sign) for t in ex.tokens(b)}})
    ctx = cr.make_ctx(cfg, ex.wallet)
    meta = {t: {"condition_id": c} for c in (a, b) for t in ex.tokens(c)}
    eff = cr.tx_effects([cr.normalize_log(lg) for lg in ex.wallet_logs()], ctx)
    eff[0]["type"] = "MERGE" if sign < 0 else "SPLIT"
    got = {c: sum(r["usdc"] for r in cr.build_rows(eff, ctx, meta) if r["condition_id"] == c) for c in (a, b)}
    assert got == {a: D(-5 * sign), b: D(-7 * sign)}, got


def test_mistakes_in_the_address_lists_are_reported(cfg, ex):
    """地址写错时要报错：悄悄忽略的话，返佣会变成充值、赎回会变成转出。"""
    a = "0x" + "0" * 38 + "7b"

    def payers(value):
        return cr.make_ctx(cfg.with_overrides({"chain.recover.reward_senders": value}), ex.wallet).reward_senders
    assert payers({a.upper().replace("X", "x"): "YIELD"}) == {a: "YIELD"}
    assert payers({123: "YIELD"}) == {a: "YIELD"}              # YAML 里没有加引号的 0x… 读出来是整数
    assert payers({a: None}) == payers({}) == payers(None) == {}         # 写成空的：去掉这个地址
    with pytest.raises(cr.RecoverUsageError, match="地址: 类别"):
        payers([a])
    with pytest.raises(cr.RecoverUsageError, match="现在有 REBATE"):
        payers({a: "REBATE"})
    with pytest.raises(cr.RecoverUsageError, match="reward_senders 里的 0x12 不是地址"):
        payers({"0x12": "YIELD"})
    with pytest.raises(cr.RecoverUsageError, match="burn_sinks 里的 redeem_manual 不是地址"):
        cr.make_ctx(cfg.with_overrides({"chain.recover.burn_sinks": ["redeem_manual"]}), ex.wallet)

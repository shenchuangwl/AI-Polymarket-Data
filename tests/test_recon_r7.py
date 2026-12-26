"""真实盈亏核对与逐交易对照的回归测试：手续费用同一把尺判、归因要有证据。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import csv
from decimal import Decimal as D

import pytest

from pm_data import chain_recover as cr
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V1, EXCHANGE_V2, OTHER, REWARDER, T0
from tests.test_chain_recover import check, rc_cfg, recover, small_wallet
from tests.test_pnl_recon import items, out_dir
from tests.test_recon_r3 import stats_over
from tests.test_recon_r4 import EXPLAINED, FAIL, PENDING, REVIEW, UNEXPLAINED, WITHIN, large_fills, v1_wallet

HUMAN = "差异（待人工复核）"


def by_tx(d) -> dict[str, dict]:
    with open(d / "chain_vs_api.csv", encoding="utf-8", newline="") as fh:
        return {r["tx_hash"]: r for r in csv.DictReader(fh)}


# ------------------------------------------------------------------ 逐交易对照：哪些小差额是接口的小数位数造成的
@pytest.mark.parametrize("ts,net,equal", [
    (1770681600, "5.9136", True),                       # 2026-02-10：按费率表算 0.0864，截到 4 位小数
    (1770681600, "5.9137", True),                       # 差一个截断单位：接口的价格只有 10 位小数，算出来的数可能刚好跨过截断点
    (1770681600, "5.9135", True),                       # 反过来：实收的手续费比算的多一个单位，官方的手续费也多这么多
    (1770681600, "5.9138", False),                      # 差两个：不是截断造成的
    (1770681600, "5.9134", False),
    (1773100800, "5.91361", True),                      # 2026-03-10：最小单位是 0.00001
    (1773100800, "5.91362", False)])
def test_a_fee_one_unit_off_the_schedule_is_equal_and_counted(cfg, ex, ts, net, equal):
    v1_wallet(ex, net=net, ts=ts)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet, from_block=80_000_000)
    api, rec = check(res, "chain_vs_api"), res["reconciliation"]
    off = D(net) != D("5.9136")
    assert (api["status"], api["mismatch"], api["fee_step"]) == \
        (("passed", 0, int(off)) if equal else ("failed", 1, 0)), api["detail"]
    assert (rec["verdict"], res["exit_code"]) == ((PENDING, 0) if equal else (FAIL, 4)), rec["summary"]
    it = items(out_dir(e, ex))
    if equal and off:
        assert "最小单位" in api["detail"] and str(abs(D(net) - D("5.9136"))) in api["detail"], api["detail"]
        assert {it[k]["status"] for k in ("卖出金额", "已实现盈亏", "成交盈亏合计", "当前现金余额", "手续费")} == {EXPLAINED}
        for k in ("卖出金额", "已实现盈亏"):                 # 原因是手续费差一个最小单位，不是接口的小数位数
            assert "最小单位" in it[k]["reason"] and "只有 6 位" not in it[k]["reason"], it[k]
        md = (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")
        line = next(ln for ln in md.splitlines() if ln.startswith("- 逐交易对照"))
        assert "逐笔相等" not in line and "最小单位" in line, line      # 写在“精确成立的”一层里，不能说成分毫不差
    e.storage.close()


@pytest.mark.parametrize("off,equal", [("0.000002", True), ("0.000004", False)])
def test_a_deposit_listed_in_several_rows_may_lose_a_millionth_in_each(cfg, ex, off, equal):
    """接口把一笔充值分成 3 行，每行的金额各截掉一点零头（真实例子：8 行，合计少 0.000002）。每行最多差 0.000001。"""
    small_wallet(ex)
    tx = ex._tx()
    for part in ("100", "200", str(D("323.584270") - D(off))):
        ex._act(T0 + 5, "DEPOSIT", tx, size=float(part), usdc_size=float(part))
    ex._chain(tx, T0 + 5, cash=D("623.584270"), cp=OTHER)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    api, it = check(res, "chain_vs_api"), items(out_dir(e, ex))
    assert (api["status"], api["mismatch"]) == (("passed", 0) if equal else ("failed", 1))
    assert by_tx(out_dir(e, ex))[tx]["cash_equal"] == str(equal).lower()
    assert it["充值合计"]["status"] == (EXPLAINED if equal else UNEXPLAINED), it["充值合计"]
    assert res["exit_code"] == (0 if equal else 4), res["reconciliation"]["summary"]
    if equal:
        assert "小数" in it["充值合计"]["reason"] and "归类不同" not in it["充值合计"]["reason"]
    e.storage.close()


def test_one_transaction_that_does_not_match_leaves_the_others_their_reason(cfg, ex):
    """返佣的付款地址不在配置里（链上记成充值），另有一笔卖出两边差 0.5。返佣那一行的差额只涉及返佣的交易，两边现金相等，原因就是归类
    不同；修复前因为别的交易不相等，它也成了“没有逐笔核实”。整个核对照样不通过。"""
    s = small_wallet(ex)
    ex.chain[s["tx"]["sell2"]]["cash"] += D("0.5")
    e = make_env(rc_cfg(cfg, **{"chain.recover.reward_senders": {"0x" + "9" * 40: "REWARD"}}), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it, api = items(out_dir(e, ex)), check(res, "chain_vs_api")
    assert api["status"] == "failed" and api["mismatch"] == 1
    assert it["返佣和奖励"]["status"] == EXPLAINED and "归类不同" in it["返佣和奖励"]["reason"], it["返佣和奖励"]
    assert it["充值合计"]["status"] == EXPLAINED, it["充值合计"]
    sold = it["卖出金额"]
    assert sold["status"] == UNEXPLAINED and s["tx"]["sell2"] in sold["reason"], sold
    assert it["当前现金余额"]["status"] == UNEXPLAINED
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (FAIL, 4)
    e.storage.close()


# ------------------------------------------------------------------ 旧合约的手续费
@pytest.mark.parametrize("exchange,log_fee,known", [
    (EXCHANGE_V2, None, True), (EXCHANGE_V1, "0", True),
    (EXCHANGE_V1, "0.00001", True),                     # 日志里的手续费合计在取整容差之内：说不上是它造成的
    (EXCHANGE_V1, "0.5", False)])
def test_rounding_keeps_its_reason_unless_old_contract_fees_could_be_it(cfg, ex, exchange, log_fee, known):
    """官方多算 0.015，按官方算法复算正好等于官方。另有一笔挂单成交在旧合约上、没有手续费：没有东西可以混淆，不能因为它就说没有找到
    原因。日志里的手续费比取整容差大时照旧不认：官方要是没有扣它，差的就是手续费。"""
    large_fills(ex)
    m = ex.market(9, "will-something-happen", prices=("1", "0"))
    ex.trade(T0 + 5, m, 0, "BUY", 10, "0.5", exchange=exchange, role="maker", v1_log_fee=log_fee)
    ex.redeem(T0 + 950, m, 0, 10, 10)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["成交盈亏合计"]
    assert D(row["diff"]) == D("-0.015")
    assert (row["status"] == EXPLAINED, res["exit_code"]) == (known, 0 if known else 4), row
    e.storage.close()


def fee_wallet(ex, official_fee: str, ledger_fee: bool = False) -> None:
    """新合约上实付手续费 4；旧合约上卖出 100 份，日志里的手续费 5。ledger_fee：旧合约那一笔在收费时期，实付 3.6（接口账本按费率表
    算得出）；否则全部退还，实付 0。"""
    ts = 1770681600 if ledger_fee else T0
    m = ex.market(1, "btc-updown-15m-1770681600" if ledger_fee else "btc-updown-15m-1780000200", prices=("1", "0"),
                  feeType="crypto_15_min", **({"closedTime": "2026-02-10 00:15:00+00", "endDate": "2026-02-10T00:15:00Z"}
                                              if ledger_fee else {}))
    m2 = ex.market(2, "btc-updown-15m-1780000200" if ledger_fee else "eth-updown-15m-1780000200", prices=("1", "0"))
    ex.deposit(ts + 1, 1000)
    ex.trade(ts + 10, m, 0, "BUY", 100, "0.5", exchange=EXCHANGE_V1, role="maker")
    ex.trade(ts + 20, m, 0, "SELL", 100, "0.6", exchange=EXCHANGE_V1, role="taker", v1_log_fee="5",
             chain_cash="59.136" if ledger_fee else None)
    ex.trade(T0 + 30, m2, 0, "BUY", 200, "0.5", role="maker")
    ex.trade(T0 + 40, m2, 0, "SELL", 200, "0.6", usdc="116", role="taker")
    stats_over(ex, fees_paid=float(official_fee))


@pytest.mark.parametrize("official,ledger_fee,build,status", [
    ("-4", False, True, "一致"),
    ("-1", False, True, UNEXPLAINED), ("0", False, True, UNEXPLAINED),        # 旧合约只会让官方比链上多，不会少
    ("-6", False, True, UNEXPLAINED),                                         # 接口账本里旧合约实付是 0，多出来的 2 不是它
    ("-6", False, False, EXPLAINED),                                          # 没有接口账本：只知道不超过日志里的 5
    ("-9.1", False, False, WITHIN), ("-10.1", False, False, UNEXPLAINED),
    ("-4.864", True, True, EXPLAINED),                                        # 实付 0.864，官方算进去了
    ("-4.5", True, True, WITHIN), ("-4.87", True, True, WITHIN),              # 官方少算了一部分、多算了一点：都没有原因，但不到 1 USDC
    ("-5.9", True, True, UNEXPLAINED)])
def test_old_contract_fees_explain_only_what_they_can(cfg, ex, official, ledger_fee, build, status):
    fee_wallet(ex, official, ledger_fee)
    e = make_env(rc_cfg(cfg), ex)
    if build:
        run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet, from_block=80_000_000)
    row = items(out_dir(e, ex))["手续费"]
    assert D(row["chain"]) == 4 and row["status"].startswith(status), row
    if status == EXPLAINED:
        assert "旧合约" in row["reason"] and "没有找到原因" not in row["reason"], row
    if status in (UNEXPLAINED, WITHIN):
        assert "没有找到原因" in row["reason"] and res["exit_code"] == 4, row
    if status == UNEXPLAINED:
        assert res["reconciliation"]["verdict"] == FAIL
    e.storage.close()


@pytest.mark.parametrize("size,extra,status,verdict,code", [
    (10000, "0", EXPLAINED, PENDING, 0),
    (10000, "0.00001", EXPLAINED, PENDING, 0),              # 真实钱包有上万笔旧合约成交，官方的合计比逐笔实付的多百万分之几
    (10000, "0.0289", WITHIN, REVIEW, 4),                   # 真实例子：756.96 里多 0.0289
    (10000, "-0.05", WITHIN, REVIEW, 4),                    # 官方少算：同样没有找到原因，不能说是旧合约造成的
    (10000, "1.2", UNEXPLAINED, FAIL, 4), (10000, "-1.2", UNEXPLAINED, FAIL, 4),       # 手续费 86.4，不到 100：标准是 1 USDC
    (20000, "1.2", WITHIN, REVIEW, 4), (20000, "2", UNEXPLAINED, FAIL, 4)])            # 手续费 172.8：标准是 1%
def test_a_fee_difference_is_judged_like_the_profit(cfg, ex, size, extra, status, verdict, code):
    """旧合约实付的手续费在接口账本里，加上它再与官方比。剩下的差额只要不是小数位数能造成的，就没有找到原因：在判定标准之内转人工，
    超出是未通过，与成交盈亏同一个标准。修复前官方多出 0.00001 就是“未通过”，少算多少都写成已解释。"""
    fee = D(size) * D("0.00864")
    v1_wallet(ex, size, str(D(size) * D("0.6") - fee), str(size // 25))
    pnl = ex.user_stats()["all_time_pnl"]["position_pnl"]
    said = fee + D(extra)
    stats_over(ex, fees_paid=-float(said), trade_pnl=float(D(str(pnl)) + said))
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet, from_block=80_000_000)
    it, rec = items(out_dir(e, ex)), res["reconciliation"]
    assert it["手续费"]["status"] == status, it["手续费"]
    assert it["扣手续费前的盈亏"]["status"] == status, it["扣手续费前的盈亏"]
    assert (rec["verdict"], res["exit_code"]) == (verdict, code), rec["summary"]
    if status == WITHIN:
        assert "手续费与官方相差" in rec["summary"] and "成交盈亏与官方相差" not in rec["summary"], rec["summary"]
        assert "判定标准" in it["手续费"]["reason"], it["手续费"]
    e.storage.close()


def test_trades_the_official_misses_are_not_hidden_behind_old_contract_fees(cfg, ex):
    """真实例子：旧合约实付 1,548.09，官方又漏记了 7 笔新合约的成交，手续费少 309.09。官方仍比链上多 1,239.00，修复前写成“不超过旧
    合约实付的”，漏记的部分看不出来。加上旧合约实付的再比，少的那部分要写明是官方漏记的。"""
    fee_wallet(ex, "-4.864", ledger_fee=True)
    tx = next(t for t, c in ex.chain.items() if c["fills"] and c["fills"][0].get("fee") == D("4"))
    official_misses(ex, tx)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet, from_block=80_000_000)
    row = items(out_dir(e, ex))["手续费"]
    assert row["status"] == HUMAN and "官方少记了 1 笔" in row["reason"] and "少 4.000000" in row["reason"], row
    e.storage.close()


def test_a_maker_trade_on_the_old_contract_must_match_to_the_millionth(cfg, ex):
    """旧合约的挂单成交没有手续费：现金差 0.0001 不是截断能造成的。一个最小单位的余地只给按费率表算手续费的卖出。"""
    v1_wallet(ex)
    m = next(iter(ex.markets))
    ex.trade(1770681600 + 15, m, 1, "BUY", 10, "0.5", exchange=EXCHANGE_V1, role="maker", chain_cash="5.0001")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    api = check(recover(e, ex.wallet, from_block=80_000_000), "chain_vs_api")
    assert (api["status"], api["mismatch"], api["fee_step"]) == ("failed", 1, 0), api["detail"]
    e.storage.close()


@pytest.mark.parametrize("off,hint", [(1, False), (4, True)])
def test_many_fees_one_unit_off_point_at_the_schedule(cfg, ex, off, hint):
    """差一个最小单位的卖出偶尔有一笔是正常的；这类卖出里占得多，就不是价格的零头造成的，多半是费率表或小数位数设得不对。"""
    ts = 1770681600
    ex.deposit(ts + 1, 1000)
    for i in range(8):
        m = ex.market(i + 1, f"btc-updown-15m-{ts + 900 * i}", prices=("1", "0"), feeType="crypto_15_min",
                      closedTime="2026-02-12 00:15:00+00", endDate="2026-02-12T00:15:00Z")
        ex.trade(ts + 10 + i, m, 0, "BUY", 10, "0.5", exchange=EXCHANGE_V1, role="maker")
        ex.trade(ts + 100 + i, m, 0, "SELL", 10, "0.6", exchange=EXCHANGE_V1, role="taker", v1_log_fee="0.1",
                 chain_cash="5.9137" if i < off else "5.9136")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    api = check(recover(e, ex.wallet, from_block=80_000_000), "chain_vs_api")
    assert (api["status"], api["fee_step"], api["fee_step_cash"]) == ("passed", off, f"{off * D('0.0001'):.6f}"), api
    assert ("fees.fee_decimals" in api["detail"]) == hint, api["detail"]
    e.storage.close()


@pytest.mark.parametrize("off,status", [("0.000002", EXPLAINED), ("0.5", UNEXPLAINED)])
@pytest.mark.parametrize("old", [True, False])
def test_new_contract_fees_must_match_the_ledger_besides_the_old_ones(cfg, ex, old, off, status):
    """接口账本里旧合约实付的手续费是已知的缺口，不能把新合约那边对不上的也盖过去。价格位数造成的零头不算没有解释的差额。"""
    if old:
        fee_wallet(ex, "-4.864", ledger_fee=True)
    else:
        small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    n = e.storage.con.execute("UPDATE fact_trades SET fee_usdc = fee_usdc + ? WHERE side = ? AND fee_usdc IN (4, 0.05)",
                              [D(off), "SELL" if old else "BUY"]).fetchone()[0]
    recover(e, ex.wallet, from_block=80_000_000)
    row = items(out_dir(e, ex))["手续费"]
    assert n == 1 and row["status"] == status, row
    assert ("没有找到原因" in row["reason"]) == (status == UNEXPLAINED), row
    e.storage.close()


def test_old_contract_fees_are_no_reason_for_a_volume_difference(cfg, ex):
    """成交额两边用的都是扣手续费之前的数，与旧合约的手续费无关。"""
    fee_wallet(ex, "-4")
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"]["volume_usdc"] = float(D(str(st["all_time_pnl"]["volume_usdc"])) - 3)
        return st
    ex.user_stats = stats
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet)
    row = items(out_dir(e, ex))["成交额（不含手续费）"]
    assert row["status"] == UNEXPLAINED and "旧合约" not in row["reason"], row
    e.storage.close()


# ------------------------------------------------------------------ 官方笔数与链上不同，而原因已经知道
def official_misses(ex, tx: str) -> None:
    """官方统计漏了这笔成交：笔数、成交份额、成交额都少它的；盈亏照旧。"""
    real, fill = ex.user_stats, ex.chain[tx]["fills"][0]

    def stats():
        st = real()
        a = st["all_time_pnl"]
        a["trade_count"] -= 1
        a["volume"] = float(D(str(a["volume"])) - fill["shares"])
        a["volume_usdc"] = float(D(str(a["volume_usdc"])) - fill["cash"])
        # 官方的手续费是逐笔累计的，漏了这笔就少它的；官方的 trade_pnl = position_pnl + 手续费，跟着少（真实钱包如此）
        fee = D(str(fill.get("fee") or 0))
        a["fees_paid"] = float(D(str(a["fees_paid"])) + fee)
        a["trade_pnl"] = float(D(str(a["trade_pnl"])) - fee)
        return st
    ex.user_stats = stats


@pytest.mark.parametrize("gap, build, status", [("4", True, HUMAN), ("4.9", True, UNEXPLAINED), ("4.9", False, HUMAN), ("5.1", False, UNEXPLAINED),
                                                ("7.1", True, UNEXPLAINED), ("7.1", False, UNEXPLAINED)])
def test_refunded_fees_of_the_old_contract_do_not_widen_what_a_missed_trade_explains(cfg, ex, gap, build, status):
    """新合约实付手续费 4 和 3；旧合约日志里写着 5，全部退还了。官方漏记一笔（没有手续费的挂单），手续费却少 gap：一笔最多解释 4；没有接口
    账本、不知道退还了多少时才按 5 算，并且写明。官方的手续费成了负数的（gap 7.1），不是少记成交造成的。"""
    fee_wallet(ex, "-7")
    m2 = ex.market(2, "eth-updown-15m-1780000200", prices=("1", "0"))
    ex.trade(T0 + 50, m2, 0, "BUY", 150, "0.5", role="maker")
    ex.trade(T0 + 60, m2, 0, "SELL", 150, "0.6", usdc="87", role="taker")
    official_misses(ex, next(t for t, c in ex.chain.items() if c["fills"] and c["fills"][0]["shares"] == 200 and c["cash"] == -100))
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"]["fees_paid"] += float(gap)
        st["all_time_pnl"]["trade_pnl"] -= float(gap)
        return st
    ex.user_stats = stats
    e = make_env(rc_cfg(cfg), ex)
    if build:
        run_pipeline(e, ex.wallet)
    recover(e, ex.wallet, from_block=80_000_000)
    row = items(out_dir(e, ex))["手续费"]
    e.storage.close()
    assert D(row["chain"]) == 7 and status in row["status"], row
    if status == HUMAN:
        assert f"手续费最大的 1 笔合计 {5 if not build else 4}.000000" in row["reason"] and ("退还之前的数，实付的可能少得多" in row["reason"]) is not build, row
    else:
        assert "没有找到原因" in row["reason"], row


def test_an_official_count_that_misses_a_trade_is_named_and_left_to_a_person(cfg, ex):
    """链上每一笔都在，现金和份额与 balanceOf 相等，官方却少一笔：是官方少记。不能算通过，可也不是“没有解释”。"""
    s = small_wallet(ex)
    official_misses(ex, s["tx"]["sell2"])
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    count, it = check(res, "trade_count"), items(out_dir(e, ex))
    assert (count["status"], count.get("needs_review"), count["known"]) == ("not_checked", True, "official_undercounts")
    assert "官方少记了 1 笔" in count["detail"] and "未通过" not in count["detail"]
    for name in ("成交笔数", "成交份额", "成交额（不含手续费）"):
        assert it[name]["status"] == HUMAN and "官方少记" in it[name]["reason"], it[name]
    rec = res["reconciliation"]
    assert (rec["verdict"], res["status"], res["exit_code"]) == (REVIEW, "needs_review", 4), rec["summary"]
    assert "官方少记了 1 笔" in rec["summary"] and "没有核对" not in rec["summary"].split("一致")[0]
    e.storage.close()


def test_the_fee_of_a_trade_the_official_count_misses_is_not_unexplained(cfg, ex):
    """官方漏记的那笔是付了手续费的吃单：手续费少它的那份，扣手续费前的盈亏跟着少。原因与成交笔数是同一个，净盈亏不受影响。
    真实例子：官方的累计统计在 2026-08-07 漏记了一个钱包 10,052 笔成交，手续费少 444.73，盈亏只差 0.009%。"""
    s = small_wallet(ex)
    official_misses(ex, s["tx"]["buy"])
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it, rec = items(out_dir(e, ex)), res["reconciliation"]
    assert it["手续费"]["status"] == HUMAN and "官方少记了 1 笔" in it["手续费"]["reason"], it["手续费"]
    assert it["扣手续费前的盈亏"]["status"] == HUMAN, it["扣手续费前的盈亏"]
    assert it["成交盈亏合计"]["status"] not in (HUMAN, UNEXPLAINED), it["成交盈亏合计"]
    assert (rec["verdict"], res["exit_code"]) == (REVIEW, 4), rec["summary"]
    e.storage.close()


@pytest.mark.parametrize("more,status,verdict", [(0.06, WITHIN, REVIEW), (1.06, UNEXPLAINED, FAIL)])
def test_a_missing_official_trade_excuses_no_more_than_its_fee(cfg, ex, more, status, verdict):
    """少记 1 笔，手续费最多少最大的那一笔手续费；再少就没有原因了：在判定标准（1 USDC）之内转人工，超出是没有解释的差额。"""
    s = small_wallet(ex)
    official_misses(ex, s["tx"]["buy"])
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"]["fees_paid"] += more
        st["all_time_pnl"]["trade_pnl"] -= more             # 官方的 trade_pnl = position_pnl + 手续费
        return st
    ex.user_stats = stats
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["手续费"]
    assert row["status"] == status and "没有找到原因" in row["reason"], row
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, 4)
    e.storage.close()


@pytest.mark.parametrize("change", ["份额少得太多", "份额反而多", "余额对不上"])
def test_a_missing_official_trade_excuses_no_more_than_one_trade(cfg, ex, change):
    """少记 1 笔，份额最多少最大的那一笔；链上余额恒等式不成立时，说不准是谁少，照旧是未通过。"""
    s = small_wallet(ex)
    official_misses(ex, s["tx"]["sell2"])
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"]["volume"] += {"份额少得太多": -8, "份额反而多": 20}.get(change, 0)
        return st
    ex.user_stats = stats
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    if change == "余额对不上":
        real_balances = e.chain.erc1155_balances_at
        e.chain.erc1155_balances_at = lambda *a, **kw: {t: v - 1 if v else v for t, v in real_balances(*a, **kw).items()}
    res = recover(e, ex.wallet)
    it, count = items(out_dir(e, ex)), check(res, "trade_count")
    if change == "余额对不上":
        assert count["status"] == "failed" and it["成交笔数"]["status"] == UNEXPLAINED
    else:
        assert count["needs_review"] and it["成交份额"]["status"] == UNEXPLAINED, it["成交份额"]
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (FAIL, 4)
    e.storage.close()


@pytest.mark.parametrize("missed", ["两笔", "全部"])
def test_an_official_count_far_too_low_is_not_a_few_missed_trades(cfg, ex, missed):
    """少记也有上限：最多 1 笔，或者链上笔数的 1%（与总额的判定标准相同）。再多就是官方的数不对，照旧是未通过。"""
    s = small_wallet(ex)
    n = ex.user_stats()["all_time_pnl"]["trade_count"]
    gone = ["sell", "sell2"] if missed == "两笔" else []
    for name in gone:
        official_misses(ex, s["tx"][name])
    if missed == "全部":
        real = ex.user_stats

        def stats():
            st = real()
            st["all_time_pnl"]["trade_count"] = 0
            return st
        ex.user_stats = stats
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    count = check(recover(e, ex.wallet), "trade_count")
    assert n > 2 and count["status"] == "failed" and count.get("known") is None, count
    e.storage.close()


def test_an_official_count_with_the_repeated_rows_in_it_is_named(monkeypatch, capsys, tmp_path):
    """接口把一笔卖出按两个出块时刻各列了一次，官方的统计也算了两次。完整性报告已经写明这个原因，链上重建不能说“没有解释”。"""
    import json

    from pm_data import cli
    from tests.fixtures.fakeapi import FakeExchange
    from tests.test_chain_recover import cli_env
    ex = FakeExchange()
    s = small_wallet(ex)
    ex.relist(s["tx"]["sell"], T0 + 32, counted=True)
    base = cli_env(monkeypatch, tmp_path, ex)
    code = cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"])
    capsys.readouterr()
    res = json.loads((tmp_path / "d" / "chain_recovery" / ex.wallet / "chain_recovery.json").read_text(encoding="utf-8"))
    count = check(res, "trade_count")
    assert count["known"] == "official_counts_repeats" and count["needs_review"], count
    assert "官方多出来的 1 笔" in count["detail"] and "剔除" in count["detail"]
    it = items(tmp_path / "d" / "chain_recovery" / ex.wallet)
    assert it["成交笔数"]["status"] == HUMAN, it["成交笔数"]
    assert it["成交份额"]["status"] == HUMAN and "重复" in it["成交份额"]["reason"], it["成交份额"]
    assert code == 4


def repeat_env(monkeypatch, capsys, tmp_path, ex) -> tuple[int, dict, dict]:
    """命令行跑完整的一遍（重复的行要先由逐笔核对剔除）：返回 (退出码, chain_recovery.json, 逐项对比)。"""
    import json

    from pm_data import cli
    from tests.test_chain_recover import cli_env
    code = cli.main([*cli_env(monkeypatch, tmp_path, ex), "run", ex.wallet, "--sample", "0", "--chain"])
    capsys.readouterr()
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    return code, json.loads((d / "chain_recovery.json").read_text(encoding="utf-8")), items(d)


def official_repeats(ex, tx: str, **more) -> None:
    """接口把这笔成交又列了一遍，官方的累计统计也多算了一遍：笔数、份额、成交额、手续费都多它的；盈亏取自逐市场记录，照旧。"""
    real, fill = ex.user_stats, ex.chain[tx]["fills"][0]
    ex.relist(tx, T0 + 77)

    def stats():
        st = real()
        a = st["all_time_pnl"]
        a["trade_count"] += 1
        for key, v in (("volume", fill["shares"]), ("volume_usdc", fill["cash"]), ("fees_paid", -fill["fee"]),
                       ("trade_pnl", fill["fee"])):
            a[key] = float(D(str(a[key])) + v + D(str(more.get(key, 0))))
        return st
    ex.user_stats = stats


@pytest.mark.parametrize("name", ["buy", "buy_maker"])
def test_a_repeated_row_with_a_fee_explains_the_volume_and_the_fee(monkeypatch, capsys, tmp_path, name):
    """重复的那一行带手续费时，官方的成交额多的是“份额 × 价格”，不含手续费；手续费另外多一份。"""
    from tests.fixtures.fakeapi import FakeExchange
    ex = FakeExchange()
    s = small_wallet(ex)
    official_repeats(ex, s["tx"][name])
    code, res, it = repeat_env(monkeypatch, capsys, tmp_path, ex)
    assert check(res, "trade_count")["known"] == "official_counts_repeats"
    rows = ["成交笔数", "成交份额", "成交额（不含手续费）"] + (["手续费", "扣手续费前的盈亏"] if name == "buy" else [])
    assert {k: it[k]["status"] for k in rows} == dict.fromkeys(rows, HUMAN), {k: it[k]["reason"] for k in rows}
    assert "重复" in it["成交额（不含手续费）"]["reason"]
    assert (res["reconciliation"]["verdict"], code) == (REVIEW, 4), res["reconciliation"]["summary"]


def test_a_repeated_row_explains_only_its_own_shares(monkeypatch, capsys, tmp_path):
    from tests.fixtures.fakeapi import FakeExchange
    ex = FakeExchange()
    s = small_wallet(ex)
    official_repeats(ex, s["tx"]["buy_maker"], volume=3)
    code, res, it = repeat_env(monkeypatch, capsys, tmp_path, ex)
    assert it["成交份额"]["status"] == UNEXPLAINED and it["成交额（不含手续费）"]["status"] == HUMAN, it["成交份额"]
    assert (res["reconciliation"]["verdict"], code) == (FAIL, 4)


def test_two_repeated_rows_do_not_explain_one_extra_trade(monkeypatch, capsys, tmp_path):
    from tests.fixtures.fakeapi import FakeExchange
    ex = FakeExchange()
    s = small_wallet(ex)
    ex.relist(s["tx"]["sell2"], T0 + 78)
    official_repeats(ex, s["tx"]["buy_maker"])
    code, res, _ = repeat_env(monkeypatch, capsys, tmp_path, ex)
    count = check(res, "trade_count")
    assert (count["status"], count.get("known"), code) == ("failed", None, 4), count


@pytest.mark.parametrize("borne_out", [True, False])
def test_a_reason_that_the_totals_do_not_bear_out_is_only_possible(cfg, ex, borne_out):
    """官方少 1 笔，成交份额和成交额却与链上相等：说不上是漏了成交。照样转人工，但只写“可能”，并写明哪里对不上。"""
    s = small_wallet(ex)
    if borne_out:
        official_misses(ex, s["tx"]["sell2"])
    else:
        stats_over(ex, trade_count=ex.user_stats()["all_time_pnl"]["trade_count"] - 1)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    count = check(recover(e, ex.wallet), "trade_count")
    assert count["needs_review"] and "官方少记了 1 笔" in count["why"], count["why"]
    assert ("可能是官方少记了" in count["why"], "却不比链上少" in count["why"]) == (not borne_out, not borne_out), count["why"]
    e.storage.close()


def test_without_a_ledger_a_missing_official_trade_is_only_possible(cfg, ex):
    s = small_wallet(ex)
    official_misses(ex, s["tx"]["sell2"])
    e = make_env(rc_cfg(cfg), ex)
    count, it = check(recover(e, ex.wallet), "trade_count"), items(out_dir(e, ex))
    assert "可能是官方少记了 1 笔" in count["why"] and "没有接口账本" in count["why"], count["why"]
    assert "官方自己的成交列表" not in count["why"]
    assert it["成交份额"]["status"] == HUMAN and "可能是官方少记了 1 笔" in it["成交份额"]["reason"], it["成交份额"]
    e.storage.close()


def test_a_fill_missing_from_the_scan_is_not_blamed_on_a_repeated_row(monkeypatch, capsys, tmp_path):
    """官方的笔数是对的；扫描丢了一条成交日志（转账日志都在，余额恒等式照样成立），接口又恰好重复列了一笔。链上少的那一笔是自己漏的，
    不能写成“官方把重复的行算进去了”。"""
    from tests.fixtures.fakeapi import T_FILL_V1, T_FILL_V2, FakeExchange
    ex = FakeExchange()
    s = small_wallet(ex)
    ex.relist(s["tx"]["sell"], T0 + 32)
    lost = next((lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex.all_logs()
                if lg["transactionHash"] == s["tx"]["sell2"] and lg["topics"][0] in (T_FILL_V1, T_FILL_V2))
    ex.drop_logs = {"node-a.invalid": {lost}, "node-b.invalid": {lost}}
    code, res, _ = repeat_env(monkeypatch, capsys, tmp_path, ex)
    count = check(res, "trade_count")
    assert (count["status"], count.get("known"), code) == ("failed", None, 4), count
    assert "成交条数" in count["detail"] and "1 笔交易" in count["detail"], count["detail"]


def test_a_trade_put_back_from_the_chain_is_not_in_the_official_list(monkeypatch, capsys, tmp_path):
    """接口漏了一笔成交，由链上补回；官方的笔数也少它。这一笔不在官方的成交列表里，不能写“官方自己的成交列表同样有”。"""
    from tests.fixtures.fakeapi import FakeExchange
    ex = FakeExchange()
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 500)
    ex.trade(T0 + 10, m, 0, "BUY", 100, "0.5", role="maker")
    ex.trade(T0 + 20, m, 0, "BUY", 10, "0.55", role="maker", in_api=False)
    ex.redeem(T0 + 900, m, 0, 110, 110)
    _, res, _ = repeat_env(monkeypatch, capsys, tmp_path, ex)
    count = check(res, "trade_count")
    assert check(res, "chain_vs_api")["status"] == "passed" and count["known"] == "official_undercounts", count
    assert "官方自己的成交列表" not in count["why"], count["why"]


@pytest.mark.parametrize("n,said,known", [(1, 0, None), (200, 197, None), (200, 198, "official_undercounts")])
def test_how_many_trades_the_official_may_miss(cfg, ex, n, said, known):
    """最多 1 笔或者 1%；官方是 0 就是官方没有数，不管链上有几笔。"""
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 2000)
    for i in range(n):
        ex.trade(T0 + 10 + i, m, 0, "BUY", 5, "0.5", role="maker")
    ex.redeem(T0 + 900, m, 0, 5 * n, 5 * n)
    ex.stats_trade_count = said
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    count = check(res, "trade_count")
    assert count.get("known") == known and res["exit_code"] == 4, count
    assert count["status"] == ("not_checked" if known else "failed")
    e.storage.close()


@pytest.mark.parametrize("time_known", [False, True])
@pytest.mark.parametrize("sender_known", [True, False])
def test_what_was_not_compared_is_not_called_equal(cfg, ex, sender_known, time_known):
    """扫描从钱包的中途开始：起点之前的返佣只在接口账本里，没有对照过，不能写“两边的现金和份额都相等”；付款地址都在配置里时，也不能说是
    付款地址的缘故。起点区块的时间取不到时，更分不清那些交易是不在扫描范围里还是链上没有：这一行是“没有核对”。"""
    from pm_data.collectors.chain import NodeFailure
    m1, m2 = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0")), ex.market(2, "eth-updown-5m-1780000200", prices=("0", "1"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m1, 0, "BUY", 10, "0.5", role="maker")
    ex.trade(T0 + 20, m1, 0, "SELL", 10, "0.6", role="maker")
    ex.reward(T0 + 30, 2)
    ex.withdraw(T0 + 40, 103)
    start = ex.block(T0 + 10000)
    ex.deposit(T0 + 19990, 50)
    ex.trade(T0 + 20000, m2, 0, "BUY", 10, "0.5", role="maker")
    ex.trade(T0 + 20010, m2, 0, "SELL", 10, "0.4", role="maker")
    ex.reward(T0 + 20020, "1.5")
    over = {} if sender_known else {"chain.recover.reward_senders": {"0x" + "9" * 40: "REWARD"}}
    e = make_env(rc_cfg(cfg, **over), ex)
    run_pipeline(e, ex.wallet)
    real = e.chain.block_timestamp

    def block_timestamp(n):
        if int(n) == start and not time_known:
            raise NodeFailure("down")
        return real(n)
    e.chain.block_timestamp = block_timestamp
    res = recover(e, ex.wallet, from_block=start)
    for name in ("返佣和奖励", "充值合计"):
        row = items(out_dir(e, ex))[name]
        assert row["status"] == (EXPLAINED if time_known else "没有核对"), row
        assert "现金和份额全部相等" not in row["reason"] and ("早于扫描起点" if time_known else "分不清") in row["reason"], row
        if sender_known:
            assert "付款地址" not in row["reason"] and "归类不同" not in row["reason"], row
        else:
            assert "归类不同" in row["reason"], row        # 对照过的那一笔，原因照写
    assert res["reconciliation"]["verdict"] != PENDING
    e.storage.close()


def test_what_came_after_the_ledger_is_not_among_the_equal_ones(cfg, ex):
    """逐交易对照通过了，可是账本截止之后的那笔充值没有对照过：只能说“两边都有的这些交易”相等。"""
    from tests.test_recon_r3 import ledger_until
    small_wallet(ex)
    ex.deposit(T0 + 5000, 7)
    e = make_env(rc_cfg(cfg, **{"chain.recover.reward_senders": {"0x" + "9" * 40: "REWARD"}}), ex)
    ledger_until(e, ex.wallet, T0 + 4000)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["充值合计"]
    assert check(res, "chain_vs_api")["status"] == "passed" and row["status"] == EXPLAINED, row
    assert "晚于接口账本的截止时刻" in row["reason"] and "归类不同" in row["reason"], row
    assert "两边都有的这些交易" in row["reason"] and "全部相等" not in row["reason"], row
    e.storage.close()


@pytest.mark.parametrize("bad", [[4], [4, 5, 6], 5, None, [4, 7], [-1, 5], ["4", 5], [4.0, 5], [5, 4], [True, 5]])
def test_a_wrong_number_of_fee_decimals_is_a_usage_error(monkeypatch, capsys, tmp_path, bad):
    """小数位数写错会让每一笔旧合约卖出的手续费都算错：一开始就拒绝，说清楚要写成什么样。"""
    import yaml

    from pm_data import cli
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump({"fees": {"fee_decimals": bad}}), encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    code = cli.main(["--config", str(path), "--data-dir", str(tmp_path / "d"), "-q", "build", "0x" + "1" * 40])
    err = capsys.readouterr().err
    assert code == 2 and "fees.fee_decimals" in err and "[4, 5]" in err, err


def test_the_reason_a_count_is_off_is_only_looked_for_when_it_is_off(cfg, ex):
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    count = check(recover(e, ex.wallet), "trade_count")
    assert count["status"] == "passed" and count.get("known") is None and "needs_review" not in count
    e.storage.close()


assert cr and REWARDER                                       # 供上面的参数化用

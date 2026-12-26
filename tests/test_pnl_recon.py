"""真实盈亏核对报告（pnl_reconciliation.md / .csv）：一致项、差异项、差异原因、官方网页数字、三种结论。
SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import csv
import json
from decimal import Decimal as D

import pytest

from pm_data import cli, pnl_recon
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import T0 as T0_
from tests.test_chain_recover import check, rc_cfg, recover, small_wallet


def items(d) -> dict[str, dict]:
    with open(d / "pnl_reconciliation.csv", encoding="utf-8", newline="") as fh:
        return {r["item"]: r for r in csv.DictReader(fh) if r["section"] == "item"}


def markets(d) -> list[dict]:
    with open(d / "pnl_reconciliation.csv", encoding="utf-8", newline="") as fh:
        return [r for r in csv.DictReader(fh) if r["section"] == "market"]


def out_dir(e, ex):
    return e.cfg.data_dir / "chain_recovery" / ex.wallet


def test_report_lists_every_item_and_waits_for_the_page_numbers(cfg, ex):
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    out, pairing, summ = run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）" and res["exit_code"] == 0
    assert check(res, "pnl_reconciliation")["status"] == "not_checked"       # 不算通过，也不算未通过
    it = items(d)
    # 原来是 19 行；按 2026-12-24 的补充，官方的口径全部列出来比，多了 10 行（原有的 19 行先后不变）
    assert list(it) == ["成交笔数", "市场数", "买入金额", "卖出金额", "赎回金额", "拆分金额", "合并金额", "成交份额",
                        "成交额（不含手续费）", "手续费", "返佣和奖励", "其中吃单返佣", "已实现盈亏", "已结算未赎回",
                        "未实现盈亏", "扣手续费前的盈亏", "按官方算法复算（扣手续费前）", "成交盈亏合计", "扣手续费后的盈亏",
                        "排行榜盈亏", "含返佣的盈亏", "单个市场的最大盈利", "充值合计", "提现合计", "当前现金余额",
                        "现金恒等式：提现 − 充值 + 余额", "当前持仓市值", "已结算未赎回的获胜份额", "仍持有的失败份额"]
    assert (it["成交笔数"]["chain"], it["成交笔数"]["ledger"], it["成交笔数"]["official_api"]) == ("4", "4", "4")
    assert it["成交笔数"]["status"] == "一致" and it["成交笔数"]["official_page"] == "未提供"
    assert (it["买入金额"]["chain"], it["买入金额"]["ledger"]) == ("9.050000", "9.050000")
    assert (it["卖出金额"]["chain"], it["赎回金额"]["chain"], it["拆分金额"]["chain"], it["合并金额"]["chain"]) == \
        ("5.750000", "4.000000", "5.000000", "2.000000")
    assert it["手续费"]["chain"] == "0.100000" and it["返佣和奖励"]["chain"] == it["返佣和奖励"]["ledger"] == "1.500000"
    assert D(it["成交盈亏合计"]["chain"]) == D(it["成交盈亏合计"]["ledger"]) == D(it["成交盈亏合计"]["official_api"]) == D("2.7")
    assert D(it["含返佣的盈亏"]["chain"]) == D(it["含返佣的盈亏"]["official_api"]) == D("4.2")
    assert (it["充值合计"]["chain"], it["提现合计"]["chain"]) == ("200.000000", "50.000000")
    # 当前现金余额对的是链上 balanceOf：200 − 9.05 + 5.75 − 5 + 2 + 4 + 1.5 − 50
    assert it["当前现金余额"]["chain"] == it["当前现金余额"]["ledger"] == "149.200000" and "balanceOf" in it["当前现金余额"]["reason"]
    assert it["当前持仓市值"]["chain"] == "5.000000"
    assert (it["成交额（不含手续费）"]["chain"], it["成交额（不含手续费）"]["official_api"]) == ("14.800000", "14.800000")
    assert it["手续费"]["official_api"] == "0.100000"
    assert all(r["status"] in ("一致", "没有参考值") for r in it.values()), {k: v["status"] for k, v in it.items()}
    assert markets(d) == []
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    for text in ("## 口径", "## 一致项", "## 差异项", "没有差异项", "## 逐市场对比", "全部一致", "未提供",
                 "网页数字待人工复核", "FIFO", "充值、提现不算盈亏"):
        assert text in md, text
    assert pnl_recon.load_page(d) is None
    e.storage.close()


def test_page_values_are_saved_compared_and_decide_the_verdict(cfg, ex):
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    d.mkdir(parents=True)
    vals = pnl_recon.parse_page_values("profit_loss=2.70, predictions=4,volume=14.8,positions_value=5,note=手工读取")
    saved = pnl_recon.save_page(d, vals)
    assert saved["profit_loss"] == "2.70" and saved["note"] == "手工读取" and saved["read_at_utc"].endswith("+00:00")
    assert json.loads((d / "official_page.json").read_text(encoding="utf-8")) == saved
    res = recover(e, ex.wallet)
    assert res["reconciliation"]["verdict"] == "通过" and check(res, "pnl_reconciliation")["status"] == "passed"
    it = items(d)
    assert it["成交盈亏合计"]["official_page"] == "2.70" and it["成交笔数"]["official_page"] == "4"
    assert it["成交额（不含手续费）"]["official_page"] == "14.8" and it["当前持仓市值"]["official_page"] == "5"
    assert all(r["status"] == "一致" for k, r in it.items() if r["official_page"] not in ("未提供", "—"))
    # 只改其中一项：其余的保留
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=99"))
    assert pnl_recon.load_page(d)["predictions"] == "4"
    res = recover(e, ex.wallet)
    assert res["reconciliation"]["verdict"] == "未通过" and res["exit_code"] == 4
    bad = items(d)["成交盈亏合计"]
    assert bad["status"] == "差异（未解释）" and "网页" in bad["reason"] and bad["official_page"] == "99"
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "未解释" in md and "结论：**未通过**" in md
    # 网页上的“Predictions”如果是市场数，也认得出来
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=4.20,predictions=2"))
    res = recover(e, ex.wallet)
    it = items(d)
    assert res["reconciliation"]["verdict"] == "通过"
    assert it["市场数"]["official_page"] == "2" and it["含返佣的盈亏"]["official_page"] == "4.20"
    e.storage.close()


def test_page_values_reject_unknown_keys_and_non_numbers():
    with pytest.raises(ValueError, match="不认识"):
        pnl_recon.parse_page_values("profit=1")
    with pytest.raises(ValueError, match="不是数字"):
        pnl_recon.parse_page_values("profit_loss=abc")
    with pytest.raises(ValueError, match="键=值"):
        pnl_recon.parse_page_values("profit_loss")
    assert pnl_recon.parse_page_values("profit_loss=$1,234.50,predictions=2,158") == \
        {"profit_loss": "1234.50", "predictions": "2158"}                    # 千分位和货币符号可以照抄


def test_reward_from_an_unlisted_sender_is_a_difference_with_a_reason(cfg, ex):
    """付款地址不在配置里：链上只能把返佣记成充值。两边逐交易相等，差额来自归类不同，要写出原因。"""
    s = small_wallet(ex)
    e = make_env(rc_cfg(cfg, **{"chain.recover.reward_senders": []}), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    it = items(d)
    assert (it["返佣和奖励"]["chain"], it["返佣和奖励"]["ledger"], it["返佣和奖励"]["status"]) == \
        ("0.000000", "1.500000", "差异（已解释）")
    assert "归类不同" in it["返佣和奖励"]["reason"] and s["tx"]["reward"] in it["返佣和奖励"]["reason"]
    assert (it["充值合计"]["chain"], it["充值合计"]["ledger"], it["充值合计"]["status"]) == \
        ("201.500000", "200.000000", "差异（已解释）")
    assert it["成交盈亏合计"]["status"] == "一致"
    # 含返佣的盈亏少了这 1.5：原因同上，已解释，不影响结论
    assert it["含返佣的盈亏"]["status"] == "差异（已解释）" and D(it["含返佣的盈亏"]["diff"]) == D("-1.5")
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）"
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "## 差异项" in md and "没有差异项" not in md
    e.storage.close()


def test_market_where_the_official_record_differs_is_listed_with_its_reason(cfg, ex):
    s = small_wallet(ex)
    up1 = ex.tokens(s["m1"])[0]
    ex.official_overrides[up1] = D("9.99")                    # 这个市场链上已经没有剩余份额：盈亏就是现金流合计
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    ms = markets(d)
    assert len(ms) == 1 and ms[0]["item"] == "btc-updown-5m-1780000200"
    assert (D(ms[0]["chain"]), D(ms[0]["official_api"]), D(ms[0]["diff"])) == (D("-0.3"), D("6.99"), D("-7.29"))
    # 链上已清仓、官方不符：单列一种状态，不再自动算“已解释”；差额 7.29 超过上限 1.0，结论降为“待人工复核”
    assert ms[0]["status"] == "链上已清仓、官方不符" and "没有剩余份额" in ms[0]["reason"]
    tot = items(d)["成交盈亏合计"]
    assert tot["status"] == "差异（待人工复核）" and "1 个" in tot["reason"]
    assert res["reconciliation"]["verdict"] == "待人工复核" and "btc-updown-5m-1780000200" in res["reconciliation"]["summary"]
    assert check(res, "pnl_vs_official")["status"] == "failed" and res["exit_code"] == 4      # 总额超出标准，另一项会报
    e.storage.close()


def test_difference_on_a_market_with_unredeemed_shares_stays_unexplained(cfg, ex):
    s = small_wallet(ex)
    down2 = ex.tokens(s["m2"])[1]                             # 还持有 5 份没有赎回，链上按结算价估值
    ex.official_overrides[down2] = D("0")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    ms = markets(out_dir(e, ex))
    assert len(ms) == 1 and ms[0]["status"] == "差异（未解释）" and "结算价" in ms[0]["reason"]
    assert res["reconciliation"]["verdict"] == "未通过" and "pnl_reconciliation" in res["failed_checks"]
    e.storage.close()


def test_verdict_is_failed_when_the_chain_identity_does_not_hold(cfg, ex):
    s = small_wallet(ex)
    lost = next(lg for lg in ex.wallet_logs() if lg["transactionHash"] == s["tx"]["withdraw"])
    key = (lost["transactionHash"], int(lost["logIndex"], 16))
    ex.drop_logs = {"node-a.invalid": {key}, "node-b.invalid": {key}}
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert res["reconciliation"]["verdict"] == "未通过"
    row = items(out_dir(e, ex))["当前现金余额"]
    assert row["status"] == "差异（未解释）" and "balanceOf" in row["reason"]
    e.storage.close()


def test_official_position_sizes_are_cut_to_four_decimals_which_explains_a_tiny_holdings_difference(cfg, ex):
    """官方持仓的份额只保留 4 位小数，而且留有零头的持仓会被标成 CLOSED：持仓市值差一点点，要认得出这个原因。"""
    from tests.fixtures.fakeapi import T0
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    up = ex.tokens(m)[0]
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", "10.008888", "0.5")
    ex.redeem(T0 + 900, m, 0, 10, 10)                         # 剩下 0.008888 份赢的没有赎回
    real = ex.official_positions

    def truncated():
        rows = real()
        for r in rows:
            if r["token_id"] == up:
                r.update(status="CLOSED", redeemable=True, current_size=0.0088, current_value=0.0088)
        return rows
    ex.official_positions = truncated
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["当前持仓市值"]
    assert (row["chain"], row["official_api"], row["status"]) == ("0.008888", "0.008800", "差异（已解释）")
    assert "4 位小数" in row["reason"] and res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）"
    e.storage.close()
    # 差得多就不是这个原因了
    ex2 = type(ex)()
    m2 = ex2.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex2.deposit(T0 + 1, 100)
    ex2.trade(T0 + 10, m2, 0, "BUY", 10, "0.5")
    real2 = ex2.official_positions

    def emptied():
        rows = real2()
        for r in rows:
            r.update(current_value=0.0)
        return rows
    ex2.official_positions = emptied
    e2 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "other")), ex2)
    run_pipeline(e2, ex2.wallet)
    res2 = recover(e2, ex2.wallet)
    row2 = items(out_dir(e2, ex2))["当前持仓市值"]
    assert (row2["chain"], row2["official_api"], row2["status"]) == ("10.000000", "0.000000", "差异（未解释）")
    assert res2["reconciliation"]["verdict"] == "未通过"
    e2.storage.close()


# ============================================================================ 官方的全部口径、取整偏差、主页内嵌数据
ROUND_OK = "一致（差额在已解释的取整偏差之内）"
NEW_ITEMS = ["成交份额", "其中吃单返佣", "扣手续费前的盈亏", "按官方算法复算（扣手续费前）", "扣手续费后的盈亏", "排行榜盈亏",
             "单个市场的最大盈利", "现金恒等式：提现 − 充值 + 余额", "已结算未赎回的获胜份额", "仍持有的失败份额"]


def test_official_method_trade_pnl_uses_integer_truncated_weighted_average_prices():
    """整数截断的加权均价法：每笔价格 = 现金×10⁶÷份额取整；均价 = (旧均价×旧份额 + 价格×份额)÷新份额取整；
    平仓盈亏 = 份额×(结算价 − 均价)÷10⁶取整。全部按 10⁻⁶ 单位的整数算，向零取整。"""
    f = lambda blk, li, side, tok, cash, shares: {"block_number": blk, "log_index": li, "side": side, "token": tok,   # noqa: E731
                                                  "cash": D(cash), "shares": D(shares)}
    buys = [f(1, 0, "BUY", "A", "1", "3"), f(2, 0, "BUY", "A", "2", "3")]
    # 价格 333333、666666；均价 (333333×3 + 666666×3) ÷ 6 = 499999.5 -> 499999；按 1 结算：6 × (1 − 0.499999) = 3.000006
    assert pnl_recon.official_method_trade_pnl(buys, {"A": D(1)}) == D("3.000006")       # 不取整的精确值是 3.000000
    # 卖出 2 份收 1.5（价格 750000）：2 × (0.75 − 0.499999) = 0.500002；剩 4 份按 0 结算：−1.999996
    sold = buys + [f(3, 0, "SELL", "A", "1.5", "2")]
    assert pnl_recon.official_method_trade_pnl(sold, {"A": D(0)}) == D("-1.499994")
    assert pnl_recon.official_method_trade_pnl(list(reversed(sold)), {"A": D(0)}) == D("-1.499994")   # 按链上先后排，不看输入顺序
    assert pnl_recon.official_method_trade_pnl(sold, {}) == D("0.500002")                # 没结算的代币只算已平掉的部分
    # 向零取整：1.5 份、均价 333333、按 0 结算 = −499999.5 -> −499999（不是 −500000）
    assert pnl_recon.official_method_trade_pnl([f(1, 0, "BUY", "B", "0.5", "1.5")], {"B": D(0)}) == D("-0.499999")
    assert pnl_recon.official_method_trade_pnl([], {}) == D(0)


def test_report_compares_every_official_figure_and_puts_the_headline_caveat_first(cfg, ex):
    """官方的口径全部列出来比；报告最前面写明：个人主页上显示的盈亏是扣手续费前的 trade_pnl，不是净盈利。"""
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    it = items(d)
    assert [k for k in it if k in NEW_ITEMS] == NEW_ITEMS
    assert (it["成交份额"]["chain"], it["成交份额"]["official_api"], it["成交份额"]["status"]) == \
        ("29.000000", "29.000000", "一致")
    assert (it["其中吃单返佣"]["chain"], it["其中吃单返佣"]["official_api"]) == ("1.500000", "1.500000")
    # 扣手续费前 = 成交盈亏合计 2.7 + 手续费 0.1；扣手续费后对 realized_pnl；排行榜的 pnl
    assert (it["扣手续费前的盈亏"]["chain"], it["扣手续费前的盈亏"]["official_api"], it["扣手续费前的盈亏"]["status"]) == \
        ("2.800000", "2.800000", "一致")
    assert (it["扣手续费后的盈亏"]["chain"], it["扣手续费后的盈亏"]["official_api"]) == ("2.700000", "2.700000")
    assert (it["排行榜盈亏"]["chain"], it["排行榜盈亏"]["official_api"], it["排行榜盈亏"]["status"]) == \
        ("2.700000", "2.700000", "一致")
    assert (it["单个市场的最大盈利"]["chain"], it["单个市场的最大盈利"]["official_api"]) == ("3.000000", "3.000000")
    # 这个钱包有拆分和合并：按官方算法的复算只覆盖订单成交和结算，不适用，写明原因
    assert it["按官方算法复算（扣手续费前）"]["chain"] == "—" and "拆分" in it["按官方算法复算（扣手续费前）"]["reason"]
    # 现金恒等式：提现 50 − 充值 200 + 余额 149.2 = −0.8 = 含返佣的盈亏 4.2 − 持仓市值 5
    row = it["现金恒等式：提现 − 充值 + 余额"]
    assert row["chain"] == "-0.800000" and row["status"] == "一致" and "4.200000" in row["reason"] and "5.000000" in row["reason"]
    assert it["已结算未赎回的获胜份额"]["chain"] == "5.000000" and "1 个代币" in it["已结算未赎回的获胜份额"]["reason"]
    assert it["仍持有的失败份额"]["chain"] == "0.000000"
    assert "买入 2 条" in it["成交笔数"]["reason"] and "卖出 2 条" in it["成交笔数"]["reason"]
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    first = md.split("\n\n")[1]                                   # 标题之后的第一段
    assert "个人主页上显示的盈亏是扣手续费前的 `trade_pnl`" in first and "不是净盈利" in first
    assert "2.800000" in first and "2.700000" in first and "0.100000" in first
    for name in ("trade_pnl", "fees_paid", "realized_pnl", "taker_rebate", "economic_pnl", "volume", "volume_usdc",
                 "trade_count", "trades", "biggest_win", "排行榜"):
        assert name in md, name
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）"
    e.storage.close()


def simple_wallet(ex) -> dict:
    """只有订单成交和赎回的钱包（没有拆分、合并）：按官方算法的复算适用。"""
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0_ + 1, 100)
    ex.trade(T0_ + 10, m, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.trade(T0_ + 20, m, 0, "BUY", 6, "0.25")
    ex.trade(T0_ + 30, m, 0, "SELL", 4, "0.7", usdc="2.75")
    ex.redeem(T0_ + 900, m, 0, 12, 12)
    return {"m": m, "up": ex.tokens(m)[0]}


def test_differences_inside_the_rounding_tolerance_are_consistent_and_larger_ones_are_not(cfg, ex):
    """官方数值带有均价取整造成的累计偏差：|差额| ≤ 成交笔数 × 0.000005 时标“一致（差额在已解释的取整偏差之内）”。"""
    s = simple_wallet(ex)
    # 精确值：成交盈亏 2.75 + 12 − 5.05 − 1.5 = 8.2，扣手续费前 8.3。官方的三个口径都多 0.000012（3 笔成交，容差 0.000015）
    ex.official_overrides[s["up"]] = D("8.200012")
    e = make_env(rc_cfg(cfg), ex)
    assert e.cfg.get("reconcile.official_rounding_per_fill") == "0.000005"
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    for name, chain, official in (("扣手续费前的盈亏", "8.300000", "8.300012"), ("成交盈亏合计", "8.200000", "8.200012"),
                                  ("扣手续费后的盈亏", "8.200000", "8.200012"), ("排行榜盈亏", "8.200000", "8.200012"),
                                  ("含返佣的盈亏", "8.200000", "8.200012")):
        assert (it[name]["chain"], it[name]["official_api"], it[name]["diff"], it[name]["status"]) == \
            (chain, official, "-0.000012", ROUND_OK), name
        assert "3 笔成交" in it[name]["reason"] and "0.000015" in it[name]["reason"], name
    # 这个钱包没有拆分、合并：按官方算法复算得出数字，并写明官方的实现没有公开
    redo = it["按官方算法复算（扣手续费前）"]
    assert redo["chain"] == "8.300000" and redo["status"] == ROUND_OK and "没有公开" in redo["reason"]
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）" and res["reconciliation"]["unexplained"] == 0
    md = (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "取整" in md and ROUND_OK in md and "reconcile.official_rounding_per_fill" in md
    e.storage.close()
    # 超出容差：不算一致，回到原来的差异判断
    ex2 = type(ex)()
    s2 = simple_wallet(ex2)
    ex2.official_overrides[s2["up"]] = D("8.2001")                # 多 0.0001，超过 3 × 0.000005
    e2 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "beyond")), ex2)
    run_pipeline(e2, ex2.wallet)
    recover(e2, ex2.wallet)
    it2 = items(out_dir(e2, ex2))
    assert all(it2[name]["status"].startswith("差异") for name in ("扣手续费前的盈亏", "成交盈亏合计", "扣手续费后的盈亏"))
    e2.storage.close()


# ---------------------------------------------------------------------------- 主页内嵌数据（--page-fetch）
def test_profile_page_parser_joins_the_stream_fragments_and_reads_proxy_stats():
    from tests.fixtures.fakeapi import profile_page_html
    html = profile_page_html({"trades": 12, "largestWin": 3.25, "views": 1, "joinDate": "2026-01-02T03:04:05.000Z",
                              "volume": 29.5, "headlinePnl": 2.8, "takerRebateEarned": 1.5, "makerRebateEarned": 0},
                             positions_value=0.75)
    assert html.count("self.__next_f.push") >= 3 and '"proxyStats"' not in html      # 页面里是转义过的片段，而且被切开了
    got = pnl_recon.parse_profile_page(html)
    assert got == {"trades": "12", "largestWin": "3.25", "volume": "29.5", "headlinePnl": "2.8",
                   "takerRebateEarned": "1.5", "makerRebateEarned": "0", "joinDate": "2026-01-02T03:04:05.000Z",
                   "positionsValue": "0.75"}
    with pytest.raises(ValueError, match="流式数据"):
        pnl_recon.parse_profile_page("<html><body>Access denied</body></html>")
    with pytest.raises(ValueError, match="proxyStats"):
        pnl_recon.parse_profile_page(html.replace('proxy"])', 'other"])'))      # 页面结构变了：找不到这个对象


def test_page_fetch_writes_the_embedded_numbers_next_to_the_manual_ones_and_they_decide_the_verdict(
        monkeypatch, capsys, tmp_path):
    from tests.fixtures.fakeapi import FakeExchange
    from tests.test_chain_recover import cli_env
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    assert cli.main([*base, "chain-recover", ex.wallet, "--page-fetch"]) == 0
    out = capsys.readouterr().out
    assert "主页内嵌数据" in out and "headlinePnl=2.8" in out
    assert "真实盈亏核对：通过" in out and "待人工复核" not in out.split("真实盈亏核对：")[-1]
    doc = json.loads((d / "official_page.json").read_text(encoding="utf-8"))
    emb = doc["page_embedded"]
    assert emb["source"] == "page_embedded" and emb["read_at_utc"].endswith("+00:00") and "error" not in emb
    assert (emb["headlinePnl"], emb["trades"], emb["volume"], emb["takerRebateEarned"], emb["positionsValue"]) == \
        ("2.8", "2", "29", "1.5", "0")
    assert emb["url"].endswith("/profile/" + ex.wallet)
    req = ex.profile_requests[-1]
    assert "Mozilla/5.0" in req["user-agent"] and len(ex.profile_requests) == 1          # 浏览器 User-Agent，只发一次
    it = items(d)
    assert it["扣手续费前的盈亏"]["page_embedded"] == "2.8" and it["市场数"]["page_embedded"] == "2"
    assert it["成交份额"]["page_embedded"] == "29" and it["其中吃单返佣"]["page_embedded"] == "1.5"
    assert it["单个市场的最大盈利"]["page_embedded"] == "3" and it["当前持仓市值"]["page_embedded"] == "0"
    assert it["成交盈亏合计"]["page_embedded"] == "—"             # 主页显示的不是净盈利
    assert all(r["status"] in ("一致", "没有参考值") for r in it.values()), {k: v["status"] for k, v in it.items()}
    assert "已结算未赎回" in it["当前持仓市值"]["reason"]          # 主页的 positionsValue 不含已结算未赎回的份额
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "主页内嵌数据" in md and "headlinePnl" in md and "结论：**通过**" in md
    # 手工填写的值单独一栏，两者并存
    assert cli.main([*base, "chain-recover", ex.wallet, "--page-values", "profit_loss=2.80,predictions=2"]) == 0
    doc = json.loads((d / "official_page.json").read_text(encoding="utf-8"))
    assert doc["source"] == "manual" and doc["profit_loss"] == "2.80" and doc["page_embedded"]["headlinePnl"] == "2.8"
    it = items(d)
    assert it["扣手续费前的盈亏"]["official_page"] == "2.80" and it["扣手续费前的盈亏"]["page_embedded"] == "2.8"
    assert it["市场数"]["official_page"] == "2"


def test_page_fetch_failure_does_not_fail_the_command_and_leaves_the_page_for_manual_review(
        monkeypatch, capsys, tmp_path):
    from tests.fixtures.fakeapi import FakeExchange
    from tests.test_chain_recover import cli_env
    for n, (broken, why) in enumerate((({"profile_status": 403}, "HTTP 403"),
                                       ({"profile_html": "<html><script>self.__next_f.push([1,\"a:{}\"])</script></html>"},
                                        "proxyStats"))):
        ex = FakeExchange()
        small_wallet(ex)
        for k, v in broken.items():
            setattr(ex, k, v)
        (tmp_path / f"run{n}").mkdir()
        base = cli_env(monkeypatch, tmp_path / f"run{n}", ex)
        d = tmp_path / f"run{n}" / "d" / "chain_recovery" / ex.wallet
        assert cli.main([*base, "chain-recover", ex.wallet, "--page-fetch"]) == 0          # 不报错退出
        out = capsys.readouterr().out
        assert "页面数据读取失败" in out and why in out
        assert "真实盈亏核对：通过（网页数字待人工复核）" in out
        emb = json.loads((d / "official_page.json").read_text(encoding="utf-8"))["page_embedded"]
        assert emb["source"] == "page_embedded" and why in emb["error"] and "headlinePnl" not in emb
        it = items(d)
        assert it["扣手续费前的盈亏"]["page_embedded"].startswith("页面数据读取失败（") and why in it["扣手续费前的盈亏"]["page_embedded"]
        md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
        assert "页面数据读取失败" in md and "网页数字待人工复核" in md
        monkeypatch.undo()


def test_embedded_headline_that_matches_nothing_is_an_unexplained_difference(monkeypatch, capsys, tmp_path):
    from tests.fixtures.fakeapi import FakeExchange
    from tests.test_chain_recover import cli_env
    ex = FakeExchange()
    small_wallet(ex)
    ex.profile_overrides = {"headlinePnl": 9.99}
    base = cli_env(monkeypatch, tmp_path, ex)
    assert cli.main([*base, "chain-recover", ex.wallet, "--page-fetch"]) == 4
    row = items(tmp_path / "d" / "chain_recovery" / ex.wallet)["扣手续费前的盈亏"]
    assert row["page_embedded"] == "9.99" and row["status"] == "差异（未解释）" and "主页内嵌数据" in row["reason"]
    assert "真实盈亏核对：未通过" in capsys.readouterr().out


# ============================================================================ 仍在交易的钱包：算到官方截止区块再比
def official_as_of(ex, cut_ts: int, drop: tuple = (), **over) -> None:
    """让假交易所的官方统计只算到 cut_ts（真实的 /v2/user-stats 只统计到它的 source_block）。逐市场的
    /v2/positions 仍然是实时的。over：改掉 all_time_pnl 里的某几个数；drop：去掉某几个字段。"""
    real = ex.user_stats

    def stats():
        act, trades = ex.activity, ex.trades
        ex.activity = [r for r in act if r["timestamp"] <= cut_ts]
        ex.trades = [r for r in trades if r["timestamp"] <= cut_ts]
        try:
            st = real()
        finally:
            ex.activity, ex.trades = act, trades
        st["all_time_pnl"].update(source_block=ex.block(cut_ts), timestamp=cut_ts, **over)
        for k in drop:
            st["all_time_pnl"].pop(k, None)
        return st
    ex.user_stats = stats


def active_wallet(ex) -> dict:
    """官方截止（T0 + 5000）之前做完一个市场，之后又做了一个：两边的盈亏、手续费、成交额、笔数都不一样。"""
    m1 = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    m2 = ex.market(2, "btc-updown-5m-1780006000", prices=("1", "0"))
    ex.deposit(T0_ + 1, 100)
    ex.trade(T0_ + 10, m1, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.redeem(T0_ + 900, m1, 0, 10, 10)
    ex.trade(T0_ + 6000, m2, 0, "BUY", 20, "0.5", usdc="10.1")
    ex.redeem(T0_ + 7000, m2, 0, 20, 20)
    return {"m1": m1, "m2": m2, "cut": T0_ + 5000}


def test_wallet_still_trading_is_compared_at_the_official_cutoff_block(cfg, ex):
    """官方统计截止之后链上还有交易：把链上的数字算到官方截止区块再比。那时两边相等，各项写明截止区块和那时的数。"""
    s = active_wallet(ex)
    official_as_of(ex, s["cut"])
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    cut = ex.block(s["cut"])
    pv = check(res, "pnl_vs_official")
    assert pv["status"] == "passed" and f"{cut:,}" in pv["detail"] and "4.950000" in pv["detail"]
    assert (pv["chain_trading_pnl"], pv["chain_trading_pnl_at_cutoff"], pv["official_position_pnl"]) == \
        ("14.850000", "4.950000", "4.950000")
    assert check(res, "trade_count")["status"] == "passed" and res["exit_code"] == 0
    it = items(out_dir(e, ex))
    for name, chain, at_cut in (("成交盈亏合计", "14.850000", "4.950000"), ("手续费", "0.150000", "0.050000"),
                                ("成交额（不含手续费）", "15.000000", "5.000000"), ("成交份额", "30.000000", "10.000000"),
                                ("扣手续费前的盈亏", "15.000000", "5.000000"), ("含返佣的盈亏", "14.850000", "4.950000")):
        row = it[name]
        assert (row["chain"], row["official_api"], row["status"]) == (chain, at_cut, "差异（已解释）"), name
        assert f"截止于区块 {cut:,}" in row["reason"] and at_cut in row["reason"], name
        assert D(row["diff"]) == 0, name                        # 差额是“算到截止区块的数 − 官方”
    assert (it["成交笔数"]["chain"], it["成交笔数"]["official_api"], it["成交笔数"]["status"]) == ("2", "1", "差异（已解释）")
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）" and res["reconciliation"]["unexplained"] == 0
    md = (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "算到官方截止区块" in md
    e.storage.close()


def test_official_numbers_that_differ_at_the_cutoff_block_are_not_explained_away(cfg, ex):
    """修复前：官方截止之后只要有一笔交易，盈亏、手续费、成交额、返佣相差多少都算“已解释”，累计盈亏一项只是
    “没有核对”，退出码 0。现在算到截止区块仍然对不上的，就是未解释的差异。"""
    s = active_wallet(ex)
    official_as_of(ex, s["cut"], position_pnl=4004.95, realized_pnl=4004.95, trade_pnl=4005.0, economic_pnl=4004.95,
                   fees_paid=-3.05, volume_usdc=9.0, wallet_income=7.0)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    pv = check(res, "pnl_vs_official")
    assert pv["status"] == "failed" and D(pv["diff"]) == D("-4000") and "pnl_vs_official" in res["failed_checks"]
    assert res["exit_code"] == 4 and res["reconciliation"]["verdict"] == "未通过"
    it = items(out_dir(e, ex))
    for name in ("成交盈亏合计", "手续费", "成交额（不含手续费）", "返佣和奖励"):
        assert it[name]["status"] == "差异（未解释）" and "截止" in it[name]["reason"], (name, it[name])
    assert D(it["手续费"]["diff"]) == D("-3") and D(it["成交盈亏合计"]["diff"]) == D("-4000")
    e.storage.close()


def test_a_deposit_after_the_cutoff_no_longer_hides_a_wrong_official_total(cfg, ex):
    """官方截止之后只有一笔提现（不影响盈亏），官方把一个已清仓的市场记成 +5,000，主页内嵌数据
    与官方同源。修复前结论是“通过”、退出码 0，摘要写“主页内嵌数据也对上了”。"""
    s = small_wallet(ex)
    official_as_of(ex, T0_ + 1500)                               # 截止在最后一笔提现（T0 + 2000）之前
    ex.official_overrides[ex.tokens(s["m1"])[0]] = D("5000")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    emb = pnl_recon.fetch_page(e.client, e.cfg, ex.wallet)
    assert emb["headlinePnl"] == "5000.1"
    pnl_recon.save_embedded(d, emb)
    res = recover(e, ex.wallet)
    assert check(res, "pnl_vs_official")["status"] == "failed" and res["exit_code"] == 4
    rec = res["reconciliation"]
    assert rec["verdict"] == "待人工复核" and "对上了" not in rec["summary"]
    ms = markets(d)
    assert len(ms) == 1 and ms[0]["status"] == "链上已清仓、官方不符" and D(ms[0]["diff"]) == D("-4997.3")
    it = items(d)
    assert it["成交盈亏合计"]["status"] == "差异（待人工复核）" and "btc-updown-5m-1780000200" in rec["summary"]
    # 主页内嵌数据与官方 API 相同、与链上重建不相等：不算“对上”，原因跟着这一行的官方 API 一栏走
    row = it["扣手续费前的盈亏"]
    assert row["page_embedded"] == "5000.1" and row["chain"] == "2.800000" and "与链上重建不相等" in row["reason"]
    assert check(res, "pnl_reconciliation")["status"] == "not_checked" and res["status"] == "failed"
    e.storage.close()


def test_holdings_not_settled_at_the_cutoff_make_the_total_not_checked_and_unavailable(cfg, ex):
    """截止时刻还持有、当时可能还没结算的份额，官方是按当时的市价估值的，重算不出来：差额在这些份额的数量之内时
    标“没有核对”，进 unavailable_checks，结论“待人工复核”；超出的仍然是未通过。"""
    m1 = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0_ + 1, 100)
    ex.trade(T0_ + 10, m1, 0, "BUY", 10, "0.5", usdc="5.05")     # 截止时还持有 10 份；市场的结束时间在截止之后
    ex.redeem(T0_ + 7000, m1, 0, 10, 10)
    official_as_of(ex, T0_ + 5000, position_pnl=0.0, realized_pnl=0.0, economic_pnl=0.0, trade_pnl=0.05)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    pv = check(res, "pnl_vs_official")
    assert pv["status"] == "not_checked" and pv["unavailable"] is True and "10.000000" in pv["detail"]
    assert "pnl_vs_official" in res["unavailable_checks"] and res["exit_code"] == 3
    assert res["reconciliation"]["verdict"] == "待人工复核"
    assert items(out_dir(e, ex))["成交盈亏合计"]["status"] == "没有核对"
    e.storage.close()
    # 差得比这些份额还多：不是估值时刻的问题
    ex2 = type(ex)()
    m = ex2.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex2.deposit(T0_ + 1, 100)
    ex2.trade(T0_ + 10, m, 0, "BUY", 10, "0.5", usdc="5.05")
    ex2.redeem(T0_ + 7000, m, 0, 10, 10)
    official_as_of(ex2, T0_ + 5000, position_pnl=-60.0, realized_pnl=-60.0, economic_pnl=-60.0, trade_pnl=-59.95)
    e2 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "far")), ex2)
    res2 = recover(e2, ex2.wallet)
    assert check(res2, "pnl_vs_official")["status"] == "failed" and res2["exit_code"] == 4
    e2.storage.close()
    # 市场在截止之前就结束了：那时的估值是确定的，照常比较
    ex3 = type(ex)()
    m3 = ex3.market(1, "btc-updown-5m-1780000200", prices=("1", "0"), closedTime="2026-05-28 20:40:00+00")
    ex3.deposit(T0_ + 1, 100)
    ex3.trade(T0_ + 10, m3, 0, "BUY", 10, "0.5", usdc="5.05")
    ex3.redeem(T0_ + 7000, m3, 0, 10, 10)
    official_as_of(ex3, T0_ + 5000, position_pnl=0.0, realized_pnl=0.0, economic_pnl=0.0, trade_pnl=0.05)
    e3 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "settled")), ex3)
    res3 = recover(e3, ex3.wallet)
    assert check(res3, "pnl_vs_official")["status"] == "failed"
    e3.storage.close()


def test_official_stats_without_any_cutoff_are_not_checked_when_the_totals_differ(cfg, ex):
    """官方统计既没有截止区块也没有截止时刻：算不到截止区块。数字对得上照常通过；对不上就是“没有核对”，
    进 unavailable_checks，结论“待人工复核”，不能是“通过”。"""
    s = active_wallet(ex)
    official_as_of(ex, s["cut"], drop=("source_block", "timestamp"))
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    pv = check(res, "pnl_vs_official")
    assert pv["status"] == "not_checked" and pv["unavailable"] is True and "截止" in pv["detail"]
    assert check(res, "trade_count")["status"] == "not_checked" and check(res, "trade_count")["unavailable"] is True
    assert res["unavailable_checks"] == ["trade_count", "pnl_vs_official"] and res["exit_code"] == 3
    assert res["reconciliation"]["verdict"] == "待人工复核"
    assert items(out_dir(e, ex))["成交盈亏合计"]["status"] == "没有核对"
    e.storage.close()


def test_scan_that_ends_before_the_official_cutoff_asks_for_a_rerun(cfg, ex):
    """扫描终点早于官方统计的截止区块，官方的成交又比链上多：不是“没有核对”一句带过，而是提示重新执行，
    结论“待人工复核”。"""
    active_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet, to_block=ex.block(T0_ + 5000))   # 官方（截止于最新区块）有 2 笔，扫描范围里只有 1 笔
    cnt = check(res, "trade_count")
    assert cnt["status"] == "not_checked" and cnt["needs_review"] is True
    assert "扫描终点早于官方统计" in cnt["detail"] and "重新执行" in cnt["detail"]
    assert check(res, "pnl_vs_official")["status"] == "not_checked"
    rec = res["reconciliation"]
    assert rec["verdict"] == "待人工复核" and "扫描终点早于官方统计" in rec["summary"]
    assert res["status"] == "needs_review" and res["exit_code"] == 4 and res["review_checks"]
    assert items(out_dir(e, ex))["成交笔数"]["status"] == "没有核对"
    e.storage.close()


def test_markets_closed_on_chain_that_the_official_record_disputes_have_their_own_status_and_limits(cfg, ex):
    """“链上已清仓、官方不符”单列一种状态。差额绝对值合计不超过 reconcile.closed_market_diff_max_usdc（1.0）、
    个数不超过 reconcile.closed_market_diff_max_count（5）时不影响结论；超过任何一个，结论降为“待人工复核”。"""
    s = small_wallet(ex)
    ex.official_overrides[ex.tokens(s["m1"])[0]] = D("3.2")        # 真实是 2.7：这个市场相差 0.5
    e = make_env(rc_cfg(cfg), ex)
    assert (e.cfg.get("reconcile.closed_market_diff_max_usdc"), e.cfg.get("reconcile.closed_market_diff_max_count")) == \
        (1.0, 5)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    ms = markets(out_dir(e, ex))
    assert len(ms) == 1 and ms[0]["status"] == "链上已清仓、官方不符" and D(ms[0]["diff"]) == D("-0.5")
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）" and res["exit_code"] == 0
    assert items(out_dir(e, ex))["成交盈亏合计"]["status"] == "差异（已解释）"
    assert res["reconciliation"]["closed_market_diffs"] == {"count": 1, "abs_sum": "0.500000", "over_limit": False}
    e.storage.close()
    for n, over in enumerate(({"reconcile.closed_market_diff_max_count": 0},
                              {"reconcile.closed_market_diff_max_usdc": 0.4})):
        ex2 = type(ex)()
        s2 = small_wallet(ex2)
        ex2.official_overrides[ex2.tokens(s2["m1"])[0]] = D("3.2")
        e2 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / f"limit{n}"), **over), ex2)
        run_pipeline(e2, ex2.wallet)
        res2 = recover(e2, ex2.wallet)
        rec = res2["reconciliation"]
        assert rec["verdict"] == "待人工复核" and "btc-updown-5m-1780000200" in rec["summary"], over
        assert rec["closed_market_diffs"]["over_limit"] is True and res2["status"] == "needs_review"
        assert items(out_dir(e2, ex2))["成交盈亏合计"]["status"] == "差异（待人工复核）"
        md = (out_dir(e2, ex2) / "pnl_reconciliation.md").read_text(encoding="utf-8")
        assert "结论：**待人工复核**" in md and "链上已清仓、官方不符" in md
        e2.storage.close()


def test_page_numbers_are_compared_with_the_chain_values_and_need_a_pnl_item_to_pass(cfg, ex):
    """网页数字对的是链上重建值，不是官方 API；人工只填 predictions 一项不能把结论升为“通过”。"""
    s = simple_wallet(ex)
    ex.official_overrides[s["up"]] = D("8.25")                     # 链上是 8.2：官方多 0.05（已清仓的市场，在上限之内）
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    d.mkdir(parents=True)
    # 只填 predictions：与链上对得上，但没有盈亏一项
    pnl_recon.save_page(d, pnl_recon.parse_page_values("predictions=3"))
    res = recover(e, ex.wallet)
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）" and "盈亏" in res["reconciliation"]["summary"]
    assert items(d)["成交笔数"]["official_page"] == "3" and items(d)["成交笔数"]["status"] == "一致"
    # 盈亏填的是官方 API 的数（8.25）：与链上重建（8.2）不相等，不算对上
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=8.25"))
    res = recover(e, ex.wallet)
    row = items(d)["成交盈亏合计"]
    assert row["official_page"] == "8.25" and "与链上重建不相等" in row["reason"]
    assert res["reconciliation"]["verdict"] == "通过（网页数字待人工复核）" and "对上了" not in res["reconciliation"]["summary"]
    # 盈亏与链上重建对上了：通过
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=8.20"))
    res = recover(e, ex.wallet)
    assert res["reconciliation"]["verdict"] == "通过" and "对上了" in res["reconciliation"]["summary"]
    e.storage.close()


def test_cookies_set_by_the_profile_page_never_reach_later_requests(cfg, ex):
    """--page-fetch：主页回了 Set-Cookie 之后，后面发给官方接口的请求不能带着它。修复前取页面和调接口共用一个
    客户端，Cookie 会跟着走。"""
    import httpx
    from pm_data.http import ApiClient
    small_wallet(ex)
    seen = []

    def handler(request):
        seen.append((request.url.host, request.url.path, request.headers.get("cookie"), request.headers.get("user-agent")))
        res = ex.handler(request)
        if request.url.path.startswith("/profile/"):
            res.headers["set-cookie"] = "sid=abc123; Domain=.polymarket.com; Path=/"
        return res
    client = ApiClient(cfg, transport=httpx.MockTransport(handler), sleep=lambda s: None)
    emb = pnl_recon.fetch_page(client, cfg, ex.wallet)
    assert emb["headlinePnl"] == "2.8" and "Mozilla/5.0" in seen[0][3]
    client.get(client.endpoint("data", "/v2/user-stats", "data_other"), {"user": ex.wallet})
    client.request("GET", "https://polymarket.com/v2/status", archive=False)      # 与主页同一个域名的请求
    pnl_recon.fetch_page(client, cfg, ex.wallet)
    assert [ck for *_, ck, _ in seen] == [None] * 4 and len(client.client.cookies) == 0
    assert "pm-data" in seen[1][3]                               # 之后的请求仍然用自己的 User-Agent
    client.close()

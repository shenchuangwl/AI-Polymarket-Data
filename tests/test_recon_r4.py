"""真实盈亏核对的回归测试：拿不准的一律不能是“通过”。网页数字“已过期”有上限；在判定标准之内、却找不到原因的差额
单独一种状态；官方统计没有覆盖到成交、或停在很久以前；读完官方持仓之后市场才结算；官方缺字段；几处以前没有测试拦着的
行为。SYNTHETIC TEST FIXTURE（节点地址、钱包和金额都是编造的）。"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from decimal import Decimal as D

import httpx
import pytest

from pm_data import cli, pnl_recon
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V1, NOW, T0, FakeExchange
from tests.test_chain_recover import _verify_script, check, cli_env, rc_cfg, recover
from tests.test_pnl_recon import ROUND_OK, active_wallet, items, markets, official_as_of, out_dir, simple_wallet
from tests.test_recon_r3 import (EXPLAINED, FAIL, NOT_CHECKED, PASS, PENDING, REVIEW, UNEXPLAINED, env_of, failing_positions,
                                 holder, iso, section, stats_over)

PAGE_STALE = "网页数字已过期，待重新读取"
WITHIN = "差异（没有找到原因，在判定标准之内）"
PNL_ROWS = ("成交盈亏合计", "扣手续费前的盈亏", "扣手续费后的盈亏", "排行榜盈亏", "含返佣的盈亏")


# ============================================================================ 1. 网页数字“已过期”要有上限
def read_page(e, ex, read_at: str, **over) -> None:
    """official_page.json 里放一份 read_at 读到的主页内嵌数据；over 改掉其中几个数，其余是主页现在的数字。"""
    d = out_dir(e, ex)
    d.mkdir(parents=True, exist_ok=True)
    pnl_recon.save_embedded(d, {**pnl_recon.fetch_page(e.client, e.cfg, ex.wallet), "read_at_utc": read_at, **over})


@pytest.mark.parametrize("wrong,status,verdict,code", [
    (5000, UNEXPLAINED, FAIL, 4),                             # 这一小时里的交易造成不了这么多
    (0.5, PAGE_STALE, PENDING, 0), (0, "一致", PASS, 0)])
def test_a_page_read_minutes_after_a_trade_is_not_simply_out_of_date(monkeypatch, capsys, tmp_path, wrong, status, verdict, code):
    """钱包 50 分钟前还有交易，官方统计截止于 36 分钟前，主页现在读。链上、官方 API、排行榜都一致，只有主页多 5,000。
    修复前只要读取时刻早于“参照时刻 + 3,600 秒”就算过期：该行标“一致”，结论“通过（网页数字待人工复核）”、退出码 0。"""
    now = int(time.time())
    monkeypatch.setattr("tests.fixtures.fakeapi.NOW", now)
    monkeypatch.setattr("tests.test_chain_recover.NOW", now)
    ex = FakeExchange()
    simple_wallet(ex)
    m = ex.market(9, "btc-updown-5m-recent", prices=("1", "0"))
    ex.trade(now - 3600, m, 0, "BUY", 10, "0.5")
    ex.redeem(now - 3000, m, 0, 10, 10)
    real = ex.user_stats

    def stats():
        st = real()
        st["all_time_pnl"].update(timestamp=now - 2164, source_block=ex.block(now - 2164))
        return st
    ex.user_stats = stats
    ex.profile_overrides = {"headlinePnl": real()["all_time_pnl"]["trade_pnl"] + wrong}
    base = cli_env(monkeypatch, tmp_path, ex)
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    for args in (["run", ex.wallet, "--sample", "0", "--chain", "--page-fetch"], ["chain-recover", ex.wallet, "--page-fetch"]):
        assert cli.main([*base, *args]) == code, args            # 再读一次也是一样
        assert capsys.readouterr().out.rstrip().split("真实盈亏核对：")[-1].splitlines()[0] == verdict
        row = items(d)["扣手续费前的盈亏"]
        assert row["status"] == status and (not wrong or "网页" in row["reason"] or "主页" in row["reason"]), row


def test_a_page_read_before_the_last_trade_is_out_of_date_by_no_more_than_that_trade(cfg, ex):
    """真实的过期：读过主页之后钱包又卖出 10 份（收 9 USDC），主页上的盈亏正好少了那一笔带来的 4。这笔交易的现金与份额变动
    合计 19，差得更多就不是它造成的。判为过期的行不标“一致”，也不计入一致的项数。"""
    m = ex.market(1, "long-market-x", closed=False, prices=("0.5", "0.5"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 6000, m, 0, "SELL", 10, "0.9")
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    read_page(e, ex, iso(T0 + 7000))
    full = recover(e, ex.wallet)["reconciliation"]
    assert full["verdict"] == PASS
    for page, status, verdict, code in (("0", PAGE_STALE, PENDING, 0), ("-15", PAGE_STALE, PENDING, 0),
                                        ("-15.01", UNEXPLAINED, FAIL, 4), ("5004", UNEXPLAINED, FAIL, 4)):
        (d / pnl_recon.PAGE_FILE).unlink()
        read_page(e, ex, iso(T0 + 5000), headlinePnl=page)
        res = recover(e, ex.wallet)
        rec, row = res["reconciliation"], items(d)["扣手续费前的盈亏"]
        assert (row["status"], rec["verdict"], res["exit_code"]) == (status, verdict, code), (page, row)
        assert "19.000000" in row["reason"], row["reason"]         # 写明这段时间里的交易最多能造成多少
        assert rec["consistent"] == full["consistent"] - 1
        md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
        assert "扣手续费前的盈亏" not in section(md, "一致项") and f"**扣手续费前的盈亏**（{status}）" in section(md, "差异项")
        if status == PAGE_STALE:
            assert "网页数字已过期、待重新读取 1 项" in rec["summary"] and "--page-fetch" in rec["summary"]
    (d / pnl_recon.PAGE_FILE).unlink()                        # 人工填写的数字同样处理（网页显示到分）
    for page, status, code in (("0.00", PAGE_STALE, 0), ("-15.00", PAGE_STALE, 0), ("-15.05", UNEXPLAINED, 4)):
        pnl_recon.save_page(d, {"profit_loss": page, "read_at_utc": iso(T0 + 5000)})
        res = recover(e, ex.wallet)
        assert (items(d)["成交盈亏合计"]["status"], res["exit_code"]) == (status, code), page
    e.storage.close()


@pytest.mark.parametrize("seconds,status,verdict,code", [(3599, PAGE_STALE, PENDING, 0), (3601, UNEXPLAINED, FAIL, 4)])
def test_a_page_number_stops_being_out_of_date_one_hour_after_the_last_trade(cfg, ex, seconds, status, verdict, code):
    """最后一笔动资金的交易在 T0 + 7000（赎回 20 份），官方统计也截止在那一刻；主页上还是赎回之前的数。"""
    active_wallet(ex)
    official_as_of(ex, T0 + 7000)
    e = make_env(rc_cfg(cfg), ex)
    read_page(e, ex, iso(T0 + 7000 + seconds), headlinePnl="5")
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["扣手续费前的盈亏"]
    assert (row["status"], res["reconciliation"]["verdict"], res["exit_code"]) == (status, verdict, code), row
    e.storage.close()


@pytest.mark.parametrize("deposit", [False, True])
def test_a_page_difference_is_unexplained_when_nothing_happened_since_the_page_was_read(cfg, ex, deposit):
    """钱包早就不交易了，官方统计刚更新，主页十分钟后读，多 1 USDC：没有哪一笔交易能让它过期。充值不改变盈亏，不算。"""
    simple_wallet(ex)
    cut = T0 + 90000
    if deposit:
        ex.deposit(cut - 60, 500)
    official_as_of(ex, cut)
    e = make_env(rc_cfg(cfg), ex)
    read_page(e, ex, iso(cut + 600), headlinePnl="9.3")
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["扣手续费前的盈亏"]
    assert row["status"] == UNEXPLAINED and "没有" in row["reason"] and "9.3" in row["reason"]
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (FAIL, 4)
    e.storage.close()


def test_shares_that_have_not_settled_add_to_what_can_make_a_page_number_out_of_date(cfg, ex):
    """读过主页之后又买了 1 份（0.5 USDC），手里一共有 11 份没结算：这些份额的市价也在变，上限是 0.5 + 1 + 11。"""
    holder(ex)
    ex.trade(T0 + 6000, next(iter(ex.markets)), 0, "BUY", 1, "0.5")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    for page, status, code in (("-12.5", PAGE_STALE, 0), ("-12.51", UNEXPLAINED, 4)):
        read_page(e, ex, iso(T0 + 5000), headlinePnl=page)
        res = recover(e, ex.wallet)
        row = items(out_dir(e, ex))["扣手续费前的盈亏"]
        assert (row["status"], res["exit_code"]) == (status, code) and "12.500000" in row["reason"], (page, row)
    e.storage.close()


def test_counts_and_volumes_on_an_old_page_can_only_be_smaller_and_only_by_what_was_traded_since(cfg, ex):
    """成交份额、成交笔数只增不减：过期的页面只会比现在少，而且少的不超过这段时间里的成交。"""
    active_wallet(ex)                                         # 成交份额 30：T0 + 10 的 10 份，T0 + 6000 的 20 份
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    for volume, status, code in (("10", PAGE_STALE, 0), ("9.99", UNEXPLAINED, 4), ("31", UNEXPLAINED, 4)):
        read_page(e, ex, iso(T0 + 5000), volume=volume)
        res = recover(e, ex.wallet)
        assert (items(d)["成交份额"]["status"], res["exit_code"]) == (status, code), volume
    (d / pnl_recon.PAGE_FILE).unlink()
    for fills, status, code in (("1", PAGE_STALE, 0), ("0", UNEXPLAINED, 4), ("3", UNEXPLAINED, 4)):
        pnl_recon.save_page(d, {"profit_loss": "15.00", "predictions": fills, "read_at_utc": iso(T0 + 5000)})
        res = recover(e, ex.wallet)
        # 市场数也是 2：人工填写的笔数先按“成交笔数”记
        assert (items(d)["成交笔数"]["status"], res["exit_code"]) == (status, code), fills
    e.storage.close()


# ============================================================================ 2. 在判定标准之内、却找不到原因的差额
def all_figures_off(ex, by: float) -> None:
    """官方的几个盈亏口径（排行榜跟着 position_pnl）一致地多 by，逐市场记录照旧。"""
    real = ex.user_stats

    def stats():
        st = real()
        for k in ("position_pnl", "realized_pnl", "trade_pnl", "economic_pnl"):
            st["all_time_pnl"][k] += by
        return st
    ex.user_stats = stats


@pytest.mark.parametrize("kind", ["idle", "active"])
@pytest.mark.parametrize("by,status,verdict,step4", [(0.99, WITHIN, REVIEW, "passed"), (1.01, UNEXPLAINED, FAIL, "failed")])
def test_a_difference_nobody_can_explain_is_never_called_explained(cfg, ex, kind, by, status, verdict, step4):
    """官方的几个盈亏口径一致地多 0.99，在判定标准（1 USDC）之内：修复前五行都写“差异（已解释）”，结论“通过（网页数字待人工
    复核）”、退出码 0。没有找到原因就不能算通过，要人看过。"""
    official = 8.2
    if kind == "active":
        official_as_of(ex, active_wallet(ex)["cut"])          # 真值 4.95
        official = 4.95
    else:
        simple_wallet(ex)
    all_figures_off(ex, by)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    d.mkdir(parents=True, exist_ok=True)
    pnl_recon.save_embedded(d, pnl_recon.fetch_page(e.client, e.cfg, ex.wallet))        # 主页与官方同源：一样多 0.99
    res = recover(e, ex.wallet)
    rec, it = res["reconciliation"], items(d)
    assert {name: it[name]["status"] for name in PNL_ROWS} == dict.fromkeys(PNL_ROWS, status)
    assert (rec["verdict"], res["exit_code"], check(res, "pnl_vs_official")["status"]) == (verdict, 4, step4)
    part = section((d / "pnl_reconciliation.md").read_text(encoding="utf-8"), "官方数值的取整偏差")
    assert "已经定位到来源和量级" not in part and "不能当成取整造成的" in part         # 差额不是取整造成的，这一节也不能说成是
    if status == WITHIN:
        assert res["failed_checks"] == [] and res["review_checks"] == ["pnl_reconciliation"] and rec["unexplained"] == 0
        fills = 1 if kind == "active" else 3
        for text in ("-0.990000", f"{0.99 / (official + 0.99) * 100:.2f}%", f"{0.99 / (fills * 0.000005):,.1f} 倍",
                     "没有找到原因", "在判定标准之内 5 项"):
            assert text in rec["summary"], (text, rec["summary"])
        assert "没有未解释的差异" not in rec["summary"]           # 不能一边说没有找到原因，一边说都解释了
        md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
        assert f"**成交盈亏合计**（{WITHIN}）" in section(md, "差异项") and WITHIN in section(md, "这个结论由什么组成")
        assert "成交盈亏合计" not in section(md, "一致项")
    e.storage.close()


@pytest.mark.parametrize("by,status,verdict", [(4900.0, WITHIN, REVIEW), (5100.0, UNEXPLAINED, FAIL)])
def test_one_percent_of_a_large_pnl_is_a_lot_of_money_to_leave_without_a_reason(cfg, ex, by, status, verdict):
    """真值 495,000，标准是 1%：官方多 4,900 在标准之内，照样没有找到原因。"""
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.deposit(T0 + 1, 600000)
    ex.trade(T0 + 10, m, 0, "BUY", 1000000, "0.5", usdc="505000")
    ex.redeem(T0 + 900, m, 0, 1000000, 1000000)
    all_figures_off(ex, by)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["成交盈亏合计"]
    assert (row["chain"], row["status"]) == ("495000.000000", status)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, 4)
    if status == WITHIN:
        assert "-4900.000000" in res["reconciliation"]["summary"] and "0.98%" in res["reconciliation"]["summary"]
    e.storage.close()


@pytest.mark.parametrize("n,status,verdict", [(90, WITHIN, REVIEW), (102, UNEXPLAINED, FAIL)])
def test_many_differences_below_a_cent_are_not_just_rounding_when_they_add_up(cfg, ex, n, status, verdict):
    """90 个市场官方各多 0.0099，没有一个超过逐市场的 0.01，合计 0.891。修复前写“其余市场只有小数位的舍入”，算已解释；
    而 90 笔成交的取整偏差最多 0.00045。"""
    ex.deposit(T0 + 1, 1000)
    for i in range(n):
        m = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", prices=("1", "0"))
        ex.trade(T0 + 10 + 10 * i, m, 0, "BUY", 1, "0.5")
        ex.redeem(T0 + 90000 + 10 * i, m, 0, 1, 1)
        ex.official_overrides[ex.tokens(m)[0]] = D("0.5099")
    e = make_env(rc_cfg(cfg, **{"apis.data.positions_page_size": 100}), ex)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    row, total = items(d)["成交盈亏合计"], f"{D('-0.0099') * n:.6f}"
    assert row["status"] == status and D(row["diff"]) == D(total), row
    assert "只有小数位的舍入" not in row["reason"] and total in row["reason"]
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, 4)
    part = section((d / "pnl_reconciliation.md").read_text(encoding="utf-8"), "逐市场对比")
    assert "全部一致" not in part and total in part           # 逐市场一节也要说清楚：小差额加起来是多少
    e.storage.close()


def test_a_real_wallet_whose_difference_is_all_rounding_still_passes_in_full(cfg, ex):
    """真实钱包 0x788f 在官方截止 2026-12-24 05:13:07 UTC 时的数字（成交是编造的，笔数和合计与它相同）：2,158 笔成交，手续费
    72.313890，链上 0.544548，官方 0.549550，相差 0.005002，不超过 2,158 × 0.000005 = 0.01079。逐市场的零头加起来正好是这么多，
    主页上的 72.86344 也对得上：完整的“通过”，不会因为有了新的状态就掉下来。"""
    ex.deposit(T0 + 1, 10000)
    won = 0
    for k in range(22):                                       # 22 个市场，前 11 个赢；各 98 笔或 99 笔成交，每笔 5 份、价格 0.5
        m = ex.market(k + 1, f"btc-updown-5m-{1780000200 + 300 * k}", prices=("1", "0") if k < 11 else ("0", "1"))
        tx, size = None, D(0)
        for i in range(99 if k % 11 == 0 else 98):
            last = k == 10 and i == 97                        # 赢的比输的多 145.716876 份；手续费合计 72.313890
            q, fee = (D("150.716876"), D("0.054390")) if last else (D(5), D("0.0335"))
            tx = ex.trade(T0 + 10 + 20 * k, m, 0, "BUY", q, "0.5", usdc=q / 2 + fee, tx=tx)
            size += q
        if k < 11:
            ex.redeem(T0 + 90000 + 20 * k, m, 0, size, size)
            won += 1
    rows = {p["token_id"]: D(str(p["total_pnl"])) for p in ex.official_positions()}
    off = [D("0.000227")] * 21 + [D("0.000235")]              # 官方每个市场多一点零头，合计 0.005002
    ex.official_overrides.update({t: v + o for (t, v), o in zip(sorted(rows.items()), off)})
    e = make_env(rc_cfg(cfg, **{"apis.data.positions_page_size": 100}), ex)
    read_page(e, ex, iso(T0 + 200000))
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert won == 11 and it["成交笔数"]["chain"] == "2158" and it["手续费"]["chain"] == "72.313890"
    for name, chain, official in (("成交盈亏合计", "0.544548", "0.549550"), ("扣手续费前的盈亏", "72.858438", "72.863440")):
        assert (it[name]["chain"], it[name]["official_api"], it[name]["diff"], it[name]["status"]) == \
            (chain, official, "-0.005002", ROUND_OK), it[name]
        assert "0.010790" in it[name]["reason"]
    md = (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert "已经定位到来源和量级" in section(md, "官方数值的取整偏差")
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (PASS, 0), res["reconciliation"]["summary"]
    e.storage.close()


def large_fills(ex) -> None:
    """三个市场各买 10,000 份、每份 0.3333335，另付手续费 10，赢了赎回。官方把价格截到 6 位小数、按 0.333333 记成本，每个市场的
    盈亏（6,656.665）多算 0.005，合计多 0.015：是取整容差（3 笔 × 0.000005）的 1,000 倍，每个市场却都不到 0.01。"""
    ex.deposit(T0 + 1, 100000)
    for i in range(3):
        m = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", prices=("1", "0"))
        ex.trade(T0 + 10 + 10 * i, m, 0, "BUY", 10000, "0.3333335", usdc="3343.335")
        ex.redeem(T0 + 900 + 10 * i, m, 0, 10000, 10000)
        ex.official_overrides[ex.tokens(m)[0]] = D("6656.67")


@pytest.mark.parametrize("cut", [None, T0 + 5000])
@pytest.mark.parametrize("more,status,verdict,code", [(0, EXPLAINED, PENDING, 0), (0.0002, WITHIN, REVIEW, 4)])
def test_rounding_on_large_fills_is_located_by_recomputing_the_official_figure(cfg, ex, cut, more, status, verdict, code):
    """取整容差只按笔数算，而每笔的份额越大，均价取整丢掉的越多。按官方算法用链上原始整数复算，得到的正是官方的数，原因就找到了，
    不能一边复算出官方的数、一边写“没有找到原因”。复算的结果与官方再差 0.0002（同样按取整容差判断），就不是取整造成的。"""
    large_fills(ex)
    if cut:
        m = ex.market(9, "btc-updown-5m-1780006000", prices=("1", "0"))
        ex.trade(T0 + 6000, m, 0, "BUY", 20, "0.5", usdc="10.1")
        ex.redeem(T0 + 7000, m, 0, 20, 20)
        official_as_of(ex, cut)
    all_figures_off(ex, more)                                 # 假接口的合计由逐市场的数加起来，已经多了 0.015
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    rec, it = res["reconciliation"], items(d)
    assert {name: (it[name]["status"], D(it[name]["diff"])) for name in PNL_ROWS} == \
        dict.fromkeys(PNL_ROWS, (status, D(str(-0.015 - more)))), it["成交盈亏合计"]
    assert (rec["verdict"], res["exit_code"]) == (verdict, code), rec["summary"]
    md = (d / "pnl_reconciliation.md").read_text(encoding="utf-8")
    part = section(md, "官方数值的取整偏差")
    if more:
        assert "没有找到原因" in rec["summary"] and "不能当成取整造成的" in part and "不能当成小数位的舍入" in md
    else:
        assert "没有找到原因" not in md and "差额是取整造成的" in part and "不能当成" not in md
        assert "复算" in it["成交盈亏合计"]["reason"] and "19970.010000" in it["成交盈亏合计"]["reason"]
    e.storage.close()


def test_the_rounding_reason_is_about_the_total_not_about_one_market_the_official_has_wrong(cfg, ex):
    """同上，另外官方有一个市场的记录多了 0.5，它自己的合计却没有跟着变。合计的差额 −0.015 是取整造成的；定位到市场之后剩下的
    0.49 不是，不能这样写。那个市场照旧单独列出。"""
    large_fills(ex)
    first = next(iter(ex.markets))
    ex.official_overrides[ex.tokens(first)[0]] += D("0.5")
    all_figures_off(ex, -0.5)                                 # 假接口的合计由逐市场的数加起来：让它不跟着变
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    row, m = items(d)["成交盈亏合计"], markets(d)
    assert (row["status"], D(row["diff"])) == (EXPLAINED, D("-0.015")), row
    assert "差额 -0.015000 超过按笔数算的取整容差" in row["reason"] and "剩下的" not in row["reason"], row["reason"]
    assert [(r["status"], D(r["diff"])) for r in m] == [("链上已清仓、官方不符", D("-0.505"))]
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (PENDING, 0)
    e.storage.close()


def test_rounding_is_not_blamed_while_shares_are_still_unsettled(cfg, ex):
    """同上，另外还拿着 1 份没结算的仓位（0.1 买的，现在 0.5），官方按成本给它估值。复算里没有这一份的估值，凑巧与官方相等，可是
    差额里大部分来自取价时刻不同：没有核对，不能说成取整造成的。"""
    large_fills(ex)
    m = ex.market(9, "long-market-x", closed=False, prices=("0.5", "0.5"))
    ex.trade(T0 + 9000, m, 0, "BUY", 1, "0.1")
    all_figures_off(ex, -0.4)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    row = items(d)["成交盈亏合计"]
    assert (row["status"], D(row["diff"])) == (NOT_CHECKED, D("0.385")), row
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (REVIEW, 3)
    part = section((d / "pnl_reconciliation.md").read_text(encoding="utf-8"), "官方数值的取整偏差")
    assert "差额是取整造成的" not in part and "不能当成取整造成的" in part
    e.storage.close()


def test_a_small_difference_on_shares_priced_at_another_moment_is_unchecked_not_explained(cfg, ex):
    """官方截止时还拿着 100 份没结算的仓位，它按那时的市价算出 −0.3：不到 1 USDC，原因多半是取价时刻不同，但重算不出来，
    是“没有核对”，不是“已解释”，也不是“没有找到原因”。"""
    holder(ex, 100)
    official_as_of(ex, T0 + 5000, **dict.fromkeys(("position_pnl", "unrealized_pnl", "economic_pnl", "trade_pnl"), -0.3))
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["成交盈亏合计"]
    assert row["status"] == NOT_CHECKED and "100.000000" in row["reason"], row
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (REVIEW, 3)
    e.storage.close()


@pytest.mark.parametrize("drop", [(), ("source_block",)])
def test_a_difference_located_in_one_market_keeps_its_reason_whichever_way_the_cutoff_is_given(cfg, ex, drop):
    """差额定位得到市场的（已清仓、官方多记 0.5，在上限之内），仍然是“已解释”：官方只给截止时刻、不给区块时也一样。"""
    s = active_wallet(ex)
    ex.official_overrides[ex.tokens(s["m1"])[0]] = D("5.45")
    official_as_of(ex, s["cut"], drop=drop)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["成交盈亏合计"]
    assert (row["status"], row["diff"]) == (EXPLAINED, "-0.500000") and "1 个截止之前就不再交易的市场" in row["reason"], row
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (PENDING, 0)
    e.storage.close()


# ============================================================================ 3. 官方统计没有覆盖到、或只覆盖很少几笔
def zero_record(ex, **over) -> None:
    """官方统计有应答，所有数字都是 0（截止区块和时刻也是 0）。over：改掉其中几个；值是 None 就去掉这个字段。"""
    real = ex.user_stats

    def stats():
        st = real()
        atp = {k: 0 if isinstance(v, int) else 0.0 for k, v in st["all_time_pnl"].items()}
        atp.update({k: v for k, v in over.items() if v is not None})
        return {**st, "trades": 0, "biggest_win": 0.0, "all_time_pnl": {k: v for k, v in atp.items() if over.get(k, v) is not None}}
    ex.user_stats = stats


def utc(ts: int) -> str:
    return iso(ts)[:19].replace("T", " ")


@pytest.mark.parametrize("page", [None, "8.30"])
@pytest.mark.parametrize("over", [{}, {"source_block": None}, {"source_block": None, "timestamp": None}])
def test_an_official_record_of_zeros_is_an_empty_record(cfg, ex, over, page):
    """链上有 3 笔成交、盈亏 8.2，官方统计返回全 0 的记录。修复前拿链上算到“区块 0”的数去比，0 = 0，两项检查都写“通过”，
    结论是“通过（网页数字待人工复核）”；再填上网页盈亏就是完整的“通过”。"""
    simple_wallet(ex)
    zero_record(ex, **over)
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    if page:
        pnl_recon.save_page(d, pnl_recon.parse_page_values(f"profit_loss={page}"))
    res = recover(e, ex.wallet)
    rec, it = res["reconciliation"], items(d)
    assert (rec["verdict"], res["exit_code"]) == (FAIL, 3), rec["summary"]
    assert res["failed_checks"] == [] and res["unavailable_checks"] == ["trade_count", "pnl_vs_official", "pnl_reconciliation"]
    for text in (rec["summary"], check(res, "trade_count")["detail"], check(res, "pnl_vs_official")["detail"]):
        assert "官方统计为空" in text and "3 笔" in text, text
    assert "官方统计覆盖 0 / 3 笔成交（0%）" in rec["summary"] and "1970" not in rec["summary"]           # 时刻 0 不是 1970 年
    assert rec["official_coverage"] == {"covered": 0, "fills": 3, "cutoff_utc": None, "lag_seconds": None}
    assert all(r["official_api"] == "—" for name, r in it.items() if name != "当前持仓市值"), it     # 没有数据，不是 0
    assert not [name for name, r in it.items() if r["status"] in (EXPLAINED, UNEXPLAINED)]
    e.storage.close()


def test_a_cutoff_before_the_first_trade_covers_nothing_whatever_the_numbers_say(cfg, ex):
    """官方给了数字，截止区块却是 0：那之前链上没有任何成交，这些数字算到哪一刻不知道。"""
    simple_wallet(ex)
    stats_over(ex, source_block=0)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (FAIL, 3) and res["failed_checks"] == []
    assert "官方统计为空" in res["reconciliation"]["summary"] and "区块 0" in res["reconciliation"]["summary"]
    e.storage.close()


def test_zeros_with_a_real_cutoff_are_wrong_not_missing(cfg, ex):
    """对照：截止点是真的、数字全是 0，就是对不上，不是没有数据。"""
    simple_wallet(ex)
    st = ex.user_stats()["all_time_pnl"]
    zero_record(ex, source_block=st["source_block"], timestamp=st["timestamp"])
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (FAIL, 4)
    assert {"trade_count", "pnl_vs_official", "pnl_reconciliation"} <= set(res["failed_checks"])
    e.storage.close()


@pytest.mark.parametrize("drop", [(), ("timestamp",)])
@pytest.mark.parametrize("cut,covered,pct", [(T0 + 5000, 1, "50.00%"), (T0 + 8000, 2, "100%")])
def test_the_report_always_says_how_many_trades_the_official_statistics_cover(cfg, ex, cut, covered, pct, drop):
    """截止在两笔成交中间、在最后一笔之后。官方只给区块、不给时刻时，时刻取自那个区块。"""
    active_wallet(ex)
    official_as_of(ex, cut, drop=drop)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    rec, text = res["reconciliation"], f"官方统计覆盖 {covered} / 2 笔成交（{pct}），截止 {utc(cut)} UTC"
    assert (rec["verdict"], res["exit_code"]) == (PENDING, 0), rec["summary"]
    md = (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")
    assert text in rec["summary"] and text in section(md, "口径")
    assert rec["official_coverage"] == {"covered": covered, "fills": 2, "cutoff_utc": utc(cut),
                                        "lag_seconds": 0 if covered == 2 else 1000}
    e.storage.close()


def late_wallet(ex) -> int:
    """active_wallet 的样子，只是第二个市场晚得多。返回最后一笔成交的时间。"""
    m1 = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    m2 = ex.market(2, "btc-updown-5m-1780040000", prices=("1", "0"))
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m1, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.redeem(T0 + 900, m1, 0, 10, 10)
    ex.trade(T0 + 40000, m2, 0, "BUY", 20, "0.5", usdc="10.1")
    ex.redeem(T0 + 41000, m2, 0, 20, 20)
    return T0 + 40000


@pytest.mark.parametrize("lag,limit,verdict,code", [
    (5 * 3600 + 59 * 60, None, PASS, 0), (6 * 3600 + 60, None, REVIEW, 3), (6 * 3600 + 60, 90000, PASS, 0)])
def test_official_statistics_that_stopped_long_before_the_last_trade_do_not_pass(cfg, ex, lag, limit, verdict, code):
    """官方统计每小时更新一次；比钱包最后一笔成交落后超过 6 小时（可配置），数字都对得上也只说明很早以前是对的。"""
    last = late_wallet(ex)
    official_as_of(ex, last - lag)
    e = make_env(rc_cfg(cfg, **({} if limit is None else {"reconcile.official_max_lag_seconds": limit})), ex)
    assert e.cfg.get("reconcile.official_max_lag_seconds") == (limit or 21600)
    d = out_dir(e, ex)
    read_page(e, ex, iso(T0 + 100000), headlinePnl="15")      # 主页的数字与链上对得上：也不能是“通过”
    res = recover(e, ex.wallet)
    rec = res["reconciliation"]
    assert (rec["verdict"], res["exit_code"]) == (verdict, code), rec["summary"]
    assert ("官方统计还没有更新到最近的成交，稍后重新执行" in rec["summary"]) == (verdict == REVIEW)
    if verdict == REVIEW:
        assert res["failed_checks"] == [] and res["unavailable_checks"] == ["pnl_reconciliation"]
        assert "6 小时 1 分" in rec["summary"] and rec["official_coverage"]["lag_seconds"] == lag
        (d / pnl_recon.PAGE_FILE).unlink()
        assert recover(e, ex.wallet)["exit_code"] == code
    e.storage.close()


def test_when_data_is_missing_and_a_reason_is_too_the_exit_code_asks_for_a_rerun(cfg, ex):
    """官方统计落后超过 6 小时，算到它的截止点又多 0.5、找不到原因：两条都写在摘要里。有接口给不出的数据时先重新执行，退出码
    是 3，不是 4（README 的“待人工复核”一节写着：两类都有时是 3）。"""
    official_as_of(ex, late_wallet(ex) - 6 * 3600 - 60)
    all_figures_off(ex, 0.5)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    rec = res["reconciliation"]
    assert items(out_dir(e, ex))["成交盈亏合计"]["status"] == WITHIN
    assert (rec["verdict"], res["exit_code"]) == (REVIEW, 3) and res["failed_checks"] == []
    assert "没有找到原因" in rec["summary"] and "官方统计还没有更新到最近的成交" in rec["summary"]
    e.storage.close()


def test_a_cutoff_block_that_stands_still_is_not_hidden_by_a_moving_timestamp(cfg, ex):
    """官方给的时刻是最新的，截止区块却停在很早以前：数字是算到区块的，落后多久也按区块算。"""
    last = late_wallet(ex)
    official_as_of(ex, T0 + 5000)
    stats_over(ex, timestamp=last + 3600)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    rec = res["reconciliation"]
    assert (rec["verdict"], res["exit_code"]) == (REVIEW, 3), rec["summary"]
    assert f"官方统计覆盖 1 / 2 笔成交（50.00%），截止 {utc(T0 + 5000)} UTC" in rec["summary"]
    real = e.chain.block_timestamp                            # 那个区块的时间取不到：落后多久算不出来，同样不能通过

    def block_timestamp(n):
        from pm_data.collectors.chain import NodeFailure
        if int(n) == ex.block(T0 + 5000):
            raise NodeFailure("down")
        return real(n)
    e.chain.block_timestamp = block_timestamp
    res = recover(e, ex.wallet)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (REVIEW, 3), res["reconciliation"]["summary"]
    assert "1 / 2 笔成交" in res["reconciliation"]["summary"]
    e.storage.close()


def test_the_coverage_is_also_stated_when_it_cannot_be_worked_out(cfg, ex):
    """官方统计取不到、没有给截止点、钱包没有成交过：这一句也要有，说的是实际情况。"""
    active_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    real = e.data.user_stats

    def boom(*a, **k):
        raise RuntimeError("HTTP 503")
    e.data.user_stats = boom
    assert "官方统计覆盖 0 / 2 笔成交（0%）" in recover(e, ex.wallet)["reconciliation"]["summary"]
    e.data.user_stats = real
    stats_over(ex, source_block=None, timestamp=None)
    text = recover(e, ex.wallet)["reconciliation"]["summary"]
    assert "没有给出截止点" in text and "2 笔成交" in text
    e.storage.close()
    ex2 = FakeExchange()
    ex2.deposit(T0 + 1, 100)
    e2 = env_of(cfg, "idle", ex2)
    res2 = recover(e2, ex2.wallet)
    assert res2["exit_code"] == 0 and "链上没有成交" in res2["reconciliation"]["summary"]
    e2.storage.close()


# ============================================================================ 4. 读完官方持仓之后，市场才结算
def open_wallet(ex) -> tuple[str, str]:
    """simple_wallet 加一个还没结算的 5 分钟市场：持有 10 份，成本 5，市价 0.5。返回（市场, 持有的代币）。"""
    simple_wallet(ex)
    m = ex.market(7, "btc-updown-5m-open", closed=False, prices=("0.5", "0.5"))
    ex.trade(T0 + 9000, m, 0, "BUY", 10, "0.5")
    return m, ex.tokens(m)[0]


def settle(ex, m: str, prices: tuple[str, str], ts: int) -> None:
    ex.markets[m].update(closed=True, outcomePrices=json.dumps(list(prices)),
                         closedTime=datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00"))


@pytest.mark.parametrize("frozen", [False, True])
@pytest.mark.parametrize("prices", [("0", "1"), ("1", "0")])
def test_a_market_that_settles_in_the_middle_of_a_run_does_not_fail_it(monkeypatch, capsys, tmp_path, prices, frozen):
    """run --chain 先取官方持仓，随后市场结算，链上步骤再读到结算价，钱包没有新交易。修复前输或赢、官方统计已经更新或停在结算
    之前，四种都是“未通过”、4，再执行 chain-recover 也一直是 4。"""
    ex = FakeExchange()
    m, tok = open_wallet(ex)
    before, real, settled = json.dumps(ex.user_stats()), ex.handler, []

    def handler(request):
        if not settled and request.method == "POST" and b"eth_getLogs" in request.content:       # 链上步骤的第一次扫描
            settled.append(ex.hits["/v2/positions"])
            settle(ex, m, prices, NOW + 60 if frozen else T0 + 9300)
        return real(request)
    ex.handler = handler
    if frozen:
        ex.user_stats = lambda: json.loads(before)            # 官方统计截止于 NOW：还没有算到结算
    base = cli_env(monkeypatch, tmp_path, ex)
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    for args in (["run", ex.wallet, "--sample", "0", "--chain"], ["chain-recover", ex.wallet]):
        code = cli.main([*base, *args])
        capsys.readouterr()
        doc = json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))
        rec, it = doc["reconciliation"], items(d)
        assert (rec["verdict"], code, doc["failed_checks"]) == ((REVIEW, 3, []) if frozen else (PENDING, 0, [])), rec["summary"]
        assert it["当前持仓市值"]["chain"] == it["当前持仓市值"]["official_api"] == f"{10 * int(prices[0])}.000000"
        total = it["成交盈亏合计"]                              # 接口账本是结算之前算的，按那时的市价给这 10 份估值
        assert total["status"] == (NOT_CHECKED if frozen else EXPLAINED) and "接口账本里还有 10.000000 份没结算的持仓" in \
            total["reason"], total
        assert D(total["diff"]) == (D(10 * int(prices[0])) - 5 if frozen else 0)
        assert markets(d) == []
    assert settled[0] > 0                                     # 持仓确实是在结算之前取的
    assert ex.hits["/v2/positions"] == settled[0] + 1         # 只重取一次、只取没平的那一半；重取之后就是新的


@pytest.mark.parametrize("prices,broken,verdict,code", [(("0", "1"), False, PENDING, 0), (("1", "0"), False, REVIEW, 4),
                                                        (("0", "1"), True, REVIEW, 3), (("1", "0"), True, REVIEW, 3)])
def test_a_position_redeemed_after_the_scan_is_looked_up_in_the_closed_half(monkeypatch, capsys, tmp_path, prices, broken,
                                                                            verdict, code):
    """同上，结算之后钱包马上赎回了，那一笔在扫描终点之后：这份仓位已经不在 OPEN 里，只重取 OPEN 就两边都找不到它。赢了的那次，
    官方已经没有这 10 份的市值：扫描终点之后的变动不在这次的范围里，待人工复核，不是未通过。broken：CLOSED 重取失败，这个市场的
    官方记录不全，没有核对。"""
    ex = FakeExchange()
    m, tok = open_wallet(ex)
    real, steps = ex.handler, []

    def handler(request):
        if not steps and request.method == "POST" and b"eth_getLogs" in request.content:
            steps.append("settled")
            settle(ex, m, prices, T0 + 9300)
        elif len(steps) == 1 and request.url.path == "/v2/user-stats":                           # 扫描已经做完
            steps.append("redeemed")
            ex.redeem(NOW + 100, m, 0, 10, 10 * int(prices[0]))
        elif broken and len(steps) == 2 and request.url.path == "/v2/positions" and request.url.params["status"] == "CLOSED":
            return httpx.Response(500)
        return real(request)
    ex.handler = handler
    base = cli_env(monkeypatch, tmp_path, ex)
    got = cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"])
    capsys.readouterr()
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    doc = json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))
    assert steps == ["settled", "redeemed"]
    assert [(r["item"], r["status"]) for r in markets(d)] == ([("btc-updown-5m-open", NOT_CHECKED)] if broken else []), markets(d)
    assert (doc["reconciliation"]["verdict"], got, doc["failed_checks"]) == (verdict, code, []), doc["reconciliation"]["summary"]
    if broken:
        assert "CLOSED" in markets(d)[0]["reason"] and "HTTP 500" in markets(d)[0]["reason"]


@pytest.mark.parametrize("prices", [("0", "1"), ("1", "0")])
def test_rerunning_after_the_settlement_gives_a_pass(cfg, ex, prices):
    """还有 10 份没结算、官方按另一刻的市价估值：没有核对、3，提示等结算、官方更新之后重新执行。照做就该是 0；修复前因为钱包
    没有新交易，持仓不重取，一直是 4。"""
    m, tok = open_wallet(ex)
    real = ex.user_stats
    all_figures_off(ex, 4)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (REVIEW, 3), res["reconciliation"]["summary"]
    assert "等这些市场结算、官方统计更新之后重新执行" in check(res, "pnl_vs_official")["detail"]
    ex.user_stats = real
    settle(ex, m, prices, T0 + 9300)
    for _ in range(2):
        res = recover(e, ex.wallet)
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (PENDING, 0), res["reconciliation"]["summary"]
    e.storage.close()


def test_positions_that_cannot_be_read_again_after_a_settlement_are_an_old_snapshot(cfg, ex):
    """市场结算之后重取失败：手里的还是结算之前的快照，没有核对、3，写明原因。差额超过持有的份额就不是结算造成的，照旧是
    未通过、4。"""
    m, tok = open_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    settle(ex, m, ("0", "1"), T0 + 9300)
    failing_positions(e, "OPEN")
    d = out_dir(e, ex)
    for wrong, status, verdict, code in ((0, NOT_CHECKED, REVIEW, 3), (-5.5, UNEXPLAINED, FAIL, 4)):
        # 持有 10 份、差 5（按 0.5 估值）是结算造成的；再差 5.5 就超过了 10 份
        e.storage.execute("UPDATE api_positions SET total_pnl = total_pnl - ?, current_value = current_value - ? WHERE "
                          "token_id = ?", [wrong, wrong, tok])
        res = recover(e, ex.wallet)
        ms, holdings = markets(d), items(d)["当前持仓市值"]
        assert [(r["item"], r["status"]) for r in ms] == [("btc-updown-5m-open", status)], ms
        assert holdings["status"] == status, holdings
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
        if status == NOT_CHECKED:
            assert "HTTP 503" in ms[0]["reason"] and "HTTP 503" in holdings["reason"]
            assert res["reconciliation"]["official_positions"] == {"OPEN": "stale", "CLOSED": "ok"}
    e.storage.close()


@pytest.mark.parametrize("wrong,status,verdict,code", [(0, NOT_CHECKED, REVIEW, 3), (-5.5, UNEXPLAINED, FAIL, 4)])
def test_an_official_position_that_is_not_settled_yet_is_unchecked_up_to_the_shares_held(cfg, ex, wrong, status, verdict, code):
    """Gamma 已经给出结算价，重取回来的官方持仓却还按市价记着：两边不是同一时刻，没有核对、3；超过持有的份额照旧是未通过。"""
    m, tok = open_wallet(ex)
    late = [{**p, "total_pnl": p["total_pnl"] - wrong, "current_value": p["current_value"] - wrong} if p["token_id"] == tok
            else p for p in ex.official_positions()]
    settle(ex, m, ("0", "1"), T0 + 9300)
    now = json.dumps(ex.user_stats())
    ex.user_stats = lambda: json.loads(now)                   # 官方统计已经算到结算，只有持仓接口慢一步
    ex.official_positions = lambda: late
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    asked = ex.hits["/v2/positions"]
    res = recover(e, ex.wallet)
    d = out_dir(e, ex)
    ms, holdings = markets(d), items(d)["当前持仓市值"]
    assert [(r["item"], r["status"]) for r in ms] == [("btc-updown-5m-open", status)], ms
    assert holdings["status"] == status, holdings
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    assert ex.hits["/v2/positions"] == asked + 1              # 重取过一次，仍然没有结算
    if status == NOT_CHECKED:
        assert "结算价" in ms[0]["reason"] and "10.000000" in ms[0]["reason"]
    e.storage.close()


@pytest.mark.parametrize("wrong,verdict,code", [(0, REVIEW, 3), (-6.5, FAIL, 4)])
def test_statistics_from_before_the_settlement_are_unchecked_up_to_the_shares_held(cfg, ex, wrong, verdict, code):
    """官方统计停在结算之前，按市价 0.5 给 10 份估值，结算后是 0：差 5，没有核对。差 11.5 就超过了 10 份加判定标准，照旧是
    未通过。"""
    m, tok = open_wallet(ex)
    before = json.dumps(ex.user_stats())
    settle(ex, m, ("0", "1"), NOW + 60)
    ex.user_stats = lambda: json.loads(before)
    all_figures_off(ex, -wrong)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["成交盈亏合计"]
    assert row["status"] == (UNEXPLAINED if wrong else NOT_CHECKED), row
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    e.storage.close()


def test_a_held_position_the_official_record_already_settled_is_not_read_again(cfg, ex):
    """官方持仓里已经标成可赎回的，每次执行都不重取；结算价与官方不同的，是哪一边对的问题，不是没有结算：照旧是未通过。"""
    m, tok = open_wallet(ex)
    settle(ex, m, ("0", "1"), T0 + 9300)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    asked = ex.hits["/v2/positions"]
    assert recover(e, ex.wallet)["exit_code"] == 0 and ex.hits["/v2/positions"] == asked
    e.storage.execute("UPDATE api_positions SET total_pnl = total_pnl + 10, current_value = 10, current_price = 1 WHERE "
                      "token_id = ?", [tok])
    res = recover(e, ex.wallet)
    assert ex.hits["/v2/positions"] == asked and res["exit_code"] == 4
    assert [(r["item"], r["status"]) for r in markets(out_dir(e, ex))] == [("btc-updown-5m-open", UNEXPLAINED)]
    e.storage.close()


def test_one_leg_of_an_event_that_settles_is_unchecked_up_to_the_open_and_the_settled_shares(cfg, ex):
    """互斥事件按整个事件比：一个选项已经结算、官方还没有更新，另一个还没结算。差额不超过两边持有的份额合计就是没有核对；只按
    没结算的那几份算，会误判成未解释。"""
    simple_wallet(ex)
    event = {"negRisk": True, "events": [{"id": "900", "slug": "three-way-event"}]}
    a = ex.market(7, "three-way-a", closed=False, prices=("0.5", "0.5"), **event)
    b = ex.market(8, "three-way-b", closed=False, prices=("0.5", "0.5"), **event)
    ex.trade(T0 + 9000, a, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 9001, b, 0, "BUY", 2, "0.5")
    neg = lambda ps: [{**p, "negative_risk": p["condition_id"] in (a, b), "event_slug": "three-way-event"      # noqa: E731
                       if p["condition_id"] in (a, b) else p["event_slug"]} for p in ps]
    real = ex.official_positions
    late = neg(real())
    settle(ex, a, ("0", "1"), T0 + 9300)
    now = json.dumps(ex.user_stats())
    ex.user_stats = lambda: json.loads(now)
    ex.official_positions = lambda: late
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    d = out_dir(e, ex)
    for more, diff, status, verdict, code in ((0, -5, NOT_CHECKED, REVIEW, 3), (6.5, -11.5, NOT_CHECKED, REVIEW, 3),
                                              (1.5, -13, UNEXPLAINED, FAIL, 4)):
        # 结算之前按 0.5 记着，差 5；差 11.5 比已经结算的 10 份多，加上没结算的 2 份就够；13 超过了 12 份
        late[:] = [{**p, "total_pnl": p["total_pnl"] + more} if p["condition_id"] == a else p for p in late]
        res = recover(e, ex.wallet)
        ms = markets(d)
        assert [(r["item"], r["status"], D(r["diff"])) for r in ms] == [("three-way-a", status, D(str(diff)))], ms
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    e.storage.close()


# ============================================================================ 5. 官方缺字段
KEY_FIGURES = {"trade_pnl": "扣手续费前的盈亏", "fees_paid": "手续费", "realized_pnl": "扣手续费后的盈亏", "economic_pnl": "含返佣的盈亏"}
OTHER_FIGURES = {"volume": "成交份额", "volume_usdc": "成交额（不含手续费）", "wallet_income": "返佣和奖励",
                 "taker_rebate": "其中吃单返佣", "unrealized_pnl": "未实现盈亏", "realized_combo_pnl": "组合投注盈亏",
                 "realized_lp_pnl": "做市池盈亏"}


def test_a_key_pnl_figure_the_official_answer_leaves_out_keeps_the_verdict_from_passing(cfg, ex):
    """官方少给一个数，那一行就没有可比的，其余都对得上。修复前结论仍是完整的“通过”、退出码 0，摘要也不提少比了什么。盈亏的几个
    口径和手续费缺任何一个（没有这个字段、是 null、不是数字），结论最多到待人工复核、3。"""
    simple_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=8.30"))
    real = ex.user_stats
    full = recover(e, ex.wallet)["reconciliation"]
    assert full["verdict"] == PASS and "没有给出" not in full["summary"] and not full.get("official_missing")
    for field, name in KEY_FIGURES.items():
        for value in (None, "n/a") if field == "trade_pnl" else (None,):
            ex.user_stats = real
            stats_over(ex, **{field: value})
            res = recover(e, ex.wallet)
            rec, it = res["reconciliation"], items(d)
            assert (rec["verdict"], res["exit_code"]) == (REVIEW, 3), (field, rec["summary"])
            assert res["failed_checks"] == [] and res["unavailable_checks"] == ["pnl_reconciliation"]
            text = f"官方有 1 项没有给出：{name}（{field}）"
            assert text in rec["summary"] and text in (d / "pnl_reconciliation.md").read_text(encoding="utf-8").split("## 口径")[1]
            assert rec["official_missing"] == [field] and it[name]["official_api"] == "—"
    e.storage.close()


def test_other_figures_the_official_answer_leaves_out_are_named_but_do_not_hold_up_a_pass(cfg, ex):
    """成交额、返佣、市场数、最大盈利、排行榜这些缺了，盈亏照样核对得完整：结论不变，摘要写明少了哪些。组合投注和做市池的盈亏
    没有单独的一行，缺了按 0 算，也要写明。"""
    simple_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    d = out_dir(e, ex)
    pnl_recon.save_page(d, pnl_recon.parse_page_values("profit_loss=8.30"))
    real, given = ex.user_stats, e.data.leaderboard_user(ex.wallet)
    board = lambda w: given                                   # noqa: E731 - 假接口的排行榜由官方统计算出，这里固定住

    def without(top: str):
        return lambda: {k: v for k, v in real().items() if k != top}

    def boom(*a, **k):
        raise RuntimeError("HTTP 500")
    cases = [(name, field, None, None) for field, name in OTHER_FIGURES.items()]
    cases += [("市场数", "trades", "trades", None), ("单个市场的最大盈利", "biggest_win", "biggest_win", None),
              ("排行榜盈亏", "leaderboard", None, boom), ("排行榜盈亏", "leaderboard", None, lambda w: {})]
    for name, field, top, lb in cases:
        ex.user_stats, e.data.leaderboard_user = without(top) if top else real, lb or board
        if not top and not lb:
            stats_over(ex, **{field: None})
        res = recover(e, ex.wallet)
        rec = res["reconciliation"]
        assert (rec["verdict"], res["exit_code"]) == (PASS, 0), (field, rec["summary"])
        assert f"官方有 1 项没有给出：{name}（" in rec["summary"], rec["summary"]
        assert rec["official_missing"] == [field] and items(d).get(name, {}).get("official_api", "—") == "—"
    ex.user_stats, e.data.leaderboard_user = real, boom        # 只剩成交笔数和 position_pnl，排行榜 500：以前也是完整的“通过”
    stats_over(ex, **{k: None for k in (*KEY_FIGURES, *OTHER_FIGURES)})
    res = recover(e, ex.wallet)
    rec = res["reconciliation"]
    assert (rec["verdict"], res["exit_code"]) == (REVIEW, 3) and "官方有 12 项没有给出：" in rec["summary"], rec["summary"]
    assert set(rec["official_missing"]) == {*KEY_FIGURES, *OTHER_FIGURES, "leaderboard"} and "HTTP 500" in rec["summary"]
    e.storage.close()


def test_a_wallet_that_never_traded_is_not_missing_any_official_figure(cfg, ex):
    """没有成交过的钱包，官方没有它的统计是正常的：不列缺了哪些，也不因此待人工复核。"""
    ex.deposit(T0 + 1, 100)
    ex.user_stats = lambda: {}
    e = make_env(rc_cfg(cfg), ex)
    e.data.leaderboard_user = lambda w: {}
    res = recover(e, ex.wallet)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (PENDING, 0), res["reconciliation"]["summary"]
    assert "没有给出：" not in res["reconciliation"]["summary"] and not res["reconciliation"].get("official_missing")
    e.storage.close()


# ============================================================================ 6. 以前没有测试拦着的几处修复
def test_half_a_dollar_that_only_the_derived_figures_are_off_by_is_not_waved_through(cfg, ex):
    """成交盈亏、手续费、返佣都与官方相等，只有 trade_pnl、economic_pnl 各多 0.5：派生的几行只认取整容差，不认 1 USDC 的判定
    标准。"""
    simple_wallet(ex)
    stats_over(ex, trade_pnl=8.8, economic_pnl=8.7)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert it["成交盈亏合计"]["status"] == it["手续费"]["status"] == "一致"
    for name in ("扣手续费前的盈亏", "含返佣的盈亏"):
        assert (it[name]["status"], it[name]["diff"]) == (UNEXPLAINED, "-0.500000"), it[name]
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (FAIL, 4)
    e.storage.close()


def test_pnl_after_fees_waits_for_the_unrealized_part_the_official_still_counted(cfg, ex):
    """真实钱包 10-08 23:44 的样子：官方截止时有份额还没结算，它的估值记在官方的未实现里，position_pnl 与链上相等。“扣手续费后的
    盈亏”是成交盈亏减未实现盈亏，差的正好是未实现那一行没有核对的数：跟着没有核对、3，不是未解释。"""
    m = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))                              # 官方截止之后才结算
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, m, 0, "BUY", 10, "0.5", usdc="5.05")
    official_as_of(ex, T0 + 5000, position_pnl=4.95, unrealized_pnl=4.95, realized_pnl=0.0, trade_pnl=5.0, economic_pnl=4.95)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert it["成交盈亏合计"]["status"] == "一致" and it["未实现盈亏"]["status"] == NOT_CHECKED
    row = it["扣手续费后的盈亏"]
    assert (row["status"], row["diff"]) == (NOT_CHECKED, "4.950000") and "多出来" not in row["reason"], row
    assert (res["reconciliation"]["verdict"], res["exit_code"], res["failed_checks"]) == (REVIEW, 3, [])
    e.storage.close()


def test_a_holding_without_a_price_does_not_excuse_a_pnl_that_is_wrong_by_100(cfg, ex, monkeypatch):
    """有取不到市价的持仓时，现金恒等式只能恰好差它的成本 5；盈亏算错 100，差 105，不是这个原因。"""
    from pm_data import chain_recover
    holder(ex)
    real = chain_recover.compute_pnl

    def off_by_100(*a, **kw):
        out = real(*a, **kw)
        return {**out, "total": out["total"] + 100, "realized": out["realized"] + 100}
    monkeypatch.setattr(chain_recover, "compute_pnl", off_by_100)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["现金恒等式：提现 − 充值 + 余额"]
    assert (res["pnl"]["price_missing"], res["pnl"]["price_missing_cost"]) == (1, "5.000000")
    assert (row["status"], row["diff"]) == (UNEXPLAINED, "-105.000000"), row
    e.storage.close()


def test_a_snapshot_from_before_the_market_was_closed_cannot_dispute_its_pnl(cfg, ex):
    """库里的官方持仓读取于这个市场的最后几笔交易之前（那时盈亏还是 0），这次又没有刷新成功：两边不是同一时刻，没有核对、3，
    不是“链上已清仓、官方不符”。"""
    simple_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    old = datetime.fromtimestamp(T0 + 15, tz=timezone.utc).replace(tzinfo=None)
    e.storage.execute("UPDATE api_positions SET snapshot_at_utc = ?, total_pnl = 0", [old])
    failing_positions(e, "OPEN", "CLOSED")
    res = recover(e, ex.wallet)
    ms = markets(out_dir(e, ex))
    assert [(r["diff"], r["status"]) for r in ms] == [("8.200000", NOT_CHECKED)] and "早于这个市场在链上的最后一笔交易" in \
        ms[0]["reason"], ms
    assert (res["reconciliation"]["verdict"], res["exit_code"], res["failed_checks"]) == (REVIEW, 3, [])
    assert res["reconciliation"]["closed_market_diffs"]["count"] == 0
    e.storage.close()


@pytest.mark.parametrize("value,status,verdict,code", [(9, NOT_CHECKED, REVIEW, 3), (5000, UNEXPLAINED, FAIL, 4)])
def test_a_holding_without_a_price_explains_the_official_value_only_up_to_the_shares_held(cfg, ex, value, status, verdict, code):
    """10 份未结算的持仓取不到市价，链上重建没有给它们估值：官方给它们的市值在 10 USDC 之内是没有核对，5,000 就不是这个原因。"""
    tok = holder(ex)
    real = ex.official_positions
    ex.official_positions = lambda: [{**p, "current_value": value} if p["token_id"] == tok else p for p in real()]
    e = make_env(rc_cfg(cfg), ex)                             # 没有先取官方持仓：读市价的时候库里还没有
    res = recover(e, ex.wallet)
    row = items(out_dir(e, ex))["当前持仓市值"]
    assert res["pnl"]["price_missing"] == 1 and (row["status"], D(row["diff"])) == (status, D(-value)), row
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    e.storage.close()


# ============================================================================ 7. 同一类问题的其他情形
@pytest.mark.parametrize("ledger", [False, True])
@pytest.mark.parametrize("change", ["lost", "won", "price"])
def test_a_page_read_before_the_market_settled_is_out_of_date_not_wrong(cfg, ex, change, ledger):
    """手里有 10 份没结算，最后一笔交易早就过了 1 小时，读过一次主页，全部相等；之后市场结算（或市价变了），钱包没有新交易，官方
    统计和持仓都更新了、与链上相等。修复前因为“链上没有能改变这个数的交易”，旧的网页数字算未解释，结论“未通过”、4，而报告让人
    等结算之后再执行。没结算的份额本身就会改变盈亏和市值，最多改变一份 1 USDC：多出来的仍然是未解释。"""
    m, tok = open_wallet(ex)                                  # 最后一笔交易在 T0 + 9000
    read, now = T0 + 30000, T0 + 60000
    official_as_of(ex, read - 600)
    e = make_env(rc_cfg(cfg), ex)
    if ledger:
        run_pipeline(e, ex.wallet)
    else:
        recover(e, ex.wallet)                                 # 官方持仓这时才进库，下一次才有市价
    read_page(e, ex, iso(read))
    assert recover(e, ex.wallet)["exit_code"] == 0
    old = json.loads((out_dir(e, ex) / pnl_recon.PAGE_FILE).read_text(encoding="utf-8"))[pnl_recon.EMBEDDED_KEY]
    assert (float(old["headlinePnl"]), float(old["positionsValue"])) == (8.3, 5.0)
    if change == "price":
        ex.prices[tok] = D("0.62")
        stats_over(ex, unrealized_pnl=1.2, realized_pnl=8.2)
        e.data.positions(ex.wallet, "OPEN")                   # 下一条命令会重读官方持仓；同一个环境里要自己读
    else:
        settle(ex, m, ("1", "0") if change == "won" else ("0", "1"), read + 3600)
    official_as_of(ex, now)
    if ledger:
        run_pipeline(e, ex.wallet)
    for headline, status, verdict, code in ((None, PAGE_STALE, PENDING, 0), ("25", UNEXPLAINED, FAIL, 4)):
        if headline:                                          # 多出来的超过 10 份能造成的
            pnl_recon.save_embedded(out_dir(e, ex), {**old, "headlinePnl": headline})
        res = recover(e, ex.wallet)
        it = items(out_dir(e, ex))
        assert it["扣手续费前的盈亏"]["status"] == status and "10.000000 份" in it["扣手续费前的盈亏"]["reason"], it["扣手续费前的盈亏"]
        assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    e.storage.close()


@pytest.mark.parametrize("prices", [("0", "1"), ("1", "0")])
def test_a_run_with_a_page_that_a_settlement_overtakes_ends_in_a_pass(monkeypatch, capsys, tmp_path, prices):
    """run --chain --page-fetch：最后一笔交易在两小时以前，途中市场结算，官方统计停在结算之前 → 3；官方更新之后重新执行 → 0。
    修复前两次都是“未通过”、4。"""
    now = int(time.time())
    clock = {"now": now, "cut": now - 300}
    for name in ("tests.fixtures.fakeapi.NOW", "tests.test_chain_recover.NOW"):
        monkeypatch.setattr(name, now)
    monkeypatch.setattr("pm_data.incremental.now_unix", lambda: clock["now"])
    monkeypatch.setattr("pm_data.collectors.data_api.now_unix", lambda: clock["now"])
    ex = FakeExchange()
    simple_wallet(ex)
    m = ex.market(7, "bitcoin-up-or-down-daily", closed=False, prices=("0.5", "0.5"))
    ex.trade(now - 7200, m, 0, "BUY", 10, "0.5")
    frozen, real, real_stats, settled = json.dumps(ex.user_stats()), ex.handler, ex.user_stats, []

    def stats():
        st = json.loads(frozen) if clock["now"] == now else real_stats()
        st["all_time_pnl"].update(timestamp=clock["cut"], source_block=ex.block(clock["cut"]))
        return st

    def handler(request):
        if not settled and request.method == "POST" and b"eth_getLogs" in request.content:
            settled.append(1)
            settle(ex, m, prices, now - 100)
        return real(request)
    ex.user_stats, ex.handler = stats, handler
    base = cli_env(monkeypatch, tmp_path, ex)
    for name in ("tests.fixtures.fakeapi.NOW", "tests.test_chain_recover.NOW"):
        monkeypatch.setattr(name, now)
    d = tmp_path / "d" / "chain_recovery" / ex.wallet

    def go(*args) -> tuple[int, str]:
        code = cli.main([*base, *args])
        capsys.readouterr()
        return code, json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))["reconciliation"]["verdict"]
    assert go("run", ex.wallet, "--sample", "0", "--chain", "--page-fetch") == (3, REVIEW) and settled
    clock.update(now=now + 7200, cut=now + 6300)              # 两小时之后，官方统计已经算到结算之后
    assert go("chain-recover", ex.wallet) == (0, PENDING)
    assert go("run", ex.wallet, "--sample", "0", "--chain") == (0, PENDING)


def test_an_old_page_volume_keeps_a_matching_page_pnl_from_being_a_full_pass(cfg, ex):
    """主页的盈亏对得上，成交份额却是又买 10 份之前的数：有一项过期，就不能是完整的“通过”。"""
    open_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    recover(e, ex.wallet)                                     # 官方持仓这时才进库，下一次才有市价
    read_page(e, ex, iso(T0 + 8900), volume="20")
    res = recover(e, ex.wallet)
    it = items(out_dir(e, ex))
    assert it["扣手续费前的盈亏"]["status"] == "一致" and it["成交份额"]["status"] == PAGE_STALE
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (PENDING, 0)
    e.storage.close()


@pytest.mark.parametrize("last,verdict,code", [(3600, PENDING, 0), (6 * 3600 + 60, REVIEW, 3)])
def test_how_far_behind_the_official_statistics_are_is_measured_to_the_last_trade(cfg, ex, last, verdict, code):
    """官方截止之后有两笔成交：600 秒后一笔，后来又一笔。落后多久看最后一笔，不看最早漏掉的那一笔。"""
    simple_wallet(ex)
    cut = T0 + 5000
    for i, ts in enumerate((cut + 600, cut + last)):
        ex.trade(ts, ex.market(8 + i, f"btc-updown-5m-later-{i}", prices=("1", "0")), 0, "BUY", 4, "0.5")
    official_as_of(ex, cut)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    assert res["reconciliation"]["official_coverage"]["lag_seconds"] == last
    e.storage.close()


def v1_wallet(ex, size: int = 10, net: str = "5.9136", log_fee: str = "0.1", ts: int = 1770681600) -> None:
    """旧合约时期（2026-02-10，收费的 15 分钟市场）：挂单买入、吃单以 0.6 卖出，实收 net（差的是手续费）。日志里的 fee 是退还之前的数。"""
    m = ex.market(1, "btc-updown-15m-1770681600", prices=("1", "0"), feeType="crypto_15_min",
                  closedTime="2026-02-10 00:15:00+00", endDate="2026-02-10T00:15:00Z")
    ex.deposit(ts + 1, 10 * size)
    ex.trade(ts + 10, m, 0, "BUY", size, "0.5", exchange=EXCHANGE_V1, role="maker")
    ex.trade(ts + 20, m, 0, "SELL", size, "0.6", exchange=EXCHANGE_V1, role="taker", chain_cash=net, v1_log_fee=log_fee)
    fee, pnl = float(D(size) * D("0.6") - D(net)), float(D(net) - D(size) * D("0.5"))
    ex.official_overrides[ex.tokens(m)[0]] = D(str(pnl))
    stats_over(ex, position_pnl=pnl, realized_pnl=pnl, economic_pnl=pnl, trade_pnl=round(pnl + fee, 6), fees_paid=-round(fee, 6))


@pytest.mark.parametrize("ledger_fee,status,verdict,code", [(None, EXPLAINED, PENDING, 0), ("0.12", UNEXPLAINED, FAIL, 4)])
def test_an_old_contract_fee_in_the_ledger_is_the_same_known_gap_as_the_official_one(cfg, ex, ledger_fee, status, verdict, code):
    """旧合约日志里的手续费是退还之前的数，链上的手续费一栏没有算进去；接口账本和官方都有（0.0864）。修复前对官方写“已解释”，
    对接口账本却是“没有找到原因”，官方的数全对也是“未通过”、4。上限同一个：日志里的合计 0.1，账本多过它的仍然是未解释。"""
    v1_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    if ledger_fee:
        e.storage.con.execute("UPDATE fact_trades SET fee_usdc = ? WHERE side = 'SELL'", [D(ledger_fee)])
    res = recover(e, ex.wallet, from_block=85_000_000)
    it = items(out_dir(e, ex))
    assert D(it["手续费"]["ledger"]) == D(ledger_fee or "0.0864") and D(it["手续费"]["chain"]) == 0
    assert it["手续费"]["status"] == status and "旧合约" in it["手续费"]["reason"], it["手续费"]
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (verdict, code), res["reconciliation"]["summary"]
    if not ledger_fee:
        assert it["扣手续费前的盈亏"]["status"] == EXPLAINED and "手续费" in it["扣手续费前的盈亏"]["reason"]
    e.storage.close()


def test_an_old_contract_fee_the_official_left_out_is_not_called_rounding(cfg, ex):
    """旧合约吃单卖出 10,000 份，手续费 7.5；官方总数没有扣它、逐市场记录扣了。复算里也没有这笔手续费，正好等于官方：差的是手续费，
    不是取整。0.75% 在判定标准之内，标“没有找到原因”，不能通过。"""
    v1_wallet(ex, 10000, "5992.5", "8")
    stats_over(ex, position_pnl=1000.0, trade_pnl=1000.0, realized_pnl=1000.0, economic_pnl=1000.0, fees_paid=0.0)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet, from_block=85_000_000)
    row = items(out_dir(e, ex))["成交盈亏合计"]
    assert row["status"] == WITHIN and "取整造成" not in row["reason"], row
    assert (res["reconciliation"]["verdict"], res["exit_code"]) == (REVIEW, 4), res["reconciliation"]["summary"]
    e.storage.close()


@pytest.mark.parametrize("bad", ["n/a", ""])
@pytest.mark.parametrize("field", ["fees_paid", "position_pnl", "trade_count", "source_block", "timestamp", "trade_pnl"])
def test_an_official_figure_that_is_not_a_number_is_a_missing_figure(monkeypatch, capsys, tmp_path, field, bad):
    """官方字段在、值却不是数字：和没有给出一样处理。修复前其中几个字段让命令以退出码 1 报错退出，什么都没写。"""
    ex = FakeExchange()
    simple_wallet(ex)
    stats_over(ex, **{field: bad})
    base = cli_env(monkeypatch, tmp_path, ex)
    code = cli.main([*base, "run", ex.wallet, "--sample", "0", "--chain"])
    capsys.readouterr()
    doc = json.loads((tmp_path / "d" / "chain_recovery" / ex.wallet / "chain_recovery.json").read_text(encoding="utf-8"))
    if field in ("source_block", "timestamp"):                # 另一个还在，截止点照样算得出来
        assert (code, doc["reconciliation"]["verdict"]) == (0, PENDING), doc["reconciliation"]["summary"]
    else:
        assert code == 3 and field in doc["reconciliation"]["summary"], doc["reconciliation"]["summary"]


def test_the_verification_script_names_the_items_that_need_a_person(cfg, ex):
    """只有“待人工复核”的项目时，验证脚本第一行后面原来是空的。"""
    simple_wallet(ex)
    all_figures_off(ex, 0.95)
    e = make_env(rc_cfg(cfg), ex)
    res = recover(e, ex.wallet)
    assert (res["failed_checks"], res["unavailable_checks"], res["review_checks"]) == ([], [], ["pnl_reconciliation"])
    first = _verify_script().chain_checks(out_dir(e, ex))[0]
    assert first[1] is False and first[2].endswith("pnl_reconciliation"), first
    e.storage.close()

"""真实盈亏核对与成交笔数归因的回归测试：说到哪里要与核对到哪里一致，配置写错时不能算成通过。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import json
from decimal import Decimal as D

import httpx
import pytest

from pm_data import chain_recover as cr
from pm_data import cli
from pm_data.build.ledger import build_ledger
from pm_data.build.trades import build_fact_trades
from pm_data.verify_chain import ChainVerifier
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V2, NOW, REWARDER, T0, FakeExchange
from tests.test_chain_recover import check, cli_env, rc_cfg, recover, small_wallet
from tests.test_pnl_recon import items, out_dir
from tests.test_recon_r3 import ledger_until, section, stats_over
from tests.test_recon_r7 import HUMAN, official_misses, official_repeats, v1_wallet

BATCH = "0x" + "c7" * 20                                # 谁都能用的批量转账合约
UNLISTED = {"chain.recover.reward_senders": {"0x" + "9" * 40: "REWARD"}}


def paid_by_batch(ex: FakeExchange, ts: int, amount: str, typ: str) -> str:
    tx = ex._tx()
    ex._act(ts, typ, tx, size=float(amount), usdc_size=float(amount))
    ex._chain(tx, ts, cash=D(amount), cp=BATCH)
    return tx


def report(e, ex) -> str:
    return (out_dir(e, ex) / "pnl_reconciliation.md").read_text(encoding="utf-8")


def later(ex: FakeExchange) -> tuple[str, str]:
    """接口账本截止之后再有一笔挂单买入、一笔挂单卖出。"""
    m = ex.market(3, "sol-updown-5m-1780009000", prices=("1", "0"))
    return (ex.trade(T0 + 50000, m, 0, "BUY", 7, "0.5", role="maker"), ex.trade(T0 + 50010, m, 0, "SELL", 7, "0.6", role="maker"))


# ------------------------------------------------------------------ 返佣的付款地址写错了
@pytest.mark.parametrize("listed", [False, True])
def test_principal_sent_through_a_listed_payer_is_not_a_rebate(monkeypatch, capsys, tmp_path, listed):
    """把一个谁都能用的批量转账合约当作返佣的付款地址写进配置之后，别人经它转来的 200 本金被算成了返佣，“含返佣的盈亏”虚高 200，而接口账本
    和官方都不这么算。修复前仍然是“全部通过”、退出码 0。"""
    ex = FakeExchange()
    small_wallet(ex)
    tx = paid_by_batch(ex, T0 + 5, "200", "DEPOSIT")
    base = cli_env(monkeypatch, tmp_path, ex, recover={"reward_senders": {
        REWARDER: "TAKER_REBATE", **({BATCH: "TAKER_REBATE"} if listed else {})}})
    code = cli.main([*base, "run", ex.wallet, "--chain"])
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    rec, it = json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))["reconciliation"], items(d)
    if not listed:
        assert code == 0 and it["返佣和奖励"]["status"] == "一致", it["返佣和奖励"]
        return
    row = it["返佣和奖励"]
    assert code == 4 and rec["verdict"] == "待人工复核" and "chain.recover.reward_senders" in rec["summary"], rec
    assert row["status"] == HUMAN and tx in row["reason"] and BATCH in row["reason"] and "谁都能用" in row["reason"], row
    assert it["含返佣的盈亏"]["status"] == HUMAN, it["含返佣的盈亏"]


@pytest.mark.parametrize("case", ["晚于官方截止", "恰好抵消"])
def test_a_misread_principal_is_noticed_even_when_the_official_figure_agrees(monkeypatch, capsys, tmp_path, case):
    """误认的本金晚于官方统计的截止时刻，或者另有一笔同样大小的返佣漏认了：官方的返佣与链上的合计相等，但链上记的内容是错的。原来写
    “通过”，返佣和含返佣的盈亏多算了 200。"""
    ex = FakeExchange()
    small_wallet(ex)
    if case == "晚于官方截止":
        tx, real = paid_by_batch(ex, NOW - 5000, "200", "DEPOSIT"), ex.user_stats

        def stats():
            st = real()
            st["all_time_pnl"].update(timestamp=NOW - 6000, source_block=ex.block(NOW - 6000))
            return st
        ex.user_stats = stats
    else:
        tx, paid = paid_by_batch(ex, T0 + 5, "7", "DEPOSIT"), ex._tx()
        ex._act(T0 + 1100, "TAKER_REBATE", paid, size=7.0, usdc_size=7.0)
        ex._chain(paid, T0 + 1100, cash=D(7), cp="0x" + "d9" * 20)                  # 真的返佣，付款地址没有写进配置
    base = cli_env(monkeypatch, tmp_path, ex, recover={"reward_senders": {REWARDER: "TAKER_REBATE", BATCH: "TAKER_REBATE"}})
    code = cli.main([*base, "run", ex.wallet, "--chain"])
    d = tmp_path / "d" / "chain_recovery" / ex.wallet
    rec, it = json.loads((d / "chain_recovery.json").read_text(encoding="utf-8"))["reconciliation"], items(d)
    row = it["返佣和奖励"]
    assert code == 4 and rec["verdict"] == "待人工复核" and "chain.recover.reward_senders" in rec["summary"], rec
    assert row["status"] == HUMAN and tx in row["reason"] and BATCH in row["reason"], row
    assert it["含返佣的盈亏"]["status"] == HUMAN and "见该项" in it["含返佣的盈亏"]["reason"], it["含返佣的盈亏"]


def test_a_rebate_missing_from_the_api_is_not_a_misread_one(cfg, ex):
    """接口漏列了一笔真的返佣，由 verify-chain 补记成直接转入；链上按付款地址算成返佣，官方的合计里也有它：是接口账本少了一笔，不是付款地址
    写错了。原来要人去掉正确的付款地址，照做的话以后的返佣全都记成充值。"""
    small_wallet(ex)
    ex.hidden_transfer(T0 + 1500, 7, addr=REWARDER)
    whole = ex.user_stats()["all_time_pnl"]
    stats_over(ex, **{k: whole[k] + 7 for k in ("wallet_income", "taker_rebate", "economic_pnl")})
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    e.storage.save_build_state(ex.wallet, status="complete")
    assert ChainVerifier(e.cfg, e.storage, e.chain, ex.wallet, "t1").cash_check()["recovered_rows"] == 1
    build_fact_trades(e.storage, e.cfg, ex.wallet, e.run_id)
    build_ledger(e.storage, e.cfg, ex.wallet, e.run_id)
    res, it = recover(e, ex.wallet), items(out_dir(e, ex))
    assert res["exit_code"] == 0, [(k, v["status"], v["reason"]) for k, v in it.items() if v["status"] == HUMAN]
    row = it["返佣和奖励"]
    assert row["status"] == "差异（已解释）" and "接口" in row["reason"] and "去掉" not in row["reason"], row
    e.storage.close()


def test_a_rebate_from_an_unlisted_payer_comes_with_a_warning_about_shared_contracts(cfg, ex):
    """反过来，返佣记成了充值：提示可以补付款地址，同时说清楚谁都能用的合约不要补。"""
    small_wallet(ex)
    paid_by_batch(ex, T0 + 1100, "39.96", "TAKER_REBATE")
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    res, row = recover(e, ex.wallet), None
    row = items(out_dir(e, ex))["返佣和奖励"]
    assert res["exit_code"] == 0 and "记成了充值" in row["reason"] and "谁都能用的合约不要补" in row["reason"], row
    third = check(res, "pnl_vs_official")                  # 第 3 项只判成交盈亏：标题和说明都不能说 economic_pnl 也通过了
    assert third["status"] == "passed" and "economic_pnl" not in third["title"], third
    assert "economic_pnl 44.160000 在真实盈亏核对" in third["detail"], third["detail"]
    e.storage.close()


# ------------------------------------------------------------------ 官方少记（多记）几笔：说到哪里要与核对到哪里一致
def counted(cfg, ex, until: int | None = None, build: bool = True, **over) -> tuple[dict, dict, str]:
    e = make_env(rc_cfg(cfg, **over), ex)
    if until:
        ledger_until(e, ex.wallet, until)
    elif build:
        run_pipeline(e, ex.wallet)
    res = recover(e, ex.wallet)
    md = report(e, ex)
    e.storage.close()
    return res, check(res, "trade_count"), md


def test_a_missed_trade_after_the_ledger_ends_was_never_compared(cfg, ex):
    """官方漏记的那笔晚于接口账本的截止时刻，从来没有对照过：不能写“逐笔相同、没有漏、官方自己的成交列表同样有这些笔”。"""
    small_wallet(ex)
    official_misses(ex, later(ex)[0])
    res, tc, md = counted(cfg, ex, until=T0 + 40000)
    assert (tc["known"], tc["certain"], res["exit_code"]) == ("official_undercounts", False, 4), tc
    assert "可能是官方少记了 1 笔" in tc["why"] and "有 2 笔成交不在接口账本里" in tc["why"], tc["why"]
    assert "没有漏" not in tc["why"] and "成交列表同样有" not in tc["why"] and "对照过的交易" in tc["why"], tc["why"]
    line = next(ln for ln in section(md, "这个结论由什么组成").splitlines() if ln.startswith("- 逐交易对照"))
    assert "另有 2 笔晚于接口账本的截止时刻，没有对照" in line, line


def test_without_a_ledger_nobody_can_say_that_nothing_is_missing(cfg, ex):
    s = small_wallet(ex)
    official_misses(ex, s["tx"]["sell2"])
    _, tc, _ = counted(cfg, ex, build=False)
    assert "没有接口账本可以对照" in tc["why"] and "没有漏" not in tc["why"] and tc["certain"] is False, tc["why"]


def test_a_missed_trade_takes_at_least_its_own_size_with_it(cfg, ex):
    """官方的笔数少 1，份额和成交额却只少 0.00002，而最小的一笔有 4 份：说不上坐实。真的少了一笔（各少它的）就是坐实的。"""
    s = small_wallet(ex)
    whole = ex.user_stats()["all_time_pnl"]
    stats_over(ex, trade_count=whole["trade_count"] - 1, volume=whole["volume"] - 0.00002, volume_usdc=whole["volume_usdc"] - 0.00002)
    _, tc, _ = counted(cfg, ex)
    assert tc["certain"] is False and "不到最小的 1 笔的合计 4.000000" in tc["why"], tc["why"]
    other = FakeExchange()
    s = small_wallet(other)
    official_misses(other, s["tx"]["sell2"])
    _, tc, _ = counted(cfg, other)
    assert tc["certain"] is True and "也没有漏" in tc["why"] and "成交列表同样有这些笔" in tc["why"], tc["why"]


@pytest.mark.parametrize("volume, certain", [("0", True), ("3", False)])
def test_repeated_rows_must_add_up_to_what_the_official_figures_have_too_much(monkeypatch, capsys, tmp_path, volume, certain):
    """官方把重复的一行也算了进去：多出来的份额正好是那一行的才算坐实。"""
    from tests.test_recon_r7 import repeat_env
    ex = FakeExchange()
    s = small_wallet(ex)
    official_repeats(ex, s["tx"]["buy_maker"], volume=volume)
    code, res, _ = repeat_env(monkeypatch, capsys, tmp_path, ex)
    tc = check(res, "trade_count")
    assert (code, tc["known"], tc["certain"]) == (4, "official_counts_repeats", certain), tc["why"]
    assert ("那几行合计是" in tc["why"]) is not certain, tc["why"]


@pytest.mark.parametrize("chain_has_more", [True, False])
def test_the_hint_for_unequal_fill_counts_points_the_right_way(cfg, ex, chain_has_more):
    """链上比接口多一条（接口把同一笔交易的两条成交合成一行）：重新扫描也不会变，不要叫人加 --force。链上少一条，才可能是节点漏了日志。"""
    s = small_wallet(ex)
    if chain_has_more:
        m = ex.market(3, "sol-updown-5m-1780009000", prices=("1", "0"))
        tx = ex.trade(T0 + 3000, m, 0, "BUY", 7, "0.5", role="maker")
        ex.trade(T0 + 3000, m, 0, "BUY", 3, "0.5", role="maker", tx=tx, in_api=False)
        for r in (r for rows in (ex.activity, ex.trades) for r in rows if r["transaction_hash"] == tx):
            r["size"] = 10.0
            if "usdc_size" in r:
                r["usdc_size"] = 5.0
    else:
        tx = s["tx"]["buy_maker"]
        fill = next(int(lg["logIndex"], 16) for lg in ex._receipt(tx)["logs"] if lg["address"] == EXCHANGE_V2)
        ex.drop_logs = {h: {(tx, fill)} for h in ("node-a.invalid", "node-b.invalid")}
    _, tc, _ = counted(cfg, ex)
    assert tc["status"] == "failed" and "。有 1 笔交易，链上数到的成交条数与接口账本不同" in tc["detail"], tc["detail"]
    assert ("--force" in tc["detail"]) is not chain_has_more, tc["detail"]
    assert ("合成了一行" in tc["detail"]) is chain_has_more, tc["detail"]


# ------------------------------------------------------------------ 旧合约的手续费写在最先看到的地方
@pytest.mark.parametrize("build", [True, False])
def test_old_contract_fees_are_in_the_first_figures_a_reader_sees(cfg, ex, build):
    """只在旧合约上成交、实付手续费 86.40：终端和报告第一段原来写“手续费 0”“扣手续费前 913.60”。没有接口账本时不知道实付多少，要写明。"""
    said = []
    v1_wallet(ex, 10000, "5913.6", "400")
    stats_over(ex, fees_paid=-86.4, trade_pnl=1000.0)
    e = make_env(rc_cfg(cfg), ex)
    if build:
        run_pipeline(e, ex.wallet)
    cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client, run_id="t1", version="test",
                     say=said.append).run(ex.wallet, source="rpc-logs", from_block=80_000_000)
    head = next(ln for ln in report(e, ex).splitlines() if ln.startswith("**先看这一条"))
    line = next(s for s in said if "盈亏（FIFO）" in s)
    for text in (head, line):
        assert ("手续费 86.400000（其中旧合约" if build else "手续费 0.000000（不含旧合约上") in text, text
    assert f"扣手续费前 {'1000.000000' if build else '913.600000'}" in head and "净盈利 913.600000" in head, head
    e.storage.close()


def test_the_fee_row_names_the_unit_the_schedule_is_off_by(cfg, ex):
    """旧合约卖出的手续费与费率表差一个最小单位（0.0001）：那一行的原因不能只写小数位数。"""
    v1_wallet(ex, net="5.9137", ts=1770681600)
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet, from_block=80_000_000)
    row = items(out_dir(e, ex))["手续费"]
    assert "1 笔旧合约卖出差一个最小单位的合计 0.000100" in row["reason"] and "能造成的 0.000110" not in row["reason"], row["reason"]
    e.storage.close()


# ------------------------------------------------------------------ 内容指纹：只有类别变了
def test_a_payer_added_to_the_settings_later_does_not_fail_the_fingerprint(cfg, ex):
    """照 README 往配置里补了付款地址，那笔转入由充值变成返佣，原始日志一个字节都没有变。修复前之后每次运行都是未通过，直到手工删文件。"""
    s = small_wallet(ex)
    e = make_env(rc_cfg(cfg, **UNLISTED), ex)
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet)
    e.cfg = rc_cfg(cfg)
    res = recover(e, ex.wallet)
    fp = check(res, "fingerprint")
    assert (fp["status"], res["exit_code"]) == ("passed", 0), fp["detail"]
    assert "1 笔由 DEPOSIT 变成 REWARD" in fp["detail"] and s["tx"]["reward"] in fp["detail"], fp["detail"]
    fp = check(recover(e, ex.wallet), "fingerprint")
    assert fp["status"] == "passed" and "变成" not in fp["detail"], fp["detail"]
    e.storage.close()


@pytest.mark.parametrize("more", [False, True])
def test_market_details_that_arrive_later_may_change_a_merge_into_a_redemption(cfg, ex, more):
    """没有事件的合并，第一次运行时 Gamma 不可用，恢复之后改认成赎回。链上又有了新交易（只比上一次的范围）时同样。"""
    small_wallet(ex)
    m = ex.market(3, "sol-updown-5m-1780009000", prices=("1", "0"))
    ex.split(T0 + 3000, m, 5)
    pair = ex.merge(T0 + 4 * 86400, m, 5)
    ex.no_events.add(pair)
    e = make_env(rc_cfg(cfg), ex)
    up, ex._markets = ex._markets, lambda q: httpx.Response(503, text="down")
    recover(e, ex.wallet)
    ex._markets = up
    if more:
        ex.deposit(T0 + 5 * 86400, 7)
    fp = check(recover(e, ex.wallet), "fingerprint")
    assert fp["status"] == "passed" and "变成" in fp["detail"] and pair in fp["detail"], fp["detail"]
    e.storage.close()


def test_a_category_change_never_excuses_other_changes(cfg, ex):
    """类别变了，同时有一笔的现金也变了（原始日志不同）：照旧未通过。"""
    s = small_wallet(ex)
    e = make_env(rc_cfg(cfg, **UNLISTED), ex)
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet)
    e.cfg = rc_cfg(cfg)
    ex.chain[s["tx"]["sell2"]]["cash"] += D("0.5")
    fp = check(recover(e, ex.wallet, force=True), "fingerprint")
    assert fp["status"] == "failed" and "变成" not in fp["detail"], fp["detail"]
    e.storage.close()

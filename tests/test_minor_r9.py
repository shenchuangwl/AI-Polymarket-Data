"""最后一轮审查里的几个次要问题：说明写得对不对、写错的配置有没有提醒、中断之后能不能自己恢复。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import csv
import time

import pytest
import yaml

from pm_data import chain_recover as cr
from pm_data import pnl_recon
from pm_data.config import default_text, load_config, unknown_keys
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import EXCHANGE_V1, NOW, T0, FakeExchange
from tests.test_chain_recover import check, rc_cfg, recover, small_wallet
from tests.test_integrity_r7 import Kill, lose, refreshed_at
from tests.test_recon_r3 import stats_over
from tests.test_recon_r7 import v1_wallet
from tests.test_recon_r8 import UNLISTED, counted, report
from tests.test_screening import BASE, DAY, tf_wallet, unknown_fee_fill
from tests.test_screening_review import pm  # noqa: F401


# ============================================================================ 内容指纹
@pytest.mark.parametrize("longer", [False, True], ids=["范围相同", "终点往后走"])
def test_an_interrupted_run_does_not_fail_the_fingerprint_for_ever(cfg, ex, monkeypatch, longer):
    """补了付款地址之后的那次运行，写完成交表、还没写摘要就中断。原来此后每次都是未通过，要手工删文件。"""
    small_wallet(ex)
    ex.deposit(T0 + 5 * 86400, 7)
    e = make_env(rc_cfg(cfg, **UNLISTED), ex)
    run_pipeline(e, ex.wallet)
    recover(e, ex.wallet, **({"to_block": ex.block(T0 + 4 * 86400)} if longer else {}))
    e.cfg = rc_cfg(cfg)
    with monkeypatch.context() as m, pytest.raises(KeyboardInterrupt):
        Kill(m, pnl_recon, "reconcile")
        recover(e, ex.wallet)
    fp = check(recover(e, ex.wallet), "fingerprint")
    assert fp["status"] == "passed" and "说不出是哪几笔" in fp["detail"], fp["detail"]
    fp = check(recover(e, ex.wallet), "fingerprint")
    assert fp["status"] == "passed" and "类别" not in fp["detail"].split("成交表核心内容")[0], fp["detail"]
    e.storage.close()


def test_many_changed_categories_are_listed_quickly(tmp_path):
    """几万笔交易同时改了类别：原来逐笔在列表里找有没有记过，时间按平方增长。"""
    n = 60_000
    fields = [*cr.CORE_FIELDS, "usdc"] if "usdc" not in cr.CORE_FIELDS else list(cr.CORE_FIELDS)

    def write(kind: str) -> None:
        with open(tmp_path / "polymarket_trades_full.csv", "w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fields)
            w.writeheader()
            w.writerows({**dict.fromkeys(fields, "1"), "tx_hash": f"0x{i:064x}", "type": kind} for i in range(n))
    (tmp_path / "raw_chain_events.jsonl").write_text("{}\n")
    write("DEPOSIT")
    key = {"wallet": "w", "source": "rpc-logs", "from_block": 1, "to_block": 9}
    first = cr.ChainRecovery._fingerprint(tmp_path, key, 1, n)
    prev = {**key, "fingerprints": {k: first[k] for k in ("raw_chain_events.jsonl", "polymarket_trades_full.csv")}}
    kinds: list[str] = []
    loose = cr.core_fingerprint(tmp_path / "polymarket_trades_full.csv", kinds=kinds)
    write("REWARD")
    t = time.monotonic()
    fp = cr.ChainRecovery._fingerprint(tmp_path, key, 1, n, prev, (first["trades_core"], n), (*loose, kinds))
    assert fp["status"] == "passed" and "60,000 笔由 DEPOSIT 变成 REWARD" in fp["detail"], fp["detail"]
    assert time.monotonic() - t < 15                       # 原来要三十多秒


# ============================================================================ 官方少记了几笔
@pytest.mark.parametrize("left", ["0.3", "0"])
def test_official_totals_that_lack_far_more_than_one_trade(cfg, ex, left):
    """官方笔数少 1，份额和成交额却只有真实的三成，或者是 0：不能坐实成“官方少记了 1 笔”。"""
    small_wallet(ex)
    whole = ex.user_stats()["all_time_pnl"]
    stats_over(ex, trade_count=whole["trade_count"] - 1, volume=whole["volume"] * float(left), volume_usdc=whole["volume_usdc"] * float(left))
    _, tc, _ = counted(cfg, ex)
    assert tc["certain"] is False and "可能是官方少记了 1 笔" in tc["why"] and "超过最大的 1 笔的合计" in tc["why"], tc["why"]


# ============================================================================ 旧合约的手续费
def first_figures(cfg, ex) -> list[str]:
    said: list[str] = []
    e = make_env(rc_cfg(cfg), ex)
    run_pipeline(e, ex.wallet)
    cr.ChainRecovery(e.cfg, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client, run_id="t1", version="test",
                     say=said.append).run(ex.wallet, source="rpc-logs", from_block=80_000_000)
    out = [next(s for s in said if "盈亏（FIFO）" in s), next(ln for ln in report(e, ex).splitlines() if ln.startswith("**先看这一条"))]
    e.storage.close()
    return out


def test_old_contract_fees_that_are_not_settled_yet_are_not_called_known(cfg, ex):
    """只执行过 build：旧合约卖出的手续费还没有用回执确定。原来写成“其中旧合约 N 笔成交的 0，取自接口账本”。"""
    unknown_fee_fill(ex)
    for text in first_figures(cfg, ex):
        assert "笔的不知道，没有算进来" in text and "先执行 pm-data verify-chain" in text, text


def test_an_old_contract_fill_missing_from_the_ledger_is_counted_apart(cfg, ex):
    v1_wallet(ex, 10000, "5913.6", "400")
    ts = 1770681600
    m = ex.market(8, "btc-updown-15m-1770681000")
    ex.trade(ts + 100, m, 0, "BUY", 100, "0.5", exchange=EXCHANGE_V1, role="maker")
    ex.trade(ts + 200, m, 0, "SELL", 100, "0.5", chain_cash="48.5", exchange=EXCHANGE_V1, in_api=False, v1_log_fee="2")
    for text in first_figures(cfg, ex):
        assert "其中旧合约 3 笔成交的 86.400000" in text and "另有 1 笔的不知道" in text, text


# ============================================================================ 名下有几个钱包的账户
@pytest.mark.parametrize("case", ["官方少计", "官方统计比数据流新"])
def test_the_hint_for_accounts_with_two_wallets_can_be_followed(pm, case):                       # noqa: F811
    """“隔十分钟重做就能比笔数”只对官方统计比数据流新的有用；其他原因重做多少次都一样，要写明。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    markets = tf_wallet(ex, [6000] * 10)
    newer = case == "官方统计比数据流新"
    if newer:
        ex.trade(NOW - 300, markets[1], 0, "BUY", 1, "0.5")
    for row in ex.activity + ex.trades:
        if row["condition_id"] == markets[0]:
            row["proxy_wallet"] = "0x" + "b2" * 20
    refreshed_at(ex, NOW - (60 if newer else 3600))
    if not newer:
        stats_over(ex, trade_count=ex.user_stats()["all_time_pnl"]["trade_count"] - 1)
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "needs_review" and "多个钱包" in r["reason_detail"], r
    assert ("隔十分钟以上" in r["reason_detail"]) is newer and ("重做也一样" in r["reason_detail"]) is not newer, r["reason_detail"]


# ============================================================================ 配置
def test_misspelt_settings_are_named_at_any_depth(tmp_path):
    """能改的设置几乎都在第二层以下，原来只查最外层。由使用者自己起名的几张表除外。"""
    p = tmp_path / "c.yaml"
    p.write_text("""
sreen: {fail_fast_after: 1}
chain:
  recover: {reward_sender: {"0xab": REWARD}, reward_senders: {"0xab": REWARD}}
  contracts: {my_wallet_app: "0xab"}
  logs_scan: {transient_retries: 3, nodes: [{url: "https://a", max_span: 5}, {env: MY_NODE, max_spam: 5}]}
  api_gaps: [{nme: x, start: "2026-01-22T08:28:04Z"}]
reconcile: {total_eror_pct: 2, total_error_pct: 2}
rate_limits: {gamma: {capacty: 1}}
fees: {rate_terms: {new_kind: {coef: 0.1, power: 1}}}
schedule: {jobs: [{name: daily, every_minute: 60, command: [run]}, {name: noon, at: "12:00", command: [run]}]}
screen:
  presets:
    crypto5m: {min_profit: 1, min_proft: 2}
    mine: {timeframe: 5m, min_profits: 3}
""", encoding="utf-8")
    assert load_config(p).unknown == ["chain.api_gaps[1].nme", "chain.logs_scan.nodes[2].max_spam", "chain.recover.reward_sender",
                                      "rate_limits.gamma.capacty", "reconcile.total_eror_pct", "schedule.jobs[1].every_minute",
                                      "screen.presets.crypto5m.min_proft", "screen.presets.mine.min_profits", "sreen"]


def test_every_setting_named_in_the_readme_is_known():
    """README 参数表里写的键，照着写进配置不能被说成“不认识、没有起作用”。"""
    import re
    from pathlib import Path
    text = (Path(__file__).parents[1] / "README.md").read_text(encoding="utf-8")
    cells = [line.split("|")[1] for line in text.splitlines() if re.match(r"\| `[a-z_]+\.[a-z_.]+`", line)]
    base = yaml.safe_load(default_text("config.yaml"))
    keys = {k for cell in cells for k in re.findall(r"`([a-z_]+(?:\.[a-z_0-9]+)+)`", cell) if k.split(".")[0] in base and not k.endswith(".json")}
    assert len(keys) > 40 and "chain.logs_scan.transient_retries" in keys, sorted(keys)
    for key in sorted(keys):
        mine: object = 1
        for part in reversed(key.split(".")):
            mine = {part: mine}
        assert unknown_keys(mine, base) == [], key


def test_the_example_configuration_has_no_unknown_keys():
    from pathlib import Path
    assert load_config(Path(__file__).parents[1] / "config/config.example.yaml").unknown == []

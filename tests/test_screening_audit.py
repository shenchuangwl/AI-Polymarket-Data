"""钱包筛选（pm-data screen）的回归测试：大批量运行里会影响结论的情形。SYNTHETIC TEST FIXTURE（钱包、市场和金额都是编造的）。"""
from __future__ import annotations

import json
import shutil
from collections import defaultdict
from decimal import Decimal as D

import httpx
import pytest

from pm_data import http as http_mod
from tests.fixtures.fakeapi import NOW, FakeExchange, FakeRouter
from tests.test_screening import BASE, DAY, official_says_more_shares, tf_wallet
from tests.test_screening_r3 import (BUSY, NoMetadata, big_wallet, fail_wallets, five_min, http_500,  # noqa: F401
                                     leaderboard)
from tests.test_screening_review import Answer, interrupt_on, partial_lines, pm, three_wallets  # noqa: F401

COINS = ["btc", "eth", "sol", "xrp"]


# ============================================================================ 结算结果不知道的份额
def with_unknown(pnls: list, *held: tuple[int, str, int, str], **kw) -> tuple[FakeExchange, set[str]]:
    """近期口径的钱包，另有几个 Gamma 查不到、手里还有份额的市场。held 每项：（正面几份，单价，反面几份，单价）。"""
    ex, hidden = big_wallet(pnls, **kw), set()
    for i, (up, up_price, down, down_price) in enumerate(held):
        start = BASE + 2 * DAY + 7200 + i * 300
        m = ex.market(60 + i, five_min(start), prices=("0", "1"))
        for outcome, qty, price in ((0, up, up_price), (1, down, down_price)):
            if qty:
                ex.trade(start + 10 + outcome * 2, m, outcome, "BUY", qty, price)
        hidden.add(m)
    return ex, hidden


def verdict(pm, ex: FakeExchange, hidden: set[str]) -> dict:                          # noqa: F811
    return pm(NoMetadata(ex, hidden), [ex.wallet], "--preset", "crypto5m").results[ex.wallet]


def test_unknown_results_that_could_change_the_tier_send_the_wallet_to_review(pm):   # noqa: F811
    """已知的市场赚 60,000；另有两个 Gamma 查不到的市场，押了 20,000 还没赎回。全输的话只剩 40,000，不到第一档。
    原来照样按 60,000 判为第一档入选，说明里只提了一句，也不写金额。"""
    ex, hidden = with_unknown([6000] * 10, (20000, "0.5", 0, "0"), (20000, "0.5", 0, "0"))
    r = verdict(pm, ex, hidden)
    assert r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"], r
    assert r.get("recent_tier") is None and r.get("risk_level") is None
    text = r["reason_detail"]
    assert "2 个 5m 市场" in text and "成本 20000.00" in text and "40000.00" in text and "80000.00" in text, text


def test_unknown_results_that_cannot_change_the_verdict_are_only_mentioned(pm):       # noqa: F811
    """两边都买齐了的，一定拿回较少那一边的份数：10,000 份正面加 10,000 份反面，成本 9,000，怎样结算都赚 1,000。"""
    ex, hidden = with_unknown([6000] * 10, (10000, "0.5", 10000, "0.4"))
    r = verdict(pm, ex, hidden)
    assert r["status"] == "selected" and r["recent_tier"] == "full_threshold", r
    assert "成本 9000.00" in r["reason_detail"] and "61000.00" in r["reason_detail"], r["reason_detail"]


def test_a_wallet_just_below_the_line_is_not_rejected_when_unknown_results_could_lift_it(pm):   # noqa: F811
    """反过来也一样：已知的只赚 4,000（折算门槛约 4,110），没赎回的 1,000 份如果赢了就过线，不能直接判不合格。"""
    ex, hidden = with_unknown([400] * 10, (1000, "0.5", 0, "0"))
    r = verdict(pm, ex, hidden)
    assert r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"], r
    ex, hidden = with_unknown([200] * 10, (1000, "0.5", 0, "0"))                      # 全赢也只有 2,500：照常淘汰
    r = verdict(pm, ex, hidden)
    assert r["status"] == "rejected" and r["reason_codes"] == ["recent_profit_below_min"], r


def test_unknown_results_do_not_save_a_wallet_that_trades_too_little(pm):             # noqa: F811
    """盈利以外的条件不达标时，结算结果改变不了结论：照常淘汰，不占用人工。"""
    ex, hidden = with_unknown([6000] * 10, (20000, "0.5", 0, "0"))
    r = pm(NoMetadata(ex, hidden), [ex.wallet], "--preset", "crypto5m",
           overrides="screen: {presets: {crypto5m: {min_daily_trades: 500}}}\n").results[ex.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["daily_trades_below_min"], r


# ============================================================================ 候选市场的抽样
@pytest.mark.parametrize("n, coins", [(120, COINS), (60, COINS), (120, COINS[:3]), (90, COINS)])
def test_every_coin_is_sampled_all_around_the_clock(n, coins):
    """每天取的个数刚好是币种数的倍数时，按固定次序轮流会让一个币种永远落在同一段钟点：120 个市场里，BTC 的 30 个原来全在
    UTC 0–6 点，别的时段的 BTC 钱包进不了候选。每一轮仍然每个币种一个，轮内的先后看哪个币种在这段钟点取得最少。"""
    from pm_data.collectors.gamma import spread_plan
    plan = spread_plan("5m", n, NOW, 30, coins)
    size = len(coins)
    assert all(sorted(c for c, _ in plan[i:i + size]) == sorted(coins) for i in range(0, n - size + 1, size))
    quarters, hours = defaultdict(set), defaultdict(set)
    for coin, start in plan:
        quarters[coin].add(start % DAY // 21600)
        hours[coin].add(start % DAY // 3600)
    assert all(len(quarters[c]) == 4 for c in coins), dict(quarters)
    assert n < 120 or all(len(hours[c]) >= 16 for c in coins), {c: len(h) for c, h in hours.items()}      # 原来是 6 个
    assert plan == spread_plan("5m", n, NOW + 3600, 30, coins)


# ============================================================================ 最后核对“疑似同一人”
class Nodes:
    """假交易所外面包一层：节点（POST）按 broken 的说法答不出来，其余原样。"""

    def __init__(self, inner):
        self.inner, self.broken, self.posts = inner, None, 0

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            self.posts += 1
            if self.broken == "403":
                return httpx.Response(403, json={"error": "limit"})
            if self.broken == "null":
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": None})
        return self.inner.handler(request)


def same_source() -> tuple[list[FakeExchange], FakeRouter]:
    """三个合格的钱包，充值都来自同一个地址：核对过的话，盈利最低的那个降为待人工。"""
    exs = []
    for i, pnl in enumerate((9000, 8000, 7000)):
        ex = FakeExchange("0x" + f"{0xa1 + i:02x}" * 20, tx_base=(i + 1) * 10 ** 6)
        tf_wallet(ex, [pnl] * 10, first_market=1 + 100 * i, **BUSY)
        ex.deposit(BASE - DAY, 100000)                    # 假交易所里充值的付款方是同一个地址
        exs.append(ex)
    return exs, FakeRouter(*exs)


@pytest.mark.parametrize("how", ["403", "null"])
def test_receipts_that_could_not_be_read_are_not_reported_as_checked(pm, how):        # noqa: F811
    """节点取不到回执（或答“没有这笔交易”）时，这几个钱包没有核对过：原来直接跳过，报告仍写“核对了”，该降级的留在名单里。"""
    exs, router = same_source()
    nodes, wallets = Nodes(router), [ex.wallet for ex in exs]
    good = pm(nodes, wallets, "--preset", "crypto5m")
    assert [good.results[w]["status"] for w in wallets] == ["selected", "selected", "needs_review"], good.err
    assert "没有核对" not in good.doc["info"]["note"] and "没有核对" not in good.out
    nodes.broken = how
    bad = pm(nodes, wallets, "--preset", "crypto5m")
    assert bad.code == 0 and all(r["entity_group"] is None for r in bad.results.values())
    for text in (bad.doc["info"]["note"], bad.out, bad.report):
        assert "3 个钱包" in text and "没有核对" in text and "--resume" in text, text[-600:]
    assert all(any("疑似同一人" in x for x in r["risk_notes"]) for r in bad.results.values())
    nodes.broken = None                                                              # 节点恢复：续跑只补做这一步
    again = pm(nodes, [], "--resume", bad.out_dir.name, data=bad.data)
    assert [again.results[w]["status"] for w in wallets] == ["selected", "selected", "needs_review"]
    assert "没有核对" not in again.doc["info"]["note"]
    assert not any("疑似同一人" in x for r in again.results.values() for x in r["risk_notes"])


def test_a_receipt_that_fails_once_is_asked_for_again_before_giving_up(pm, monkeypatch):    # noqa: F811
    """免费节点常常只是一时限流：第一遍没取到的，等一会儿再取一遍。"""
    from pm_data.collectors.chain import ChainCollector, NodeFailure
    exs, router = same_source()
    real, failed = ChainCollector.receipt, set()

    def flaky(self, tx, *a, **kw):
        if tx not in failed:
            failed.add(tx)
            raise NodeFailure("HTTP 429")
        return real(self, tx, *a, **kw)
    monkeypatch.setattr(ChainCollector, "receipt", flaky)
    res = pm(router, [ex.wallet for ex in exs], "--preset", "crypto5m")
    assert res.results[exs[2].wallet]["status"] == "needs_review" and "没有核对" not in res.doc["info"]["note"]
    assert res.results[exs[2].wallet]["reason_codes"] == ["same_entity_suspected"]


def test_interrupting_the_last_check_still_writes_the_outputs(pm, monkeypatch):       # noqa: F811
    """钱包都算完了，正在逐笔取回执时按 Ctrl-C：五个输出文件照常写出，写明这一项没有做完，退出码 1；续跑补做。"""
    import pm_data.screening as screening
    exs, router = same_source()
    wallets, real = [ex.wallet for ex in exs], screening.entity_groups

    def interrupted(app, results):
        raise KeyboardInterrupt
    monkeypatch.setattr(screening, "entity_groups", interrupted)
    res = pm(router, wallets, "--preset", "crypto5m")
    assert res.code == 1 and "--resume" in res.err and "疑似同一人" in res.err, res.err
    names = {p.name for p in res.out_dir.iterdir()}
    assert {"screening.json", "screening_report.md", "wallet_profiles.csv", "profitable_wallets.csv",
            "wallet_rejection_reasons.csv"} <= names
    assert "没有做完" in res.doc["info"]["note"] and [res.results[w]["status"] for w in wallets] == ["selected"] * 3
    assert json.loads((res.out_dir / "run_state.json").read_text(encoding="utf-8"))["invocations"][-1]["outcome"] == "interrupted"
    monkeypatch.setattr(screening, "entity_groups", real)
    again = pm(router, [], "--resume", res.out_dir.name, data=res.data)
    assert again.code == 0 and again.results[wallets[2]]["reason_codes"] == ["same_entity_suspected"]


def test_the_last_check_says_what_it_is_doing(pm):                                    # noqa: F811
    exs, router = same_source()
    res = pm(router, [ex.wallet for ex in exs], "--preset", "crypto5m")
    assert "核对“疑似同一人”" in res.out and "3 笔" in res.out, res.out


# ============================================================================ 节点不可用而没有判定的
def test_a_chain_check_that_could_not_run_is_redone_by_a_plain_resume(pm):            # noqa: F811
    """数值达标、但链上核对时节点不可用的钱包没有得到结论：屏幕上要说出来，节点恢复后普通的 --resume 就重做它。"""
    ex = FakeExchange()
    ex.deposit(BASE - 100, 10_000_000)
    official_says_more_shares(ex, tf_wallet(ex, [6000] * 10)[0])                      # 与官方对不上：数据不完整
    other = FakeExchange("0x" + "b2" * 20, tx_base=10 ** 6)
    tf_wallet(other, [-6000] * 10, first_market=101)
    nodes = Nodes(FakeRouter(ex, other))
    nodes.broken = "403"
    res = pm(nodes, [ex.wallet, other.wallet], "--preset", "crypto5m")
    assert res.code == 0 and res.results[ex.wallet]["reason_codes"] == ["chain_check_unavailable"], res.results[ex.wallet]
    assert "1 个钱包" in res.out and "链上核对" in res.out and "--resume" in res.out, res.out
    nodes.broken, before = None, nodes.posts
    again = pm(nodes, [], "--resume", res.out_dir.name, data=res.data)
    assert nodes.posts > before and again.results[ex.wallet]["reason_codes"] != ["chain_check_unavailable"], \
        again.results[ex.wallet]
    assert [x["wallet"] for x in partial_lines(again) if x["stage"] == "full"].count(ex.wallet) == 2


# ============================================================================ 接口中途整体不可用
def crowd_of(n: int) -> tuple[list[FakeExchange], FakeRouter]:
    exs = [FakeExchange("0x" + f"{0x10 + i:02x}" * 20, tx_base=i * 10 ** 6) for i in range(n)]
    for i, ex in enumerate(exs):
        tf_wallet(ex, [10], first_market=1 + i * 10)
    return exs, FakeRouter(*exs)


FAST = "screen: {threads: 1, fail_fast_after: 3}\n"


def test_an_outage_in_the_middle_stops_the_run_instead_of_trying_everybody(pm, monkeypatch):    # noqa: F811
    """算完几个之后接口整体不可用：连续 3 个钱包都连不上就停，不把剩下的几百个各重试到底（一个要两三分钟）。"""
    exs, router = crowd_of(12)
    wallets = sorted(ex.wallet for ex in exs)
    down = {w: http_mod.HttpError("transport error after 6 attempts: ConnectError") for w in wallets[4:]}
    seen = fail_wallets(monkeypatch, "quick_screen", down)
    res = pm(router, wallets, "--preset", "crypto5m", overrides=FAST)
    assert res.code == 3 and seen == wallets[:7] and "连续 3 个钱包" in res.err, (res.code, len(seen), res.err)
    # 还没恢复就续跑：上次失败过的也算数，同样 3 个就停
    seen.clear()
    res = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides=FAST)
    assert res.code == 3 and len(seen) == 3, (res.code, seen)
    seen.clear()
    down.clear()
    res = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides=FAST)
    assert res.code == 0 and len(seen) == 8 and all(r["stage"] == "quick" for r in res.results.values())


def test_a_few_wallets_that_always_fail_do_not_stop_every_resume(pm, monkeypatch):    # noqa: F811
    """某几个钱包让接口固定答 500：那是它们自己的问题。跑到中间连续碰上几个也不停，续跑时也不停在它们身上。"""
    exs, router = crowd_of(9)
    wallets = sorted(ex.wallet for ex in exs)
    stuck = {w: http_mod.HttpError("HTTP 500 after 6 attempts", 500) for w in wallets[3:7]}
    seen = fail_wallets(monkeypatch, "quick_screen", stuck)
    res = pm(router, wallets, "--preset", "crypto5m", overrides=FAST)
    assert res.code == 0 and len(seen) == 9 and "4 个钱包出错" in res.out, res.err
    seen.clear()
    res = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides=FAST)
    assert res.code == 0 and sorted(seen) == wallets[3:7]


def test_an_outage_in_the_second_step_stops_the_run_too(pm, monkeypatch):             # noqa: F811
    exs = []
    for i in range(5):
        ex = FakeExchange("0x" + f"{0xa1 + i:02x}" * 20, tx_base=(i + 1) * 10 ** 6)
        tf_wallet(ex, [6000] * 10, first_market=1 + 100 * i, **BUSY)
        exs.append(ex)
    wallets = [ex.wallet for ex in exs]
    down = {w: http_mod.HttpError("HTTP 503 after 6 attempts", 503) for w in wallets[1:]}
    seen = fail_wallets(monkeypatch, "full_metrics", down)
    res = pm(FakeRouter(*exs), wallets, "--preset", "crypto5m", overrides=FAST)
    assert res.code == 3 and len(seen) == 4 and "连续 3 个钱包" in res.err, (res.code, seen, res.err)
    down.clear()
    res = pm(FakeRouter(*exs), [], "--resume", res.out_dir.name, data=res.data, overrides=FAST)
    assert res.code == 0 and {r["status"] for r in res.results.values()} == {"selected"}


# ============================================================================ 磁盘空间
@pytest.mark.parametrize("archive", ["true", "false"])
def test_a_disk_that_fills_up_during_the_run_stops_it_with_or_without_the_archive(pm, monkeypatch, archive):    # noqa: F811
    """关掉原始响应归档之后，筛选途中也要检查剩余空间；原来只有写归档时才检查。"""
    exs = []
    for i in range(4):
        ex = FakeExchange("0x" + f"{0xa1 + i:02x}" * 20, tx_base=(i + 1) * 10 ** 6)
        tf_wallet(ex, [6000] * 10, first_market=1 + 100 * i, **BUSY)
        exs.append(ex)
    seen = interrupt_on(monkeypatch, "full_metrics", 0)
    real = shutil.disk_usage

    def usage(path):
        u = real(path)
        return u._replace(free=1024 ** 3) if len(seen) >= 2 else u._replace(free=100 * 1024 ** 3)
    monkeypatch.setattr(http_mod.shutil, "disk_usage", usage)
    res = pm(FakeRouter(*exs), [ex.wallet for ex in exs], "--preset", "crypto5m",
             overrides=f"storage: {{raw_archive: {archive}, min_free_gb: 5}}\n")
    assert res.code == 1 and "磁盘" in res.err and len(seen) == 2, (res.code, len(seen), res.err)


# ============================================================================ 候选清单文件
A, B = "0x" + "a1" * 20, "0x" + "b2" * 20


@pytest.mark.parametrize("text, want", [
    (f'"wallet","n"\n"{A}","3"\n"{B}","1"\n', [A, B]),
    (f"name,address\nfoo,{A}\nbar,{B}\n", [A, B]),
    (f"n,Wallet\n1,{A}\n2,{B}\n", [A, B]),
    (f"# 说明\n{A}  # 第一个\n\n{B.upper().replace('0X', '0x')}\n", [A, B])])
def test_candidate_files_with_quoted_or_other_headers_are_read(tmp_path, text, want):
    from pm_data.screening import read_candidates
    p = tmp_path / "c.csv"
    p.write_text(text, encoding="utf-8")
    assert [w for w, _ in read_candidates(str(p))[0]] == want


def test_lines_that_are_not_addresses_are_counted_and_a_file_without_any_is_refused(pm, tmp_path):    # noqa: F811
    """清单里有几行不是地址要说出来；一个地址都没有时，就算还有别的候选来源也停下来：多半是给错了文件。"""
    ex = FakeExchange()
    tf_wallet(ex, [10])
    p = tmp_path / "list.csv"
    p.write_text(f"wallet,n\n{ex.wallet},1\n0x123,2\nnot-an-address,3\n", encoding="utf-8")
    res = pm(leaderboard(ex), [], "--preset", "crypto5m", "--leaderboard", "--candidates", str(p))
    assert res.code == 0 and "2 行" in res.out and "不是钱包地址" in res.out, res.out
    p.write_text("wallet,n\n0x123,2\n", encoding="utf-8")
    res = pm(leaderboard(ex), [], "--preset", "crypto5m", "--leaderboard", "--candidates", str(p))
    assert res.code == 2 and "一个钱包地址都没有" in res.err and "list.csv" in res.err, res.err

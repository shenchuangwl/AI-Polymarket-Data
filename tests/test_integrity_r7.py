"""完整性结论什么时候可以信：官方笔数没法比的时候、重新构建做到一半被打断的时候、链上核对写下的结论还没入账的时候、
节点查不到余额的时候，都不能算“完整”，也不能拿半份账去导出、对账。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import copy
import json
import signal
import subprocess
import sys
from decimal import Decimal as D

import duckdb
import httpx
import pytest

from pm_data import cli, dq, report, verify_chain
from pm_data.clean import ts_utc
from pm_data.collectors.gamma import GammaCollector
from pm_data.http import HttpError
from pm_data.incremental import FeedWalker
from pm_data.storage import Storage
from tests.conftest import run_pipeline
from tests.fixtures.fakeapi import BLOCK0, EXCHANGE_V1, NOW, OTHER, PUSD, SEL_BALANCE_OF_BATCH, T0, USDC_E, FakeExchange, cid
from tests.fixtures.flow import Flow
from tests.test_screening import BASE, DAY, tf_wallet
from tests.test_screening_review import pm  # noqa: F401
from tests.test_truth import CUT, NODES, small

RECOVER = ("chain-recover", "--source", "rpc-logs", "--from-block", str(BLOCK0 - 100))
CHECKED_BUT_NO_USE = "现金余额核对已经做过"                  # 已经核对过的钱包，不能再叫人“先执行 verify-chain”


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


# ------------------------------------------------------------------ 让假交易所像真实的官方统计那样
def refreshed_at(ex: FakeExchange, ts: int) -> None:
    """官方统计每小时刷新一次：最近一次在 ts，成交笔数只算到那一刻。"""
    real = ex.user_stats

    def stats() -> dict:
        st = real()
        st["all_time_pnl"].update(timestamp=ts, source_block=ex.block(ts), trade_count=sum(
            r["type"] == "TRADE" and r["timestamp"] <= ts for r in ex.activity))
        return st
    ex.user_stats = stats


def without_count(ex: FakeExchange, value=None, after: int = 0) -> None:
    """官方统计有应答，但没有成交笔数（value 不是 None 时，这个字段的值是它）。after：从第几次请求之后开始。"""
    real, n = ex.user_stats, [0]

    def stats() -> dict:
        n[0] += 1
        st = real()
        if n[0] > after:
            st["all_time_pnl"].pop("trade_count")
            if value is not None:
                st["all_time_pnl"]["trade_count"] = value
        return st
    ex.user_stats = stats


def lose(ex: FakeExchange, tx: str) -> str:
    """接口的两个成交列表都漏了这一笔（真实的已知情形）；官方的笔数和持仓里有它，链上也有。"""
    def without(feed):
        return lambda q: [r for r in feed(q) if r["transaction_hash"] != tx]
    ex._activity_rows, ex._trade_rows = without(ex._activity_rows), without(ex._trade_rows)
    return tx


CANNOT_COMPARE = ["统计截止得比数据流晚", "没有给出笔数"]


def make_count_incomparable(ex: FakeExchange, why: str, after: int = 0) -> None:
    refreshed_at(ex, NOW - 300 if why == CANNOT_COMPARE[0] else NOW - 3600)     # 数据流的截止时刻是 NOW - 600
    if why != CANNOT_COMPARE[0]:
        without_count(ex, "n/a" if why == "笔数不是数字" else None, after)


# ======================================================================== B1. 官方笔数没法比，不等于笔数没有问题
@pytest.mark.parametrize("why", [*CANNOT_COMPARE, "笔数不是数字"])
def test_a_count_that_cannot_be_compared_is_not_a_pass(flow, ex, capsys, why):
    """接口漏了一笔卖出，官方的笔数又没法比：build 之后不能算完整，export、reconcile 都不放行。
    verify-chain 的现金余额核对找到漏掉的那一笔、补回之后，才算完整。"""
    c = small(ex)
    lose(ex, ex.trade(T0 + 300, c, 0, "SELL", 40, "0.2"))
    make_count_incomparable(ex, why)
    assert flow.load() == 4
    integ = flow.integrity
    assert integ["counts"]["result"] == ("pending" if why == CANNOT_COMPARE[0] else "no_official")
    assert integ["status"] == "pending_cash_check" and not integ["complete"]
    (problem,), text = integ["problems"], integ["status_text"]
    assert "官方" in problem and "笔数" in problem and "verify-chain" in problem + text, (text, problem)
    assert "多于官方" not in problem + text                         # 那是另一种情形
    capsys.readouterr()
    assert flow.cmd("export") == 4 and flow.cmd("reconcile", "--offline") == 4
    assert "verify-chain" in capsys.readouterr().out
    assert not (flow.data / "export").exists()
    assert flow.verify() == 0
    assert flow.cash["status"] == "explained" and [f["category"] for f in flow.cash["findings"]] == ["missed_fill"]
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["complete"] and flow.integrity["problems"] == []
    assert flow.integrity["status"] == ("complete" if why == CANNOT_COMPARE[0] else "no_official")
    assert flow.cmd("export") == 0


def still_trading(ex: FakeExchange) -> str:
    """一直在交易、接口什么都没漏的钱包。最新一笔在官方统计刷新之前，却在数据流的截止时刻之后。按真实的先后：
    数据流取到 NOW - 600；这一笔成交在 NOW - 500；官方统计在 NOW - 300 刷新，已经算进了它；NOW 执行 fetch。"""
    c = small(ex)
    ex.trade(NOW - 7200, c, 0, "SELL", 10, "0.6")
    ex.trade(NOW - 500, c, 0, "SELL", 20, "0.7")
    refreshed_at(ex, NOW - 300)
    return c


def test_official_statistics_newer_than_the_feeds_need_the_cash_check(flow, ex):
    """fetch 之后官方统计比数据流新：多出来的一笔是刚成交的，还是接口漏掉的，笔数说明不了。现金余额核对通过才算完整。"""
    still_trading(ex)
    assert flow.load() == 4
    assert flow.integrity["status"] == "pending_cash_check" and flow.integrity["counts"]["diff_vs_official"] == -1
    assert flow.integrity["shares"]["ours_smaller"] == []
    assert flow.verify() == 0
    integ = flow.integrity
    assert flow.cash["status"] == "passed" and flow.cash["findings"] == []
    assert integ["status"] == "complete" and integ["complete"] and integ["problems"] == []
    assert integ["counts"]["result"] == "pending" and "无法比较" in integ["counts"]["note"]      # 笔数仍然没有比过，照实写着
    assert flow.cmd("build", "--offline") == 0                         # 数据没有变：核对的结论照旧有效
    assert flow.cmd("export") == 0


def test_the_count_is_compared_once_the_feeds_pass_the_official_cutoff(flow, ex):
    """另一条出路：过一会儿再执行 fetch，数据流越过了官方统计的截止时刻，笔数就能比，不必做现金余额核对。"""
    still_trading(ex)
    assert flow.load() == 4
    flow.now = NOW + 3600
    assert flow.load() == 0
    assert flow.integrity["counts"]["result"] == "equal" and flow.integrity["status"] == "complete"


@pytest.mark.parametrize("ago", [3600, 602])
def test_a_lost_last_fill_is_found_by_the_cash_check(flow, ex, ago):
    """最近一天里还有活动的钱包，接口漏掉的恰好是最后一笔：现金余额核对一直比到数据流的截止时刻（NOW - 600），照样补得回来。
    截止时刻之后的成交本来就不在账本里，不当成漏掉的。"""
    c = small(ex)
    ex.trade(NOW - 7200, c, 0, "SELL", 10, "0.6")
    lost = lose(ex, ex.trade(NOW - ago, c, 0, "SELL", 20, "0.7"))
    later = ex.trade(NOW - 596, c, 0, "SELL", 5, "0.8")
    refreshed_at(ex, NOW - 300)
    assert flow.load() == 4 and flow.integrity["status"] == "pending_cash_check"
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    assert flow.cash["status"] == "explained"
    assert [(f["category"], f["tx_hash"]) for f in flow.cash["findings"]] == [("missed_fill", lost)]
    assert later not in {r[0] for r in flow.rows("SELECT tx_hash FROM ledger_full")}
    flow.now = NOW + 3600
    assert flow.load() == 0 and flow.integrity["counts"]["result"] == "equal"
    flow.assert_ledger_is_the_chain()


def test_a_wallet_still_trading_is_checked_up_to_the_cutoff_only(flow, ex, monkeypatch):
    """接口什么都没漏、截止时刻之后又成交了的钱包：多比的那一段余额没有变，结论是“通过”，不多出任何差额。
    节点答不出截止时刻是哪个区块时，这一段没有核对过，不能写“通过”。"""
    still_trading(ex)
    assert flow.load() == 4 and flow.verify() == 0
    assert flow.cash["status"] == "passed" and flow.cash["findings"] == []
    monkeypatch.setattr("pm_data.verify_chain.ChainVerifier._block_at", lambda *a: None)
    assert flow.verify() == 3 and flow.cash["status"] == "unavailable" and flow.integrity["status"] != "complete"


@pytest.mark.parametrize("hours, trades", [(2, 3), (30, 3), (30, 40)])
def test_trades_made_after_the_fetch_are_not_missed_fills(flow, ex, hours, trades):
    """昨天拉的数据，今天才做链上核对，期间钱包一直在交易（接口都列着，只是还没有拉）：这些成交不是接口漏掉的，不能写成“接口没有这笔
    成交”、记进账本。只比到数据流的截止时刻。"""
    c = small(ex)
    ex.trade(NOW - 7200, c, 0, "SELL", 10, "0.6")
    assert flow.load() == 0
    later = [ex.trade(NOW + 900 + 60 * i, c, 0, "BUY", 1, "0.5") for i in range(trades)]
    flow.now = NOW + hours * 3600
    asked = len(ex.rpc_calls)
    assert flow.verify() == 0
    assert flow.cash["status"] == "passed" and flow.cash["findings"] == [] and len(ex.rpc_calls) - asked < 60
    assert not set(later) & {r[0] for r in flow.rows("SELECT tx_hash FROM ledger_full")}
    refreshed_at(ex, flow.now)
    assert flow.load() == 0 and flow.verify() == 0 and flow.cash["findings"] == []
    flow.assert_ledger_is_the_chain()


def test_an_idle_wallet_that_just_traded_again_has_missed_nothing(flow, ex):
    """闲了 26 小时、3 分钟前又成交了一笔的钱包，直接执行 run：那一笔在截止时刻之后，不是漏掉的。"""
    c = small(ex)
    ex.trade(NOW - 26 * 3600, c, 0, "SELL", 10, "0.6")
    fresh = ex.trade(NOW - 180, c, 0, "BUY", 3, "0.5")
    refreshed_at(ex, NOW - 3600)
    flow.cmd("run", "--sample", "0")
    assert flow.cash["status"] == "passed" and fresh not in {r[0] for r in flow.rows("SELECT tx_hash FROM ledger_full")}


@pytest.mark.parametrize("ago", [3600, 40 * 3600])
def test_the_last_fill_is_not_lost_in_a_time_window_either(flow, ex, ago):
    """只拉最近 30 天时，接口漏掉的恰好是最后一笔：同样比到数据流的截止时刻，补得回来。"""
    c = small(ex)
    ex.trade(NOW - ago - 7200, c, 0, "SELL", 10, "0.6")
    lost = lose(ex, ex.trade(NOW - ago, c, 0, "SELL", 20, "0.7"))
    flow.load("--since", "30d")
    assert flow.verify() == 0
    assert flow.cash["status"] == "explained" and [(f["category"], f["tx_hash"]) for f in flow.cash["findings"]] == [("missed_fill", lost)]
    assert lost in {r[0] for r in flow.rows("SELECT tx_hash FROM fact_trades")}


def blocks_every(ex: FakeExchange, clock, *gaps: int) -> None:
    """出块间隔依次是 gaps 秒、循环往复（真实的 Polygon 平均约 1.5 秒：隔 1 秒或 2 秒）；最新区块跟着“现在”走，还没出的区块节点答 null。"""
    cycle, times = sum(gaps), [sum(gaps[:i]) for i in range(len(gaps))]

    def when(n: int) -> int:
        q, r = divmod(n - BLOCK0, len(gaps))
        return T0 + q * cycle + times[r]

    def block(ts: int) -> int:
        q, r = divmod(ts - T0, cycle)
        return BLOCK0 + q * len(gaps) + sum(t <= r for t in times) - 1
    real, ex.block = ex._rpc, block

    def rpc(host: str, body: dict) -> httpx.Response:
        head, n = block(clock()), 0
        if body["method"] == "eth_getBlockByNumber":
            n = int(body["params"][0], 16)
            result = None if n > head else {"number": hex(n), "timestamp": hex(when(n))}
        elif body["method"] == "eth_blockNumber":
            result = hex(head)
        else:
            return real(host, body)
        ex.rpc_calls.append((body["method"], body["params"]))
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": result})
    ex._rpc, ex.block_time = rpc, when


@pytest.mark.parametrize("cut", range(4))
@pytest.mark.parametrize("gaps", [(1, 2), (2, 1), (3, 2, 1), (1,), (5, 2)])
def test_the_very_last_block_before_the_cutoff_is_looked_at(flow, ex, gaps, cut):
    """接口漏掉的最后一笔恰好在截止时刻之前的最后一个区块里：不管几秒出一个块，都要看到它；再下一个区块的不看。"""
    flow.now = NOW + cut
    blocks_every(ex, lambda: flow.now, *gaps)
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(ex.block_time(BLOCK0 + 10), 1000)
    ex.trade(ex.block_time(BLOCK0 + 60), c, 0, "BUY", 100, "0.5")
    ex.trade(ex.block_time(ex.block(NOW - 7200)), c, 0, "SELL", 10, "0.6")
    last = ex.block(flow.now - 600)
    lost = lose(ex, ex.trade(ex.block_time(last), c, 0, "SELL", 20, "0.7"))
    beyond = ex.trade(ex.block_time(last + 1), c, 0, "SELL", 5, "0.8")
    refreshed_at(ex, flow.now - 300)
    flow.load()
    assert flow.verify() == 0 and [f["tx_hash"] for f in flow.cash["findings"]] == [lost]
    assert beyond not in {r[0] for r in flow.rows("SELECT tx_hash FROM ledger_full")}
    heads = [int(p[0], 16) for m, p in ex.rpc_calls if m == "eth_getBlockByNumber"]
    assert len(heads) < 60, heads                                     # 两遍核对加起来，不会一个一个地找


def not_in_positions(ex: FakeExchange, lost: list[str]) -> None:
    """官方的持仓里也没有这几个市场。"""
    real = ex.official_positions
    ex.official_positions = lambda: [p for p in real() if p["condition_id"] not in lost]


@pytest.mark.parametrize("positions", ["官方持仓里有", "官方持仓里也没有"])
def test_a_market_the_feeds_never_mention_is_still_named(flow, ex, positions):
    """两个市场的成交接口整个都漏了，从链上补回来的只有代币编号：按代币编号问出各是哪个市场，盈亏才归得到市场和周期，
    不会没有编号、并成一个市场。当时还没结算的，以后执行 markets 时照样更新。"""
    small(ex)
    lost = [ex.market(n, f"btc-updown-5m-{1780000200 + 300 * n}", closed=n == 7) for n in (7, 8)]
    for i, c in enumerate(lost):
        lose(ex, ex.trade(T0 + 500 + 10 * i, c, i, "BUY", 30, "0.4"))
    if positions == "官方持仓里也没有":
        not_in_positions(ex, lost)
    assert flow.load() == 4 and flow.verify() == 0
    named = "SELECT f.condition_id, m.timeframe, COUNT(*) FROM fact_trades f LEFT JOIN dim_markets m USING (condition_id) " \
            "WHERE f.source = 'chain' GROUP BY ALL ORDER BY 1"
    assert flow.rows(named) == [(c, "5m", 1) for c in sorted(lost)]
    flow.assert_ledger_is_the_chain()
    closed = "SELECT closed FROM dim_markets WHERE condition_id = ?"
    assert flow.one(closed, lost[1]) is False
    ex.markets[lost[1]]["closed"] = True
    assert flow.cmd("markets") == 0 and flow.one(closed, lost[1]) is True


def test_the_book_is_built_even_if_the_market_of_a_restored_fill_cannot_be_looked_up(flow, ex, capsys):
    """补回成交之后 Gamma 恰好不可用：账本照样建好、现金照样对得上，写明有几个代币不知道是哪个市场；下一次构建时再问。"""
    small(ex)
    lost = ex.market(7, "btc-updown-5m-1780002300")
    lose(ex, ex.trade(T0 + 500, lost, 0, "BUY", 30, "0.4"))
    not_in_positions(ex, [lost])
    assert flow.load() == 4
    asked = ex.hits["/markets"]
    ex.fail_plan["/markets"] = list(range(asked, asked + 200))
    capsys.readouterr()
    assert flow.verify() == 0
    assert "1 个代币查不到是哪个市场" in capsys.readouterr().out
    flow.assert_ledger_is_the_chain()
    where = "SELECT m.timeframe FROM fact_trades f LEFT JOIN dim_markets m USING (condition_id) WHERE f.source = 'chain'"
    assert flow.rows(where) == [(None,)]
    ex.fail_plan.clear()
    assert flow.cmd("build") == 0 and flow.rows(where) == [("5m",)]


def test_only_the_tokens_that_are_still_nameless_are_counted(flow, ex, capsys, monkeypatch):
    """三个市场要问，问到一个之后接口出错：查不到的是两个，不是三个。"""
    small(ex)
    lost = [ex.market(n, f"btc-updown-5m-{1780000200 + 300 * n}") for n in (7, 8, 9)]
    for i, c in enumerate(lost):
        lose(ex, ex.trade(T0 + 500 + 10 * i, c, 0, "BUY", 30, "0.4"))
    not_in_positions(ex, lost)
    assert flow.load() == 4
    real = GammaCollector.markets_by_tokens

    def breaks_off(self, tokens):
        real(self, sorted(tokens)[:1])
        raise HttpError("HTTP 500", 500)
    monkeypatch.setattr(GammaCollector, "markets_by_tokens", breaks_off)
    capsys.readouterr()
    assert flow.verify() == 0
    out = capsys.readouterr().out
    assert "补回的 2 个代币查不到是哪个市场" in out and "3 个代币" not in out, out


def buy_redeem(ex, c):
    return [ex.trade(T0 + 500, c, 0, "BUY", 30, "0.4"), ex.redeem(T0 + 900, c, 0, 30, 30)]


def buy_redeem_for_nothing(ex, c):
    """按 0 赎回输的一边不动现金，漏了查不出来，也不影响盈亏：这里接口列出了它，只漏了买入。"""
    ex.redeem(T0 + 900, c, 1, 30, 0)
    return [ex.trade(T0 + 500, c, 1, "BUY", 30, "0.4")]


def buy_hold(ex, c):
    return [ex.trade(T0 + 500, c, 0, "BUY", 30, "0.4")]


def buy_both_merge(ex, c):
    return [ex.trade(T0 + 500, c, 0, "BUY", 30, "0.4"), ex.trade(T0 + 510, c, 1, "BUY", 30, "0.5"), ex.merge(T0 + 600, c, 30)]


def split_sell_redeem(ex, c):
    return [ex.split(T0 + 500, c, 30), ex.trade(T0 + 510, c, 1, "SELL", 30, "0.5"), ex.redeem(T0 + 900, c, 0, 30, 30)]


def split_sell_both(ex, c):
    return [ex.split(T0 + 500, c, 30), ex.trade(T0 + 510, c, 1, "SELL", 30, "0.5"), ex.trade(T0 + 520, c, 0, "SELL", 30, "0.6")]


def split_hold(ex, c):
    return [ex.split(T0 + 500, c, 30)]


def merge_only_after_buys(ex, c):
    """两次买入接口都有，只漏了合并。"""
    ex.trade(T0 + 500, c, 0, "BUY", 30, "0.4"), ex.trade(T0 + 510, c, 1, "BUY", 30, "0.5")
    return [ex.merge(T0 + 600, c, 30)]


MISSED = [(buy_redeem, 18), (buy_redeem_for_nothing, -12), (buy_hold, 18), (buy_both_merge, 3), (split_sell_redeem, 15), (split_sell_both, 3),
          (split_hold, 0), (merge_only_after_buys, 3)]


def unlisted(ex: FakeExchange, *cids: str) -> None:
    """官方持仓里也没有这几个市场（真实例子：2026-08-07 15:40 至 16:35 开始的 5 分钟市场几乎都没有）。"""
    real = ex.official_positions
    ex.official_positions = lambda: [p for p in real() if p["condition_id"] not in cids]


def by_timeframe(flow: Flow) -> dict:
    return dict(flow.rows("SELECT m.timeframe, SUM(d.total_pnl_fifo) FROM pnl_decomposition d LEFT JOIN dim_markets m "
                          "USING (condition_id) GROUP BY 1"))


@pytest.mark.parametrize("gamma", ["查得到", "补回时恰好出错"])
@pytest.mark.parametrize("missed, worth", MISSED, ids=[f.__name__ for f, _ in MISSED])
def test_everything_in_a_missed_market_goes_into_one_book(flow, ex, missed, worth, gamma):
    """一个市场的买入、拆分、合并、赎回接口都漏了，官方持仓里也没有它：补回来的每一笔都要记在这个市场里。以前成交记在市场里，赎回记在
    “没有市场”那一份里，同一批份额算了两次：真实盈亏 68 算成 98。"""
    small(ex)
    lost = ex.market(7, "btc-updown-5m-1780002300")
    for tx in missed(ex, lost):
        lose(ex, tx)
    unlisted(ex, lost)
    flow.load()
    if gamma == "补回时恰好出错":                                      # 当时不知道是哪个市场，下一次构建时再问
        asked = ex.hits["/markets"]
        ex.fail_plan["/markets"] = list(range(asked, asked + 200))
        flow.verify()
        assert flow.rows("SELECT * FROM dim_markets WHERE condition_id = ?", lost) == [] or missed in (merge_only_after_buys, buy_redeem_for_nothing)
        ex.fail_plan.clear()
        flow.cmd("build")
    assert flow.verify() == 0
    assert by_timeframe(flow) == {"15m": D(50), "5m": D(worth)}
    s = flow.json("wallet_summary")
    assert s["self_check_passed"] and D(s["total_pnl_fifo"]) == 50 + worth
    assert flow.rows("SELECT kind, detail FROM anomalies_full WHERE severity = 'error'") == []
    flow.assert_ledger_is_the_chain()


def test_two_markets_redeemed_at_once_are_not_taken_for_a_merge(flow, ex):
    """一笔交易赎回两个市场，份额恰好一样多：一个赢、一个输，收到的钱正好等于份额，看上去和“合并”一模一样。"""
    small(ex)
    a, b = (ex.market(n, f"btc-updown-5m-{1780000200 + 300 * n}") for n in (7, 8))
    lost = [ex.trade(T0 + 500, a, 0, "BUY", 30, "0.4"), ex.trade(T0 + 510, b, 1, "BUY", 30, "0.5")]
    lost.append(ex.redeem(T0 + 900, a, 0, 30, 30))
    ex.redeem(T0 + 900, b, 1, 30, 0, tx=lost[-1])
    for tx in lost:
        lose(ex, tx)
    unlisted(ex, a, b)
    assert flow.load() == 4 and flow.verify() == 0
    assert dict(flow.rows("SELECT condition_id, SUM(total_pnl_fifo) FROM pnl_decomposition GROUP BY 1")) == {cid(1): D(50), a: D(18), b: D(-15)}
    assert flow.json("wallet_summary")["self_check_passed"]
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("preset, k", [("v2", 1), ("crypto5m", 50)])
def test_screening_does_not_count_a_missed_market_twice(pm, preset, k):  # noqa: F811
    """真实盈利是门槛的 75%；赢的那个市场买入和赎回都漏了，输的那个漏了买入。以前赢的那个多算一次成本，合格了。"""
    ex = FakeExchange()
    ex.deposit(T0 + 1000, 1_000_000)
    tf_wallet(ex, [105 * k] * 10, buys=21)
    at = BASE + 3 * DAY + 7200
    loser, winner = (ex.market(50 + i, f"btc-updown-5m-{at + 300 * i}", closedTime=f"{ts_utc(at + 300 * i + 330):%Y-%m-%d %H:%M:%S}+00")
                     for i in range(2))
    lost = [ex.trade(at + 10, loser, 1, "BUY", 800 * k, "0.5"), ex.trade(at + 310, winner, 0, "BUY", 400 * k, "0.75"),
            ex.redeem(at + 900, winner, 0, 400 * k, 400 * k)]
    for feed in ("activity", "trades"):                               # 接口、官方持仓和官方统计都没有，只有链上有
        setattr(ex, feed, [r for r in getattr(ex, feed) if r["transaction_hash"] not in lost])
    live = ex.market(60, "some-long-market", closed=False)
    ex.trade(NOW - 7200, live, 0, "BUY", 10, "0.5"), ex.trade(NOW - 500, live, 0, "BUY", 10, "0.5")
    make_count_incomparable(ex, CANNOT_COMPARE[0])
    r = pm(ex, [ex.wallet], "--preset", preset).results[ex.wallet]
    assert abs(D(str(r["net_profit_realized_usdc"])) - 750 * k) < D("0.01"), r
    assert r["status"] == "rejected" and "profit_below_min" in r["reason_codes"], r


def test_an_earlier_cash_check_does_not_vouch_for_what_was_fetched_later(flow, ex):
    """前天核对通过之后，昨天的一笔成交接口漏了，今天又刚成交了一笔。再拉取时一行新数据都没有，账本与前天完全相同；
    但官方的笔数多出两笔，前天的“通过”说明不了它们：要重新核对。"""
    c = small(ex)
    refreshed_at(ex, NOW - 2 * DAY - 3600)
    flow.now = NOW - 2 * DAY
    assert flow.load() == 0 and flow.verify() == 0 and flow.cash["status"] == "passed"
    before = flow.fills()
    lost = lose(ex, ex.trade(NOW - DAY, c, 0, "SELL", 30, "0.6"))
    fresh = ex.trade(NOW - 500, c, 0, "SELL", 20, "0.7")
    refreshed_at(ex, NOW - 300)
    flow.now = NOW
    assert flow.load() == 4 and flow.fills() == before
    assert flow.integrity["status"] == "pending_cash_check" and "verify-chain" in "".join(flow.integrity["problems"])
    assert flow.cmd("export") == 4
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"
    booked = {r[0] for r in flow.rows("SELECT tx_hash FROM ledger_full")}
    assert lost in booked and fresh not in booked                      # 刚成交的那笔在截止时刻之后，不是漏掉的：下次拉取时再入账
    flow.now = NOW + DAY
    refreshed_at(ex, flow.now)
    assert flow.load() == 0 and flow.verify() == 0
    flow.assert_ledger_is_the_chain()


def test_an_earlier_located_gap_does_not_vouch_for_what_was_fetched_later(flow, ex):
    """同上，前天那次核对的结论是“有已定位但补不回来的缺口”：它同样说明不了后来漏掉的那一笔。"""
    c = small(ex)
    ex.trade(T0 + 200, c, 1, "BUY", 5, "0.2")
    lost = lose(ex, ex.trade(T0 - 100, c, 1, "BUY", 40, "0.2"))
    ex.side_transfer(lost, OTHER, 100)
    ex.node_receipts.update({(node, lost): None for node in NODES})
    refreshed_at(ex, NOW - 2 * DAY - 3600)
    flow.now = NOW - 2 * DAY
    assert flow.load() == 4 and flow.verify() == 0 and flow.integrity["status"] == "api_gap"
    later = lose(ex, ex.trade(NOW - DAY, c, 0, "SELL", 30, "0.6"))
    without_count(ex)
    flow.now = NOW
    assert flow.load() == 4 and flow.integrity["status"] == "pending_cash_check"
    assert flow.verify() == 0 and flow.integrity["status"] == "api_gap"
    assert flow.one("SELECT COUNT(*) FROM fact_trades WHERE tx_hash = ?", later) == 1


@pytest.mark.parametrize("why", CANNOT_COMPARE)
def test_run_always_checks_the_cash_so_its_result_is_the_same(flow, ex, why):
    """pm-data run 每次都做现金余额核对：漏掉的那一笔照样找得到，笔数没法比的钱包照样给出盈亏、对账和导出。"""
    c = small(ex)
    lose(ex, ex.trade(T0 + 300, c, 0, "SELL", 40, "0.2"))
    ex.redeem(T0 + 900, c, 0, 60, 60)
    make_count_incomparable(ex, why)
    assert flow.cmd("run", "--sample", "0") == 0
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["complete"] and flow.integrity["problems"] == []
    assert flow.json("reconcile")["verdict"] == "达标"
    assert (flow.data / "export" / ex.wallet / "trades.csv").exists()


def test_an_account_that_never_traded_is_still_complete(cfg, ex):
    """从没交易过的账户，官方的应答是“市场数 0、累计统计为空”（没登记过的地址什么都不返回）：我方也是 0 笔，没有什么要比的。
    官方说做过市场、我方一笔都没有，就不是这种账户。"""
    from tests.conftest import make_env
    ex.deposit(T0 + 1, 100)
    e = make_env(cfg, ex)
    for official, status in (({"trades": 0, "all_time_pnl": None}, "no_official"), (None, "no_official"),
                             ({"trades": 3, "all_time_pnl": None}, "pending_cash_check")):
        ex.user_stats = lambda said=official: said and {"proxy_wallet": ex.wallet, **said}
        _, pairing, _ = run_pipeline(e, ex.wallet)
        rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing)
        assert rep["status"] == status, official
        assert (rep["complete"], len(rep["problems"])) == ((True, 0) if status == "no_official" else (False, 1)), rep["problems"]
    e.storage.close()


@pytest.mark.parametrize("why", CANNOT_COMPARE)
def test_only_a_passed_cash_check_settles_a_count_that_cannot_be_compared(cfg, ex, why):
    """现金余额核对的每一种结果。只有通过（passed、explained）才算完整；没做成、用不上都不算。"""
    from tests.conftest import make_env
    c = small(ex)
    ex.trade(NOW - 500, c, 0, "SELL", 20, "0.7")
    make_count_incomparable(ex, why)
    e = make_env(cfg, ex)
    e.data.fetch_wallet(ex.wallet, "all", end=NOW - 600, parallel=1)
    e.gamma.markets_by_conditions(list(ex.markets))
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades
    pairing = build_fact_trades(e.storage, e.cfg, ex.wallet, "t1")
    build_ledger(e.storage, e.cfg, ex.wallet, "t1")
    done = "complete" if why == CANNOT_COMPARE[0] else "no_official"
    for cash, status, complete in [("passed", done, True), ("explained", done, True), (None, "pending_cash_check", False),
                                   ("not_run", "pending_cash_check", False), ("not_applicable", "pending_cash_check", False),
                                   ("failed", "incomplete", False), ("unavailable", "incomplete", False)]:
        rep = dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing, {"status": cash} if cash else None)
        assert (rep["status"], rep["complete"]) == (status, complete), cash
        assert bool(rep["problems"]) is not complete, (cash, rep["problems"])
        said = rep["status_text"] + "".join(rep["problems"])
        assert ("先执行 verify-chain" in said) is (cash in (None, "not_run")), said
    e.storage.close()


@pytest.mark.parametrize("count", ["少于官方", *CANNOT_COMPARE])
def test_a_located_gap_stays_usable_when_the_count_cannot_be_compared(flow, ex, count):
    """钱包最早的一笔交易（买入，同时收到一笔转入）接口没有列出，所有节点又都答不出它的回执：缺的部分已经定位到市场，只是补不
    回来。笔数能不能比都一样，结论是“有已定位但补不回来的缺口”，照常给盈亏。"""
    c = small(ex)
    ex.trade(T0 + 200, c, 1, "BUY", 5, "0.2")
    lost = lose(ex, ex.trade(T0 - 100, c, 1, "BUY", 40, "0.2"))
    ex.side_transfer(lost, OTHER, 100)
    ex.node_receipts.update({(node, lost): None for node in NODES})
    refreshed_at(ex, NOW - 3600) if count == "少于官方" else make_count_incomparable(ex, count)
    assert flow.load() == 4
    assert flow.verify() == 0
    assert flow.cash["status"] == "api_gap" and flow.integrity["status"] == "api_gap"
    assert flow.rows("SELECT token_id, missing_shares FROM api_gaps") == [(ex.tokens(c)[1], D(40))]
    assert flow.cmd("export") == 0


def test_a_gap_that_is_filled_later_is_no_longer_a_gap(flow, ex):
    """节点当时答不出那笔的回执，记成“补不回来的缺口”；后来答得出了，再核对一次就补上，结论也要跟着变成完整。"""
    c = small(ex)
    ex.trade(T0 + 200, c, 1, "BUY", 5, "0.2")
    lost = lose(ex, ex.trade(T0 + 300, c, 1, "BUY", 40, "0.2"))
    ex.node_receipts.update({(node, lost): None for node in NODES})
    refreshed_at(ex, NOW - 3600)
    assert flow.load() == 4 and flow.verify() == 0 and flow.integrity["status"] == "api_gap"
    ex.node_receipts.clear()
    assert flow.verify() == 0 and flow.cash["status"] == "explained"
    assert flow.integrity["status"] == "complete" and flow.rows("SELECT * FROM api_gaps") == []
    assert flow.cmd("build", "--offline") == 0 and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()


# ------------------------------------------------------------------ 筛选的第二步
@pytest.mark.parametrize("why", CANNOT_COMPARE)
def test_screening_checks_the_chain_when_the_count_cannot_be_compared(pm, why):  # noqa: F811
    """快速筛时官方给了笔数，第二步重新取的统计没法比：接口漏了一笔卖出，账面盈利 55,000，真实只有 40,000（要 50,000）。
    第二步看到数据不完整，自己去做链上核对，补回之后按真实的数淘汰，不能直接入选。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [4000] * 10)
    start = BASE + 3 * DAY + 7200
    m = ex.market(50, f"btc-updown-5m-{start}")
    ex.trade(start + 10, m, 0, "BUY", 30000, "0.5")
    lose(ex, ex.trade(start + 100, m, 0, "SELL", 30000, "0.5"))        # 真实：平进平出。漏了这一笔，账面上像是拿到了结算
    ex.official_overrides = {ex.tokens(m)[0]: D(8000)}                  # 官方逐市场合计 48,000：快速筛放行
    make_count_incomparable(ex, why, after=1)
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "rejected" and r["reason_codes"] == ["profit_below_min"], r
    assert D(r["net_profit_realized_usdc"]) == D(40000) and r["chain_check"] == "done"
    assert r["integrity_status"] == ("complete" if why == CANNOT_COMPARE[0] else "no_official")


# ======================================================================== B4. 笔数多于官方、现金余额核对又用不上
def pays_a_commission_on_every_trade(ex: FakeExchange, trades: int = 60) -> str:
    """每笔成交都另付第三方应用一笔 0.5 USDC 的佣金：现金的差额处处都有，抽样看过都归得了类，结论是 not_applicable。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 10, 100000)
    for i in range(trades):
        ex.trade(T0 + 1000 + 100 * i, c, 0, "BUY", 10, "0.5")
        ex.hidden_transfer(T0 + 1020 + 100 * i, -D("0.5"))
    return c


@pytest.mark.parametrize("why", ["官方少计", *CANNOT_COMPARE])
def test_a_wallet_already_checked_is_not_told_to_check_first(flow, ex, capsys, why):
    """现金余额核对做过了，结论是 not_applicable，再执行多少次都一样。规则不变：不给盈亏，退出码 4；
    但每一处文字都不能再叫人“先执行 verify-chain”。"""
    c = pays_a_commission_on_every_trade(ex)
    if why == "官方少计":
        ex.stats_trade_count = 55
    else:
        ex.trade(NOW - 500, c, 0, "BUY", 10, "0.5")
        make_count_incomparable(ex, why)
    assert flow.load() == 4
    assert "先执行 verify-chain" in flow.integrity["status_text"] + "".join(flow.integrity["problems"])
    assert "先执行 verify-chain" in flow.text("stage_c_qc_report.md")
    for _ in range(2):
        capsys.readouterr()
        assert flow.verify() == 4
        assert flow.cash["status"] == "not_applicable" and flow.integrity["status"] == "pending_cash_check"
        assert flow.cmd("build", "--offline") == 4
        assert flow.cmd("export") == 4 and flow.cmd("reconcile", "--offline") == 4
        said = capsys.readouterr().out + flow.integrity["status_text"] + "".join(flow.integrity["problems"]) \
            + flow.text("data_integrity_report.md") + flow.text("stage_c_qc_report.md")
        assert "先执行 verify-chain" not in said and "先执行 pm-data verify-chain" not in said, said
        assert CHECKED_BUT_NO_USE in said and "not_applicable" in said
        assert not (flow.data / "export").exists()


def test_the_nodes_were_down_is_said_as_such(flow, ex, capsys):
    """上一次现金余额核对没有做成（节点查不到）：叫人过一会儿再执行一次，而不是像从没执行过那样说“先执行”。"""
    c = small(ex)
    ex.trade(NOW - 7200, c, 0, "SELL", 10, "0.6")
    make_count_incomparable(ex, "没有给出笔数")
    ex.rpc_fail_hosts = set(NODES)
    assert flow.load() == 4
    capsys.readouterr()
    assert flow.verify() == 3
    assert flow.cash["status"] == "unavailable" and flow.integrity["status"] == "incomplete"
    assert flow.cmd("export") == 4
    out = capsys.readouterr().out
    assert "先执行 pm-data verify-chain" not in out and f"再执行 pm-data verify-chain {ex.wallet}" in out, out
    ex.rpc_fail_hosts = set()
    assert flow.verify() == 0 and flow.cmd("export") == 0


def test_a_conversion_whose_receipt_could_not_be_fetched_says_try_again(flow, ex):
    """核对过了，但有一笔转换的回执所有节点都报错：再执行一次还有用，只是不能再说“先执行”。"""
    c, other = small(ex), ex.market(2, "btc-updown-15m-1780001100")
    tx = ex.conversion(T0 + 500, cid(99), "some-event", {ex.tokens(c)[0]: -20, ex.tokens(other)[1]: 20}, cash=3)
    ex.receipt_fail.add(tx)
    assert flow.load() == 4 and "（先执行 verify-chain）" in flow.integrity["problems"][0]
    assert flow.verify() == 3
    assert "（再执行一次 verify-chain）" in flow.integrity["problems"][0] and "先执行" not in "".join(flow.integrity["problems"])
    ex.receipt_fail.clear()
    assert flow.verify() == 0 and flow.integrity["status"] == "complete"


# ======================================================================== B5. 从别处转入的份额：README“盈亏口径”里写的几种情形
@pytest.mark.parametrize("how, up, down, pnl, booked, code", [
    ("只转入一侧", 20, 0, "15", [("negative_position", 20)], 0),
    ("两侧都转入", 20, 20, "2", [("inferred_split", 20)], 4),
    ("两侧不一样多", 20, 30, "5.5", [("inferred_split", 20), ("negative_position", 10)], 4),
    ("多结果市场", 20, 20, "22", [("negative_position", 20), ("negative_position", 20)], 0)])
def test_shares_transferred_in_are_booked_as_the_readme_says(flow, ex, how, up, down, pnl, booked, code):
    """先在一个市场赚 1 USDC，再把转入的份额全部卖掉（0.7 和 0.35）。两侧都转入时，成套的部分已经按 1 USDC 一组计了成本，
    而现金并没有付出去，所以现金余额核对正好差这么多；别的情形按 0 成本算，自检不通过。"""
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 50, c, 0, "SELL", 10, "0.6")
    c2 = ex.market(2, "who-wins", negRisk=how == "多结果市场")
    for i, (n, price) in enumerate([(up, "0.7"), (down, "0.35")]):
        if n:
            ex.token_transfer_in(T0 + 400 + 2 * i, c2, i, n)
            ex.trade(T0 + 600 + 10 * i, c2, i, "SELL", n, price)
    assert flow.load() == (0 if how == "两侧都转入" else 4)              # 有 negative_position 的，自检不通过
    summary = flow.json("wallet_summary")
    assert D(summary["total_pnl_fifo"]) == D(pnl) and summary["self_check_passed"] is (how == "两侧都转入")
    assert flow.rows("SELECT kind, amount FROM anomalies_full ORDER BY ALL") == [(k, D(n)) for k, n in booked]
    assert flow.verify() == code
    if code:
        assert flow.cash["status"] == "failed" and [(f["category"], D(f["amount"])) for f in flow.cash["findings"]] == [("unexplained", D(20))]
        assert flow.integrity["status"] == "incomplete" and flow.cmd("reconcile", "--offline") == 4
    else:
        assert flow.cash["status"] == "passed" and flow.integrity["status"] == "complete"


# ======================================================================== B2. 重新构建做到一半被打断
class Kill:
    """进程在这里被杀（Ctrl-C、内存不足、断电）：第 nth 次调用 owner.name、而且 when(参数) 成立时抛 KeyboardInterrupt，只发生一次。
    after=True：那一次照常做完之后才被杀。"""

    def __init__(self, monkeypatch, owner, name: str, nth: int = 1, after: bool = False, when=lambda *a: True):
        self.done, seen, real = False, [0], getattr(owner, name)

        def wrapped(*a, **kw):
            seen[0] += when(*a)
            if self.done or not when(*a) or seen[0] != nth:
                return real(*a, **kw)
            self.done = True
            if after:
                real(*a, **kw)
            raise KeyboardInterrupt
        monkeypatch.setattr(owner, name, wrapped)


# 构建里的几个中断点。前三个在写表的时候，后两个在写报告的时候
BUILD_POINTS = ["成交表写入之前", "账本写入之前", "账本写到一半", "完整性报告写入之前", "质检报告写入之前"]


def kill_build(monkeypatch, where: str, nth: int = 1) -> Kill:
    if where in ("完整性报告写入之前", "质检报告写入之前"):
        return Kill(monkeypatch, report, "write_integrity" if where == "完整性报告写入之前" else "write_qc", nth)
    table = "fact_trades" if where == "成交表写入之前" else "ledger_full"
    # 账本分几批写，每次构建的第一批是没有市场的现金流水
    return Kill(monkeypatch, Storage, "insert_rows", nth, after=where == "账本写到一半",
                when=lambda self, tbl, rows, *a: tbl == table)


def busy_wallet(ex: FakeExchange) -> str:
    c = small(ex)
    for i in range(20):
        ex.trade(T0 + 400 + 10 * i, c, 0, "BUY", 5, "0.5")
    ex.redeem(T0 + 900, c, 0, 200, 200)
    return c


def exported(flow: Flow) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in sorted((flow.data / "export" / flow.ex.wallet).glob("*.csv"))}


def refused(flow: Flow, capsys, *said: str) -> str:
    """export、reconcile、chain-recover 都不读这份账：退出码 4，说清楚怎么回事、重新执行哪条命令；一个文件都没有写，也没有去问节点。"""
    files, asked = {p: p.read_bytes() for p in flow.data.rglob("*") if p.is_file() and p.suffix in (".csv", ".json", ".md")}, \
        len(flow.ex.rpc_calls)
    out = ""
    for cmd in (("export",), ("reconcile", "--offline"), RECOVER):
        capsys.readouterr()
        assert flow.cmd(*cmd) == 4, cmd
        text = capsys.readouterr().out
        assert all(s in text for s in said), (cmd, text)
        out += text
    assert {p: p.read_bytes() for p in files} == files and len(flow.ex.rpc_calls) == asked
    return out


@pytest.mark.parametrize("where", BUILD_POINTS)
def test_a_build_killed_halfway_is_never_taken_for_a_finished_one(flow, ex, capsys, monkeypatch, where):
    """已经核对完、导出过的钱包再执行一次 build，中途被杀。磁盘上的完整性报告还是上一次的“完整”，但后面的命令都要认得出来。"""
    busy_wallet(ex)
    assert flow.load() == 0 and flow.verify() == 0 and flow.cmd("export") == 0
    whole, fills = exported(flow), flow.fills()
    kill = kill_build(monkeypatch, where)
    assert flow.cmd("build", "--offline") == 130 and kill.done
    refused(flow, capsys, "没有做完", f"pm-data build {ex.wallet}")
    assert exported(flow) == whole                              # 上一次导出的文件原样还在
    assert flow.cmd("build", "--offline") == 0                  # 照提示重新执行：恢复原样
    assert flow.fills() == fills and flow.integrity["status"] == "complete"
    assert flow.cmd("export") == 0 and exported(flow).keys() == whole.keys()
    assert flow.cmd("reconcile", "--offline") == 0


KILL_9 = """
import os, signal, sys
from pm_data import cli
from pm_data.storage import Storage
real = Storage.insert_rows
def insert_rows(self, table, rows, *a, **kw):
    n = real(self, table, rows, *a, **kw)
    if table == "ledger_full":
        os.kill(os.getpid(), signal.SIGKILL)
    return n
Storage.insert_rows = insert_rows
cli.main(sys.argv[1:])
"""


def test_a_process_killed_with_kill_9(flow, ex, capsys):
    """真的 kill -9 一个进程（账本写到一半）：没有任何收尾的机会，数据库也没有正常关闭。重新打开时标志还在，照提示做就能恢复。"""
    busy_wallet(ex)
    assert flow.load() == 0 and flow.verify() == 0 and flow.cmd("export") == 0
    whole, rows = exported(flow), flow.one("SELECT COUNT(*) FROM ledger_full")
    res = subprocess.run([sys.executable, "-c", KILL_9, "--data-dir", str(flow.data), "-q", "build", ex.wallet, "--offline"])
    assert res.returncode == -signal.SIGKILL
    refused(flow, capsys, "没有做完", f"pm-data build {ex.wallet}")
    assert flow.integrity["status"] == "complete" and 0 < flow.one("SELECT COUNT(*) FROM ledger_full") < rows     # 报告是上一次的，账只写了一半
    assert flow.cmd("build", "--offline") == 0 and flow.cmd("export") == 0 and exported(flow).keys() == whole.keys()
    assert flow.one("SELECT COUNT(*) FROM ledger_full") == rows


@pytest.mark.parametrize("where", ["成交表写入之前", "账本写到一半"])
def test_verify_chain_repairs_a_build_killed_halfway(flow, ex, monkeypatch, where):
    """build 中途被杀之后直接执行 verify-chain：先重新构建，再核对；不拿半份账去核对现金。"""
    busy_wallet(ex)
    assert flow.load() == 0 and flow.verify() == 0
    kill = kill_build(monkeypatch, where)
    assert flow.cmd("build", "--offline") == 130 and kill.done
    assert flow.verify() == 0
    assert flow.cash["status"] == "passed" and flow.integrity["status"] == "complete"
    flow.assert_ledger_is_the_chain()
    assert flow.cmd("export") == 0


@pytest.mark.parametrize("where", ["成交表写入之前", "账本写到一半", "完整性报告写入之前"])
def test_the_first_build_ever_killed_halfway(flow, ex, capsys, monkeypatch, where):
    """第一次构建就被杀：还没有任何报告。不能说“还没有构建结果”就完事，更不能导出；verify-chain 能自己接着做完。"""
    busy_wallet(ex)
    kill = kill_build(monkeypatch, where)
    assert flow.load() == 130 and kill.done
    refused(flow, capsys, "没有做完", f"pm-data build {ex.wallet}")
    assert flow.verify() == 0 and flow.cmd("export") == 0
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("where, nth", [("成交表写入之前", 2), ("账本写到一半", 3)])
def test_a_rebuild_inside_run_killed_halfway(flow, ex, capsys, monkeypatch, where, nth):
    """run 里第二次构建（剔除了重复的行之后）被杀：提示里写的是重新执行 run，照做就能做完。verify-chain 里触发的见 B3 的测试。"""
    doubled(ex)
    kill = kill_build(monkeypatch, where, nth)
    assert flow.cmd("run", "--sample", "0") == 130 and kill.done
    assert flow.dropped() == [] or where == "账本写到一半"
    refused(flow, capsys, "没有做完", f"pm-data run {ex.wallet}")
    assert flow.cmd("run", "--sample", "0") == 0
    flow.assert_ledger_is_the_chain()
    assert flow.integrity["status"] == "complete" and flow.cmd("export") == 0


def test_a_rebuild_inside_screening_killed_halfway(pm, capsys, monkeypatch):  # noqa: F811
    """screen 里触发的构建也一样：被杀之后，这个钱包不能拿去导出。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10)
    kill = kill_build(monkeypatch, "账本写到一半")
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    assert kill.done and res.code == 1
    data = ["--data-dir", str(res.data), "-q"]
    capsys.readouterr()
    assert cli.main([*data, "export", ex.wallet]) == 4
    out = capsys.readouterr().out
    assert "没有做完" in out and f"pm-data build {ex.wallet}" in out
    assert not (res.data / "export").exists()


def test_a_wallet_cleaned_up_after_screening_is_not_exported_as_empty(pm, capsys):  # noqa: F811
    """筛选算完一个钱包，会删掉它的接口数据和账本，只留汇总和报告。之后直接 export，不能以退出码 0 导出空表；也没有什么可以核对的。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10)
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    assert res.results[ex.wallet]["status"] == "selected"
    kept = (res.data / "reports" / ex.wallet / "wallet_summary.json").read_bytes()
    for cmd in ("export", "reconcile", "verify-chain"):
        capsys.readouterr()
        assert cli.main(["--data-dir", str(res.data), "-q", cmd, ex.wallet]) == 4
        assert f"pm-data run {ex.wallet}" in capsys.readouterr().out
    assert not (res.data / "export").exists()
    assert (res.data / "reports" / ex.wallet / "wallet_summary.json").read_bytes() == kept          # 留下的汇总没有被冲成 0


def test_verify_chain_killed_between_its_result_and_the_report(flow, ex, capsys, monkeypatch):
    """只看笔数和份额是完整的，现金余额核对却没有通过。结论已经得出、还没写进完整性报告时被杀：不能照旧报告上的“完整”放行。"""
    sets_transferred_in(ex)
    assert flow.load() == 0 and flow.cmd("export") == 0
    kill = Kill(monkeypatch, verify_chain.ChainVerifier, "sample_check")
    assert flow.cmd("verify-chain", "--sample", "5") == 130 and kill.done
    assert flow.cash["status"] == "failed" and flow.integrity["status"] == "complete"
    refused(flow, capsys, "没有做完", f"pm-data verify-chain {ex.wallet}")
    assert flow.verify() == 4 and flow.integrity["status"] == "incomplete"


# ------------------------------------------------------------------ 1.0.0 建的库：没有这张表，账是按旧算法算的
OLD = ("1.0.0", "先执行 pm-data verify-chain", "先重新构建")


def as_an_old_database(flow: Flow, *sql: str) -> None:
    """1.0.0 留下的样子：库里没有“构建做到哪一步”这张表。sql：再改掉些什么。"""
    con = duckdb.connect(str(flow.data / "pm_data.duckdb"))
    for stmt in ("DROP TABLE IF EXISTS build_state", *sql):
        con.execute(stmt)
    con.close()


def test_an_old_database_is_rebuilt_before_its_numbers_are_used(flow, ex, capsys):
    """升级之后，1.0.0 算出来的盈亏不能照样导出、对账：那之后改正过几处算法，旧账里可能多出一大笔并不存在的盈利。说清楚要先做什么；
    照着做（一条 verify-chain，它先重新构建），导出的就是现在的算法算的。"""
    busy_wallet(ex)
    assert flow.load() == 0 and flow.verify() == 0 and flow.cmd("export") == 0
    right = {k: v for k, v in exported(flow).items() if k != "trades.csv"}          # trades.csv 的每一行带着构建的运行编号
    as_an_old_database(flow, "UPDATE pnl_decomposition SET unrealized_fifo = 1530, total_pnl_fifo = total_pnl_fifo + 1530")
    refused(flow, capsys, *OLD, ex.wallet)
    assert exported(flow).items() >= right.items()                             # 上一次导出的文件没有被旧数字盖掉
    assert flow.verify() == 0 and "这份账是旧版本构建的：先重新构建" in capsys.readouterr().out
    assert flow.integrity["status"] == "complete" and flow.cash["status"] == "passed"
    assert flow.cmd("export") == 0 and exported(flow).items() >= right.items()
    assert flow.cmd("reconcile", "--offline") == 0 and flow.cmd(*RECOVER) in (0, 4)


@pytest.mark.parametrize("step", ["build", "run"])
def test_building_an_old_database_again_is_also_enough(flow, ex, step):
    busy_wallet(ex)
    assert flow.load() == 0
    as_an_old_database(flow)
    assert flow.cmd("export") == 4
    assert flow.cmd(step, *(["--offline"] if step == "build" else ["--sample", "0"])) == 0
    assert flow.cmd("export") == 0


@pytest.mark.parametrize("first", ["verify-chain", "build"])
def test_what_an_old_version_restored_wrongly_is_restored_again(flow, ex, first):
    """1.0.0 把漏掉的“一笔交易里又买又卖”补错过。那样的行留在库里，升级之后怎么核对都对不上：要删掉重新补。"""
    c = small(ex)
    lose(ex, ex.trade(T0 + 300, c, 0, "SELL", 40, "0.2"))
    assert flow.load() == 4 and flow.verify() == 0
    as_an_old_database(flow, "UPDATE chain_extra_events SET usdc_amount = 80 WHERE kind = 'FILL'")
    if first == "build":
        assert flow.cmd("build", "--offline") == 4
    assert flow.verify() == 0 and flow.cash["status"] == "explained" and flow.cmd("export") == 0
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("left", [
    ["DELETE FROM fact_trades", "DELETE FROM fact_activity"],                                             # 成交表写入之前被杀
    ["DELETE FROM ledger_full", "DELETE FROM pnl_decomposition", "DELETE FROM wallet_summary"]],           # 账本写入之前被杀
    ids=["成交表写入之前", "账本写入之前"])
def test_an_old_database_left_by_a_killed_build(flow, ex, capsys, left):
    """旧版本的构建中途被杀、升级之后才来导出：同样先重新构建。"""
    busy_wallet(ex)
    assert flow.load() == 0 and flow.verify() == 0
    as_an_old_database(flow, *left)
    assert flow.cmd("export") == 4 and f"pm-data verify-chain {ex.wallet}" in capsys.readouterr().out
    assert flow.cmd("reconcile", "--offline") == 4
    assert flow.verify() == 0 and flow.cmd("export") == 0


def test_an_old_report_that_never_compared_the_count(flow, ex, capsys):
    """旧版本把“笔数没法比”也写成“完整”。升级之后不能照那份报告导出、对账；一条 verify-chain 就能重新下结论。"""
    still_trading(ex)
    assert flow.load() == 4
    path = flow.data / "reports" / ex.wallet / "data_integrity_report.json"
    old = {**flow.integrity, "status": "complete", "status_text": "完整", "problems": [], "complete": True}
    as_an_old_database(flow)
    path.write_text(json.dumps(old, ensure_ascii=False), encoding="utf-8")
    refused(flow, capsys, *OLD)
    assert flow.verify() == 0 and flow.integrity["status"] == "complete" and flow.cash["status"] == "passed"
    assert flow.cmd("export") == 0


def test_a_wallet_never_built_is_still_a_usage_error(flow, ex, capsys):
    """从没构建过的钱包：照旧是参数错误（退出码 2）；chain-recover 不需要接口的账，照常做。"""
    busy_wallet(ex)
    for cmd in ("export", "reconcile", "verify-chain"):
        assert flow.cmd(cmd) == 2
    assert "还没有" in capsys.readouterr().err
    assert flow.cmd(*RECOVER) in (0, 4)
    assert (flow.data / "chain_recovery" / ex.wallet).exists()


# ======================================================================== B3. 链上核对的结论写下了，还没入账就被打断
def doubled(ex: FakeExchange) -> str:
    """一笔卖出（30 份 × 0.6）被接口按两个时刻各列了一次，链上只有一次。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "SELL", 30, "0.6")
    ex.relist(tx, T0 + 302)
    ex.redeem(T0 + 900, c, 0, 70, 70)
    return tx


def sets_transferred_in(ex: FakeExchange) -> str:
    """从别处转入同一个市场两侧各 20 份，两侧都卖掉。账本推断成一次没有列出的拆分，按 1 USDC 一组计入成本，现金对不上。"""
    c = small(ex)
    ex.redeem(T0 + 200, c, 0, 100, 100)
    c2 = ex.market(2, "btc-updown-15m-1780001100")
    for i in (0, 1):
        ex.token_transfer_in(T0 + 400 + 2 * i, c2, i, 20)
    ex.trade(T0 + 600, c2, 0, "SELL", 20, "0.7")
    ex.trade(T0 + 610, c2, 1, "SELL", 20, "0.35")
    return c2


def serve_events(ex: FakeExchange) -> None:
    """Gamma 的 /events：按事件的 slug 给出它的全部市场。"""
    real = ex.handler

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/events":
            return real(request)
        slug = request.url.params["slug"]
        return httpx.Response(200, json=[{"id": "77", "slug": slug, "markets": [
            m for m in ex.markets.values() if m["events"][0]["slug"] == slug]}])
    ex.handler = handler


def converted(ex: FakeExchange) -> str:
    """多结果市场的转换：换到的代币里，有一个属于钱包从没交易过的市场，它的元数据要按事件去取。"""
    serve_events(ex)
    event = [{"id": "77", "slug": "who-wins"}]
    a, b, c = (ex.market(n, f"who-wins-{n}", prices=("0", "1"), negRisk=True, events=event) for n in (11, 12, 13))
    ex.deposit(T0 + 1, 1000)
    ex.trade(T0 + 100, a, 1, "BUY", 50, "0.6")
    ex.trade(T0 + 110, b, 1, "BUY", 50, "0.6")
    ex.conversion(T0 + 500, cid(99), "who-wins", {ex.tokens(a)[1]: -40, ex.tokens(b)[1]: -40, ex.tokens(c)[0]: 40}, cash=40)
    ex.trade(T0 + 900, b, 1, "SELL", 10, "0.7")
    return c


def paid_an_app(ex: FakeExchange) -> None:
    """接口没有列出的 4 笔小额直接转出，收款的是同一个地址：按现在的规则是第三方应用的佣金。"""
    c = busy_wallet(ex)
    for i in range(4):
        ex.hidden_transfer(T0 + 500 + 1000 * i, -D("5"), OTHER)
    assert c


def commissions_listed_as_withdrawals(ex: FakeExchange) -> None:
    """每笔成交都付佣金，另有 5 笔付给同一个地址的佣金被接口记成了小额提现。"""
    pays_a_commission_on_every_trade(ex)
    for i in range(5):
        ex.withdraw(T0 + 20000 + 100 * i, "0.5")


# 名字 -> (怎样的钱包, 前一次核对用的配置)
UNBOOKED = {
    "接口重复列出的行": (doubled, None), "转换的回执": (converted, None),
    "直接转账改归类": (paid_an_app, "chain: {commission_scan: {max_usdc: 1}}"),
    "佣金被记成提现": (commissions_listed_as_withdrawals, None),
}


def twin(flow: Flow) -> Flow:
    """同一个钱包、另一个数据目录：用来对照没有被打断过的结果。"""
    other = copy.copy(flow)
    other.data = flow.data.parent / "whole"
    return other


def the_books(flow: Flow) -> dict:
    """账本、盈亏、异常和完整性结论：被打断过的与没有被打断过的要完全相同。"""
    integ = flow.integrity
    return {"ledger": flow.rows("SELECT ts, event_type, subtype, tx_hash, condition_id, token_id, cash_delta, share_delta, price, "
                                "fee_usdc, realized_fifo, category, evidence_ref, flags FROM ledger_full ORDER BY ALL"),
            "pnl": flow.rows("SELECT * EXCLUDE (mark_time_utc) FROM pnl_decomposition ORDER BY ALL"),
            "anomalies": flow.rows("SELECT * FROM anomalies_full ORDER BY ALL"),
            "summary": {k: v for k, v in flow.json("wallet_summary").items()},
            "integrity": {k: v for k, v in integ.items() if k != "cash_check"}}


@pytest.mark.parametrize("what, where", [("接口重复列出的行", p) for p in ["重新构建之前", *BUILD_POINTS]] + [
    (what, p) for what in list(UNBOOKED)[1:] for p in ("重新构建之前", "账本写到一半")])
def test_conclusions_written_but_not_booked_are_booked_by_the_next_run(flow, ex, capsys, monkeypatch, what, where):
    """verify-chain 把结论写进库之后、重新构建之前（或者构建做到一半）被杀。照提示重新执行同一条命令，
    结果要与从没被打断过的一样；在那之前，export、reconcile、chain-recover 都不能用这份账。"""
    make, earlier = UNBOOKED[what]
    make(ex)
    whole = twin(flow)
    for f in (whole, flow):
        if earlier:                                              # 以前按别的规则核对过一次，结论已经入账
            f.settings(earlier)
        f.load()
        if earlier:
            assert f.verify() == 0
            f.options = []
    code = whole.verify()
    before = flow.rows("SELECT COUNT(*) FROM chain_extra_events WHERE kind <> 'API_TIME_CHECK'")
    kill = Kill(monkeypatch, cli, "do_build") if where == "重新构建之前" else kill_build(monkeypatch, where)
    assert flow.verify() == 130 and kill.done
    assert before != flow.rows("SELECT COUNT(*) FROM chain_extra_events WHERE kind <> 'API_TIME_CHECK'") or earlier
    refused(flow, capsys, f"pm-data verify-chain {ex.wallet}")
    assert flow.verify() == code
    assert the_books(flow) == the_books(whole)
    assert flow.cash["status"] == whole.cash["status"]
    assert flow.cmd("export") == whole.cmd("export")


def test_the_metadata_of_a_converted_market_is_not_lost(flow, ex, monkeypatch):
    """转换的回执存下之后、正要去取整个事件的元数据时被杀。换到的代币属于钱包从没交易过的市场，下一次要把元数据取回来，
    否则这个代币永远没有市场、没有结算价，盈亏也就不对。"""
    c = converted(ex)
    whole = twin(flow)
    whole.load()
    assert whole.one("SELECT COUNT(*) FROM dim_tokens WHERE condition_id = ?", c) == 0      # 市场元数据只按交易过的市场取
    code = whole.verify()
    assert whole.one("SELECT COUNT(*) FROM dim_tokens WHERE condition_id = ?", c) == 2
    flow.load()
    kill = Kill(monkeypatch, GammaCollector, "event_by_slug")
    assert flow.verify() == 130 and kill.done
    assert flow.verify() == code
    assert flow.one("SELECT COUNT(*) FROM dim_tokens WHERE condition_id = ?", c) == 2
    assert the_books(flow) == the_books(whole)


@pytest.mark.parametrize("kind", ["deposit", "withdraw"])
def test_an_adjustment_made_before_the_verdict_does_not_outlive_it(flow, ex, capsys, monkeypatch, kind):
    """一笔充值（提现）被接口列了两次。第一次核对时两个节点说法不一，还判断不了哪一行是真的，多出来的 20 USDC 先按差额入了账；
    后来能判断了，多出来的那一行要剔除，那条差额也要作废。写判断和作废之间被杀，两样都算进账本：现金从此对不上，再执行多少次都是退出码 4。"""
    small(ex)
    tx = getattr(ex, kind)(T0 + 400, 20)
    ex.relist(tx, T0 + 402)
    receipt, whole = ex._receipt(tx), twin(flow)
    for f in (whole, flow):
        ex.node_receipts[(NODES[1], tx)] = {**receipt, "blockNumber": hex(int(receipt["blockNumber"], 16) + 1)}
        f.load()
        assert f.verify() == 4 and f.duplicates["pending_txs"] == 1
        assert f.rows("SELECT category, usdc_amount FROM chain_extra_events WHERE kind = 'ERC20_TRANSFER'") \
            == [("deposit_withdrawal_adjustment", D(20))]
    ex.node_receipts.clear()
    code = whole.verify()
    kill = Kill(monkeypatch, verify_chain.ChainVerifier, "_forget_derived")
    assert flow.verify() == 130 and kill.done
    assert flow.verify() == code == 0
    assert the_books(flow) == the_books(whole)
    flow.assert_ledger_is_the_chain()


def test_an_uninterrupted_check_does_not_rebuild_for_nothing(flow, ex, monkeypatch):
    """没有新结论的 verify-chain 不重新构建：结论都已经入账。"""
    doubled(ex)
    assert flow.load() == 4 and flow.verify() == 0
    built, real = [], cli.do_build
    monkeypatch.setattr(cli, "do_build", lambda *a, **kw: built.append(1) or real(*a, **kw))
    assert flow.verify() == 0 and built == []


def test_the_record_of_what_is_booked_stays_small(cfg, ex):
    """第三方应用佣金多的钱包，结论有几十万条。记下“哪些已经入账”不能把它们一次装进内存：那样构建到最后一步会报内存不足。"""
    st = Storage(cfg)
    st.execute("INSERT INTO chain_extra_events (wallet, kind, tx_hash, log_index, token_id, usdc_amount) SELECT ?, 'OVERRIDE', "
               "'0x' || lpad(CAST(i AS VARCHAR), 64, '0'), 0, repeat('7', 78), i % 100 FROM range(300000) r(i)", [ex.wallet])
    st.execute("SET memory_limit = '96MB'")
    mark = dq.events_mark(st, ex.wallet)
    assert mark.startswith("300000:")
    st.execute("CREATE TEMP TABLE moved AS SELECT * FROM chain_extra_events WHERE usdc_amount < 50")
    st.execute("DELETE FROM chain_extra_events WHERE usdc_amount < 50")
    assert dq.events_mark(st, ex.wallet) != mark                      # 少了一部分
    st.execute("INSERT INTO chain_extra_events SELECT * FROM moved")
    assert dq.events_mark(st, ex.wallet) == mark                      # 与存放的先后无关
    st.execute("UPDATE chain_extra_events SET note = '改了说明文字', created_at_utc = now() WHERE usdc_amount = 7")
    assert dq.events_mark(st, ex.wallet) == mark                      # 说明文字和写入时间不影响账本
    st.execute("UPDATE chain_extra_events SET usdc_amount = 3.5 WHERE tx_hash = '0x' || lpad('7', 64, '0')")
    assert dq.events_mark(st, ex.wallet) != mark                      # 一条结论变了，条数没变
    st.close()


# ======================================================================== B7. 节点对余额什么都没返回（0x）：查不到，不等于 0
def balances(ex: FakeExchange, answer) -> list[tuple]:
    """改掉节点对 balanceOf 的应答：answer(主机名, 代币, 区块, 本来的应答) -> 应答。返回应答过的 (主机名, 代币, 区块)。"""
    real, asked = ex._rpc, []

    def rpc(host: str, body: dict) -> httpx.Response:
        res = real(host, body)
        call = (body.get("params") or [{}])[0]
        if body["method"] != "eth_call" or res.status_code != 200 or str(call.get("data") or "").startswith(SEL_BALANCE_OF_BATCH):
            return res
        token, block, said = call["to"].lower(), int(body["params"][1], 16), res.json()
        asked.append((host, token, block))
        return httpx.Response(200, json={**said, "result": answer(host, token, block, said["result"])})
    ex._rpc = rpc
    return asked


def two_currencies(ex: FakeExchange, pusd_from: int, usdce_from: int = 0) -> list[tuple]:
    """像真实的那样：换用新合约（CUT）之前现金是 USDC.e，之后是 pUSD。合约部署之前，节点对它的 balanceOf 返回 0x。"""
    raw = ex._raw_logs
    ex._raw_logs = lambda tx: [(USDC_E if a == PUSD and ex.chain[tx]["ts"] < CUT else a, t, d) for a, t, d in raw(tx)]

    def answer(host: str, token: str, block: int, said: str) -> str:
        if block < ex.block(pusd_from if token == PUSD else usdce_from):
            return "0x"
        cash = sum((r["cash"] for r in ex.chain.values() if r["block"] <= block and (r["ts"] < CUT) == (token == USDC_E)), D(0))
        return "0x" + f"{int(cash * 10 ** 6):064x}"
    return balances(ex, answer)


def test_a_node_that_answers_nothing_is_not_a_zero_balance(flow, ex, capsys):
    """节点对 balanceOf 一律答 0x：余额没有查到。不能当成 0 去和账本比，报一堆找不到原因的差额；是没有核对（退出码 3）。"""
    busy_wallet(ex)
    balances(ex, lambda *a: "0x")
    assert flow.load() == 0
    capsys.readouterr()
    assert flow.verify() == 3
    assert flow.cash["status"] == "unavailable" and flow.cash["findings"] == []
    assert "balanceOf" in flow.cash["note"] and "不等于 0" in flow.cash["note"] and "unavailable" in capsys.readouterr().out
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events") == 0
    assert flow.integrity["status"] == "complete" and flow.integrity["problems"] == []      # 笔数和份额都对得上，结论不受影响


@pytest.mark.parametrize("other, code, status", [("照常应答", 0, "passed"), ("也是 0x", 3, "unavailable"), ("报错", 3, "unavailable")])
def test_the_other_node_is_asked_when_one_answers_nothing(flow, ex, other, code, status):
    """配了两个能查历史余额的节点，第一个答 0x：问第二个。第二个答得出就用它的，也答不出才算没有核对。"""
    busy_wallet(ex)
    flow.settings(f"chain: {{history_call_urls: ['https://{NODES[0]}', 'https://{NODES[1]}']}}")
    asked = balances(ex, lambda host, token, block, said: "0x" if host == NODES[0] or other == "也是 0x" else said)
    if other == "报错":
        ex.rpc_fail_hosts = {NODES[1]}
    assert flow.load() == 0 and flow.verify() == code
    assert flow.cash["status"] == status and flow.cash["findings"] == []
    assert {host for host, *_ in asked} == set(NODES) - ex.rpc_fail_hosts


@pytest.mark.parametrize("era", ["只在旧合约时期交易", "跨过换合约"])
def test_before_the_new_currency_existed_nothing_means_zero(flow, ex, era):
    """换用新合约之前，pUSD 的合约还没有部署，节点对它返回 0x 是对的，就是 0：核对照常通过，每个余额也只问一次。"""
    c = ex.market(1, "btc-updown-15m-1777300200")
    asked = two_currencies(ex, pusd_from=CUT - 2 * DAY)
    ex.deposit(CUT - 20 * DAY, 1000)
    for i in range(6):
        ex.trade(CUT - (18 - i) * DAY, c, 0, "BUY", 20, "0.5", role="maker", exchange=EXCHANGE_V1)
    ex.hidden_transfer(CUT - 10 * DAY + 500, 7)                      # 接口没有列出的转入：要在旧合约时期的区块之间二分
    if era == "跨过换合约":
        ex.deposit(CUT + DAY, 300)
        ex.trade(CUT + 2 * DAY, c, 0, "BUY", 20, "0.5")
    ex.redeem(CUT + 3 * DAY if era == "跨过换合约" else CUT - 5 * DAY, c, 0, 20, 20)
    assert flow.load() == 0
    assert flow.verify() == 0
    assert flow.cash["status"] == "explained" and [f["category"] for f in flow.cash["findings"]] == ["erc20_transfer"]
    assert any(token == PUSD and block < ex.block(CUT - 2 * DAY) for _, token, block in asked)
    flow.assert_ledger_is_the_chain()


def test_the_new_currency_answering_nothing_after_it_was_in_use(flow, ex):
    """pUSD 已经在用了，节点却只对它答 0x（USDC.e 照常答 0）：同样是查不到。"""
    busy_wallet(ex)
    balances(ex, lambda host, token, block, said: "0x" if token == PUSD else said)
    assert flow.load() == 0 and flow.verify() == 3
    assert flow.cash["status"] == "unavailable" and "pusd" in flow.cash["note"]


def test_a_missed_deposit_is_not_hidden_by_an_empty_answer(flow, ex):
    """旧合约时期的钱包，换合约之后又收到一笔 pUSD，接口没有列出；节点对 pUSD 答 0x。按 0 算就与账本相同，会错给“通过”。"""
    c = ex.market(1, "btc-updown-15m-1777300200")
    ex.deposit(CUT - 20 * DAY, 1000)
    ex.trade(CUT - 10 * DAY, c, 0, "BUY", 20, "0.5", role="maker", exchange=EXCHANGE_V1)
    ex.hidden_transfer(CUT + 10 * DAY, 55)
    ex.redeem(CUT + 12 * DAY, c, 0, 20, 0)
    two_currencies(ex, pusd_from=CUT - 2 * DAY)
    flow.load()
    assert flow.verify() == 0 and flow.cash["status"] == "explained"            # 节点答得出时：找得到
    whole = twin(flow)
    balances(ex, lambda host, token, block, said: "0x" if token == PUSD else said)
    whole.load()
    assert whole.verify() == 3 and whole.cash["status"] == "unavailable"


def test_money_held_since_before_the_currency_existed_is_still_traced(flow, ex):
    """第一组活动之前很久就有钱：往前找余额是 0 的区块，会一直退到 USDC.e 部署之前。那里的 0x 也是对的，照旧算 0。"""
    c = ex.market(1, "btc-updown-15m-1777300200")
    first = CUT - 20 * DAY
    asked = two_currencies(ex, pusd_from=CUT - 2 * DAY, usdce_from=first - 30 * DAY)
    old = ex.hidden_transfer(first - 30 * DAY + 100, 500)
    ex.trade(first, c, 0, "BUY", 20, "0.5", role="maker", exchange=EXCHANGE_V1)
    ex.redeem(first + DAY, c, 0, 20, 20)
    assert flow.load() == 0 and flow.verify() == 0
    assert [(f["category"], f["tx_hash"]) for f in flow.cash["findings"]] == [("erc20_transfer", old)]
    assert any(token == USDC_E and block < ex.block(first - 30 * DAY) for _, token, block in asked)
    flow.assert_ledger_is_the_chain()


# ======================================================================== 重新构建之后、核对完之前被杀
def sets_in_and_a_lost_sale(ex: FakeExchange) -> FakeExchange:
    """接口漏了一笔卖出（补得回来），另有从别处成套转入的 20 份（少付的 20 USDC 解释不了）：核对做完的结论是 failed，不给盈亏。"""
    sets_transferred_in(ex)
    c = ex.market(3, "btc-updown-15m-1780002000")
    ex.trade(T0 + 2000, c, 0, "BUY", 100, "0.5")
    lose(ex, ex.trade(T0 + 2100, c, 0, "SELL", 40, "0.2"))
    ex.redeem(T0 + 2900, c, 0, 60, 60)
    return ex


def test_a_check_killed_after_it_changed_the_books_is_not_a_finished_one(flow, ex, capsys, monkeypatch):
    """补回漏掉的那笔、重新构建之后，笔数已经等于官方；这时第二遍现金核对还没有结论，进程被杀。第一遍已经见过归不了类的 20 USDC，报告
    不能写“完整”，再执行 build、fetch 也一样，直到 verify-chain 做完。"""
    sets_in_and_a_lost_sale(ex)
    whole = twin(flow)
    assert whole.load() == 4 and whole.verify() == 4 and whole.cmd("export") == 4
    assert flow.load() == 4
    kill = Kill(monkeypatch, verify_chain.ChainVerifier, "cash_check", nth=2)
    assert flow.verify() == 130 and kill.done
    for again in (lambda: None, lambda: flow.cmd("build", "--offline"), flow.load):
        again()
        assert flow.integrity["counts"]["result"] == "equal" and flow.integrity["status"] == "incomplete"
        assert "归不了类的差额" in flow.integrity["problems"][-1], flow.integrity["problems"]
        capsys.readouterr()
        assert flow.cmd("export") == 4 and flow.cmd("reconcile", "--offline") == 4
        assert "先执行 verify-chain" in capsys.readouterr().out and not (flow.data / "export").exists()
    assert flow.verify() == 4 and flow.integrity["status"] == whole.integrity["status"] == "incomplete"
    assert flow.cmd("build", "--offline") == 4 and flow.fills() == whole.fills()


def test_once_the_check_is_finished_the_books_are_trusted_again(flow, ex, monkeypatch):
    """只漏了一笔的钱包：中断过的，再执行一次 verify-chain 就恢复，之后 build 也照常完整。"""
    c = small(ex)
    lose(ex, ex.trade(T0 + 300, c, 0, "SELL", 40, "0.2"))
    flow.load()
    kill = Kill(monkeypatch, verify_chain.ChainVerifier, "cash_check", nth=2)
    assert flow.verify() == 130 and kill.done and flow.cmd("build", "--offline") == 4
    assert (flow.integrity["status"], flow.integrity["status_text"]) == ("pending_cash_check", "链上核对补回了数据，还没有核对完")
    assert flow.verify() == 0 and flow.cmd("build", "--offline") == 0 and flow.cmd("export") == 0
    flow.assert_ledger_is_the_chain()


def test_a_check_killed_inside_screening_does_not_select_the_wallet(pm, monkeypatch):          # noqa: F811
    """screen 的第二步也一样。没有中断时，这个钱包因为现金有解释不了的差额转人工；中断之后 --resume，不能变成入选。"""
    def wallet() -> FakeExchange:
        ex = FakeExchange()
        ex.deposit(BASE - DAY, 1_000_000)
        tf_wallet(ex, [6000] * 10)
        m = ex.market(70, f"btc-updown-5m-{BASE + DAY + 7200}")
        ex.trade(BASE + DAY + 7210, m, 0, "BUY", 100, "0.5")
        lose(ex, ex.trade(BASE + DAY + 7300, m, 0, "SELL", 100, "0.5"))
        m = ex.market(71, f"btc-updown-5m-{BASE + DAY + 9000}")                      # 两边各转入 20 份，再合并拿回 20 USDC
        for outcome in (0, 1):
            ex.token_transfer_in(BASE + DAY + 9010 + 2 * outcome, m, outcome, 20)
        ex.merge(BASE + DAY + 9100, m, 20)
        return ex
    r = pm(wallet(), ["0x" + "a1" * 20], "--preset", "crypto5m").results["0x" + "a1" * 20]
    assert r["status"] == "needs_review" and r["reason_codes"] == ["data_incomplete"], r
    kill = Kill(monkeypatch, verify_chain.ChainVerifier, "cash_check", nth=2)
    ex = wallet()
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    assert kill.done and res.code == 1
    run = sorted((res.data / "screening").glob("*"))[-1].name
    again = pm(ex, [], "--resume", run, data=res.data).results[ex.wallet]
    assert (again["status"], again["reason_codes"]) == (r["status"], r["reason_codes"]), again


# ======================================================================== 笔数没法比的时候，别的问题要压住结论
def test_an_official_count_that_is_empty_does_not_make_a_trader_an_empty_account(flow, ex):
    """刚开始交易的钱包，官方的累计统计整份是空的：不是“从没交易过”，要先核对。"""
    small(ex)
    ex.user_stats = lambda: {"proxy_wallet": ex.wallet, "trades": 0, "all_time_pnl": None}
    assert flow.load() == 4 and flow.integrity["status"] == "pending_cash_check"
    assert flow.verify() == 0 and flow.integrity["status"] == "no_official"


@pytest.mark.parametrize("why", CANNOT_COMPARE)
def test_a_passed_cash_check_does_not_cover_other_problems(flow, ex, why):
    """现金余额对得上，但官方的持仓里有一个我方没有的代币（例如买入和赎回都漏了，一进一出刚好相等）：仍然不完整。"""
    small(ex)
    real, extra = ex.official_positions, ex.market(9, "btc-updown-15m-1780009000")
    ex.official_positions = lambda: real() + [{**real()[0], "token_id": ex.tokens(extra)[0], "condition_id": extra, "total_size": 30.0}]
    make_count_incomparable(ex, why)
    assert flow.load() == 4
    assert flow.verify() == 4 and flow.cash["status"] == "passed"
    assert flow.integrity["status"] == "incomplete" and any("官方有记录的代币" in p for p in flow.integrity["problems"])
    assert flow.cmd("build", "--offline") == 4 and flow.cmd("export") == 4


@pytest.mark.parametrize("table", ["fact_trades", "fact_activity", "ledger_full", "positions_event_driven"])
def test_a_clean_up_killed_halfway_is_not_exported(pm, capsys, monkeypatch, table):          # noqa: F811
    """筛选算完一个钱包就清掉它的明细，清到一半被杀：剩下的半份不能导出，提示重新执行 run（接口数据也清掉了，build 没有用）。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [6000] * 10)
    kill = Kill(monkeypatch, Storage, "execute", when=lambda self, sql, *a: sql.startswith(f"DELETE FROM {table} WHERE") and
                self.count("feed_state") == 0 and self.count("build_state", "status = 'complete'") == 1)
    res = pm(ex, [ex.wallet], "--preset", "crypto5m")
    assert kill.done and res.code != 0
    for cmd in ("export", "reconcile", "verify-chain"):
        capsys.readouterr()
        assert cli.main(["--data-dir", str(res.data), "-q", cmd, ex.wallet]) == 4
        assert f"pm-data run {ex.wallet}" in capsys.readouterr().out
    assert not (res.data / "export").exists()


# ======================================================================== 接着做什么，要说真正有用的那一步
def test_an_unfinished_fetch_is_told_to_fetch_again(flow, ex, capsys, monkeypatch):
    """拉取到一半被杀，直接去 build：链上核对补不出整段的成交，要叫人重新执行 fetch，而不是 verify-chain。"""
    busy_wallet(ex)
    kill = Kill(monkeypatch, FeedWalker, "_store", when=lambda self, w, spec, *a: spec.name == "trades_all")
    assert flow.cmd("fetch") == 130 and kill.done
    flow.cmd("markets")
    for cmd in (("build", "--offline"), ("export",)):
        capsys.readouterr()
        assert flow.cmd(*cmd) == 4
        out = capsys.readouterr().out
        assert f"pm-data fetch {ex.wallet}" in out and "先执行 verify-chain" not in out, out
    assert f"pm-data fetch {ex.wallet}" in flow.text("stage_c_qc_report.md")
    assert flow.load() == 0 and flow.cmd("export") == 0


def test_an_account_with_two_wallets_is_told_what_helps(flow, ex, capsys):
    """一个账户名下有两个钱包，现金余额没法核对；官方统计只是比数据流新。过一会儿重新拉取就能比笔数，再核对多少次都没有用。"""
    c = small(ex)
    ex.trade(NOW - 500, c, 0, "SELL", 20, "0.7")
    other = ex.trade(T0 + 500, c, 1, "BUY", 20, "0.2")
    for r in (*ex.activity, *ex.trades):
        if r["transaction_hash"] == other:
            r["proxy_wallet"] = "0x" + "a2" * 20
    refreshed_at(ex, NOW - 300)
    flow.load()
    assert flow.verify() == 3
    capsys.readouterr()
    assert flow.cmd("export") == 4
    out = capsys.readouterr().out
    assert "多个钱包" in out and f"pm-data fetch {ex.wallet}" in out and "再执行 pm-data verify-chain" not in out, out
    flow.now = NOW + 3600
    refreshed_at(ex, NOW + 1800)
    assert flow.load() == 0 and flow.cmd("export") == 0


def test_a_run_with_a_window_is_told_to_keep_its_options(flow, ex, capsys, monkeypatch):
    """run --since 中途被杀：照提示执行时要带上原来的参数，不然会变成拉全部历史。"""
    busy_wallet(ex)
    kill = kill_build(monkeypatch, "账本写到一半")
    assert flow.cmd("run", "--since", "2026-05-01", "--sample", "0") == 130 and kill.done
    capsys.readouterr()
    assert flow.cmd("export") == 4
    out = capsys.readouterr().out
    assert f"pm-data run {ex.wallet}" in out and "带了哪些参数" in out, out


def test_gas_already_fetched_survives_an_interruption(flow, ex, monkeypatch):
    """chain-recover 重写逐交易的对照结果时被杀：以前取到的 gas 只存在那张表里，不能丢。"""
    busy_wallet(ex)
    assert flow.load() == 0 and flow.verify() == 0
    assert flow.cmd("verify-chain", "--sample", "5") == 0
    gas = "SELECT COUNT(gas_used) FROM chain_tx_checks"
    before = flow.one(gas)
    assert before
    kill = Kill(monkeypatch, Storage, "insert_rows", when=lambda self, tbl, rows, *a: tbl == "chain_tx_checks")
    assert flow.cmd(*RECOVER) == 130 and kill.done
    assert flow.one(gas) == before


def test_the_close_of_a_day_with_a_conversion_is_the_last_position(cfg):
    """同一天里买 500、转换走 400、卖出 60，当天收盘是 40。转换那一行的市场编号是事件编号，以前同一个代币分成两行，取哪一行不一定。"""
    from pm_data.build.ledger import _daily_tables
    st, w, day = Storage(cfg), "0x" + "a1" * 20, "2026-05-01"
    for seq, (c, size) in enumerate([("市场", 500), ("事件", 100), ("市场", 40)], 1):
        st.execute("INSERT INTO positions_event_driven_costed (as_of_timestamp_utc, wallet, token_id, condition_id, position_size, "
                   "avg_cost_usdc, seq) VALUES (?, ?, 't', ?, ?, 0.5, ?)", [f"{day} 0{seq}:00:00", w, c, size, seq])
    _daily_tables(st, w, D("0.01"))
    assert st.rows("SELECT CAST(date_utc AS VARCHAR), condition_id, position_size FROM positions_snapshot_daily") == [(day, "市场", D(40))]
    st.close()

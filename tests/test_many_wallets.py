"""一条命令写了几个钱包：一个出错不拦住后面的；从链上补回的成交查不到是哪个市场时，照样对账、导出。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import csv
from decimal import Decimal as D

import httpx
import pytest

from pm_data import cli
from pm_data.http import DiskSpaceError
from tests.fixtures.fakeapi import NOW, T0, FakeExchange, FakeRouter
from tests.fixtures.flow import Flow
from tests.test_cli_misc import patched_cli
from tests.test_truth import small

A, B, C = ("0x" + x * 20 for x in ("a1", "b2", "c3"))


class Wallets:
    """几个钱包共用一个数据目录，像用户那样把它们写在同一条命令里。"""

    def __init__(self, monkeypatch, tmp_path, *wallets: str):
        self.data = tmp_path / "d"
        self.ex = {w: FakeExchange(w, tx_base=1000 * i) for i, w in enumerate(wallets, 1)}
        for i, ex in enumerate(self.ex.values()):
            small(ex)
            ex.deposit(T0 + 5000 + i, 7)
        router = FakeRouter(*self.ex.values())
        self.router = router
        handler = router.handler

        def by_owner(request: httpx.Request) -> httpx.Response:
            """问余额的请求交给被问的那个钱包的交易所（FakeRouter 一律交给第一个）。"""
            body = request.content.decode() if request.method == "POST" else ""
            owner = next((ex for w, ex in self.ex.items() if "eth_call" in body and w[2:] in body), None)
            return owner.handler(request) if owner else handler(request)
        router.handler = by_owner
        patched_cli(monkeypatch, router)
        monkeypatch.setattr("pm_data.http.TokenBucket.acquire", lambda self, n=1.0: 0.0)
        for mod in ("incremental", "collectors.data_api", "verify_chain"):
            monkeypatch.setattr(f"pm_data.{mod}.now_unix", lambda: NOW)

    def down(self, wallet: str, path: str = "/v2/positions") -> None:
        """这个钱包的这个接口一直返回 500。"""
        self.ex[wallet].fail_plan[path] = list(range(1, 10_000))

    def cmd(self, *args: str) -> int:
        return cli.main(["--data-dir", str(self.data), "-q", *args])

    def exported(self) -> set[str]:
        return {p.name for p in (self.data / "export").glob("*")} if (self.data / "export").exists() else set()


@pytest.fixture
def three(monkeypatch, tmp_path):
    return Wallets(monkeypatch, tmp_path, A, B, C)


def test_a_wallet_whose_interface_fails_does_not_stop_the_others(three, capsys):
    """中间一个钱包的持仓接口一直 500：前后两个照常做完并导出，最后说清楚哪一个没有做完；退出码 3。"""
    three.down(B)
    assert three.cmd("run", A, B, C, "--seed", "1") == 3
    out = capsys.readouterr()
    assert three.exported() == {A, C}
    assert "HTTP 500" in out.err and B in out.err and A not in out.err and C not in out.err
    assert "没有做完" in out.err and "3 个钱包里有 1 个" in out.err


@pytest.mark.parametrize("command", ["fetch", "markets", "build"])
def test_the_separate_steps_also_go_on(three, capsys, command):
    path = {"fetch": "/v2/positions", "markets": "/markets", "build": ""}[command]
    if command != "fetch":
        assert three.cmd("fetch", A, B, C) == 0
    if command == "build":
        assert three.cmd("markets", A, B, C) == 0
        real = cli.do_build

        def broken(app, wallet, **kw):
            if wallet == A:
                raise RuntimeError("写到一半出了错")
            return real(app, wallet, **kw)
        cli.do_build = broken
    elif command == "markets":                       # 查市场的请求不带钱包：第一个钱包要的市场查不到，后面的能查到
        real_markets, n = three.router.handler, [0]

        def handler(request):
            if request.url.path == "/markets":
                n[0] += 1
                if n[0] <= 12:
                    return httpx.Response(500, json={"error": "boom"})
            return real_markets(request)
        three.router.handler = handler
    else:
        three.down(A, path)
    capsys.readouterr()
    try:
        code = three.cmd(command, A, B, C)
    finally:
        if command == "build":
            cli.do_build = real
    out = capsys.readouterr()
    assert code == (1 if command == "build" else 3), out
    assert A in out.err and "没有做完" in out.err
    assert out.out.count(B[:6]) and out.out.count(C[:6])                 # 后面两个钱包照常有各自的结果


def test_the_exit_code_when_wallets_end_differently(three, capsys):
    """程序出错（1）比接口不可用（3）要紧，两者都比“没有达标”（4）要紧：没有做完的，不能只当成数据质量问题。"""
    assert cli.overall([0, 0]) == 0 and cli.overall([0, 4]) == 4 and cli.overall([3, 4]) == 4
    assert cli.overall([0, 4], [3]) == 3 and cli.overall([4], [3, 1]) == 1 and cli.overall([], [3]) == 3


def test_one_wallet_reports_its_error_as_before(three, capsys):
    three.down(A)
    assert three.cmd("run", A) == 3
    err = capsys.readouterr().err
    assert err.startswith("接口不可用（HTTP 500）") and "个钱包里" not in err


@pytest.mark.parametrize("stop, code", [(KeyboardInterrupt(), 130), (DiskSpaceError("只剩 1 GB"), 1)], ids=["Ctrl-C", "磁盘满了"])
def test_an_interrupt_or_a_full_disk_stops_everything(three, monkeypatch, capsys, stop, code):
    """Ctrl-C 和磁盘空间不足不是某一个钱包的问题：马上停下，后面的钱包不再开始。"""
    seen = []

    def fetch(app, wallet, *a, **kw):
        seen.append(wallet)
        raise stop
    monkeypatch.setattr(cli, "do_fetch", fetch)
    assert three.cmd("fetch", A, B, C) == code and seen == [A]


def test_a_wrong_argument_is_reported_before_any_wallet_starts(three, capsys):
    assert three.cmd("fetch", A, "0x123") == 2 and three.cmd("fetch", A, B, "--since", "foo") == 2
    err = capsys.readouterr().err
    assert "参数错误" in err and "foo" in err and "没有做完" not in err
    assert not three.ex[A].calls


# ------------------------------------------------------------------ 补回的成交查不到是哪个市场
def nameless(ex: FakeExchange, official: bool) -> tuple[str, str]:
    """接口漏掉的一笔成交由链上补回，而 Gamma 查不到它的市场。official：官方的持仓里有这个代币（那就知道是哪个市场）。"""
    small(ex)
    ex.redeem(T0 + 200, next(iter(ex.markets)), 0, 100, 100)
    c = ex.market(2, "btc-updown-5m-1780000500", prices=("1", "0"))
    tx = ex.trade(T0 + 1000, c, 0, "BUY", 50, "0.4", usdc="20.4", in_api=False)
    ex.deposit(T0 + 5000, 5)
    real = ex._markets

    def markets(q):
        keep = ex.markets
        ex.markets = {k: v for k, v in keep.items() if k != c}
        try:
            return real(q)
        finally:
            ex.markets = keep
    ex._markets = markets
    if official:
        rows = ex.official_positions

        def positions():
            token = ex.tokens(c)[0]
            return rows() + [{**rows()[0], "token_id": token, "condition_id": c, "current_size": 50.0, "total_size": 50.0,
                              "total_cost_usdc": 20.4, "current_price": 1.0, "current_value": 50.0, "realized_pnl": 0.0,
                              "unrealized_pnl": 29.6, "total_pnl": 29.6, "status": "REDEEMABLE", "redeemable": True,
                              "slug": "btc-updown-5m-1780000500", "event_slug": "btc-updown-5m-1780000500",
                              "opposite_token_id": ex.tokens(c)[1]}]
        ex.official_positions = positions
    return tx, c


@pytest.mark.parametrize("official", [False, True], ids=["官方也没有它", "官方的持仓里有它"])
def test_a_restored_fill_of_an_unknown_market_is_reconciled_and_exported(monkeypatch, tmp_path, ex, capsys, official):
    """以前按市场编号排序时，没有市场编号的那一行让 reconcile 直接崩溃：run 既不导出，也不写运行清单。"""
    tx, c = nameless(ex, official)
    flow = Flow(monkeypatch, tmp_path, ex)
    code = flow.cmd("run", "--seed", "1")
    out = capsys.readouterr()
    assert "TypeError" not in out.err and "运行错误" not in out.err, out.err
    assert code in (0, 4)
    said = [ln for ln in out.out.splitlines() if ln.startswith("  完整性：")][-1]
    report = (flow.data / "reports" / ex.wallet / "data_integrity_report.md").read_text(encoding="utf-8")
    if official:                                       # 知道是哪个市场：不能说不知道
        assert "查不到是哪个市场" not in out.out + report and said.startswith("  完整性：完整"), said
    else:                                              # 有一笔的盈亏归不到市场，手里的份额也没有计价：不能写“完整”
        assert said.startswith("  完整性：成交齐全，但有代币不知道是哪个市场") and "补回的 1 个代币查不到是哪个市场" in said, said
        assert "- 结论：**成交齐全，但有代币不知道是哪个市场**（从链上补回的 1 个代币查不到" in report
    assert (flow.data / "export" / ex.wallet / "trades.csv").exists() and list((flow.data / "manifests").glob("*.json"))
    with open(flow.data / "reports" / ex.wallet / "reconciliation.csv", encoding="utf-8", newline="") as fh:
        rows = {r["market"]: r for r in csv.DictReader(fh)}
    token = ex.tokens(c)[0]
    if official:                                       # 官方的持仓写着它是哪个市场：两边并成一行去比
        assert set(rows) == {next(iter(ex.markets)), c} and D(rows[c]["official_usdc"]) == D("29.6")
        assert D(rows[c]["ours_usdc"]) == D("29.6") and rows[c]["reason"] == "ok"
    else:
        row = rows[f"token:{token}"]
        assert "查不到" in row["detail"] and D(row["official_usdc"]) == 0
    assert flow.cmd("reconcile") == flow.cmd("reconcile", "--offline")

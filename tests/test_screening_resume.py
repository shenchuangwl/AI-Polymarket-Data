"""钱包筛选（pm-data screen）：续跑时的清理、连续失败、点名重算，以及报告表格。SYNTHETIC TEST FIXTURE（钱包、市场和金额都是编造的）。"""
from __future__ import annotations

import re
from decimal import Decimal as D

import httpx
import pytest

from tests.fixtures.fakeapi import FakeExchange, FakeRouter
from tests.test_screening import tf_wallet
from tests.test_screening_r3 import big_wallet, fail_wallets, http_500, leaderboard, rows_left
from tests.test_screening_review import (Answer, OfficialCurve, interrupt_on, partial_lines, pm,  # noqa: F401
                                         three_wallets)


def raw_dir(run, wallet: str):
    return run.data / "raw" / wallet


# ============================================================================ 续跑补做清理：使用者要留的数据不能删
def test_details_kept_on_one_resume_survive_the_next_one(pm):
    """续跑时可以重新给 --keep-raw。那一次算的钱包，明细和原始响应要一直留着：之后不带 --keep-raw 再续跑一次，不能当成
    “上次没做完的清理”删掉。"""
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    res = pm(router, [a, b, c], "--preset", "crypto5m", "--max-full", "1")
    kept = pm(router, [], "--resume", res.out_dir.name, "--max-full", "2", "--keep-raw", data=res.data)
    assert kept.results[b]["status"] == "selected" and rows_left(res.data, c) == {}
    details = rows_left(res.data, b)
    assert details["api_trades"] == 100 and details["fact_trades"] == 50 and any(raw_dir(res, b).iterdir())
    last = pm(router, [], "--resume", res.out_dir.name, "--max-full", "3", data=res.data)
    assert last.code == 0 and last.results[a]["status"] == "selected" and rows_left(res.data, a) == {}
    assert rows_left(res.data, b) == details and any(raw_dir(res, b).iterdir())


def test_details_kept_by_a_redo_survive_the_next_resume(pm, tmp_path):
    """--redo 加 --keep-raw：为了留下几个钱包的明细而重算它们。"""
    exs, router = three_wallets()
    wallets = [ex.wallet for ex in exs]
    res = pm(router, wallets, "--preset", "crypto5m")
    assert [rows_left(res.data, w) for w in wallets] == [{}] * 3
    (tmp_path / "keep.txt").write_text(wallets[1] + "\n", encoding="utf-8")
    pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "keep.txt"), "--keep-raw", data=res.data)
    details = rows_left(res.data, wallets[1])
    assert details["api_trades"] == 100
    assert pm(router, [], "--resume", res.out_dir.name, data=res.data).code == 0
    assert rows_left(res.data, wallets[1]) == details


def test_details_kept_after_continuing_an_interrupted_fetch_survive_too(pm):
    """第一次运行时拉到一半出错，拉取的编号还开着；带 --keep-raw 续跑接着拉，沿用的是第一次的编号。只按编号认不出来。"""
    exs, router = three_wallets()
    wallets = [ex.wallet for ex in exs]
    c = wallets[2]
    down = Answer(router, lambda path, q: path == "/v2/activity" and q.get("user") == c,
                  lambda: httpx.Response(500, json={"error": "boom"}))
    res = pm(down, wallets, "--preset", "crypto5m")
    assert res.results[c]["reason_codes"] == ["full_history_failed"] and rows_left(res.data, c)["api_trades"] == 100
    kept = pm(router, [], "--resume", res.out_dir.name, "--keep-raw", data=res.data)
    details = rows_left(res.data, c)
    assert kept.results[c]["status"] == "selected" and details["api_activity"] == 50
    assert pm(router, [], "--resume", res.out_dir.name, data=res.data).code == 0
    assert rows_left(res.data, c) == details


def test_what_the_user_fetched_after_a_window_was_too_large_is_not_deleted(pm, monkeypatch, tmp_path):
    """边拉边数的钱包超过 recent_max_fills 就停下来，那次拉取不会再接着做，要记为结束。原来它一直是“进行中”：使用者随后自己
    执行 pm-data fetch 会沿用那个编号，下一次续跑就把他自己拉的数据当成筛选留下的删掉。"""
    from pm_data import cli
    real, run_ids = cli.App.__init__, iter(["20261214T000000Z", "20261214T000100Z", "20261214T000200Z"])

    def init(app, *args, **kw):
        real(app, *args, **kw)
        app.run_id = next(run_ids)
    monkeypatch.setattr(cli.App, "__init__", init)
    ex = big_wallet([600] * 10)                                  # 窗口里 50 笔
    curve = OfficialCurve(ex, lambda points: points[-18:])       # 官方曲线太短：没有预估，边拉边数
    conf = "screen: {recent_max_fills: 49}\n"
    res = pm(curve, [ex.wallet], "--preset", "crypto5m", overrides=conf)
    assert res.results[ex.wallet]["reason_codes"] == ["too_large_even_for_recent_window"]
    assert rows_left(res.data, ex.wallet) == {}
    assert cli.main(["--config", str(tmp_path / "test.yaml"), "--data-dir", str(res.data), "-q", "fetch", ex.wallet]) == 0
    fetched = rows_left(res.data, ex.wallet)
    assert fetched["api_activity"] == 50 and fetched["api_trades"] == 100
    again = pm(curve, [], "--resume", res.out_dir.name, data=res.data, overrides=conf)
    assert again.code == 0 and rows_left(res.data, ex.wallet) == fetched


# ============================================================================ 开头连续失败：续跑时
def failing_and_good(n_bad: int):
    """n_bad 个地址排在前面的钱包，加 3 个能入选的钱包。返回 (坏的地址, 好的地址, 路由)。"""
    bad = [big_wallet([600], byte, first_market=1000 + byte * 10) for byte in range(0x11, 0x11 + n_bad)]
    good = [big_wallet([6000 + 100 * i] * 10, byte, first_market=1 + 100 * i)
            for i, byte in enumerate((0xa1, 0xb2, 0xc3))]
    return [ex.wallet for ex in bad], [ex.wallet for ex in good], FakeRouter(*bad, *good)


ONE_THREAD = "screen: {threads: 1}\n"


def test_wallets_that_always_fail_do_not_stop_every_resume(pm, monkeypatch):
    """9 个固定出错的钱包：第一轮在第二步被中断。续跑时它们排在最后重试、不算“开头连续失败”，其余钱包照常做第二步；
    以后再怎么续跑也一样。原来 8 个固定出错的钱包让每一次 --resume 都停在快速筛，第二步永远做不到。"""
    bad, good, router = failing_and_good(9)
    errors: dict[str, Exception] = {}
    seen = fail_wallets(monkeypatch, "quick_screen", errors)
    interrupt_on(monkeypatch, "recent_metrics", 1)
    errors.update(dict.fromkeys(bad, ValueError("always")))
    res = pm(router, bad + good, "--preset", "crypto5m", overrides="screen: {threads: 1, fail_fast_after: 0}\n")
    assert res.code == 1 and [res.results[w]["reason_codes"] for w in good] == [["not_evaluated_run_interrupted"]] * 3
    for _ in range(2):
        seen.clear()
        again = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides=ONE_THREAD)
        assert again.code == 0, again.err
        assert sorted(seen) == bad                               # 出过错的每次都重试，没有哪个被跳过
        assert [again.results[w]["status"] for w in good] == ["selected"] * 3
        assert "9 个钱包出错" in again.out and "被中断" not in again.report


def test_a_dead_api_still_stops_a_resume_early(pm):
    """接口整体不可用时续跑：以前没试过的钱包先试，开头连续 8 个失败照样停下来，不把剩下的都试一遍。"""
    exs = [big_wallet([600], byte, first_market=byte * 10) for byte in range(0x11, 0x11 + 20)]
    router, wallets = FakeRouter(*exs), sorted(ex.wallet for ex in exs)
    res = pm(http_500(router), wallets, "--preset", "crypto5m", overrides=ONE_THREAD)
    assert res.code == 3 and [ln["wallet"] for ln in partial_lines(res)] == wallets[:8]
    again = pm(http_500(router), [], "--resume", res.out_dir.name, data=res.data, overrides=ONE_THREAD)
    assert again.code == 3 and "连续 8 个" in again.err
    assert [ln["wallet"] for ln in partial_lines(again)[8:]] == wallets[8:16]        # 先试没试过的
    third = pm(router, [], "--resume", res.out_dir.name, data=res.data, overrides=ONE_THREAD)
    assert third.code == 0 and [ln["wallet"] for ln in partial_lines(third)[16:36]] == wallets[16:] + wallets[:16]


# ============================================================================ 点名重算的钱包不受个数上限影响
@pytest.mark.parametrize("limits", ["target_selected: 2", "full_history_max_wallets: 1"])
def test_wallets_named_for_a_redo_are_evaluated_whatever_the_limits(pm, monkeypatch, limits):
    """第二步按盈利排：c（待人工）、b（入选）、a（待人工）。--redo-review 点名 c 和 a，两个都要重算出新结果；原来 c 变成入选之后
    就达到了上限，a 不再评估，而它的旧结果已经作废，盈利一栏变成空的。"""
    import pm_data.screening as screening
    exs, _ = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    router = leaderboard(*exs)                                   # 两个上限只对发现式筛选起作用
    real, broken = screening.full_metrics, {a, c}

    def full_metrics(app, wallet, *rest):
        r = real(app, wallet, *rest)
        if wallet in broken:
            r.update(status="needs_review", reason_codes=["data_incomplete"], reason_detail="接口缺了一笔")
        return r
    monkeypatch.setattr(screening, "full_metrics", full_metrics)
    res = pm(router, [], "--preset", "crypto5m", "--leaderboard",
             overrides="screen: {target_selected: 0, full_history_max_wallets: 0}\n")
    assert [res.results[w]["status"] for w in (a, b, c)] == ["needs_review", "selected", "needs_review"], res.err
    broken.clear()
    again = pm(router, [], "--resume", res.out_dir.name, "--redo-review", data=res.data,
               overrides=f"screen: {{{limits}}}\n")
    r = again.results
    assert again.code == 0 and [r[w]["status"] for w in (a, b, c)] == ["selected"] * 3, (again.err, r[a])
    assert D(r[a]["net_profit_realized_usdc"]) == D(60000)


def test_a_redo_that_was_interrupted_is_still_exempt_from_the_limits(pm, monkeypatch, tmp_path):
    """点名重算到一半被打断，再续跑时不用重写 --redo：没算完的仍然是被点名的，照样不受 --max-full 限制。"""
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    res = pm(router, [a, b, c], "--preset", "crypto5m")
    (tmp_path / "redo.txt").write_text(f"{a}\n{b}\n", encoding="utf-8")
    interrupt_on(monkeypatch, "full_metrics", 1)
    stopped = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "redo.txt"), "--max-full", "1",
                 data=res.data)
    assert stopped.code == 1 and stopped.results[b]["reason_codes"] == ["not_evaluated_run_interrupted"]
    again = pm(router, [], "--resume", res.out_dir.name, "--max-full", "1", data=res.data)
    assert again.code == 0 and [again.results[w]["status"] for w in (a, b, c)] == ["selected"] * 3


def test_a_large_wallet_named_for_a_redo_is_evaluated_beyond_the_large_wallet_limit(pm, tmp_path):
    exs = [big_wallet([600 + 100 * i] * 10, byte, first_market=1 + 100 * i) for i, byte in enumerate((0xa1, 0xb2, 0xc3))]
    router, wallets = FakeRouter(*exs), [ex.wallet for ex in exs]
    res = pm(router, wallets, "--preset", "crypto5m")
    assert [res.results[w]["status"] for w in wallets] == ["selected"] * 3
    (tmp_path / "redo.txt").write_text(wallets[0] + "\n", encoding="utf-8")        # 官方近期盈亏最低的一个
    again = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "redo.txt"), data=res.data,
               overrides="screen: {large_wallet_max: 1}\n")
    assert again.code == 0 and [again.results[w]["status"] for w in wallets] == ["selected"] * 3


def test_limits_still_hold_for_wallets_that_were_not_named(pm, tmp_path):
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    res = pm(router, [a, b, c], "--preset", "crypto5m", "--max-full", "1")
    (tmp_path / "redo.txt").write_text(c + "\n", encoding="utf-8")
    again = pm(router, [], "--resume", res.out_dir.name, "--redo", str(tmp_path / "redo.txt"), "--max-full", "1",
               data=res.data)
    assert again.results[c]["status"] == "selected"
    assert [again.results[w]["reason_codes"] for w in (a, b)] == [["full_history_not_run"]] * 2
    assert "另有 2 个通过快速筛的没有评估" in again.report


# ============================================================================ 报告表格：每一行的格数都和表头一样
def table_cells(line: str) -> int:
    return len(re.findall(r"(?<!\\)\|", line)) - 1


def test_every_row_of_every_table_in_the_report_has_as_many_cells_as_its_head(pm):
    """官方接口出 HTTP 错误的钱包固定有两个原因代码。原来用竖线连接后直接放进表格，那一行整行错位：错误说明跑到盈利一列。"""
    exs, router = three_wallets()
    a, b, c = [ex.wallet for ex in exs]
    loser = FakeExchange("0x" + "d4" * 20, tx_base=9 * 10 ** 6)
    tf_wallet(loser, [-600] * 10, first_market=901)
    down = http_500(FakeRouter(*exs, loser), lambda path, q: path == "/v2/user-stats" and q.get("user") == a)
    res = pm(down, [a, b, c, loser.wallet], "--preset", "crypto5m")
    assert res.results[a]["reason_codes"] == ["quick_failed", "official_data_unavailable"]
    tables, head = 0, 0
    for line in res.report.splitlines():
        if not line.startswith("|"):
            head = 0
            continue
        tables += int(not head)
        head = head or table_cells(line)
        assert table_cells(line) == head, line
    assert tables >= 3
    row = next(ln for ln in res.report.splitlines() if ln.startswith(f"| `{a}`"))
    assert "| quick_failed、official_data_unavailable |" in row

"""持仓快照不能跨命令沿用；时间窗口里，窗口之前买入的仓位不是错误；没翻完的持仓由下一条命令接着翻。
SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import httpx
import pytest

from pm_data import cli, dq
from pm_data.build.ledger import build_ledger
from pm_data.build.trades import build_fact_trades
from pm_data.http import HttpError
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import NOW, T0, FakeExchange, page_at


# ============================================================================ B2
def window_story(ex: FakeExchange) -> tuple[str, str]:
    a = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    b = ex.market(2, "eth-updown-5m-1780000200", prices=("1", "0"))
    ex.trade(T0 + 10, a, 0, "BUY", 5, "0.5")              # 窗口之前买入
    ex.trade(T0 + 20, b, 0, "BUY", 4, "0.5")
    ex.trade(T0 + 5000, a, 0, "SELL", 5, "0.7")           # 窗口内卖出
    ex.redeem(T0 + 6000, b, 0, 4, 4)                      # 窗口内赎回
    return a, b


def test_window_run_records_positions_opened_before_the_window_as_info(cfg, ex):
    """窗口之前买入、窗口内卖出或赎回：窗口模式下是预期现象，类型 position_opened_before_window，级别 info。"""
    window_story(ex)
    e = make_env(cfg, ex)
    e.data.fetch_wallet(ex.wallet, T0 + 1000, end=NOW, parallel=1)
    e.gamma.markets_by_conditions(list(ex.markets))
    pairing = build_fact_trades(e.storage, e.cfg, ex.wallet, "t1")
    s = build_ledger(e.storage, e.cfg, ex.wallet, "t1", window_only=True)
    rows = e.storage.dicts("SELECT kind, severity, detail FROM anomalies_full WHERE wallet = ? ORDER BY ts",
                           [ex.wallet])
    assert [(r["kind"], r["severity"]) for r in rows] == [("position_opened_before_window", "info")] * 2
    assert all("窗口之前" in r["detail"] and "不是数据缺口" in r["detail"] for r in rows)
    assert e.storage.count("anomalies_full", "kind = 'negative_position'") == 0
    assert s["negative_positions"] == 2 and s["positions_opened_before_window"] == 2
    rep = dq.integrity(e.storage, e.cfg, ex.wallet, (T0 + 1000, NOW), pairing)
    md = dq.integrity_markdown({**rep, "anomaly_counts": [("position_opened_before_window", "info", 2)]})
    assert "position_opened_before_window（info）：2 条" in md
    assert "窗口之前买入、窗口内卖出或赎回的代币" in md and "不是数据缺口" in md
    e.storage.close()


def test_full_history_run_still_records_a_missing_buy_as_a_negative_position_error(cfg, ex):
    """全历史模式不变：卖出的份额账上没有，仍然是 negative_position，级别 error。"""
    a = ex.market(1, "btc-updown-5m-1780000200", prices=("1", "0"))
    ex.trade(T0 + 10, a, 0, "BUY", 5, "0.5", in_api=False)      # 接口漏掉的买入
    ex.trade(T0 + 5000, a, 0, "SELL", 5, "0.7")
    e = make_env(cfg, ex)
    out, pairing, s = run_pipeline(e, ex.wallet)
    rows = e.storage.rows("SELECT kind, severity FROM anomalies_full WHERE wallet = ?", [ex.wallet])
    assert rows == [("negative_position", "error")]
    assert s["negative_positions"] == 1 and s["positions_opened_before_window"] == 0
    md = dq.integrity_markdown({**dq.integrity(e.storage, e.cfg, ex.wallet, None, pairing),
                                "anomaly_counts": [("negative_position", "error", 1)]})
    assert "窗口之前买入" not in md
    e.storage.close()


def test_scope_file_of_a_window_export_explains_positions_opened_before_the_window(monkeypatch, tmp_path):
    ex = FakeExchange()
    window_story(ex)
    real = cli.ApiClient
    monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(cfg, transport=httpx.MockTransport(ex.handler),
                                                                 sleep=lambda s: None, **kw))
    monkeypatch.setattr("pm_data.incremental.now_unix", lambda: NOW)
    monkeypatch.setattr("pm_data.collectors.data_api.now_unix", lambda: NOW)
    data = str(tmp_path / "d")
    assert cli.main(["--data-dir", data, "-q", "fetch", ex.wallet, "--since", str(T0 + 1000)]) == 0
    assert cli.main(["--data-dir", data, "-q", "markets", ex.wallet]) == 0
    assert cli.main(["--data-dir", data, "-q", "build", ex.wallet, "--offline"]) == 0
    assert cli.main(["--data-dir", data, "-q", "export", ex.wallet, "--format", "csv"]) == 0
    scope = (tmp_path / "d" / "export" / ex.wallet / "SCOPE.txt").read_text(encoding="utf-8")
    assert "仅时间窗口" in scope and "position_opened_before_window" in scope and "不是数据缺口" in scope
    report = (tmp_path / "d" / "reports" / ex.wallet / "data_integrity_report.md").read_text(encoding="utf-8")
    assert "position_opened_before_window（info）：2 条" in report and "窗口之前买入" in report


# ============================================================================ B1
def test_finished_positions_snapshot_is_not_reused_by_a_later_command(cfg, ex):
    """上一条命令取完了持仓、拉数据流时中断；下一条命令沿用它的拉取编号续传数据流。持仓不能沿用旧的那批：
    数据流是这次重新拉到现在的，持仓也要重新取。"""
    a = ex.market(1, "btc-updown-5m-1780000200", closed=False)
    ex.trade(T0 + 10, a, 0, "BUY", 5, "0.5")
    e1 = make_env(cfg, ex, run_id="r1")
    ex.fail_plan["/v2/activity"] = [1, 2, 3]                  # 持仓取完之后，活动流一直失败
    with pytest.raises(HttpError):
        e1.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert e1.storage.count("api_positions", "status_query = 'OPEN'") == 1
    b = ex.market(2, "eth-updown-5m-1780000200", closed=False)
    ex.trade(NOW + 100, b, 0, "BUY", 3, "0.5")                # 两条命令之间钱包又买了一个新市场
    e2 = make_env(cfg, ex, run_id="r1", storage=e1.storage)   # 新的命令，沿用中断的那次拉取编号（cli.fetch_run_id）
    n_before = len([1 for p, q in ex.calls if p == "/v2/positions"])
    out = e2.data.fetch_wallet(ex.wallet, "all", end=NOW + 1000, parallel=1)
    assert len([1 for p, q in ex.calls if p == "/v2/positions"]) > n_before       # 持仓重新取了
    assert out["positions_open"] == 2 == e2.storage.count("api_positions", "status_query = 'OPEN'")
    assert e2.storage.count("api_trades", "variant = 'all'") == 2
    e1.client.close()
    e2.client.close()
    e1.storage.close()


def _one_open_five_closed(ex: FakeExchange) -> None:
    """1 个没平的仓位，5 个已平的。每页 2 行时，第 1 次请求取完没平的，第 2 次是已平的第一页。"""
    for i in range(6):
        m = ex.market(i + 1, f"btc-updown-5m-{1780000200 + 300 * i}", closed=i > 0)
        ex.trade(T0 + 10 + i, m, 0, "BUY", 5, "0.5")
        if i:
            ex.redeem(T0 + 900 + i, m, 0, 5, 5 + i)


CLOSED_PAGE_2 = [3, 4, 5]                                     # 已平的第二页一直失败（重试用完）
FROM_THE_START = [("OPEN", None), ("CLOSED", None), ("CLOSED", "2:2"), ("CLOSED", "4:2")]


def _position_calls(ex: FakeExchange, since: int = 0) -> list[dict]:
    return [q for p, q in ex.calls if p == "/v2/positions"][since:]


def _asked(calls: list[dict]) -> list[tuple[str, str | None]]:
    return [(q["status"], page_at(q)) for q in calls]


def test_positions_are_still_resumed_from_the_failed_page_within_one_command(cfg):
    """同一条命令里中断后重试：已平的仓位从失败那一页的游标继续，不从头翻；没平的（小的那一半）重新取。"""
    ex = FakeExchange()
    _one_open_five_closed(ex)
    e = make_env(cfg.with_overrides({"apis.data.positions_page_size": 2}), ex, run_id="r1")
    ex.fail_plan["/v2/positions"] = list(CLOSED_PAGE_2)
    with pytest.raises(HttpError):
        e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    n_before = len(_position_calls(ex))
    out = e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)             # 同一个采集器，同一条命令
    assert _asked(_position_calls(ex, n_before)) == [("OPEN", None), ("CLOSED", "2:2"), ("CLOSED", "4:2")]
    assert (out["positions_open"], out["positions_closed"], out["positions_resumed"]) == (1, 5, True)
    e.client.close()
    e.storage.close()


# ============================================================================ 持仓续传跨命令
def test_an_unfinished_positions_pull_is_resumed_by_the_next_command(cfg):
    """大钱包翻已平的仓位时中断：下一条命令（新的进程、新的采集器）从失败那一页的游标继续，不从头翻。
    修复前快照编号每个进程新生成，命令行里的续传实际不生效。"""
    ex = FakeExchange()
    _one_open_five_closed(ex)
    c = cfg.with_overrides({"apis.data.positions_page_size": 2})
    e1 = make_env(c, ex, run_id="r1")
    ex.fail_plan["/v2/positions"] = list(CLOSED_PAGE_2)
    with pytest.raises(HttpError):
        e1.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    run = e1.storage.dicts("SELECT run_id, status, started_at_utc FROM wallet_runs WHERE wallet = ? AND "
                           "command = 'positions'", [ex.wallet])
    e1.client.close()
    n = len(_position_calls(ex))
    e2 = make_env(c, ex, run_id="r2", storage=e1.storage)     # 下一条命令
    out = e2.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert _asked(_position_calls(ex, n)) == [("OPEN", None), ("CLOSED", "2:2"), ("CLOSED", "4:2")]      # 接着失败的那一页
    assert (out["positions_open"], out["positions_closed"]) == (1, 5)
    assert len(run) == 1 and run[0]["status"] == "running" and run[0]["started_at_utc"] is not None       # 编号和开始时间进了库
    assert out["positions_resumed"] is True
    done = e2.storage.dicts("SELECT run_id, status FROM wallet_runs WHERE wallet = ? AND command = 'positions'",
                            [ex.wallet])
    assert done == [{"run_id": run[0]["run_id"], "status": "complete"}]
    assert e2.storage.count("api_positions", "status_query = 'CLOSED'") == 5
    assert e2.storage.count("api_positions", "status_query LIKE '_staging%'") == 0
    # 取完的快照不再沿用（与“上一条命令取完的那批持仓不能沿用”是同一条规矩）
    n = len(_position_calls(ex))
    e3 = make_env(c, ex, run_id="r3", storage=e1.storage)
    out3 = e3.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert _asked(_position_calls(ex, n)) == FROM_THE_START and out3["positions_resumed"] is False
    for e in (e2, e3):
        e.client.close()
    e1.storage.close()


def test_an_unfinished_positions_pull_is_not_resumed_when_it_is_stale(cfg):
    """上一次没取完的持仓，这之后其他数据流重拉过，或者它是太久以前开始的，都不接着取，两半都从第一页取。"""
    from datetime import timedelta
    c = cfg.with_overrides({"apis.data.positions_page_size": 2})
    assert cfg.get("apis.data.positions_resume_max_age_seconds") == 600
    # 其他数据流在那之后重拉过：持仓要与它们是同一批，重新开始
    ex = FakeExchange()
    _one_open_five_closed(ex)
    e1 = make_env(c, ex, run_id="r1")
    ex.fail_plan["/v2/positions"] = list(CLOSED_PAGE_2)
    with pytest.raises(HttpError):
        e1.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    e1.client.close()
    e2 = make_env(c, ex, run_id="r2", storage=e1.storage)
    e2.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1, positions=False)       # 只拉了数据流
    n = len(_position_calls(ex))
    e3 = make_env(c, ex, run_id="r3", storage=e1.storage)
    out = e3.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    assert _asked(_position_calls(ex, n)) == FROM_THE_START and out["positions_resumed"] is False
    assert (out["positions_open"], out["positions_closed"]) == (1, 5)
    for e in (e2, e3):
        e.client.close()
    e1.storage.close()
    # 开始得太久了
    ex2 = FakeExchange()
    _one_open_five_closed(ex2)
    c2 = c.with_data_dir(cfg.data_dir.parent / "old")
    f1 = make_env(c2, ex2, run_id="r1")
    ex2.fail_plan["/v2/positions"] = list(CLOSED_PAGE_2)
    with pytest.raises(HttpError):
        f1.data.fetch_wallet(ex2.wallet, "all", end=NOW, parallel=1)
    started = f1.storage.one("SELECT started_at_utc FROM wallet_runs WHERE command = 'positions'")
    f1.storage.execute("UPDATE wallet_runs SET started_at_utc = ? WHERE command = 'positions'",
                       [started - timedelta(days=2)])
    f1.client.close()
    n = len(_position_calls(ex2))
    f2 = make_env(c2, ex2, run_id="r2", storage=f1.storage)
    out2 = f2.data.fetch_wallet(ex2.wallet, "all", end=NOW, parallel=1)
    assert _asked(_position_calls(ex2, n)) == FROM_THE_START and out2["positions_resumed"] is False
    assert f2.storage.count("api_positions", "status_query = 'CLOSED'") == 5
    assert f2.storage.count("api_positions", "status_query LIKE '_staging%'") == 0     # 旧快照留下的暂存行清掉了
    f2.client.close()
    f1.storage.close()

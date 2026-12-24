"""命令行、配置、定时任务、筛选的候选读取、上传检查脚本。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from pm_data import __version__, cli
from pm_data.clean import is_combo, norm_wallet, parse_updown_slug, row_key
from pm_data.config import default_text, load_config
from pm_data.scheduler import Scheduler, is_due, last_slot
from pm_data.screening import load_candidates
from tests.fixtures.fakeapi import NOW, T0, FakeExchange

ROOT = Path(__file__).resolve().parents[1]


def test_version_and_help(capsys):
    with pytest.raises(SystemExit) as e:
        cli.main(["--version"])
    assert e.value.code == 0 and capsys.readouterr().out.strip() == f"pm-data {__version__}"
    with pytest.raises(SystemExit) as e:
        cli.main(["--help"])
    out = capsys.readouterr().out
    assert e.value.code == 0 and all(c in out for c in ("doctor", "fetch", "markets", "build", "verify-chain",
                                                         "reconcile", "screen", "export", "run", "schedule"))


def test_version_matches_pyproject():
    import tomllib
    with open(ROOT / "pyproject.toml", "rb") as fh:
        assert tomllib.load(fh)["project"]["version"] == __version__


def test_usage_errors_exit_2(capsys, tmp_path):
    with pytest.raises(SystemExit) as e:
        cli.main(["fetch"])
    assert e.value.code == 2
    with pytest.raises(SystemExit) as e:
        cli.main(["nosuchcommand"])
    assert e.value.code == 2
    assert cli.main(["--data-dir", str(tmp_path), "-q", "fetch", "0x123"]) == 2
    assert "不是有效的钱包地址" in capsys.readouterr().err
    assert cli.main(["--data-dir", str(tmp_path), "-q", "export", "0x" + "1" * 40]) == 2      # 还没有构建结果


def patched_cli(monkeypatch, ex):
    real = cli.ApiClient

    def factory(cfg, **kw):
        return real(cfg, transport=httpx.MockTransport(ex.handler), sleep=lambda s: None, **kw)
    monkeypatch.setattr(cli, "ApiClient", factory)


def test_doctor_reports_unreachable_services_with_exit_3(monkeypatch, capsys, tmp_path):
    def down(request):
        raise httpx.ConnectError("connection refused")
    real = cli.ApiClient
    monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(cfg, transport=httpx.MockTransport(down), **kw))
    assert cli.main(["--data-dir", str(tmp_path), "doctor"]) == 3
    out = capsys.readouterr().out
    assert "必需的接口不可用" in out and "[失败] Data API v2" in out


def test_run_end_to_end_through_the_cli(monkeypatch, capsys, tmp_path, cfg):
    ex = FakeExchange()
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.deposit(T0 + 1, 100)
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5", usdc="5.05")
    ex.trade(T0 + 600, c, 0, "SELL", 4, "0.7")
    ex.redeem(T0 + 900, c, 0, 6, 6)
    patched_cli(monkeypatch, ex)
    monkeypatch.setattr("pm_data.incremental.now_unix", lambda: NOW)
    monkeypatch.setattr("pm_data.collectors.data_api.now_unix", lambda: NOW)
    data = tmp_path / "d"
    code = cli.main(["--data-dir", str(data), "-q", "run", ex.wallet, "--seed", "1", "--format", "csv,jsonl"])
    out = capsys.readouterr().out
    assert code == 0, out
    assert "完整性：完整" in out and "现金余额核对 passed" in out and "对账" in out and "达标" in out
    rep = data / "reports" / ex.wallet
    for name in ("data_integrity_report.md", "stage_c_qc_report.md", "reconciliation.csv", "recon_summary.csv",
                 "anomalies_full.csv", "cash_check.json"):
        assert (rep / name).exists(), name
    manifest = json.loads(next((data / "manifests").glob("*.json")).read_text(encoding="utf-8"))
    assert manifest["code_version"] == __version__ and manifest["tables"]["fact_trades"]["rows"] == 2
    assert manifest["command"] == "run" and len(manifest["tables"]["fact_trades"]["sha256"]) == 64
    assert (data / "export" / ex.wallet / "trades.jsonl").exists()
    # 重复执行不新增行
    assert cli.main(["--data-dir", str(data), "-q", "fetch", ex.wallet]) == 0
    assert "新增 0 行" in capsys.readouterr().out


def test_incomplete_data_gives_exit_4_and_no_pnl(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    c = ex.market(1, "btc-updown-15m-1780000200")
    ex.trade(T0 + 10, c, 0, "BUY", 10, "0.5")
    ex.trade(T0 + 20, c, 0, "BUY", 5, "0.5")
    ex.trades.pop()                                           # 两个接口对不上
    patched_cli(monkeypatch, ex)
    monkeypatch.setattr("pm_data.incremental.now_unix", lambda: NOW)
    monkeypatch.setattr("pm_data.collectors.data_api.now_unix", lambda: NOW)
    data = tmp_path / "d"
    assert cli.main(["--data-dir", str(data), "-q", "fetch", ex.wallet]) == 0
    assert cli.main(["--data-dir", str(data), "-q", "markets", ex.wallet]) == 0
    capsys.readouterr()
    assert cli.main(["--data-dir", str(data), "-q", "build", ex.wallet, "--offline"]) == 4
    out = capsys.readouterr().out
    assert "数据不完整" in out and "不给出盈亏" in out and "成交盈亏" not in out
    assert cli.main(["--data-dir", str(data), "-q", "reconcile", ex.wallet, "--offline"]) == 4


def test_defaults_ship_inside_the_package_and_env_wins(tmp_path, monkeypatch):
    assert "duckdb_memory_limit" in default_text("config.yaml") and "fact_trades" in default_text("schema.sql")
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("PM_DATA_DIR=from_env_file\nPOLYGON_RPC_URL=https://rpc.example.invalid/k\n",
                                   encoding="utf-8")
    monkeypatch.delenv("PM_DATA_DIR", raising=False)
    monkeypatch.setenv("POLYGON_RPC_URL", "https://already.example.invalid")
    cfg = load_config()
    assert cfg.data_dir == Path("from_env_file")
    assert cfg.rpc_urls()[0] == "https://already.example.invalid"             # 已有的环境变量优先
    user = tmp_path / "u.yaml"
    user.write_text("storage:\n  duckdb_memory_limit: 256MB\n", encoding="utf-8")
    merged = load_config(user, data_dir=tmp_path / "x")
    assert merged.get("storage.duckdb_memory_limit") == "256MB" and merged.get("storage.duckdb_threads") == 2
    assert merged.data_dir == tmp_path / "x" and merged.ts("fees.v2_cutover") == 1777374120


def test_clean_helpers():
    assert norm_wallet(" 0x" + "AB" * 20 + " ") == "0x" + "ab" * 20
    with pytest.raises(ValueError):
        norm_wallet("0x123")
    assert parse_updown_slug("btc-updown-15m-1772132400") == {"coin": "btc", "timeframe": "15m", "start": 1772132400}
    assert parse_updown_slug("eth-up-or-down-15m-1759999500")["timeframe"] == "15m"        # 旧写法
    assert parse_updown_slug("sol-updown-5m-1792063800")["timeframe"] == "5m"
    assert parse_updown_slug("will-btc-hit-100k") is None
    assert is_combo("0x03" + "a" * 60, "") and not is_combo("0x" + "a" * 64, "") and not is_combo("0x03" + "a" * 60, "s")
    assert row_key("a", 1, None) == row_key("a", 1, None) != row_key("a", 2, None)


def test_scheduler_runs_logs_alerts_and_does_not_rerun_same_slot(cfg, tmp_path):
    alert_log = tmp_path / "alerts.txt"
    script = tmp_path / "alert.py"
    script.write_text("import sys\nopen(sys.argv[1], 'a').write(' '.join(sys.argv[2:4]) + '\\n')\n", encoding="utf-8")
    c = cfg.with_overrides({"schedule.jobs": [{"name": "ok", "every_minutes": 60, "command": ["doctor"]},
                                              {"name": "bad", "every_minutes": 60, "command": ["boom"]}],
                            "schedule.alert_command": [sys.executable, str(script), str(alert_log)]})
    ran = []

    def runner(args, log_path):
        log_path.write_text("log of " + " ".join(args), encoding="utf-8")
        ran.append(args)
        return 0 if args == ["doctor"] else 7
    now = datetime(2026, 12, 24, 10, 30, tzinfo=timezone.utc)
    res = Scheduler(c, runner=runner).run_due(now)
    assert [(r["job"], r["status"]) for r in res] == [("ok", "ok"), ("bad", "failed")]
    assert res[1]["exit_code"] == 7 and res[1]["alerted"] and Path(res[1]["log"]).read_text() == "log of boom"
    assert alert_log.read_text().strip() == "bad 7"                           # 告警命令收到任务名和退出码
    again = Scheduler(c, runner=runner).run_due(now.replace(minute=55))
    assert [r["status"] for r in again] == ["skipped", "skipped"] and len(ran) == 2      # 同一时段不重跑
    later = Scheduler(c, runner=runner).run_due(now.replace(hour=11, minute=5))
    assert [r["status"] for r in later] == ["ok", "failed"]
    daily = {"name": "d", "at": "02:30"}
    assert last_slot(daily, now).isoformat() == "2026-12-24T02:30:00+00:00"
    assert is_due(daily, {}, now) and not is_due(daily, {"d": {"slot": "2026-12-24T02:30:00+00:00"}}, now)


def test_scheduler_subprocess_really_runs_the_cli(cfg, tmp_path):
    c = cfg.with_overrides({"schedule.jobs": [{"name": "ver", "every_minutes": 1, "command": ["--version"]}]})
    res = Scheduler(c, data_dir=str(tmp_path / "d")).run_due()
    assert res[0]["status"] == "ok" and f"pm-data {__version__}" in Path(res[0]["log"]).read_text(encoding="utf-8")


def test_load_candidates_from_text_and_wallet_mentions_csv(tmp_path):
    a, b = "0x" + "1" * 40, "0x" + "2" * 40
    txt = tmp_path / "w.txt"
    txt.write_text(f"# 注释\n{a}\n{a.upper().replace('0X', '0x')}\nnot-a-wallet\n{b}  # 备注\n", encoding="utf-8")
    assert [w for w, _ in load_candidates(str(txt))] == [a, b]
    csvf = tmp_path / "wallet_mentions.csv"
    csvf.write_text(f"wallet,source_url,source_type\n{b},https://x.com/u/status/1,x\n{a},,notion\n{b},,x\n",
                    encoding="utf-8")
    assert [w for w, _ in load_candidates(str(csvf))] == [b, a]


def _check_repo():
    spec = importlib.util.spec_from_file_location("check_repo", ROOT / "scripts" / "check_repo.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_check_repo_blocks_secrets_documents_data_and_local_paths(tmp_path, monkeypatch, capsys):
    mod = _check_repo()
    repo = tmp_path / "r"
    repo.mkdir()
    run = lambda *a: subprocess.run(["git", *a], cwd=repo, check=True, capture_output=True)   # noqa: E731
    run("init", "-q")
    (repo / "README.md").write_text("说明\n", encoding="utf-8")
    (repo / "ok.py").write_text("x = 1\n", encoding="utf-8")
    run("add", "README.md", "ok.py")
    monkeypatch.chdir(repo)
    assert mod.main() == 0 and "ok" in capsys.readouterr().out
    fake_key = "ntn_" + "A1b2C3d4E5" * 3
    (repo / "bad.py").write_text(f'TOKEN = "{fake_key}"\nP = "/home/' + 'someone/x"\n', encoding="utf-8")
    (repo / "notes.md").write_text("内部方案\n", encoding="utf-8")
    (repo / "dump.csv").write_text("a,b\n", encoding="utf-8")
    (repo / ".env").write_text("K=\n", encoding="utf-8")
    run("add", "-f", "bad.py", "notes.md", "dump.csv", ".env")
    assert mod.main() == 1
    out = capsys.readouterr().out
    assert "bad.py:1: Notion 令牌" in out and "bad.py:2: 本机路径" in out and "notes.md: 文档不在白名单内" in out
    assert "dump.csv: 数据或归档文件" in out and ".env: 环境变量文件" in out and fake_key not in out

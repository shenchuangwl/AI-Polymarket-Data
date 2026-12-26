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
from pm_data.http import ApiClient
from pm_data.scheduler import Scheduler, is_due, last_slot
from pm_data.screening import read_candidates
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
                                                         "reconcile", "screen", "export", "run", "schedule",
                                                         "chain-recover"))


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


W = "0x" + "a1" * 20


@pytest.mark.parametrize("args, said", [
    (["fetch", W, "--since", "foo"], ["--since", "'foo'"]),
    (["run", W, "--since", "2026-13-01"], ["--since", "2026-13-01"]),
    (["reconcile", W, "--snapshot-dates", "2026-06-01,昨天"], ["--snapshot-dates", "昨天"]),
    (["screen", "--candidates", "{ok}", "--as-of", "foo"], ["--as-of", "'foo'"]),
    (["screen", "--candidates", "{dir}/没有.txt"], ["--candidates", "没有这个文件"]),
    (["screen", "--candidates", "{dir}"], ["--candidates", "目录"]),
    (["screen", "--candidates", "{gbk}"], ["--candidates", "UTF-8"]),
    (["--config", "{dir}/没有.yaml", "doctor"], ["配置文件", "没有这个文件"]),
    (["--config", "{broken}", "doctor"], ["配置文件", "YAML", "第 3 行"]),
    (["--config", "{list}", "doctor"], ["配置文件", "键: 值"]),
    (["--config", "{gbk}", "doctor"], ["配置文件", "UTF-8"]),
], ids=lambda v: " ".join(v)[:40] if isinstance(v, list) else None)
def test_a_mistyped_date_or_file_is_a_usage_error(monkeypatch, tmp_path, capsys, args, said):
    """以前日期、文件名写错，或者配置文件写坏，都以退出码 1 和英文异常结束，看起来像程序故障。一个请求都不该发出去。"""
    ex = FakeExchange()
    patched_cli(monkeypatch, ex)
    files = {"dir": tmp_path, "ok": tmp_path / "ok.txt", "gbk": tmp_path / "gbk.txt", "broken": tmp_path / "broken.yaml",
             "list": tmp_path / "list.yaml"}
    files["ok"].write_text(W + "\n", encoding="utf-8")
    files["gbk"].write_bytes("钱包：".encode("gbk"))
    files["broken"].write_text("screen:\n  presets: [1, 2\nfees: {a: 1}\n", encoding="utf-8")
    files["list"].write_text("- a\n- b\n", encoding="utf-8")
    argv = [a.format(**files) for a in args]
    assert cli.main(["--data-dir", str(tmp_path / "d"), "-q", *argv]) == 2
    err = capsys.readouterr().err
    assert err.startswith("参数错误：") and all(s in err for s in said), err
    assert "Error" not in err and "Errno" not in err and not ex.calls and not ex.rpc_calls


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


def test_candidates_from_text_and_wallet_mentions_csv(tmp_path):
    a, b = "0x" + "1" * 40, "0x" + "2" * 40
    txt = tmp_path / "w.txt"
    txt.write_text(f"# 注释\n{a}\n{a.upper().replace('0X', '0x')}\nnot-a-wallet\n{b}  # 备注\n", encoding="utf-8")
    assert [w for w, _ in read_candidates(str(txt))[0]] == [a, b]
    csvf = tmp_path / "wallet_mentions.csv"
    csvf.write_text(f"wallet,source_url,source_type\n{b},https://x.com/u/status/1,x\n{a},,notion\n{b},,x\n",
                    encoding="utf-8")
    assert [w for w, _ in read_candidates(str(csvf))[0]] == [b, a]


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


def test_doctor_checks_the_log_scan_nodes_and_says_whether_the_explorer_key_is_set_without_showing_it(
        monkeypatch, capsys, tmp_path):
    """doctor 多两行：链上重建的日志扫描节点是否可达；区块浏览器密钥是否已配置（只说有没有，绝不显示值）。"""
    ex = FakeExchange()
    patched_cli(monkeypatch, ex)
    conf = tmp_path / "c.yaml"
    conf.write_text("storage: {min_free_gb: 0}\n", encoding="utf-8")
    base = ["--config", str(conf), "--data-dir", str(tmp_path / "d"), "doctor"]
    assert cli.main(base) == 0
    out = capsys.readouterr().out
    assert "[正常] 日志扫描节点" in out and "2 个里 2 个可达" in out
    assert "polygon.gateway.tenderly.co" in out and "polygon.drpc.org" in out
    line = next(ln for ln in out.splitlines() if "区块浏览器密钥" in ln)
    assert "[正常]" in line and "未配置" in line and "不是错误" in line and "免密钥的日志扫描" in line
    rpc_urls = [ln for ln in out.splitlines() if "Polygon 节点 " in ln and "至少" not in ln]
    asked = [m for m, _ in ex.rpc_calls]
    assert asked == ["eth_chainId"] * (len(rpc_urls) + 2)                     # 每个扫描节点也问一次，问的是哪条链
    fake_key = "FAKE-" + "doctor-key-0002"
    monkeypatch.setenv("ETHERSCAN_API_KEY", fake_key)
    assert cli.main(base) == 0
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if "区块浏览器密钥" in ln)
    assert "已配置" in line and "未配置" not in line and fake_key not in out and "doctor-key" not in out
    # 扫描节点都不可达：不是必需项（其他命令不受影响），退出码不变，但要写明
    ex.rpc_fail_hosts = {"polygon.gateway.tenderly.co", "polygon.drpc.org"}
    assert cli.main(base) == 0
    out = capsys.readouterr().out
    line = next(ln for ln in out.splitlines() if "日志扫描节点" in ln)
    assert "[不可用]" in line and "2 个里 0 个可达" in line


def test_doctor_does_not_call_a_node_reachable_when_it_only_answers_with_an_error(monkeypatch, capsys, tmp_path):
    """HTTP 200 里装着报错、网页，或者是别的链的节点：都答不了问题，不能写成“可达”。自己的节点地址所在的环境变量没有设置时，写变量名。"""
    ex = FakeExchange()
    answer = {"tenderly": httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "quota is gone"}}),
              "publicnode": httpx.Response(200, text="<html>hello</html>"),
              "drpc": httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": "0x1"})}     # 以太坊主网，不是 Polygon

    def handler(request):
        for host, reply in answer.items():
            if host in request.url.host:
                return reply
        return ex.handler(request)
    real = cli.ApiClient
    monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(cfg, transport=httpx.MockTransport(handler), sleep=lambda s: None))
    conf = tmp_path / "c.yaml"
    conf.write_text("storage: {min_free_gb: 0}\nchain:\n  rpc_urls: ['https://polygon-bor-rpc.publicnode.com', 'https://polygon.drpc.org']\n"
                    "  logs_scan:\n    nodes:\n      - {url: 'https://polygon.gateway.tenderly.co', max_span: 500000}\n"
                    "      - {env: MY_OWN_SCAN_NODE, max_span: 1000}\n", encoding="utf-8")
    base = ["--config", str(conf), "--data-dir", str(tmp_path / "d"), "doctor"]
    assert cli.main(base) == 3                                         # 一个能用的 Polygon 节点都没有
    lines = capsys.readouterr().out.splitlines()

    def line(part):
        return next(ln for ln in lines if part in ln)
    assert "[不可用]" in line("publicnode") and "不是 JSON-RPC" in line("publicnode")
    assert "[不可用]" in line("Polygon 节点 polygon.drpc.org") and "链号是 1，不是 137" in line("Polygon 节点 polygon.drpc.org")
    scan = line("日志扫描节点")
    assert "[不可用]" in scan and "1 个里 0 个可达" in scan and "quota is gone" in scan
    assert "环境变量 MY_OWN_SCAN_NODE 没有设置" in scan
    conf.write_text("storage: {min_free_gb: 0}\nchain:\n  logs_scan:\n    nodes:\n      - {env: MY_OWN_SCAN_NODE, max_span: 1000}\n",
                    encoding="utf-8")
    cli.main(base)
    lines = capsys.readouterr().out.splitlines()
    assert "环境变量 MY_OWN_SCAN_NODE 没有设置" in line("日志扫描节点") and "是空的" not in line("日志扫描节点")


def test_doctor_says_why_a_log_scan_node_does_not_answer(monkeypatch, capsys, tmp_path):
    """公共节点当天的额度用完时一律答 429（实测过 Tenderly）：网络是通的，不能只写“不可达”。"""
    ex = FakeExchange()
    patched_cli(monkeypatch, ex)
    real = ApiClient.probe

    def probe(self, url, *a, **kw):
        if "tenderly" in url:
            return False, 429, '{"error": {"code": -32005, "message": "rate limit exceeded"}}'
        if "drpc" in url:
            return False, None, "ConnectError: ..."
        return real(self, url, *a, **kw)

    monkeypatch.setattr(ApiClient, "probe", probe)
    conf = tmp_path / "c.yaml"
    conf.write_text("storage: {min_free_gb: 0}\n", encoding="utf-8")
    assert cli.main(["--config", str(conf), "--data-dir", str(tmp_path / "d"), "doctor"]) == 0
    line = next(ln for ln in capsys.readouterr().out.splitlines() if "日志扫描节点" in ln)
    assert "[不可用]" in line and "2 个里 0 个可达" in line
    assert "polygon.gateway.tenderly.co HTTP 429，请求太多或当天的额度用完" in line and "polygon.drpc.org 连不上" in line


def test_doctor_does_not_call_a_scan_node_of_another_chain_or_a_web_page_normal(monkeypatch, capsys, tmp_path):
    """扫描节点接到别的链上，取回来的记录全是错的；官方接口用 HTTP 200 回一张网页（登录页、地区限制页），也不是正常。"""
    ex = FakeExchange()

    def handler(request):
        if "tenderly" in request.url.host:
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": "0x1"})
        if "gamma" in request.url.host:
            return httpx.Response(200, text="<html>not available in your region</html>")
        return ex.handler(request)
    real = cli.ApiClient
    monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(cfg, transport=httpx.MockTransport(handler), sleep=lambda s: None))
    conf = tmp_path / "c.yaml"
    conf.write_text("storage: {min_free_gb: 0}\n", encoding="utf-8")
    assert cli.main(["--config", str(conf), "--data-dir", str(tmp_path / "d"), "doctor"]) == 3
    lines = capsys.readouterr().out.splitlines()
    gamma = next(ln for ln in lines if "Gamma" in ln)
    scan = next(ln for ln in lines if "日志扫描节点" in ln)
    assert "[失败]" in gamma and "不是 JSON" in gamma
    assert "2 个里 1 个可达" in scan and "polygon.gateway.tenderly.co 链号是 1，不是 137" in scan


@pytest.mark.parametrize("where", ["env", "url", "rpc"])
@pytest.mark.parametrize("status", [200, 401])
def test_doctor_never_shows_the_key_in_a_node_address(monkeypatch, capsys, tmp_path, where, status):
    """节点报错时会把地址里的密钥带回来。密钥可能只有字母、夹着转义字符，也可能写在路径、查询串或者用户名密码里；
    地址可能来自环境变量，也可能直接写在配置文件里。哪一种都不能显示。"""
    ex = FakeExchange()
    secrets = ["onlyletterssecretpart", "with/slash+plus", "useruser", "passpass", "queryvalue"]
    url = "https://useruser:passpass@example.node/v2/onlyletterssecretpart/with%2Fslash%2Bplus?k=queryvalue"

    def handler(request):
        if request.url.host == "example.node":
            text = ("bad key onlyletterssecretpart at /v2/onlyletterssecretpart/with%2Fslash%2Bplus = with/slash+plus, "
                    "user useruser passpass, k=queryvalue")
            body = {"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": text}}
            return httpx.Response(status, json=body)
        return ex.handler(request)
    real = cli.ApiClient
    monkeypatch.setattr(cli, "ApiClient", lambda cfg, **kw: real(cfg, transport=httpx.MockTransport(handler), sleep=lambda s: None))
    node = "{env: MY_OWN_SCAN_NODE, max_span: 1000}" if where == "env" else f"{{url: '{url}', max_span: 1000}}"
    if where == "env":
        monkeypatch.setenv("MY_OWN_SCAN_NODE", url)
    chain = (f"  rpc_urls: ['{url}', 'https://polygon.drpc.org']\n" if where == "rpc"
             else f"  logs_scan:\n    nodes:\n      - {node}\n")
    conf = tmp_path / "c.yaml"
    conf.write_text("storage: {min_free_gb: 0}\nchain:\n" + chain, encoding="utf-8")
    cli.main(["--config", str(conf), "--data-dir", str(tmp_path / "d"), "doctor"])
    got = capsys.readouterr()
    line = next(ln for ln in got.out.splitlines() if "example.node" in ln)
    assert "[不可用]" in line and (status == 401 or "bad key ***" in line)
    logs = "".join(p.read_text(encoding="utf-8") for p in (tmp_path / "d").rglob("*") if p.is_file() and p.suffix in (".log", ".jsonl"))
    for piece in [*secrets, "with%2Fslash%2Bplus"]:
        assert piece not in got.out + got.err + logs, piece

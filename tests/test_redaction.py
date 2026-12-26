"""环境变量里的密钥不能出现在日志、归档和错误信息里。SYNTHETIC TEST FIXTURE（假的节点地址和假密钥）。"""
import gzip
import json
import logging

from pm_data.http import HttpError, RawArchive
from pm_data.log import JsonFormatter, redact

FAKE_RPC = "https://polygon-mainnet.example-rpc.invalid/v2/" + "FAKEKEY" + "1234567890"
FAKE_KEY = "ABCDEF" + "0123456789"


def test_redact_replaces_env_secret(monkeypatch):
    monkeypatch.setenv("POLYGON_RPC_URL", FAKE_RPC)
    out = redact(f"POST {FAKE_RPC} failed")
    assert "FAKEKEY" not in out and "<redacted:POLYGON_RPC_URL>" in out
    assert redact(None) is None and redact(5) == 5


def test_redact_key_value_pairs_without_env():
    out = redact(f"GET https://api.example.invalid/v2/api?chainid=137&apikey={FAKE_KEY}&module=account")
    assert FAKE_KEY not in out and "apikey=<redacted>" in out and "module=account" in out


def test_log_formatter_redacts(monkeypatch):
    monkeypatch.setenv("POLYGON_RPC_URL", FAKE_RPC)
    monkeypatch.setenv("ETHERSCAN_API_KEY", FAKE_KEY)
    rec = logging.LogRecord("pm_data.http", logging.INFO, __file__, 1, "retrying", None, None)
    rec.fields = {"url": FAKE_RPC, "key": FAKE_KEY}
    line = JsonFormatter().format(rec)
    assert "FAKEKEY" not in line and FAKE_KEY not in line


def test_http_error_and_archive_redact(monkeypatch, tmp_path):
    monkeypatch.setenv("POLYGON_RPC_URL", FAKE_RPC)
    err = HttpError(f"HTTP 500 for {FAKE_RPC}", 500, FAKE_RPC, f"body {FAKE_RPC}")
    assert "FAKEKEY" not in str(err) and "FAKEKEY" not in err.url and "FAKEKEY" not in err.body
    ref = RawArchive(tmp_path).write("rpc", "/", FAKE_RPC, None, 200, '{"result": "0x1"}')
    with gzip.open(tmp_path / ref.split("#")[0], "rt", encoding="utf-8") as fh:
        rec = json.loads(fh.readline())
    assert "FAKEKEY" not in rec["url"] and rec["body"] == '{"result": "0x1"}'


def test_manifest_args_are_redacted(monkeypatch, cfg, ex):
    from tests.conftest import make_env
    from pm_data.build.manifest import write_manifest
    monkeypatch.setenv("POLYGON_RPC_URL", FAKE_RPC)
    e = make_env(cfg, ex)
    path = write_manifest(e.storage, ex.wallet, "r1", "run", {"rpc": FAKE_RPC, "since": "all"}, (1, 2))
    text = path.read_text(encoding="utf-8")
    assert "FAKEKEY" not in text and '"since": "all"' in text
    e.storage.close()


def test_registered_env_names_and_the_key_part_of_a_node_address_are_redacted(monkeypatch):
    """扫描节点的地址可以来自任意名字的环境变量：登记之后同样隐去。节点报错时常常只把密钥那一段带回来，单独出现也隐去；
    地址里别的部分（主机名、短的路径段）不动。"""
    from pm_data.log import redact_env, register_secret_env
    key = "FAKEKEY" + "1234567890"
    monkeypatch.setenv("MY_OWN_NODE", f"https://polygon-mainnet.example-rpc.invalid/v2/{key}")
    text = f"POST https://polygon-mainnet.example-rpc.invalid/v2/{key} failed"
    assert key in redact_env(text)                             # 没登记之前认不出来
    register_secret_env("MY_OWN_NODE")
    assert redact(text) == "POST <redacted:MY_OWN_NODE> failed"
    assert redact(f"project {key} is over its quota") == "project <redacted:MY_OWN_NODE> is over its quota"
    assert redact_env("polygon-mainnet.example-rpc.invalid /v2/ is up") == "polygon-mainnet.example-rpc.invalid /v2/ is up"
    monkeypatch.setenv("MY_OWN_NODE", f"https://lb.example-rpc.invalid/ogrpc?network=polygon&dkey={key}")
    assert redact_env(f"bad dkey {key}, network polygon") == "bad dkey <redacted:MY_OWN_NODE>, network polygon"
    # 固定名单里的变量同样按这个规则：只出现密钥那一段也隐去
    monkeypatch.setenv("POLYGON_RPC_URL", FAKE_RPC)
    assert "FAKEKEY" not in redact(f"invalid project id {FAKE_RPC.rsplit('/', 1)[1]}")

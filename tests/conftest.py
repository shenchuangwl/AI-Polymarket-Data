# 测试配置。测试不访问网络：HTTP 全部走 httpx.MockTransport。
from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))

from pm_data.config import load_config  # noqa: E402
from tests.fixtures.fakeapi import NOW, FakeExchange  # noqa: E402

FAST = {"capacity": 10000, "refill_per_second": 10000}


@pytest.fixture(autouse=True)
def _hermetic_env(monkeypatch):
    """测试不读仓库根目录的 .env（那里可能放着真实密钥），也不沿用外面设置的密钥和节点地址。"""
    import pm_data.config as config
    real = config.load_dotenv

    def guarded(path, **kw):
        return False if Path(path).resolve().parent == ROOT else real(path, **kw)
    if real is not None:
        monkeypatch.setattr(config, "load_dotenv", guarded)
    for key in ("ETHERSCAN_API_KEY", "POLYGON_RPC_URL"):
        monkeypatch.delenv(key, raising=False)


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    """默认配置，可写路径都指到临时目录；限速放开，重试不等待。"""
    for key in ("POLYGON_RPC_URL", "ETHERSCAN_API_KEY", "PM_DATA_DIR", "PM_DATA_CONFIG", "HTTPS_PROXY", "HTTP_PROXY",
                "ALL_PROXY", "https_proxy", "http_proxy", "all_proxy"):
        monkeypatch.delenv(key, raising=False)
    c = load_config(env_file=tmp_path / "none.env", data_dir=tmp_path / "data")
    groups = {g: FAST for g in c.get("rate_limits")}
    return c.with_overrides({"rate_limits": groups, "http.max_retries": 2, "http.backoff_base_seconds": 0,
                             "storage.min_free_gb": 0, "apis.data.page_size": 3,
                             "apis.data.positions_page_size": 3})


@pytest.fixture
def ex():
    return FakeExchange()


def make_env(cfg, ex, run_id: str = "t1", storage=None):
    from pm_data.collectors.chain import ChainCollector
    from pm_data.collectors.data_api import DataApiCollector
    from pm_data.collectors.gamma import GammaCollector
    from pm_data.http import ApiClient
    from pm_data.storage import DuckFetchLog, Storage
    st = storage or Storage(cfg)
    client = ApiClient(cfg, transport=httpx.MockTransport(ex.handler), fetch_log=DuckFetchLog(st),
                       sleep=lambda s: None)
    return SimpleNamespace(cfg=cfg, ex=ex, storage=st, client=client, run_id=run_id,
                           data=DataApiCollector(cfg, client, st, run_id), gamma=GammaCollector(cfg, client, st),
                           chain=ChainCollector(cfg, client, st))


@pytest.fixture
def env(cfg, ex):
    e = make_env(cfg, ex)
    yield e
    e.client.close()
    e.storage.close()


def run_pipeline(e, wallet: str, mode: str = "resume"):
    """fetch -> markets -> build（离线取价）。返回 (拉取结果, 配对统计, 账本汇总)。"""
    from pm_data.build.ledger import build_ledger
    from pm_data.build.trades import build_fact_trades
    out = e.data.fetch_wallet(wallet, "all", mode, end=NOW, parallel=1)
    e.ex.clock = lambda: NOW + 600                                    # 数据总是只取到 10 分钟以前
    cids = [r[0] for r in e.storage.rows(
        "SELECT DISTINCT condition_id FROM api_activity WHERE wallet = ? AND condition_id IS NOT NULL", [wallet])]
    e.gamma.markets_by_conditions(cids)
    pairing = build_fact_trades(e.storage, e.cfg, wallet, e.run_id)
    summary = build_ledger(e.storage, e.cfg, wallet, e.run_id)
    return out, pairing, summary

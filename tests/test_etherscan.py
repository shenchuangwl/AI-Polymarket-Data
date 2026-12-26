"""区块浏览器账户接口（链上重建的 STEP 1，需要密钥的来源）：分段、截断拆分、空结果、报错分类、续传、密钥不外泄，
以及两个来源的逐交易比对。SYNTHETIC TEST FIXTURE（密钥和地址都是编造的）。"""
from __future__ import annotations

import gzip
import json
import logging

import httpx
import pytest

from pm_data import cli
from pm_data.collectors.etherscan import ACTIONS, EtherscanCollector, EtherscanError, EtherscanKeyError
from pm_data.http import ApiClient, HttpError, RawArchive
from pm_data.log import JsonFormatter
from pm_data.storage import Storage
from tests.conftest import make_env, run_pipeline
from tests.fixtures.fakeapi import BLOCK0, ETHERSCAN_KEY, T0, FakeExchange
from tests.test_chain_recover import check, cli_env, rc_cfg, recover, small_wallet
from tests.test_logscan import busy_wallet

LO = BLOCK0 - 100
WIDE = 2_000_000          # 端到端的测试一直扫到假交易所的最新区块：每段取宽一些，请求少


@pytest.fixture
def key(monkeypatch):
    monkeypatch.setenv("ETHERSCAN_API_KEY", ETHERSCAN_KEY)
    return ETHERSCAN_KEY


def es_cfg(cfg, span: int = 1500, **over):
    return rc_cfg(cfg, **{"chain.etherscan.block_span": span, **over})


def calls(ex: FakeExchange, action: str | None = None, probes: bool = False) -> list[dict]:
    return [q for q in ex.etherscan_calls if (action is None or q["action"] == action)
            and (probes or q["offset"] != "1")]


def expected_rows(ex: FakeExchange, action: str) -> int:
    return len(ex._explorer_rows(action))


def test_index_walks_block_ranges_for_four_actions_and_merges_the_hashes(cfg, ex, key):
    busy_wallet(ex)
    ex.failed_tx(T0 + 5000)
    e = make_env(es_cfg(cfg), ex)
    hi = ex.block(T0 + 12000)
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, hi)
    assert set(st["actions"]) == set(ACTIONS) and st["block_span"] == 1500 and st["page_size"] == 1000
    for a in ACTIONS:
        assert st["actions"][a]["rows"] == expected_rows(ex, a) == e.storage.count(
            "chain_account_rows", "wallet = ? AND source_action = ?", [ex.wallet, a]), a
    assert st["actions"]["txlistinternal"]["rows"] == 0 and st["actions"]["tokentx"]["rows"] > 5
    q = calls(ex, "tokentx")[0]
    assert (q["chainid"], q["module"], q["address"], q["page"], q["offset"], q["sort"], q["apikey"]) == \
        ("137", "account", ex.wallet, "1", "1000", "asc", key)
    # 先问一次“最早的一行在哪个区块”，再从那里按区块范围一段一段取，首尾相接直到终点
    # （每个非空段取完后另有一次 sort=desc 的确认请求，同样是 offset=1：这里只数 sort=asc 的探测）
    probe = [c for c in calls(ex, "tokentx", probes=True) if c["offset"] == "1" and c["sort"] == "asc"]
    assert len(probe) == 1 and (int(probe[0]["startblock"]), int(probe[0]["endblock"])) == (LO, hi)
    rs = [(int(c["startblock"]), int(c["endblock"])) for c in calls(ex, "tokentx")]
    assert rs[0][0] == ex.block(T0 + 1) and rs[-1][1] == hi and all(b[0] == a[1] + 1 for a, b in zip(rs, rs[1:]))
    assert all(b - a + 1 <= 1500 for a, b in rs) and len(rs) >= 3
    # 四个接口的交易哈希合并去重；每笔写明它出现在哪几个接口里
    txs = es.transactions(ex.wallet, LO, hi)
    assert [t["tx_hash"] for t in txs] == sorted({t["tx_hash"] for t in txs}, key=lambda h: (ex.chain[h]["block"], h))
    assert {t["tx_hash"] for t in txs} == set(ex.chain)
    by = {t["tx_hash"]: t for t in txs}
    wd = next(h for h, r in ex.chain.items() if r["cash"] == -50)
    assert by[wd]["actions"] == ["tokentx", "txlist"] and by[wd]["block_number"] == ex.chain[wd]["block"]
    red = next(h for h, r in ex.chain.items() if r["kind"] == "redeem" and r["cash"] > 0)
    assert by[red]["actions"] == ["token1155tx", "tokentx"] and by[red]["ts"] == ex.chain[red]["ts"]
    e.storage.close()


def test_no_transactions_found_is_a_normal_empty_result_and_is_not_retried(cfg, ex, key):
    busy_wallet(ex)
    e = make_env(es_cfg(cfg, span=500), ex)
    hi = ex.block(T0 + 12000)
    EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, hi)
    # txlistinternal 一行都没有：问过一次“最早的一行”就够了，不再逐段去取
    assert len(calls(ex, "txlistinternal", probes=True)) == 1
    # 中间有很多空的区间：每个区间只请求一次
    rs = [(int(c["startblock"]), int(c["endblock"])) for c in calls(ex, "token1155tx")]
    assert len(rs) == len(set(rs)) and len(rs) > 5
    e.storage.close()


def test_a_full_page_means_truncation_so_the_range_is_split_until_it_fits(cfg, ex, key):
    busy_wallet(ex)
    e = make_env(es_cfg(cfg, span=100000, **{"chain.etherscan.page_size": 3}), ex)
    hi = ex.block(T0 + 12000)
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, hi)
    assert st["splits"] > 0
    for a in ACTIONS:                                         # 拆开重取之后一行不少，也不重复
        assert e.storage.count("chain_account_rows", "wallet = ? AND source_action = ?", [ex.wallet, a]) == \
            expected_rows(ex, a)
    assert all(len(json.loads(r[0])) > 3 for r in e.storage.rows("SELECT row_json FROM chain_account_rows LIMIT 3"))
    e.storage.close()
    # 拆到单个区块仍然是满的：不能当成取完，报错停下
    ex2 = FakeExchange()
    for _ in range(3):
        ex2.deposit(T0 + 10, 5)                               # 同一个区块里 3 笔转账
    e2 = make_env(es_cfg(cfg, **{"chain.etherscan.page_size": 3}), ex2)
    with pytest.raises(EtherscanError, match="单个区块"):
        EtherscanCollector(e2.cfg, e2.client, e2.storage).index(ex2.wallet, LO, ex2.block(T0 + 100), force=True)
    e2.storage.close()


def test_rate_limit_is_retried_bad_key_is_a_usage_error_and_other_notok_is_an_api_error(cfg, ex, key, monkeypatch):
    busy_wallet(ex)
    e = make_env(es_cfg(cfg), ex)
    hi = ex.block(T0 + 12000)
    ex.etherscan_rate_hits = {2, 3}                           # 第 2、3 次请求被限速
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, hi)
    assert st["rate_limited"] == 2 and st["actions"]["tokentx"]["rows"] == expected_rows(ex, "tokentx")
    e.storage.close()
    # 密钥无效：是参数错误，不能当成“没有交易”
    for bad in ("wrong-" + "key-000000",):
        monkeypatch.setenv("ETHERSCAN_API_KEY", bad)
        e2 = make_env(es_cfg(cfg), ex)
        with pytest.raises(EtherscanKeyError, match="ETHERSCAN_API_KEY") as info:
            EtherscanCollector(e2.cfg, e2.client, e2.storage).index(ex.wallet, LO, hi, force=True)
        assert bad not in str(info.value) and e2.storage.count("chain_scan_state", "source = 'etherscan'") == 0
        e2.storage.close()
    monkeypatch.setenv("ETHERSCAN_API_KEY", key)
    ex.etherscan_error = "Free API access is not supported for this chain"
    e3 = make_env(es_cfg(cfg), ex)
    with pytest.raises(EtherscanError, match="not supported"):
        EtherscanCollector(e3.cfg, e3.client, e3.storage).index(ex.wallet, LO, hi)
    assert e3.storage.count("chain_account_rows") == 0        # 报错不会被当成空结果存下来
    e3.storage.close()
    monkeypatch.delenv("ETHERSCAN_API_KEY")
    e4 = make_env(es_cfg(cfg), ex)
    n = len(ex.etherscan_calls)
    with pytest.raises(EtherscanKeyError, match="没有"):
        EtherscanCollector(e4.cfg, e4.client, e4.storage).index(ex.wallet, LO, hi)
    assert len(ex.etherscan_calls) == n and e4.storage.count("chain_account_rows") == 0      # 没有密钥就不发请求
    e4.storage.close()


def test_interrupted_index_resumes_from_the_next_block_of_each_action(cfg, ex, key):
    busy_wallet(ex)
    e = make_env(es_cfg(cfg, span=500), ex)
    hi = ex.block(T0 + 12000)
    ex.etherscan_error, ex.etherscan_error_after = "Unexpected error, please try again", 6
    with pytest.raises(EtherscanError):
        EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, hi)
    state = dict(e.storage.rows("SELECT stream, scanned_to_block FROM chain_scan_state WHERE wallet = ? AND "
                                "source = 'etherscan'", [ex.wallet]))
    assert "txlist" in state and state["txlist"] < hi and "tokentx" not in state
    done = state["txlist"]
    ex.etherscan_error = None
    ex.etherscan_calls.clear()
    st = EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, hi)
    assert st["resumed"] is True
    assert min(int(c["startblock"]) for c in calls(ex, "txlist")) == done + 1       # 从下一个区块接着取
    assert not [c for c in calls(ex, "txlist", probes=True) if c["offset"] == "1" and c["sort"] == "asc"]  # 不用再问最早的区块
    for a in ACTIONS:
        assert e.storage.count("chain_account_rows", "wallet = ? AND source_action = ?", [ex.wallet, a]) == \
            expected_rows(ex, a), a
    ex.etherscan_calls.clear()
    EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, hi)         # 已经取完：不再请求
    assert ex.etherscan_calls == []
    EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, hi, force=True)
    assert min(int(c["startblock"]) for c in calls(ex, "txlist", probes=True)) == LO
    e.storage.close()


def test_the_key_never_reaches_logs_error_messages_or_the_raw_archive(cfg, ex, key, tmp_path, caplog):
    busy_wallet(ex)
    st = Storage(es_cfg(cfg))
    archive = RawArchive(tmp_path / "raw")
    client = ApiClient(es_cfg(cfg), transport=httpx.MockTransport(ex.handler), archive=archive, sleep=lambda s: None)
    lines: list[str] = []

    class Capture(logging.Handler):
        def emit(self, record):
            lines.append(JsonFormatter().format(record))
    handler = Capture()
    logging.getLogger("pm_data").addHandler(handler)
    logging.getLogger("pm_data").setLevel("DEBUG")
    try:
        ex.fail_plan["/v2/api"] = [2]                         # 一次 500：会写一条重试日志
        ex.etherscan_rate_hits = {4}
        es = EtherscanCollector(es_cfg(cfg), client, st)
        es.index(ex.wallet, LO, ex.block(T0 + 12000))
        ex.etherscan_error = f"Something broke for apikey={key}"       # 就算对方把密钥原样写在报错里
        with pytest.raises(EtherscanError) as info:
            es.index(ex.wallet, LO, ex.block(T0 + 12000), force=True)
        ex.etherscan_error = None
        ex.fail_plan["/v2/api"] = list(range(1, 200))         # 一直 500：最后抛出的 HTTP 错误
        with pytest.raises(HttpError) as http_info:
            es.index(ex.wallet, LO, ex.block(T0 + 12000), force=True)
    finally:
        logging.getLogger("pm_data").removeHandler(handler)
        client.close()
        st.close()
    assert any(q.get("apikey") == key for q in ex.etherscan_calls)        # 密钥确实发出去了
    assert key not in str(info.value) and key not in str(http_info.value) and key not in http_info.value.url
    assert lines and all(key not in ln for ln in lines) and any("retry" in ln for ln in lines)
    files = list((tmp_path / "raw").rglob("*.jsonl.gz"))
    assert files
    seen = 0
    for f in files:
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            for ln in fh:
                seen += 1
                assert key not in ln
                rec = json.loads(ln)
                assert rec["params"]["apikey"] == "***" and "apikey=***" in rec["url"]
    assert seen > 5


def test_explorer_source_rebuilds_the_same_trades_and_both_sources_agree(cfg, ex, key):
    s = small_wallet(ex)
    failed = ex.failed_tx(T0 + 3000)
    e = make_env(es_cfg(cfg, span=WIDE), ex)
    run_pipeline(e, ex.wallet)
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    res = recover(e, ex.wallet, source=None)                  # 有密钥时默认用区块浏览器
    assert res["source"] == "etherscan" and res["exit_code"] == 0, res["failed_checks"]
    assert res["step2"]["receipts"]["fetched"] == len(ex.chain) and res["step2"]["receipts"]["failed_status"] == 1
    explorer_csv = (d / "polymarket_trades_full.csv").read_text(encoding="utf-8")
    txs = {json.loads(x)["tx_hash"]: json.loads(x) for x in
           (d / "all_transactions.jsonl").read_text(encoding="utf-8").splitlines()}
    assert len(txs) == len(ex.chain) and txs[failed]["type"] == "NOOP" and txs[failed]["found_by"] == ["txlist"]
    assert txs[s["tx"]["withdraw"]]["found_by"] == ["tokentx", "txlist"]
    assert check(res, "cross_check")["status"] == "not_checked" and "--source both" in check(res, "cross_check")["detail"]
    assert check(res, "chain_vs_api")["status"] == "passed"
    # 回执里的 gas 写进了事实表
    assert e.storage.one("SELECT MIN(gas_used) FROM fact_trades") == 210000
    scan = recover(e, ex.wallet, source="rpc-logs")
    assert (d / "polymarket_trades_full.csv").read_text(encoding="utf-8") == explorer_csv     # 两个来源重建出同一张表
    assert scan["step1"]["txs"] == len(ex.chain) - 1          # 日志扫描看不到没有日志的失败交易
    both = recover(e, ex.wallet, source="both")
    cc = check(both, "cross_check")
    assert cc["status"] == "passed" and both["exit_code"] == 0
    assert (cc["sources"]["both"], cc["sources"]["only_explorer_noop"], cc["sources"]["mismatch"]) == \
        (len(ex.chain) - 1, 1, [])
    e.storage.close()


def test_both_reports_a_transaction_that_only_one_source_saw(cfg, ex, key):
    s = small_wallet(ex)
    ex.etherscan_hide = {s["tx"]["withdraw"]}                 # 账户接口漏了提现
    e = make_env(es_cfg(cfg, span=WIDE), ex)
    res = recover(e, ex.wallet, source="both")
    cc = check(res, "cross_check")
    assert cc["status"] == "failed" and res["exit_code"] == 4
    assert [x["tx_hash"] for x in cc["sources"]["only_scan_nonzero"]] == [s["tx"]["withdraw"]]
    notes = (e.cfg.data_dir / "chain_recovery" / ex.wallet / "reconstruction_notes.md").read_text(encoding="utf-8")
    assert "只在日志扫描出现" in notes and s["tx"]["withdraw"] in notes
    e.storage.close()
    ex2 = FakeExchange()
    s2 = small_wallet(ex2)
    lost = {(lg["transactionHash"], int(lg["logIndex"], 16)) for lg in ex2.wallet_logs()
            if lg["transactionHash"] == s2["tx"]["deposit"]}
    ex2.drop_logs = {"node-a.invalid": lost, "node-b.invalid": lost}      # 日志扫描漏了充值
    e2 = make_env(es_cfg(cfg, span=WIDE), ex2)
    res2 = recover(e2, ex2.wallet, source="both", force=True)
    assert [x["tx_hash"] for x in check(res2, "cross_check")["sources"]["only_explorer_nonzero"]] == [s2["tx"]["deposit"]]
    assert check(res2, "balance_identity")["status"] == "passed"           # 重建以区块浏览器来源为准，是完整的
    e2.storage.close()


def test_cli_exit_codes_for_the_explorer_source(monkeypatch, capsys, tmp_path):
    ex = FakeExchange()
    small_wallet(ex)
    base = cli_env(monkeypatch, tmp_path, ex)
    monkeypatch.setenv("ETHERSCAN_API_KEY", ETHERSCAN_KEY)
    assert cli.main([*base, "chain-recover", ex.wallet]) == 0                 # 有密钥：默认来源是区块浏览器
    out = capsys.readouterr().out
    assert "来源 etherscan" in out and "STEP 1 交易索引（区块浏览器账户接口）" in out and ETHERSCAN_KEY not in out
    assert cli.main([*base, "chain-recover", ex.wallet, "--source", "both"]) == 0
    assert "两个来源逐交易比对" in capsys.readouterr().out
    monkeypatch.setenv("ETHERSCAN_API_KEY", "wrong-" + "key-000000")
    assert cli.main([*base, "chain-recover", ex.wallet, "--force"]) == 2
    err = capsys.readouterr().err
    assert "参数错误" in err and "ETHERSCAN_API_KEY" in err and "wrong-key" not in err
    monkeypatch.setenv("ETHERSCAN_API_KEY", ETHERSCAN_KEY)
    ex.etherscan_error = "Unexpected error, please try again"
    assert cli.main([*base, "chain-recover", ex.wallet, "--force"]) == 3
    assert "区块浏览器接口不可用" in capsys.readouterr().err


def test_query_timeout_means_the_range_is_too_heavy_so_it_is_split_too(cfg, ex, key):
    busy_wallet(ex)
    ex.etherscan_timeout_over = 400                           # 比 400 个区块宽的查询一律“超时，请缩小范围”
    e = make_env(es_cfg(cfg, span=3000), ex)
    hi = ex.block(T0 + 12000)
    st = EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, hi)
    assert st["splits"] > 0
    for a in ACTIONS:
        assert e.storage.count("chain_account_rows", "wallet = ? AND source_action = ?", [ex.wallet, a]) == \
            expected_rows(ex, a)
    e.storage.close()


# ============================================================================ 免费档上限：每次最多 1,000 行，每秒 3 次
def many_transfers(n: int, same_block: bool = False) -> FakeExchange:
    """n 笔充值（每笔在 tokentx 里一行）。same_block=True 时全部落在同一个区块。"""
    ex = FakeExchange()
    for i in range(n):
        ex.deposit(T0 + (10 if same_block else 2 * i), 1)
    return ex


def tokentx_hashes(e, wallet: str) -> list[str]:
    return [r[0] for r in e.storage.rows("SELECT tx_hash FROM chain_account_rows WHERE wallet = ? AND "
                                         "source_action = 'tokentx'", [wallet])]


def test_free_tier_returns_at_most_1000_rows_so_a_segment_with_2500_rows_is_split_not_truncated(cfg, key):
    """免费档每次请求最多返回 1,000 行（2026-07-01 起）。一段里有 2,500 行时必须继续拆分区块，不能当成已取完。"""
    ex = many_transfers(2500)
    ex.etherscan_max_rows = 1000                              # 无论 offset 传多少，一次最多只给 1,000 行
    e = make_env(rc_cfg(cfg), ex)                             # 默认配置：每段 50,000 个区块，这 2,500 行都在第一段里
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, ex.block(T0 + 6000))
    got = tokentx_hashes(e, ex.wallet)
    assert len(got) == 2500 == len(set(got)) and set(got) == set(ex.chain)    # 一行不少，也不重复
    assert st["splits"] > 0 and st["actions"]["tokentx"]["rows"] == 2500 and st["page_size"] == 1000
    assert all(int(q["offset"]) <= 1000 for q in ex.etherscan_calls)          # 发出去的 offset 不超过免费档上限
    e.storage.close()


def test_a_response_of_exactly_1000_rows_is_treated_as_truncated_even_with_a_larger_page_size(cfg, key):
    """把 page_size 配成 10000（付费档）而服务端仍然只给 1,000 行：返回恰好 1,000 行就按“可能被截断”继续拆分。
    修复前这里只取到 1,000 行，却当成取完。"""
    ex = many_transfers(2500)
    ex.etherscan_max_rows = 1000
    e = make_env(rc_cfg(cfg, **{"chain.etherscan.page_size": 10000}), ex)
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, ex.block(T0 + 6000))
    got = tokentx_hashes(e, ex.wallet)
    assert len(got) == 2500 == len(set(got)) and st["splits"] > 0
    assert e.cfg.get("chain.etherscan.server_row_caps") == [1000, 10000]
    e.storage.close()


def test_a_single_block_with_more_rows_than_the_cap_is_an_error_not_a_silent_success(cfg, key):
    ex = many_transfers(1001, same_block=True)
    ex.etherscan_max_rows = 1000
    for over in ({}, {"chain.etherscan.page_size": 10000}):
        e = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / f"one-block-{len(over)}"), **over), ex)
        with pytest.raises(EtherscanError, match="单个区块"):
            EtherscanCollector(e.cfg, e.client, e.storage).index(ex.wallet, LO, ex.block(T0 + 100))
        assert e.storage.count("chain_account_rows", "source_action = 'tokentx'") == 0     # 没有悄悄存下被截断的一段
        e.storage.close()


def test_default_explorer_limits_stay_within_the_free_tier(tmp_path):
    """免费档：每次最多 1,000 行，每秒 3 次。令牌桶一开始是满的，所以任意一秒内最多发出“容量 + 每秒补充数”次。"""
    from pm_data.config import load_config
    from pm_data.http import TokenBucket
    c = load_config(env_file=tmp_path / "none.env", data_dir=tmp_path)
    assert c.get("chain.etherscan.page_size") == 1000
    lim = c.get("rate_limits.etherscan")
    assert lim["capacity"] <= 3 and lim["refill_per_second"] <= 3
    assert lim["capacity"] + lim["refill_per_second"] <= 3
    now = [0.0]
    bucket = TokenBucket(lim["refill_per_second"], lim["capacity"], clock=lambda: now[0],
                         sleep=lambda s: now.__setitem__(0, now[0] + s))
    sent = []
    for _ in range(40):                                       # 尽可能快地连发 40 次
        bucket.acquire()
        sent.append(now[0])
    assert max(sum(1 for t in sent if a <= t <= a + 1.0) for a in sent) <= 3


# ============================================================================ 大钱包：只留提到钱包的日志、默认来源的上限、磁盘空间
T_EXEC = "0x" + "5e" * 32                                     # 编造的事件签名（钱包合约自己发出的事件）
STRANGERS = ("0x" + "71" * 20, "0x" + "72" * 20)


class NoisyExchange(FakeExchange):
    """回执里除了提到钱包的日志，还有同一笔交易里别人之间的转账和成交（真实回执里占绝大多数），以及钱包合约自己
    发出的一条事件（topics 里没有钱包地址，按地址扫描日志看不到）。"""

    def _raw_logs(self, tx):
        from tests.fixtures.fakeapi import PUSD, T_ERC20, T_FILL_V2, _pad, _u
        out = super()._raw_logs(tx)
        if not out:
            return out
        a, b = STRANGERS
        return ([(PUSD, [T_ERC20, _pad(a), _pad(b)], _u(7_000_000))] + out
                + [(self.wallet, [T_EXEC, "0x" + "0" * 64], _u(1)),
                   (EXCHANGE_V2_ADDR, [T_FILL_V2, "0x" + "0" * 63 + "7", _pad(a), _pad(b)],
                    _u(0) + _u(123) + _u(1_000_000) + _u(2_000_000) + _u(0) + _u(0) + _u(0))])


EXCHANGE_V2_ADDR = "0xe111180000d2663c0091e4f400237545b87b996b"


def raw_events(d) -> list[dict]:
    return [json.loads(x) for x in (d / "raw_chain_events.jsonl").read_text(encoding="utf-8").splitlines()]


def test_explorer_source_keeps_only_the_logs_that_mention_the_wallet_by_default(cfg, key):
    """默认（chain.recover.raw_events: wallet）：回执逐笔处理，只留钱包地址出现在 topics 里、或由钱包合约自己发出
    的日志。修复前全部回执的全部日志都进内存和 raw_chain_events.jsonl（真实钱包 3,471 笔是 309,805 条、201 MB）。"""
    ex = NoisyExchange()
    small_wallet(ex)
    e = make_env(es_cfg(cfg, span=WIDE), ex)
    assert e.cfg.get("chain.recover.raw_events") == "wallet"
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    res = recover(e, ex.wallet, source="etherscan")
    assert res["exit_code"] == 0, res["failed_checks"]
    raw = raw_events(d)
    pad = "0x" + "0" * 24 + ex.wallet[2:]
    mine = [lg for lg in ex.all_logs() if pad in lg["topics"] or lg["address"] == ex.wallet]
    assert len(raw) == len(mine) == res["step2"]["logs"] < len(ex.all_logs())
    assert all(pad in r["topics"] or r["address"] == ex.wallet for r in raw)
    assert sum(1 for r in raw if r["address"] == ex.wallet) == len(ex.chain)          # 钱包合约自己发出的事件留着
    assert res["step2"]["raw_events"] == "wallet" and res["step2"]["receipts"]["logs_seen"] == len(ex.all_logs())
    assert res["raw_events"] == "wallet"
    # 转账表只存涉及钱包的行
    for table in ("chain_erc20_transfers", "chain_erc1155_transfers"):
        assert e.storage.count(table) > 0
        assert e.storage.count(table, "from_addr <> ? AND to_addr <> ?", [ex.wallet, ex.wallet]) == 0
    explorer_csv = (d / "polymarket_trades_full.csv").read_text(encoding="utf-8")
    scan = recover(e, ex.wallet, source="rpc-logs")
    assert (d / "polymarket_trades_full.csv").read_text(encoding="utf-8") == explorer_csv     # 两个来源仍然是同一张表
    scan_raw = raw_events(d)
    assert [r for r in raw if r["address"] != ex.wallet] == scan_raw                   # 两个来源的原始日志只差钱包自己发出的那几条
    both = recover(e, ex.wallet, source="both")
    assert check(both, "cross_check")["status"] == "passed" and both["exit_code"] == 0, both["failed_checks"]
    e.storage.close()


def test_raw_events_full_keeps_every_log_of_every_receipt(cfg, key):
    ex = NoisyExchange()
    small_wallet(ex)
    e = make_env(es_cfg(cfg, span=WIDE, **{"chain.recover.raw_events": "full"}), ex)
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    res = recover(e, ex.wallet, source="etherscan")
    raw = raw_events(d)
    assert len(raw) == len(ex.all_logs()) == res["step2"]["logs"] and res["step2"]["raw_events"] == "full"
    assert any(r["topics"][1].endswith("71" * 20) for r in raw if len(r["topics"]) > 1)       # 别人之间的转账也在
    assert res["exit_code"] == 0, res["failed_checks"]
    full_csv = (d / "polymarket_trades_full.csv").read_text(encoding="utf-8")
    e.storage.close()
    ex2 = NoisyExchange()
    small_wallet(ex2)
    e2 = make_env(es_cfg(cfg.with_data_dir(cfg.data_dir.parent / "wallet-mode"), span=WIDE), ex2)
    recover(e2, ex2.wallet, source="etherscan")
    d2 = e2.cfg.data_dir / "chain_recovery" / ex2.wallet
    assert (d2 / "polymarket_trades_full.csv").read_text(encoding="utf-8") == full_csv           # 成交表与取值无关
    e2.storage.close()
    from pm_data.chain_recover import RecoverUsageError
    e3 = make_env(es_cfg(cfg.with_data_dir(cfg.data_dir.parent / "bad-mode"), **{"chain.recover.raw_events": "some"}), ex)
    with pytest.raises(RecoverUsageError, match="raw_events"):
        recover(e3, ex.wallet, source="etherscan")
    e3.storage.close()


def test_many_transactions_need_an_explicit_source_instead_of_silently_defaulting_to_the_explorer(
        cfg, key, monkeypatch, capsys, tmp_path):
    """有密钥时默认来源是区块浏览器，要逐笔取回执。交易数超过 chain.etherscan.max_txs_default（50,000）而又没有
    明确写 --source 时，报参数错误，不悄悄换来源，也不闷头取几十万个回执。"""
    from pm_data.chain_recover import RecoverUsageError
    ex = FakeExchange()
    small_wallet(ex)
    assert cfg.get("chain.etherscan.max_txs_default") == 50000
    e = make_env(es_cfg(cfg, span=WIDE, **{"chain.etherscan.max_txs_default": 5}), ex)
    with pytest.raises(RecoverUsageError) as info:
        recover(e, ex.wallet, source=None)
    msg = str(info.value)
    assert "交易很多，逐笔取回执要很久" in msg and "--source etherscan" in msg and "--source rpc-logs" in msg
    assert f"{len(ex.chain)}" in msg and not [1 for m, _ in ex.rpc_calls if m == "eth_getTransactionReceipt"]
    res = recover(e, ex.wallet, source="etherscan")           # 明确写了来源：照做
    assert res["source"] == "etherscan" and res["step2"]["receipts"]["fetched"] == len(ex.chain)
    e.storage.close()
    ex2 = FakeExchange()
    small_wallet(ex2)
    base = cli_env(monkeypatch, tmp_path, ex2, etherscan={"max_txs_default": 5, "block_span": WIDE})
    monkeypatch.setenv("ETHERSCAN_API_KEY", ETHERSCAN_KEY)
    assert cli.main([*base, "chain-recover", ex2.wallet]) == 2
    assert "交易很多" in capsys.readouterr().err
    assert cli.main([*base, "chain-recover", ex2.wallet, "--source", "rpc-logs"]) == 0


def test_free_space_is_checked_before_the_big_files_are_written(cfg, ex, key):
    from pm_data.http import DiskSpaceError
    small_wallet(ex)
    e = make_env(es_cfg(cfg, span=WIDE), ex)
    tight = e.cfg.with_overrides({"storage.min_free_gb": 10 ** 9})
    from pm_data import chain_recover as cr
    rec = cr.ChainRecovery(tight, e.storage, e.chain, gamma=e.gamma, data=e.data, client=e.client)
    with pytest.raises(DiskSpaceError, match="磁盘"):
        rec.run(ex.wallet, source="etherscan")
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    assert not (d / "raw_chain_events.jsonl").exists() and not (d / "polymarket_trades_full.csv").exists()
    assert not [1 for m, _ in ex.rpc_calls if m == "eth_getTransactionReceipt"]       # 取回执之前就停下
    e.storage.close()


def test_start_block_is_reused_across_sources(cfg, ex, key):
    """先用日志扫描从某个起点做过，之后有了密钥、默认来源换成区块浏览器：不写起点时沿用上一次的起点，
    不回到配置里的默认起点（创世块）。"""
    small_wallet(ex)
    e = make_env(es_cfg(cfg, span=WIDE, **{"chain.logs_scan.start_block": 0}), ex)
    first = recover(e, ex.wallet, source="rpc-logs", from_block=LO)
    assert first["from_block"] == LO
    second = recover(e, ex.wallet, source=None)
    assert second["source"] == "etherscan" and second["from_block"] == LO
    e.storage.close()


# ============================================================================ 区块时间
class NoTimestampExchange(FakeExchange):
    """节点返回的日志不带 blockTimestamp（不少节点都这样）。"""

    def _receipt(self, tx):
        rec = super()._receipt(tx)
        if rec:
            for lg in rec["logs"]:
                lg.pop("blockTimestamp", None)
        return rec


def header_calls(ex) -> list[int]:
    return [int(p[0], 16) for m, p in ex.rpc_calls if m == "eth_getBlockByNumber"]


def test_explorer_rows_carry_the_block_time_so_no_block_headers_are_fetched(cfg, key):
    """账户接口的每一行自带 timeStamp：日志没带区块时间时用它，不逐区块取区块头。"""
    ex = NoTimestampExchange()
    s = small_wallet(ex)
    e = make_env(es_cfg(cfg, span=WIDE), ex)
    res = recover(e, ex.wallet, source="etherscan")
    assert res["exit_code"] == 0, res["failed_checks"]
    assert res["step2"]["blocks_without_timestamp"] == 0 and res["step2"]["block_times_from_explorer"] > 0
    assert set(header_calls(ex)) <= {res["from_block"], res["to_block"]}          # 只问了扫描起点和终点
    d = e.cfg.data_dir / "chain_recovery" / ex.wallet
    with open(d / "polymarket_trades_full.csv", encoding="utf-8") as fh:
        buy = next(ln for ln in fh if s["tx"]["buy"] in ln)
    assert "2026-05-28 20:26:50" in buy and res["step3"]["first_tx_utc"] == "2026-05-28 20:26:41"
    e.storage.close()


def test_block_times_fetched_from_headers_are_stored_and_not_fetched_again(cfg):
    ex = NoTimestampExchange()
    small_wallet(ex)
    e = make_env(rc_cfg(cfg), ex)
    first = recover(e, ex.wallet)
    blocks = {r["block"] for r in ex.chain.values()}
    assert first["step2"]["blocks_without_timestamp"] == len(blocks) and blocks <= set(header_calls(ex))
    assert first["step3"]["first_tx_utc"] == "2026-05-28 20:26:40" and first["exit_code"] == 0
    assert e.storage.count("chain_block_times") >= len(blocks)
    e.client.close()
    ex.rpc_calls.clear()
    e2 = make_env(rc_cfg(cfg), ex, storage=e.storage)         # 新的一次运行（新的采集器，内存里没有缓存）
    second = recover(e2, ex.wallet)
    assert header_calls(ex) == [] and second["step2"]["blocks_without_timestamp"] == 0
    assert second["step3"]["first_tx_utc"] == "2026-05-28 20:26:40"
    assert check(second, "fingerprint")["status"] == "passed"
    e.storage.close()


# ============================================================================ 探测超时；服务端上限再次下调
def test_first_block_probe_that_times_out_falls_back_to_walking_from_the_start(cfg, ex, key):
    """交易极多的钱包，连“最早的一行在哪个区块”都可能查到超时。修复前这直接以退出码 3 结束；
    现在不靠探测了，从起点一段一段取。"""
    busy_wallet(ex)
    ex.etherscan_probe_timeout_over = 1000                    # offset=1 的探测在超过 1,000 个区块的范围上超时
    e = make_env(es_cfg(cfg, span=500), ex)
    hi = ex.block(T0 + 12000)
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, hi)
    assert st["probe_timeouts"] == len(ACTIONS)
    for a in ACTIONS:
        assert st["actions"][a]["first_block"] is None and st["actions"][a]["probe"] == "timeout"
        assert e.storage.count("chain_account_rows", "wallet = ? AND source_action = ?", [ex.wallet, a]) == \
            expected_rows(ex, a), a
        rs = [(int(c["startblock"]), int(c["endblock"])) for c in calls(ex, a)]
        assert rs[0][0] == LO and rs[-1][1] == hi and all(y[0] == x[1] + 1 for x, y in zip(rs, rs[1:]))      # 从起点走到终点
    e.storage.close()


def test_a_server_cap_lower_than_the_known_ones_is_caught_by_checking_the_last_row(cfg, key):
    """服务端的单次上限再次下调（这里是 500，不在已知的 1,000、10,000 里）：返回的行数既没到每页行数，也不等于
    已知上限，修复前会被当成“这一段取完了”。现在每个非空段取完后再问一次“这一段的最后一行”，对不上就继续拆分。"""
    ex = many_transfers(1200)
    ex.etherscan_max_rows = 500
    e = make_env(rc_cfg(cfg), ex)                             # 默认配置：每页 1,000 行，每段 50,000 个区块
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, ex.block(T0 + 6000))
    got = tokentx_hashes(e, ex.wallet)
    assert len(got) == 1200 == len(set(got)) and set(got) == set(ex.chain)        # 一行不少，也不重复
    assert st["splits"] > 0 and st["confirm_requests"] > 0 and 500 in es.row_caps  # 新的上限记住了，之后直接拆
    confirms = [q for q in ex.etherscan_calls if q["offset"] == "1" and q["sort"] == "desc"]
    assert confirms and all(q["action"] == "tokentx" for q in confirms)           # 空的段不用确认
    e.storage.close()
    # 可以关掉（省一些请求）：那就回到只靠已知上限判断
    ex2 = many_transfers(1200)
    ex2.etherscan_max_rows = 500
    e2 = make_env(rc_cfg(cfg.with_data_dir(cfg.data_dir.parent / "no-confirm"),
                         **{"chain.etherscan.confirm_last_row": False}), ex2)
    st2 = EtherscanCollector(e2.cfg, e2.client, e2.storage).index(ex2.wallet, LO, ex2.block(T0 + 6000))
    assert st2["confirm_requests"] == 0 and len(tokentx_hashes(e2, ex2.wallet)) == 500
    e2.storage.close()


def test_last_row_check_costs_one_request_per_non_empty_segment_and_agrees_on_complete_data(cfg, ex, key):
    busy_wallet(ex)
    e = make_env(es_cfg(cfg), ex)
    assert e.cfg.get("chain.etherscan.confirm_last_row") is True
    hi = ex.block(T0 + 12000)
    es = EtherscanCollector(e.cfg, e.client, e.storage)
    st = es.index(ex.wallet, LO, hi)
    assert st["splits"] == 0
    for a in ACTIONS:
        segs = {(int(c["startblock"]), int(c["endblock"])) for c in calls(ex, a)}
        blocks = [int(r["blockNumber"]) for r in ex._explorer_rows(a)]
        non_empty = {s for s in segs if any(s[0] <= b <= s[1] for b in blocks)}
        confirms = [(int(c["startblock"]), int(c["endblock"])) for c in calls(ex, a, probes=True)
                    if c["offset"] == "1" and c["sort"] == "desc"]
        assert sorted(confirms) == sorted(non_empty), a
    e.storage.close()

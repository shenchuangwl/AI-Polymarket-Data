"""SYNTHETIC TEST FIXTURE。像用户那样用命令行跑整个流程，再从库和报告里看结果。"""

from __future__ import annotations

import json
from decimal import Decimal as D

import duckdb

from pm_data import cli
from tests.fixtures.fakeapi import NOW
from tests.test_cli_misc import patched_cli


class Flow:
    """用命令行跑：fetch → markets → build → verify-chain，再从库和报告里看结果。"""

    def __init__(self, monkeypatch, tmp_path, ex):
        self.ex, self.data, self.now, self.options = ex, tmp_path / "d", NOW, []
        ex.clock = lambda: self.now                                   # 链上最新的区块跟着“现在”走
        patched_cli(monkeypatch, ex)
        monkeypatch.setattr("pm_data.http.TokenBucket.acquire", lambda self, n=1.0: 0.0)     # 离线测试不用限速
        for mod in ("incremental", "collectors.data_api", "verify_chain"):
            monkeypatch.setattr(f"pm_data.{mod}.now_unix", lambda: self.now)

    def settings(self, text: str) -> None:
        """覆盖默认配置：写一个只含要改的键的 YAML，之后的命令都带上 --config。"""
        path = self.data.parent / "my.yaml"
        path.write_text(text, encoding="utf-8")
        self.options = ["--config", str(path)]

    def cmd(self, name: str, *args: str) -> int:
        return cli.main([*self.options, "--data-dir", str(self.data), "-q", name, self.ex.wallet, *args])

    def load(self, *args: str) -> int:
        assert self.cmd("fetch", *args) == 0
        self.cmd("markets")
        return self.cmd("build", "--offline")

    def verify(self) -> int:
        return self.cmd("verify-chain", "--sample", "0")

    def rows(self, sql: str, *params) -> list[tuple]:
        con = duckdb.connect(str(self.data / "pm_data.duckdb"), read_only=True)
        try:
            return con.execute(sql, list(params)).fetchall()
        finally:
            con.close()

    def one(self, sql: str, *params):
        return self.rows(sql, *params)[0][0]

    def text(self, name: str) -> str:
        return (self.data / "reports" / self.ex.wallet / name).read_text(encoding="utf-8")

    def json(self, name: str) -> dict:
        return json.loads(self.text(name + ".json"))

    @property
    def integrity(self) -> dict:
        return self.json("data_integrity_report")

    @property
    def cash(self) -> dict:
        return self.json("cash_check")

    @property
    def duplicates(self) -> dict:
        return self.json("verify_chain")["duplicates"]

    def fills(self) -> list[tuple]:
        return self.rows("SELECT ts, side, token_amount, usdc_amount FROM fact_trades ORDER BY ts, side, token_amount")

    def dropped(self, kind: str = "api_duplicate") -> list[tuple]:
        return self.rows("SELECT ts, tx_hash, amount, severity, detail FROM anomalies_full WHERE kind = ? "
                         "ORDER BY ts, tx_hash, amount", kind)

    def assert_ledger_is_the_chain(self) -> None:
        """账本里每笔交易的现金和每个代币的份额，与链上逐笔相同：一笔不多，一笔不少。"""
        book: dict[str, dict] = {}
        for tx, token, cash, shares in self.rows("SELECT tx_hash, token_id, SUM(cash_delta), SUM(share_delta) FROM "
                                                 "ledger_full GROUP BY ALL"):
            t = book.setdefault(tx, {"cash": D(0)})
            t["cash"] += cash
            if shares:
                t[token] = shares
        want = {tx: {"cash": r["cash"], **{t: q for t, q in r["shares"].items() if q}} for tx, r in self.ex.chain.items()}
        assert {tx: t for tx, t in book.items() if any(t.values())} == {tx: t for tx, t in want.items() if any(t.values())}

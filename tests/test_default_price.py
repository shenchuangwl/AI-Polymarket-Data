"""没有成交过的代币没有价格。真实例子：一个钱包在 2028 民主党提名这个事件里做过一次转换，得到 67 个还没启用的占位候选人的
份额；CLOB 的 /last-trade-price 对它们答 200、{"price": "0.5", "side": ""}，工具当成真价格，凭空多出 49,854 USDC 的未实现盈利。
SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

from pm_data.cli import make_mark_fn
from pm_data.build.ledger import build_ledger
from pm_data.build.trades import build_fact_trades
from pm_data.collectors.clob import ClobCollector
from tests.conftest import make_env
from tests.fixtures.fakeapi import NOW, T0


def env_with_clob(cfg, ex):
    e = make_env(cfg, ex)
    e.clob = ClobCollector(e.cfg, e.client)
    return e


def test_the_default_half_is_not_a_price(cfg, ex):
    ex.last_trades = {"7": ("0.5", "BUY"), "8": ("0.135", "SELL")}
    e = env_with_clob(cfg, ex)
    assert e.clob.last_trade_price("7") == D("0.5")                    # 真的在 0.5 成交过
    assert e.clob.mark("8") == (D("0.135"), "clob_last_trade")
    assert e.clob.last_trade_price("9") is None and e.clob.mark("9") == (None, "none")
    e.storage.close()


def test_shares_that_never_traded_are_listed_as_without_a_price(cfg, ex):
    ex.last_trades = {}
    c = ex.market(1, "will-person-aw-win-the-nomination", prices=("0.5", "0.5"), closed=False)
    ex.deposit(T0 + 1, 2000)
    ex.split(T0 + 10, c, 1500)
    official = ex.official_positions
    ex.official_positions = lambda: [p for p in official() if p["condition_id"] != c]     # 官方持仓里没有它
    e = env_with_clob(cfg, ex)
    e.data.fetch_wallet(ex.wallet, "all", end=NOW, parallel=1)
    e.data.positions(ex.wallet, "OPEN")
    e.gamma.markets_by_conditions([c])
    build_fact_trades(e.storage, e.cfg, ex.wallet, "t1")
    s = build_ledger(e.storage, e.cfg, ex.wallet, "t1", make_mark_fn(e))
    assert s["price_missing_positions"] == 2 and D(s["price_missing_cost"]) == D(1500)
    assert D(s["unrealized_fifo"]) == 0 and D(s["total_pnl_fifo"]) == 0
    assert e.storage.rows("SELECT DISTINCT mark_price, status FROM pnl_decomposition") == [(None, "price_missing")]
    e.storage.close()

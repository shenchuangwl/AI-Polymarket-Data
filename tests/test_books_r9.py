"""接口整笔漏掉一笔交易、由链上补回时，现金和份额记在正确的市场里；分不清就不入账、不说完整。SYNTHETIC TEST FIXTURE。"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from pm_data.verify_chain import ChainVerifier
from tests.fixtures.fakeapi import NOW, OTHER, T0, FakeExchange, cid
from tests.fixtures.flow import Flow
from tests.test_integrity_r7 import lose, not_in_positions, refreshed_at, unlisted
from tests.test_real_wallet_gaps import two_noes
from tests.test_screening import BASE, DAY, tf_wallet
from tests.test_screening_review import pm  # noqa: F401
from tests.test_truth import small


@pytest.fixture
def flow(monkeypatch, tmp_path, ex, capsys):
    return Flow(monkeypatch, tmp_path, ex)


def hidden_from_gamma(ex: FakeExchange, *cids: str) -> list[int]:
    """Gamma 查不到这几个市场。返回一个列表：清空它就查得到了。"""
    real, on = ex._markets, [1]

    def markets(q):
        keep = ex.markets
        if on:
            ex.markets = {k: v for k, v in keep.items() if k not in cids}
        try:
            return real(q)
        finally:
            ex.markets = keep
    ex._markets = markets
    return on


def pnl(flow: Flow) -> dict:
    return {c: v for c, v in flow.rows("SELECT condition_id, SUM(total_pnl_fifo) FROM pnl_decomposition GROUP BY 1")}


# ============================================================================ 一笔交易结算几个市场
AT = T0 + 3000


def three_markets(ex: FakeExchange) -> tuple[list[str], dict[str, D]]:
    """三个市场两侧各买 100 份，成本 90：第一、三个赢在 0 侧，第二个赢在 1 侧。返回 (市场, 不再做什么时的盈亏)。"""
    ex.deposit(T0 + 1, 5000)
    made = []
    for i, (slug, won) in enumerate((("btc-updown-5m-1780000200", 0), ("btc-updown-15m-1780000900", 1), ("btc-updown-15m-1780001800", 0))):
        c = ex.market(i + 1, slug, prices=("0", "1") if won else ("1", "0"))
        ex.trade(T0 + 100 + 10 * i, c, 0, "BUY", 100, "0.5")
        ex.trade(T0 + 105 + 10 * i, c, 1, "BUY", 100, "0.4")
        made.append(c)
    return made, dict.fromkeys(made, D(10))


def merge_two(ex, a, b, c):
    return ex.merge(AT, b, 80, tx=ex.merge(AT, a, 60)), {}


def merge_and_redeem(ex, a, b, c):
    return ex.redeem(AT, b, 1, 100, 100, tx=ex.merge(AT, a, 60)), {}


def redeem_three(ex, a, b, c):
    """第一个只赎回输的一侧，后两个赎回赢的。"""
    tx = ex.redeem(AT, a, 1, 100, 0)
    ex.redeem(AT, b, 1, 100, 100, tx=tx)
    return ex.redeem(AT, c, 0, 100, 100, tx=tx), {}


def split_two(ex, a, b, c):
    return ex.split(AT, b, 80, tx=ex.split(AT, a, 60)), {}


def merge_then_redeem_the_rest(ex, a, b, c):
    return ex.redeem(AT, b, 1, 60, 60, tx=ex.merge(AT, b, 40)), {}


def redeem_and_withdraw(ex, a, b, c):
    """赎回的 100 在同一笔交易里转走：现金净额是 0，但不是亏了 100。"""
    tx = ex.redeem(AT, b, 1, 100, 100)
    ex.side_transfer(tx, OTHER, D(-30))
    return tx, {}


def redeem_then_merge(ex, a, b, c):
    return ex.merge(AT, a, 60, tx=ex.redeem(AT, b, 1, 100, 100)), {}


def deposit_and_split(ex, a, b, c):
    return ex.split(AT, a, 60, tx=ex.deposit(AT, 300)), {}


def split_and_merge_again(ex, a, b, c):
    """同一个市场先拆 60 再合 30：两行都要有，只记净额的话拆分份额一直少于官方，永远停在“数据不完整”。"""
    return ex.merge(AT, a, 30, tx=ex.split(AT, a, 60)), {}


@pytest.mark.parametrize("listed", [True, False], ids=["官方持仓里有", "官方持仓里没有"])
@pytest.mark.parametrize("what", [merge_two, merge_and_redeem, redeem_three, split_two, merge_then_redeem_the_rest, redeem_and_withdraw,
                                  redeem_then_merge, deposit_and_split, split_and_merge_again])
def test_every_market_in_one_transaction_gets_its_own_cash(flow, ex, what, listed):
    """原来整笔现金都记给代币编号最小的那个市场：总盈亏对，逐市场、逐周期的全错，还写着“完整”。"""
    made, want = three_markets(ex)
    tx, extra = what(ex, *made)
    if not listed:
        unlisted(ex, *made)
    lose(ex, tx)
    refreshed_at(ex, NOW - 3600)
    flow.load()
    assert flow.verify() == 0 and flow.integrity["complete"], flow.integrity["problems"]
    assert pnl(flow) == {**want, **extra}
    assert flow.json("wallet_summary")["self_check_passed"]
    flow.assert_ledger_is_the_chain()


def test_screening_counts_only_the_profit_of_its_own_timeframe(pm):                              # noqa: F811
    """5 分钟市场真实盈利差一点不到门槛；一笔同时合并 5 分钟和 15 分钟市场的交易被接口漏掉。原来 15 分钟那份现金也记进了 5 分钟市场，合格了。"""
    ex = FakeExchange()
    ex.deposit(BASE - DAY, 1_000_000)
    tf_wallet(ex, [4800] * 10)
    at = BASE + 3 * DAY + 7200
    five, quarter = ex.market(80, f"btc-updown-5m-{at}"), ex.market(81, f"btc-updown-15m-{at}")
    for m in (five, quarter):
        for side in (0, 1):
            ex.trade(at + 10 + side, m, side, "BUY", 20000, "0.5")
    lose(ex, ex.merge(at + 60, quarter, 20000, tx=ex.merge(at + 60, five, 20000)))
    refreshed_at(ex, NOW - 3600)
    r = pm(ex, [ex.wallet], "--preset", "crypto5m").results[ex.wallet]
    assert r["status"] == "rejected" and "profit_below_min" in r["reason_codes"], r


# ============================================================================ 不知道是哪个市场
@pytest.mark.parametrize("bought", ["接口列出了买入", "买入也漏了"])
def test_two_unknown_tokens_are_not_taken_for_one_market(flow, ex, bought):
    """核对时 Gamma 正好出错，一笔里赎回两个市场，份额相同，一输一赢：现金正好等于份额，看上去与合并一模一样。原来当成一个市场的合并，盈亏多出
    1,000，Gamma 恢复之后也改不回来。接口列出了买入的，成交里写明了是哪个市场，当时就分得清；买入也漏了的，等 Gamma 恢复。"""
    small(ex)
    a, b = ex.market(7, "btc-updown-5m-1780002300", prices=("0", "1")), ex.market(8, "btc-updown-15m-1780002600")
    buys = [ex.trade(T0 + 500, a, 0, "BUY", 1000, "0.4"), ex.trade(T0 + 510, b, 0, "BUY", 1000, "0.5")]
    lose(ex, ex.redeem(T0 + 900, b, 0, 1000, 1000, tx=ex.redeem(T0 + 900, a, 0, 1000, 0)))
    unlisted(ex, a, b)
    away = hidden_from_gamma(ex, a, b)
    if bought == "买入也漏了":
        for tx in buys:
            lose(ex, tx)
    flow.load()
    if bought == "接口列出了买入":
        assert flow.verify() == 0 and pnl(flow) == {cid(1): D(50), a: D(-400), b: D(500)}
    else:
        assert flow.verify() == 4 and not flow.integrity["complete"] and flow.cmd("export") == 4
        assert "哪个市场" in next(f["note"] for f in flow.cash["findings"] if f["category"] == "unexplained")
    away.clear()
    assert flow.cmd("markets") == 0
    flow.cmd("build")
    assert flow.verify() == 0 and flow.integrity["complete"]
    assert pnl(flow) == {cid(1): D(50), a: D(-400), b: D(500)}


@pytest.mark.parametrize("what", ["拆分", "拆分再卖一边", "买两边再合并"])
def test_an_unknown_market_still_counts_in_the_total(flow, ex, what):
    """整个市场接口都没有列出，Gamma 和官方持仓里也没有，其中有拆分或合并：成本和收入都要算进总盈亏，并写明有代币不知道是哪个市场。原来
    拆分花的钱、合并收回的钱不进盈亏，还写着“完整”。"""
    small(ex)
    ex.redeem(T0 + 200, cid(1), 0, 100, 100)
    m = ex.market(5, "btc-updown-15m-1780001100", prices=("1", "0"))
    if what == "拆分":
        lost, real = [ex.split(T0 + 1000, m, 300)], D(0)
    elif what == "拆分再卖一边":
        lost, real = [ex.split(T0 + 1000, m, 300), ex.trade(T0 + 1100, m, 1, "SELL", 300, "0.4"), ex.redeem(T0 + 2500, m, 0, 300, 300)], D(120)
    else:
        lost = [ex.trade(T0 + 1000, m, 0, "BUY", 100, "0.3"), ex.trade(T0 + 1010, m, 1, "BUY", 100, "0.4"), ex.merge(T0 + 1100, m, 100)]
        real = D(30)
    ex.deposit(T0 + 5000, 5)
    for tx in lost:
        lose(ex, tx)
    unlisted(ex, m)
    away = hidden_from_gamma(ex, m)
    flow.load()
    assert flow.verify() == 0
    assert flow.integrity["unnamed_tokens"] == 2 and "哪个市场" in flow.integrity["status_text"], flow.integrity
    got = D(flow.one("SELECT SUM(total_pnl_fifo) FROM pnl_decomposition"))
    summary = flow.json("wallet_summary")
    assert got == D(50) + real and summary["self_check_passed"], got
    if what == "拆分":                                                     # 手里还有、没有价格的：按成本算，并且写明有几个
        assert D(summary["holdings_cost_fifo"]) == 300 and summary["price_missing_positions"] == 2
    away.clear()                                                         # Gamma 里有了：再构建一次就归到市场，手里的份额也计价了
    assert flow.cmd("build") == 0 and flow.integrity["unnamed_tokens"] == 0 and flow.integrity["status"] == "complete"
    assert pnl(flow) == {cid(1): D(50), m: real} and flow.json("wallet_summary")["price_missing_positions"] == 0


def test_a_missed_split_of_a_market_the_official_knows_can_be_completed(flow, ex):
    """钱包在一个市场只拆分过一次，接口漏了；官方持仓里有它。原来拆分记成“未知”，重复执行多少次都停在“数据不完整”。"""
    small(ex)
    ex.redeem(T0 + 200, cid(1), 0, 100, 100)
    m = ex.market(5, "btc-updown-15m-1780001100", prices=("1", "0"))
    lose(ex, ex.split(T0 + 1000, m, 50))
    ex.deposit(T0 + 5000, 5)
    flow.load()
    flow.verify()
    assert flow.cmd("build") == 0 and flow.integrity["complete"], flow.integrity["problems"]
    assert pnl(flow) == {cid(1): D(50), m: D(0)}


# ============================================================================ 一笔交易里还有别的事
def bought_elsewhere(ex, a, b, c):
    """从别的合约手里花 60 买到 100 份：没有认得的成交日志。原来记成别人白送的份额加自己转出一笔钱，盈亏多出全部成本。"""
    tx = ex.token_transfer_in(AT, a, 0, 100)
    ex.side_transfer(tx, "0x" + "d9" * 20, D(-60))
    return tx


def bought_elsewhere_with_the_payout(ex, a, b, c):
    """同一笔里赎回另一个市场得到 100，花掉其中 60。"""
    tx = ex.redeem(AT, b, 1, 100, 100)
    ex._chain(tx, AT, shares={ex.tokens(a)[0]: D(100)})
    ex.side_transfer(tx, "0x" + "d9" * 20, D(-60))
    return tx


def split_and_sell(ex, a, b, c):
    return ex.trade(AT, a, 1, "SELL", 50, "0.3", tx=ex.split(AT, a, 50))


@pytest.mark.parametrize("what", [bought_elsewhere, bought_elsewhere_with_the_payout, split_and_sell])
def test_what_cannot_be_told_apart_is_not_booked(flow, ex, what):
    """分不清一笔里各是什么的：不写下错的行，照实说不完整。原来补回的行金额是错的。"""
    made, _ = three_markets(ex)
    tx = lose(ex, what(ex, *made))
    flow.load()
    assert flow.verify() == 4 and not flow.integrity["complete"]
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE tx_hash = ?", tx) == 0
    assert flow.one("SELECT COUNT(*) FROM ledger_full WHERE tx_hash = ?", tx) == 0


def test_a_deposit_listed_without_the_purchase_in_the_same_transaction(flow, ex):
    """充值和买入在同一笔交易里，接口只列出充值：买入花的 30 不是“充值金额不符”。"""
    (a, b, c), _ = three_markets(ex)
    tx = ex.trade(AT, b, 1, "BUY", 50, "0.6", tx=ex.deposit(AT, 300))
    for feed in ("_activity_rows", "_trade_rows"):
        real = getattr(ex, feed)
        setattr(ex, feed, lambda q, real=real: [r for r in real(q) if not (r["transaction_hash"] == tx and r["type" if "type" in r else "side"]
                                                                          in ("TRADE", "BUY"))])
    flow.load()
    assert flow.verify() == 4 and flow.cash["status"] == "failed"
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE tx_hash = ?", tx) == 0


def redeem_and_redeem_another(ex, a, b, c):
    return ex.redeem(AT, b, 1, 100, 100, tx=ex.redeem(AT, a, 0, 100, 100, tx=ex.deposit(AT, 300))), ("REDEEM", b)


def redeem_and_merge_another(ex, a, b, c):
    return ex.merge(AT, b, 60, tx=ex.redeem(AT, a, 0, 100, 100, tx=ex.deposit(AT, 300))), ("MERGE", b)


def redeem_and_merge_the_same(ex, a, b, c):
    return ex.merge(AT, a, 60, tx=ex.redeem(AT, a, 0, 40, 40, tx=ex.deposit(AT, 300))), ("MERGE", a)


def redeem_twice_the_same_side(ex, a, b, c):
    return ex.redeem(AT, a, 0, 60, 60, tx=ex.redeem(AT, a, 0, 40, 40, tx=ex.deposit(AT, 300))), ("REDEEM", a)


def redeem_both_sides_and_miss_the_winner(ex, a, b, c):
    return ex.redeem(AT, a, 0, 100, 100, tx=ex.redeem(AT, a, 1, 100, 0, tx=ex.deposit(AT, 300))), ("REDEEM", a)


@pytest.mark.parametrize("what", [redeem_and_redeem_another, redeem_and_merge_another, redeem_and_merge_the_same, redeem_twice_the_same_side,
                                  redeem_both_sides_and_miss_the_winner])
def test_a_deposit_and_a_redemption_listed_without_the_rest(flow, ex, what):
    """接口列出了一笔里的充值和一次赎回，漏了同一笔里的另一次赎回或合并：漏掉的钱不是“充值金额不符”，那些份额也不再在手里。"""
    made, _ = three_markets(ex)
    tx, (typ, c) = what(ex, *made)
    real = ex._activity_rows
    gone = next(r for r in reversed(ex.activity) if r["transaction_hash"] == tx and r["type"] == typ and r["condition_id"] == c)
    ex._activity_rows = lambda q: [r for r in real(q) if r != gone]
    flow.load()
    assert flow.verify() == 4 and not flow.integrity["complete"]
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE tx_hash = ?", tx) == 0


@pytest.mark.parametrize("missing", ["整个市场", "只差一侧"])
def test_a_token_is_not_put_into_the_only_market_left_by_guess(flow, ex, missing):
    """核对时 Gamma 出错，官方持仓里只有市场 A 的一侧：A 的另一侧和 B 的代币都查不到，不能一起算成 B 的。原来写着“完整”，逐市场全错，Gamma
    恢复之后也改不回来。接口的成交里写明了代币是哪个市场的，照它的就分得清。"""
    small(ex)
    ex.redeem(T0 + 200, cid(1), 0, 100, 100)
    a, b = ex.market(7, "btc-updown-5m-1780002300", prices=("0", "1")), ex.market(8, "btc-updown-15m-1780002600", prices=("1", "0"))
    bought = [ex.trade(T0 + 500, a, 0, "BUY", 300, "0.4"), ex.split(T0 + 505, a, 250) if missing == "只差一侧" else
              ex.trade(T0 + 505, a, 1, "BUY", 250, "0.5"), ex.trade(T0 + 510, b, 0, "BUY", 1000, "0.5")]
    tx = ex.redeem(T0 + 900, a, 0, 300, 0)
    ex.redeem(T0 + 900, a, 1, 250, 250, tx=tx)
    lose(ex, ex.redeem(T0 + 900, b, 0, 1000, 1000, tx=tx))
    ex.deposit(T0 + 5000, 5)
    real = ex.official_positions
    ex.official_positions = lambda: [p for p in real() if p["condition_id"] != b and p["token_id"] != ex.tokens(a)[1]]
    if missing == "只差一侧":                                               # B 的买入接口也漏了：它的代币哪里都没有写明
        lose(ex, bought[2])
    away = hidden_from_gamma(ex, a, b)
    flow.load()
    code = flow.verify()
    if missing == "整个市场":                                               # 两个市场的成交接口都列出了，写明了代币属于谁
        assert code == 0 and pnl(flow) == {cid(1): D(50), a: D(5), b: D(500)}, pnl(flow)
    else:
        assert code == 4 and not flow.integrity["complete"], pnl(flow)
        assert flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE tx_hash = ?", tx) == 0
    away.clear()
    flow.cmd("markets"), flow.cmd("build")
    assert flow.verify() == 0 and flow.integrity["complete"], flow.integrity["problems"]
    assert pnl(flow) == {cid(1): D(50), a: D(5 if missing == "整个市场" else -120), b: D(500)}, pnl(flow)


def test_the_payout_goes_to_the_side_that_won(flow, ex):
    """两侧各 100 份在一笔里赎回：钱记给赢的那一侧，逐代币的盈亏才对。原来总是记给代币编号小的那一侧。"""
    (a, b, c), _ = three_markets(ex)
    lose(ex, ex.redeem(AT, b, 0, 100, 0, tx=ex.redeem(AT, b, 1, 100, 100)))
    lose(ex, ex.redeem(AT + 10, a, 0, 100, 100, tx=ex.redeem(AT + 10, a, 1, 100, 0)))
    flow.load()
    assert flow.verify() == 0
    got = dict(flow.rows("SELECT token_id, total_pnl_fifo FROM pnl_decomposition"))
    assert [got[t] for t in ex.tokens(a) + ex.tokens(b)] == [D(50), D(-40), D(-50), D(60)]


def test_the_payout_moves_to_the_winner_once_the_result_is_known(flow, ex):
    """补回时 Gamma 没有答、不知道哪一侧赢，钱先记给了其中一侧；查得到结算价之后重新构建，要改到赢的那一侧。原来再也不改。"""
    made, _ = three_markets(ex)
    for i, m in enumerate(made[:2]):
        lose(ex, ex.redeem(AT + 10 * i, m, 0, 100, 100 * (i == 0), tx=ex.redeem(AT + 10 * i, m, 1, 100, 100 * (i == 1))))
    unlisted(ex, *made[:2])
    away = hidden_from_gamma(ex, *made[:2])
    flow.load()
    flow.verify()
    assert pnl(flow)[made[0]] == pnl(flow)[made[1]] == 10, pnl(flow)
    away.clear()
    flow.cmd("markets"), flow.cmd("build")
    got = dict(flow.rows("SELECT token_id, total_pnl_fifo FROM pnl_decomposition"))
    assert [got[t] for m in made[:2] for t in ex.tokens(m)] == [D(50), D(-40), D(-50), D(60)]


@pytest.mark.parametrize("what", ["拆分", "拆分又合并", "拆分之后两侧赎回"])
def test_the_other_side_of_the_only_market_is_that_market(flow, ex, what):
    """只涉及一个市场的一笔，它的一侧认得（买过），另一侧哪里都查不到：回执里只有这一个市场的事件，另一侧就是它的。"""
    ex.deposit(T0 + 1, 1000)
    c = ex.market(7, "btc-updown-5m-1780002300", prices=("1", "0"))
    ex.trade(T0 + 500, c, 0, "BUY", 100, "0.5")
    tx = ex.split(AT, c, 60)
    if what != "拆分":
        ex.merge(AT, c, 20, tx=tx) if what == "拆分又合并" else ex.redeem(AT, c, 0, 100, 100, tx=ex.redeem(AT, c, 1, 50, 0, tx=tx))
    lose(ex, tx)
    ex.deposit(T0 + 5000, 5)
    unlisted(ex, c)
    away = hidden_from_gamma(ex, c)
    flow.load()
    flow.verify()
    assert flow.cash["status"] == "explained", flow.cash["findings"]
    away.clear()
    flow.cmd("markets"), flow.cmd("build")
    assert flow.verify() == 0 and pnl(flow) == {c: D(50)}, pnl(flow)
    flow.assert_ledger_is_the_chain()


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_the_commission_of_a_restored_fill_is_kept_apart(flow, ex, side):
    """第三方应用另收的佣金：接口列出的成交单独记，补回的成交也要单独记，不能混进成本或者手续费。"""
    c, app = small(ex), "0x" + "f7" * 20
    tx = ex.trade(T0 + 300, c, 0, side, 40, "0.4", usdc="16")
    ex.side_transfer(tx, app, -D("0.5"))
    lose(ex, tx)
    flow.load()
    assert flow.verify() == 0
    assert flow.rows("SELECT event_type, SUM(cash_delta) FROM ledger_full WHERE tx_hash = ? GROUP BY 1 ORDER BY 1", tx) == [
        ("FEE", D("-0.5")), ("TRADE_FILL", D(-16) if side == "BUY" else D(16))]
    assert flow.one("SELECT SUM(fee_usdc) FROM ledger_full WHERE tx_hash = ? AND event_type = 'TRADE_FILL'", tx) == 0
    flow.assert_ledger_is_the_chain()


def test_a_large_commission_is_named_the_same_way_whether_listed_or_restored(flow, ex):
    """在成交的同一笔交易里付给第三方的，不看金额，都是佣金：接口列出的和补回的用同一条规则。"""
    c, app = small(ex), "0x" + "f7" * 20
    for i in range(2):
        tx = ex.trade(T0 + 300 + 100 * i, c, 0, "BUY", 400, "0.4")
        ex.side_transfer(tx, app, D(-30))
    lose(ex, tx)
    flow.load()
    assert flow.verify() == 0
    assert flow.rows("SELECT event_type, SUM(cash_delta), COUNT(*) FROM ledger_full WHERE event_type IN ('FEE', 'ERC20_TRANSFER') GROUP BY 1") == [
        ("FEE", D(-60), 2)]


def test_a_restored_purchase_paid_directly_to_the_seller_and_two_apps(flow, ex):
    """新合约上买卖双方直接转账：对手方也在往来地址里，另有两个收款地址时，不能因此说不清。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "BUY", 40, "0.4")
    ex.chain[tx]["cp"] = ex.chain[tx]["fills"][0]["taker"] = "0x" + "5e" * 20       # 现金直接付给对手方
    ex.side_transfer(tx, "0x" + "f7" * 20, D("-0.5"))
    ex.side_transfer(tx, "0x" + "f8" * 20, D("-0.3"))
    lose(ex, tx)
    flow.load()
    assert flow.verify() == 0, flow.cash["findings"]
    assert flow.rows("SELECT event_type, SUM(cash_delta) FROM ledger_full WHERE tx_hash = ? GROUP BY 1 ORDER BY 1", tx) == [
        ("FEE", D("-0.8")), ("TRADE_FILL", D(-16))]


def paid_directly(ex: FakeExchange, tx: str, fee="0", apps=()) -> None:
    """现金直接付给卖家，手续费直接付给收费地址，另付给几个应用。"""
    rec = ex.chain[tx]
    rec["cp"] = rec["fills"][0]["taker"] = "0x" + "5e" * 20
    if D(fee):
        rec.setdefault("moves", []).append(("0x" + "fe" * 20, -D(fee)))
    for i, amount in enumerate(apps):
        ex.side_transfer(tx, f"0x{0xf6 - i:02x}" + "a1" * 19, -D(amount))


@pytest.mark.parametrize("apps", [["0.5"], ["0.5", "0.3"]], ids=["一个应用", "两个应用"])
@pytest.mark.parametrize("fee", ["0", "0.2"])
@pytest.mark.parametrize("direct", [True, False], ids=["直接付款", "经过交易所"])
def test_commissions_are_told_from_the_seller_and_the_fee(flow, ex, direct, fee, apps):
    """同一种成交，接口列出的、漏掉由链上补回的、补回之后接口又列出来的：佣金都按收款地址分开记，卖家和收费地址不算。原来接口列出的
    只看金额最大的一个收款人，补回的遇到直接付的手续费就说不清，补回之后又列出来的丢掉第二个应用，永远“不完整”。"""
    c = small(ex)
    want = [("FEE", -D(a), 1) for a in reversed(apps)] + [("TRADE_FILL", -16 - D(fee), 1)]
    made = []
    for i in range(2):
        tx = ex.trade(T0 + 300 + 100 * i, c, 0, "BUY", 40, "0.4", usdc=16 + D(fee))
        if direct:
            paid_directly(ex, tx, fee, apps)
        else:
            for k, amount in enumerate(apps):
                ex.side_transfer(tx, f"0x{0xf6 - k:02x}" + "a1" * 19, -D(amount))
        made.append(tx)
    keep = ex._activity_rows, ex._trade_rows
    lose(ex, made[1])

    def booked(tx):
        return flow.rows("SELECT event_type, cash_delta, COUNT(*) FROM ledger_full WHERE tx_hash = ? GROUP BY 1, 2 ORDER BY 1, 2 DESC", tx)
    flow.load()
    assert flow.verify() == 0, flow.cash["findings"]
    assert booked(made[0]) == want and booked(made[1]) == want, (booked(made[0]), booked(made[1]))
    ex._activity_rows, ex._trade_rows = keep
    flow.cmd("fetch", "--since", "all", "--force"), flow.cmd("build")
    assert flow.verify() == 0 and booked(made[1]) == want, booked(made[1])
    flow.assert_ledger_is_the_chain()


def test_a_withdrawal_restored_with_a_sale_is_not_counted_again_once_listed(flow, ex):
    """卖出和提现在同一笔里，整笔漏掉、从链上补回；之后接口又完整列出来：提现只算一次。原来补回的那一行照样留着，多算 200。"""
    c = small(ex)
    tx = ex.withdraw(T0 + 300, 200, tx=ex.trade(T0 + 300, c, 0, "SELL", 40, "0.4"))
    keep = ex._activity_rows, ex._trade_rows
    lose(ex, tx)
    flow.load()
    assert flow.verify() == 0
    ex._activity_rows, ex._trade_rows = keep
    flow.cmd("fetch", "--since", "all", "--force"), flow.cmd("build")
    for _ in range(2):
        got = flow.rows("SELECT event_type, SUM(cash_delta) FROM ledger_full WHERE tx_hash = ? GROUP BY 1 ORDER BY 1", tx)
        assert got == [("TRADE_FILL", D(16)), ("WITHDRAWAL", D(-200))], got
        assert flow.verify() == 0


def test_the_fee_of_a_restored_fill_stays_with_its_market(flow, ex):
    """一笔里买了两个市场，只有一个收了手续费：日志里写明了各收多少，不能按成交额摊到两个市场。"""
    ex.deposit(T0 + 1, 1000)
    a, b = ex.market(1, "btc-updown-15m-1780000200", prices=("1", "0")), ex.market(2, "btc-updown-5m-1780000200", prices=("0", "1"))
    tx = ex.trade(T0 + 300, b, 0, "BUY", 30, "0.5", usdc="15.21", tx=ex.trade(T0 + 300, a, 0, "BUY", 80, "0.2"))
    lose(ex, tx)
    flow.load()
    assert flow.verify() == 0 and pnl(flow) == {a: D(64), b: D("-15.21")}, pnl(flow)
    assert flow.rows("SELECT condition_id, fee_usdc FROM fact_trades ORDER BY 2") == [(a, D(0)), (b, D("0.21"))]


def test_a_deposit_restored_with_a_purchase_is_not_counted_again_once_listed(flow, ex):
    """充值和买入在同一笔里，整笔漏掉、从链上补回；之后接口又完整列出来：充值只算一次。"""
    c = small(ex)
    tx = ex.trade(T0 + 300, c, 0, "BUY", 40, "0.4", tx=ex.deposit(T0 + 300, 300))
    keep = ex._activity_rows, ex._trade_rows
    lose(ex, tx)
    flow.load()
    assert flow.verify() == 0
    ex._activity_rows, ex._trade_rows = keep
    flow.cmd("fetch", "--since", "all", "--force")
    flow.cmd("build")
    got = flow.rows("SELECT event_type, SUM(cash_delta) FROM ledger_full WHERE tx_hash = ? GROUP BY 1 ORDER BY 1", tx)
    assert got == [("DEPOSIT", D(300)), ("TRADE_FILL", D(-16))], got


# ============================================================================ 升级
def test_the_first_build_does_not_trust_the_old_cash_check(flow, ex):
    """1.0.0 的现金余额核对不看最后一笔活动之后的余额。它写的“通过”不能在升级之后接着用：只构建、不核对的，要等重新核对。"""
    c = small(ex)
    ex.redeem(T0 + 200, c, 0, 100, 100)
    for i in range(3):
        ex.trade(T0 + 1000 + 10 * i, c, 0, "BUY", 5, "0.5")
    real = ex.user_stats

    def stats():                                                         # 官方少记了成交：笔数说明不了有没有漏
        st = real()
        st["all_time_pnl"]["trade_count"] = 2
        return st
    ex.user_stats = stats
    assert flow.load() == 4 and flow.verify() == 0 and flow.integrity["status"] == "official_undercount"
    con = __import__("duckdb").connect(str(flow.data / "pm_data.duckdb"))
    con.execute("DELETE FROM build_state")                               # 1.0.0 的库没有这张表的内容
    con.close()
    assert flow.cmd("build", "--offline") == 4 and flow.integrity["status"] == "pending_cash_check", flow.integrity["status_text"]
    assert flow.verify() == 0 and flow.integrity["complete"]


def test_receipts_of_a_joint_redemption_for_many_wallets(cfg):
    """自动赎回的合约一笔交易替十几个钱包赎回同一个市场，结算事件的当事人是合约：只认与本钱包份额相等的那个金额。"""
    w, other = "0x" + "a1" * 20, "0x" + "c1" * 20
    events = [{"what": "redeem", "condition_id": "A", "user": other, "amount": D(n), "log_index": n, "name": ""} for n in (5, 0, 7)]
    plan = ChainVerifier._settled(w, "A", {"t": D(-7)}, events)
    assert plan["payouts"] == [D(0), D(7)] and plan["redeemed"]
    net = {"cash_out": D(0), "counterparties": {}}
    assert ChainVerifier._payouts([plan], D(7), net) == [D(7)]           # 赢的一侧
    assert ChainVerifier._payouts([plan], D(0), net) == [D(0)]           # 输的一侧：别人恰好也是 7 份、赢了
    assert ChainVerifier._payouts([plan, plan], D(7), net) is None       # 两个市场都可能是 7 或 0：分不清


@pytest.mark.parametrize("deposit", [False, True], ids=["整笔漏掉", "只列出充值"])
@pytest.mark.parametrize("side", [0, 1], ids=["赢的一侧", "输的一侧"])
def test_a_redemption_by_a_robot_for_many_wallets(flow, ex, side, deposit):
    """自动赎回的合约一笔里替几个钱包赎回，接口漏了：按份额认出自己得到多少；同一笔里只列出充值的，不能把赎回的钱当成充值金额不符。"""
    (a, b, c), _ = three_markets(ex)
    tx = ex.redeem(AT, a, side, 100, 100 * (side == 0), tx=ex.deposit(AT, 300) if deposit else None)
    ex.robots[tx] = [0, 40, 25]
    if deposit:
        real = ex._activity_rows
        ex._activity_rows = lambda q: [r for r in real(q) if not (r["transaction_hash"] == tx and r["type"] == "REDEEM")]
    else:
        lose(ex, tx)
    flow.load()
    if deposit and side == 0:
        assert flow.verify() == 4 and flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE tx_hash = ?", tx) == 0
    else:                                                # 输的一侧得 0：现金和盈亏都不受影响
        assert flow.verify() == 0 and flow.cash["status"] == ("explained" if side == 0 else "passed")
        assert pnl(flow) == {a: D(10), b: D(10), c: D(10)}, pnl(flow)


@pytest.mark.parametrize("others", [[], [40, 25], [40, 25, 0]], ids=["只替它一个", "还替两个", "有人只有输的一侧"])
@pytest.mark.parametrize("lost", [100, 60])
def test_a_robot_burns_the_losing_side_nobody_lists(flow, ex, others, lost):
    """自动赎回的合约一笔里替几个钱包赎回，把本钱包输的一侧也烧了，接口没有列出那一侧：不影响现金和盈亏。原来只要别的钱包得到的金额
    不同，就永远停在“不完整”。"""
    (a, b, c), want = three_markets(ex)
    tx = ex.redeem(AT, a, 0, 100, 100, burn_other=lost)
    ex._act(AT, "DEPOSIT", tx, size=100.0, usdc_size=100.0)
    ex.robots[tx] = others
    flow.load()
    assert flow.verify() == 0 and [f["category"] for f in flow.cash["findings"]] == ["deposit_withdrawal_mismatch"], flow.cash["findings"]
    assert pnl(flow) == want and flow.cmd("export") == 0


def test_a_robot_redemption_listed_as_the_loser_only(flow, ex):
    """反过来：接口只列出了输的一侧（得 0），一起赎回、得了 100 的那一侧没有列出：钱不能当成充值金额不符。"""
    (a, b, c), _ = three_markets(ex)
    tx = ex.redeem(AT, a, 0, 100, 100, tx=ex.redeem(AT, a, 1, 100, 0, tx=ex.deposit(AT, 300)))
    ex.robots[tx] = [40, 25]
    real = ex._activity_rows
    ex._activity_rows = lambda q: [r for r in real(q) if not (r["transaction_hash"] == tx and r["type"] == "REDEEM" and r["usdc_size"])]
    flow.load()
    assert flow.verify() == 4 and flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE tx_hash = ? AND kind = 'ERC20_TRANSFER'", tx) == 0


@pytest.mark.parametrize("n", [20, 300])
@pytest.mark.parametrize("direct", [True, False], ids=["直接付款", "经过交易所"])
def test_the_cost_of_an_unlisted_purchase_is_not_a_commission(flow, ex, direct, n):
    """一笔里买了两种，接口只列出一种；两个卖家都由本钱包直接付款。没有列出的那次买入的成本，原来记成了第三方应用的佣金，写着“完整”。"""
    ex.deposit(T0 + 1, 5000)
    a, b = ex.market(1, "btc-updown-15m-1780000200", prices=("1", "0")), ex.market(2, "btc-updown-5m-1780000200", prices=("0", "1"))
    tx = ex.trade(T0 + 300, b, 0, "BUY", n, "0.4", tx=ex.trade(T0 + 300, a, 0, "BUY", 100, "0.5"))
    if direct:
        rec = ex.chain[tx]
        rec["cp"] = rec["fills"][0]["taker"] = "0x" + "5e" * 20
        rec["fills"][1]["taker"] = "0x" + "5d" * 20
        rec.setdefault("moves", []).append(("0x" + "5d" * 20, -D(n) * D("0.4")))
    ex.deposit(T0 + 5000, 5)
    for feed in ("_activity_rows", "_trade_rows"):
        real = getattr(ex, feed)
        setattr(ex, feed, lambda q, real=real: [r for r in real(q) if not (r["transaction_hash"] == tx and r["condition_id"] == b)])
    unlisted(ex, b)
    refreshed_at(ex, NOW - 300)
    flow.load()
    assert flow.verify() == 4 and flow.cmd("export") == 4, flow.cash["findings"]
    assert flow.one("SELECT COUNT(*) FROM chain_extra_events WHERE tx_hash = ? AND kind = 'COMMISSION'", tx) == 0


def test_a_long_restored_redemption_gives_way_once_listed(flow, ex):
    """一笔里赎回 195 个市场，接口整笔漏掉，从链上补回；后来接口列出来了。补回的行序号到了 200 以上，原来被当成附加在接口行上的佣金，
    与接口的行重复入账。"""
    n = 195
    ex.deposit(T0 + 1, 50_000)
    ms = [ex.market(i + 1, f"btc-updown-15m-{1780000200 + 900 * i}", prices=("1", "0")) for i in range(n)]
    for i, m in enumerate(ms):
        ex.trade(T0 + 100 + 20 * i, m, 0, "BUY", 10, "0.5")
    tx = None
    for m in ms:
        tx = ex.redeem(T0 + 9000, m, 0, 10, 10, tx=tx)
    ex.deposit(T0 + 12_000, 5)
    keep = ex._activity_rows, ex._trade_rows
    lose(ex, tx)
    flow.load()

    def total():
        return flow.one("SELECT SUM(total_pnl_fifo) FROM pnl_decomposition"), flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE tx_hash = ?", tx)
    assert flow.verify() == 0 and total() == (5 * n, 10 * n)
    ex._activity_rows, ex._trade_rows = keep
    flow.cmd("fetch", "--since", "all", "--force"), flow.cmd("build")
    assert total() == (5 * n, 10 * n) and flow.json("wallet_summary")["self_check_passed"]
    assert flow.verify() == 0 and flow.integrity["complete"]


def test_a_very_large_restored_redemption(flow, ex):
    """补回的一笔赎回有 1.2 亿份：按结算价重新分配时位数不能溢出。"""
    ex.deposit(T0 + 1, 100_000_000)
    a = ex.market(1, "btc-updown-15m-1780000200", prices=("1", "0"))
    ex.trade(T0 + 300, a, 0, "BUY", 120_000_000, "0.5")
    lose(ex, ex.redeem(AT, a, 0, 120_000_000, 120_000_000))
    ex.deposit(T0 + 5000, 5)
    flow.load()
    assert flow.verify() == 0 and pnl(flow) == {a: D(60_000_000)}


@pytest.mark.parametrize("known", [True, False], ids=["补回时已有结算价", "后来才有结算价"])
def test_both_sides_of_a_market_settled_at_one_half(flow, ex, known):
    """按 0.5 结算的市场，两侧一起赎回，份额带零头：链上每一侧向下取整，与四舍五入差一个最小单位。原来因此整笔钱都记给了一侧。"""
    ex.deposit(T0 + 1, 5000)
    a = ex.market(1, "btc-updown-15m-1780000200", prices=("0.5", "0.5"))
    ex.trade(T0 + 300, a, 0, "BUY", "100.000003", "0.5")
    ex.trade(T0 + 310, a, 1, "BUY", "60.000003", "0.4")
    tx = ex.redeem(AT, a, 1, "60.000003", "30.000001", tx=ex.redeem(AT, a, 0, "100.000003", "50.000001"))
    ex.deposit(T0 + 5000, 5)
    lose(ex, tx)
    back = None if known else hidden_from_gamma(ex, a)
    flow.load()
    code = flow.verify()
    if back is not None:
        back.clear()
        flow.cmd("markets"), flow.cmd("build")
        code = flow.verify()
    assert code == 0, flow.integrity["problems"]
    got = [r[0] for r in flow.rows("SELECT total_pnl_fifo FROM pnl_decomposition ORDER BY total_pnl_fifo")]
    assert abs(got[0]) < D("0.00001") and abs(got[1] - 6) < D("0.00001"), got
    assert sum(got) == flow.one("SELECT SUM(cash_delta) FROM ledger_full WHERE event_type IN ('TRADE_FILL', 'CTF_REDEEM')")


def test_daily_positions_name_the_market_not_the_event(flow, ex):
    """转换那一行记的是事件编号；每日持仓按市场汇总时，转换之后的那几天原来都归到了事件编号上。"""
    a, b, c = two_noes(ex, redeem=False)
    flow.load()
    assert flow.verify() == 0
    markets = {ex.tokens(a)[1]: a, ex.tokens(b)[1]: b, ex.tokens(c)[0]: c}
    for table in ("positions_snapshot_daily", "positions_event_driven_costed"):
        rows = flow.rows(f"SELECT DISTINCT token_id, condition_id FROM {table}")
        assert rows and all(markets[t] == c for t, c in rows), table


def test_a_restored_fill_without_market_is_not_put_on_the_market_the_feeds_name(flow, ex):
    """Gamma 和官方持仓都没有的市场：接口列出买 100 份，从链上补回的另一笔 300 份只有代币编号，单独成一本账。两本账都写成同一个市场的话，
    筛选把它们当成市场的两侧，以为至少能拿回较少一侧的份数，盈利的范围算错，结论会从待人工变成淘汰。"""
    small(ex)
    c = ex.market(7, "xag-updown-5m-1780002300")
    hidden_from_gamma(ex, c)
    not_in_positions(ex, [c])
    ex.trade(T0 + 400, c, 0, "BUY", 100, "0.1")
    lose(ex, ex.trade(T0 + 500, c, 0, "BUY", 300, "0.1"))
    flow.load()
    flow.verify()
    assert sorted(flow.rows("SELECT condition_id, slug, outcome, net_position FROM pnl_decomposition WHERE token_id = ?", ex.tokens(c)[0]),
                  key=lambda r: r[3]) == [(c, "xag-updown-5m-1780002300", "Up", D(100)), (None, None, "Up", D(300))]

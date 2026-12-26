"""最后核对“疑似同一人”：几个候选共用的那个地址，是某个人的钱包，还是谁都在用的公共服务。SYNTHETIC TEST FIXTURE（地址和金额都是编造的）。

原来只数它连着几个候选：2–3 个算同一个人，再多就当成交易所。候选少时，跨链服务和发奖励的地址也只连着两三个，合格的钱包被误判成
同一个人；反过来，一个人给 8 个钱包打款时整组都放过了。现在看它在链上是什么。"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from pm_data import screening
from pm_data.collectors.chain import ChainCollector, NodeFailure
from pm_data.config import load_config
from pm_data.storage import Storage
from pm_data.verify_chain import ChainVerifier
from tests.fixtures.fakeapi import OTHER, PUSD
from tests.test_screening_audit import same_source
from tests.test_screening_review import pm  # noqa: F401

TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
PERSON = "0x" + "9e" * 20
DELEGATED = "0xef0100" + "63" * 20                                                      # EIP-7702：个人钱包委托给一份合约代码
wallet = lambda i: "0x" + f"{0x10 + i:02x}" * 20                                         # noqa: E731


ZERO, VAULT = "0x" + "0" * 40, "0x" + "c4" * 20                                          # VAULT：pUSD 合约存放 USDC.e 的地方
USDCE = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
CTF = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045"


def log(src: str, dst: str, amount: int = 5, token: str = PUSD, index: int = 1) -> dict:
    pad = lambda a: "0x" + "0" * 24 + a[2:]                                              # noqa: E731
    return {"address": token, "topics": [TRANSFER, pad(src), pad(dst)], "data": f"0x{amount * 10 ** 6:064x}", "logIndex": hex(index),
            "blockNumber": "0x1"}


def minted(w: str, *path: str, amount: int = 5, at: int = 1) -> list[dict]:
    """充值的真实样子：付款人把 USDC.e 转给 pUSD 合约（中间可能隔着几个中转合约），pUSD 由零地址铸给钱包。path：[付款人, 中转…]。"""
    hops = [*path, PUSD]
    return [log(a, b, amount, USDCE, at + i) for i, (a, b) in enumerate(zip(hops, hops[1:]))] + [
        log(ZERO, w, amount, PUSD, at + len(path) + 1), log(PUSD, VAULT, amount, USDCE, at + len(path) + 2)]


def redeemed(w: str, *path: str, amount: int = 5, at: int = 1) -> list[dict]:
    """提现的真实样子：钱包把 pUSD 交还给 pUSD 合约销毁，USDC.e 由存放它的地方付给收款人。path：[中转…, 收款人]。"""
    hops = [VAULT, *path]
    return [log(w, PUSD, amount, PUSD, at), *[log(a, b, amount, USDCE, at + 1 + i) for i, (a, b) in enumerate(zip(hops, hops[1:]))],
            log(PUSD, ZERO, amount, PUSD, at + 1 + len(path))]


class Chain(ChainCollector):
    """只会答回执、代码和发出的交易数的节点。code、sent：{地址: 值}，没写的是没有代码、发过 300 笔的普通地址。fail：前几次报错。"""

    def __init__(self, receipts: dict, code: dict | None = None, sent: dict | None = None, fail: int = 0):
        self.receipts, self.code, self.sent, self.fail, self.asked, self.storage = receipts, code or {}, sent or {}, fail, [], None

    def receipt(self, tx, **_):
        return self.receipts[tx]

    def rpc(self, method, params, urls=None):
        self.asked.append((method, params[0]))
        if self.fail:
            self.fail -= 1
            raise NodeFailure("HTTP 429")
        if method == "eth_getCode":
            return self.code.get(params[0], "0x")
        sent = self.sent.get(params[0], 300)
        return hex(sent) if isinstance(sent, int) else sent


def groups(pays: dict[str, list[list]], **node) -> tuple[dict, list[dict], Chain]:
    """pays：{钱包: [每笔充值的付款方（第一个是付给它的；后面的是同一笔里还收到钱的别人），或直接给出这笔交易的日志]}。
    返回 (分组, 结果, 节点)。"""
    receipts, results = {}, []
    for w, txs in pays.items():
        names = []
        for i, tx in enumerate(txs):
            names.append(f"{w}-{i}")
            logs = tx if isinstance(tx[0], dict) else [log(tx[0], w)] + [log(tx[0], o) for o in tx[1:]]
            receipts[names[-1]] = {"logs": logs}
        results.append({"wallet": w, "stage": "full", "_entity_txs": names})
    chain = Chain(receipts, **node)
    app = SimpleNamespace(cfg=load_config(None), chain=chain, client=SimpleNamespace(sleep=lambda s: None))
    return screening.entity_groups(app, results), results, chain


def paid_by(src: str, n: int, times: int = 1) -> dict:
    return {wallet(i): [[src]] * times for i in range(n)}


def test_a_shared_private_wallet_still_makes_one_group():
    got, results, _ = groups(paid_by(PERSON, 3))
    assert len(set(got.values())) == 1 and len(got) == 3
    assert not any(r.get("entity_unchecked") or r.get("entity_unknown") for r in results)


@pytest.mark.parametrize("node", [
    {"code": {PERSON: "0x" + "60" * 8925}},                                             # 跨链服务的路由合约
    {"code": {PERSON: "0x" + "60" * 209}},                                              # 短代理后面的存款合约，比智能钱包的代理长
    {"sent": {PERSON: 1_138_972}},                                                      # 交易所、跨链服务的热钱包
    {"sent": {PERSON: 1_138_972}, "code": {PERSON: DELEGATED}}], ids=["路由合约", "存款合约", "热钱包", "委托了代码的热钱包"])
def test_a_public_service_is_not_evidence_however_few_candidates_used_it(node):
    """真实数据里的四种：互不相干的钱包都用过它，原来就被当成同一个人；凑满 3 个，盈利最低的那个转人工。"""
    assert groups(paid_by(PERSON, 2), **node)[0] == {}


def test_an_address_that_pays_many_people_in_one_transaction_is_not_evidence():
    """发奖励的地址：自己发出的交易不多，但一笔同时付给几十个人。"""
    crowd = ["0x" + f"{i:040x}" for i in range(1, 30)]
    got, _, chain = groups({wallet(0): [[PERSON, *crowd]], wallet(1): [[PERSON]]})
    assert got == {} and chain.asked == []                                              # 看回执就知道，不用再问节点
    assert groups({wallet(0): [[PERSON, *crowd[:3]]], wallet(1): [[PERSON]]})[0]          # 只顺带付给几个人的不算


@pytest.mark.parametrize("others, linked", [(18, True), (19, False)])
def test_paying_twenty_addresses_at_once_is_a_service(others, linked):
    crowd = ["0x" + f"{i:040x}" for i in range(1, others + 1)]
    assert bool(groups({wallet(0): [[PERSON, *crowd]], wallet(1): [[PERSON]]})[0]) is linked


@pytest.mark.parametrize("sent, linked", [(985, True), (19_999, True), (20_000, False)])
def test_sending_twenty_thousand_transactions_is_a_service(sent, linked):
    """真实的个人钱包最多发出过 985 笔，服务的热钱包都在一百万笔以上。"""
    assert bool(groups(paid_by(PERSON, 2), sent={PERSON: sent})[0]) is linked


@pytest.mark.parametrize("code", ["0x", DELEGATED])
def test_one_person_funding_many_candidates_is_found(code):
    """一个人给 8 个候选来回打款：原来超过 3 个就当成交易所，整组放过。"""
    got, *_ = groups(paid_by(PERSON, 8, times=4), code={PERSON: code})
    assert len(got) == 8 and len(set(got.values())) == 1


def test_with_many_candidates_only_those_mostly_paid_by_it_are_linked():
    """连着的候选多时要更强的证据：核对过的充值、提现里至少一半与它往来。只收过它一笔的可能是朋友转账、活动奖金。"""
    pays = paid_by(PERSON, 5, times=2)
    pays[wallet(8)] = [[PERSON]] + [["0x" + f"{0xc0 + i:02x}" * 20] for i in range(3)]
    pays[wallet(9)] = [[PERSON], ["0x" + "d0" * 20]]                                      # 正好一半：算
    got, *_ = groups(pays)
    assert set(got) == {wallet(i) for i in (0, 1, 2, 3, 4, 9)}


def test_a_wallet_with_nobody_left_beside_it_gets_no_group():
    """连着 4 个候选，只有 1 个够得上一半：没有别人和它算同一个人，不编组号，也不用问那个地址是什么。"""
    pays = {wallet(i): [[PERSON]] + [["0x" + f"{0xc0 + 4 * i + k:02x}" * 20] for k in range(3 if i else 0)] for i in range(4)}
    got, results, chain = groups(pays, fail=99)
    assert got == {} and chain.asked == [] and not any(r.get("entity_unknown") for r in results)


@pytest.mark.parametrize("n, size, linked", [(3, 45, True), (3, 124, True), (3, 171, True), (4, 124, False)])
def test_a_smart_wallet_counts_when_few_candidates_use_it(n, size, linked):
    """智能钱包是一份很短的代理合约。有的公共合约也藏在短代理后面，所以连着 4 个以上候选的不算。"""
    assert bool(groups(paid_by(PERSON, n), code={PERSON: "0x" + "36" * size})[0]) is linked


def test_an_address_used_by_one_candidate_is_not_asked_about():
    _, _, chain = groups({wallet(0): [[PERSON]], wallet(1): [["0x" + "77" * 20]]})
    assert chain.asked == []


def test_transfers_between_candidates_need_no_further_evidence():
    got, _, chain = groups({wallet(0): [[wallet(1)]], wallet(1): [["0x" + "77" * 20]]})
    assert len(got) == 2 and chain.asked == []


def test_a_busy_node_is_asked_again():
    got, results, _ = groups(paid_by(PERSON, 2), fail=1)
    assert len(got) == 2 and not any(r.get("entity_unknown") for r in results)


def test_an_address_nobody_could_tell_apart_is_reported_as_not_checked():
    """节点一直答不出来：不当成同一个人，也不写成核对过。"""
    got, results, _ = groups(paid_by(PERSON, 2), fail=99)
    assert got == {} and [r["entity_unknown"] for r in results] == [[PERSON]] * 2


@pytest.mark.parametrize("node", [
    {"code": {PERSON: None}}, {"code": {PERSON: ""}}, {"code": {PERSON: "rate limited"}}, {"code": {PERSON: "0xrate limited"}},
    {"sent": {PERSON: None}}, {"sent": {PERSON: "0x"}}, {"sent": {PERSON: "rate limited"}}])
def test_an_answer_that_makes_no_sense_is_not_an_answer(node):
    """有的中转服务把“限流”两个字当成结果返回：按长度算会变成一份很短的代理合约，于是成了同一个人的依据。"""
    got, results, _ = groups(paid_by(PERSON, 2), **node)
    assert got == {} and [r["entity_unknown"] for r in results] == [[PERSON]] * 2


def test_a_dead_node_is_not_asked_about_every_address():
    """节点整个不应答时每问一次要等几十秒：连续这么多个都答不出来，这一遍就不再逐个去试，剩下的都写没有核对。"""
    many = ["0x" + f"{i:02x}" * 20 for i in range(0x60, 0x60 + 3 * screening.ENTITY_GIVE_UP)]
    got, results, chain = groups({wallet(i): [[a] for a in many] for i in range(2)}, fail=10 ** 6)
    assert got == {} and all(sorted(r["entity_unknown"]) == many for r in results)
    assert len(chain.asked) == 2 * screening.ENTITY_GIVE_UP                               # 两遍


def test_what_an_address_is_survives_a_resume_while_the_node_is_down(pm):              # noqa: F811
    """已经认出来的同一个人，再续跑时节点恰好限流：结论不能丢，也不该再问节点。"""
    exs, router = same_source()
    wallets = [ex.wallet for ex in exs]
    first = pm(router, wallets, "--preset", "crypto5m")
    want = ["selected", "selected", "needs_review"]
    assert [first.results[w]["status"] for w in wallets] == want
    exs[0].silent = {"eth_getCode", "eth_getTransactionCount"}
    again = pm(router, [], "--resume", first.out_dir.name, data=first.data)
    assert [again.results[w]["status"] for w in wallets] == want and "没有核对" not in again.doc["info"]["note"]


def test_the_final_list_keeps_unrelated_users_of_a_public_service(pm):                 # noqa: F811
    """三个合格的钱包都从同一个跨链服务充过值：都留在名单里。换成个人钱包时，盈利最低的那个转人工。"""
    exs, router = same_source()
    wallets = [ex.wallet for ex in exs]
    exs[0].sent[OTHER] = 3_453_788
    res = pm(router, wallets, "--preset", "crypto5m")
    assert [res.results[w]["status"] for w in wallets] == ["selected"] * 3 and "没有核对" not in res.doc["info"]["note"], res.err
    assert all(res.results[w]["entity_group"] is None for w in wallets)


def test_the_report_says_which_part_was_not_checked_and_a_resume_finishes_it(pm):      # noqa: F811
    exs, router = same_source()
    wallets = [ex.wallet for ex in exs]
    exs[0].silent = {"eth_getCode"}
    bad = pm(router, wallets, "--preset", "crypto5m")
    for text in (bad.doc["info"]["note"], bad.out, bad.report):
        assert "3 个钱包没有核对完" in text and "1 个共用的地址" in text and "--resume" in text and "取不到链上回执" not in text, text[-500:]
    assert all(any("疑似同一人" in x and "1 个共用的地址" in x for x in r["risk_notes"]) for r in bad.results.values())
    exs[0].silent = set()
    again = pm(router, [], "--resume", bad.out_dir.name, data=bad.data)
    assert [again.results[w]["status"] for w in wallets] == ["selected", "selected", "needs_review"]
    assert "没有核对" not in again.doc["info"]["note"]


# ---------------------------------------------------------------------------- 充值、提现经过 pUSD 合约：对方不是直接与钱包往来的那个地址
def test_the_payer_behind_a_minted_deposit_is_the_counterparty():
    """真实数据里有这样一组：同一个地址给三个钱包打过款，其中一个收的是铸出来的 pUSD，付款方看起来是零地址，三个都留在了名单里。"""
    got, results, _ = groups({wallet(0): [minted(wallet(0), PERSON)], wallet(1): [minted(wallet(1), PERSON)], wallet(2): [[PERSON]]})
    assert len(got) == 3 and len(set(got.values())) == 1 and not any(r.get("entity_unknown") for r in results)


def test_the_receiver_behind_a_redeemed_withdrawal_is_the_counterparty():
    got, *_ = groups({wallet(0): [redeemed(wallet(0), PERSON)], wallet(1): [redeemed(wallet(1), PERSON)]})
    assert len(got) == 2 and len(set(got.values())) == 1


@pytest.mark.parametrize("via", [minted, redeemed])
def test_relay_contracts_in_between_are_looked_through(via):
    """中间隔着中转合约：看的是最前面付钱的（最后面收钱的）那个，不是中转合约。它是跨链服务的热钱包时不算证据。"""
    hop, hop2 = "0x" + "b9" * 20, "0x" + "c8" * 20
    path = [PERSON, hop, hop2] if via is minted else [hop, hop2, PERSON]
    pays = {wallet(i): [via(wallet(i), *path, amount=5 + i)] for i in range(2)}
    got, _, chain = groups(pays)
    assert len(got) == 2 and {a for _, a in chain.asked} == {PERSON}
    assert groups(pays, sent={PERSON: 3_454_009})[0] == {}


def test_a_transfer_to_itself_inside_the_relay_does_not_stop_the_search():
    """真实的中转合约会先给自己转一次同样的金额。"""
    hop = "0x" + "b9" * 20
    pays = {wallet(i): [[log(PERSON, hop, 5, USDCE, 1), log(hop, hop, 5, USDCE, 2), log(hop, PUSD, 5, USDCE, 3),
                         log(ZERO, wallet(i), 5, PUSD, 4), log(PUSD, VAULT, 5, USDCE, 5)]] for i in range(2)}
    got, _, chain = groups(pays)
    assert len(got) == 2 and {a for _, a in chain.asked} == {PERSON}


def test_each_mint_in_one_transaction_has_its_own_payer():
    """一笔交易里铸给几个人：各找各的付款人。金额相同时，是紧挨在它前面的那一笔。"""
    friend = "0x" + "7a" * 20
    both = [*minted(wallet(0), PERSON), *minted(wallet(1), friend, at=11)]
    assert groups({wallet(0): [both], wallet(1): [both]})[0] == {}
    assert len(groups({wallet(0): [both], wallet(1): [both], wallet(2): [[friend]]})[0]) == 2


def test_converting_its_own_money_or_redeeming_winnings_has_no_counterparty():
    """钱包把自己的 USDC.e 换成 pUSD；结算合约付的钱换成 pUSD 发给钱包：都没有别人出钱。"""
    adapter = "0x" + "f3" * 20
    for logs in (lambda w: minted(w, w), lambda w: minted(w, CTF, adapter), lambda w: redeemed(w, w)):
        got, _, chain = groups({wallet(i): [logs(wallet(i))] for i in range(2)})
        assert got == {} and chain.asked == []


def test_money_converted_first_and_sent_on_is_judged_by_where_it_was_sent():
    """先把 pUSD 换回自己手里、再转出去的：换币种那一步没有别人，转出去的那一笔单独看收款人。"""
    shop = "0x" + "4c" * 20
    logs = lambda w: [*redeemed(w, w), log(w, shop, 5, USDCE, 9), log(shop, PERSON, 5, USDCE, 10)]    # noqa: E731
    _, _, chain = groups({wallet(i): [logs(wallet(i))] for i in range(2)})
    assert {a for _, a in chain.asked} == {shop}


def test_a_mint_without_a_matching_payment_is_left_alone():
    """找不到金额相同的付款（例如扣了手续费）：不猜是谁付的。"""
    logs = lambda w: [log(PERSON, PUSD, 6, USDCE, 1), log(ZERO, w, 5, PUSD, 2)]            # noqa: E731
    got, _, chain = groups({wallet(i): [logs(wallet(i))] for i in range(2)})
    assert got == {} and chain.asked == []


def test_one_candidate_paying_another_through_a_mint_links_them():
    got, _, chain = groups({wallet(0): [minted(wallet(0), wallet(1))], wallet(1): [["0x" + "77" * 20]]})
    assert len(got) == 2 and chain.asked == []


def test_the_payer_behind_someone_elses_redemption_and_the_receiver_of_someone_elses_mint():
    """反过来的两种：别人兑出 pUSD、USDC.e 直接付给钱包；钱包付 USDC.e、pUSD 铸给别人。看到的都是那个人，不是合约存钱的地方。"""
    for logs in (lambda w: redeemed(PERSON, w), lambda w: minted(PERSON, w)):
        got, _, chain = groups({wallet(i): [logs(wallet(i))] for i in range(2)})
        assert len(got) == 2 and {a for _, a in chain.asked} == {PERSON}


@pytest.mark.parametrize("others, linked, hops", [(18, True, []), (19, False, []), (17, True, ["0x" + "b9" * 20]), (18, False, ["0x" + "b9" * 20])])
def test_minting_to_twenty_people_at_once_is_a_service(others, linked, hops):
    """一笔里经 pUSD 合约付给很多人的，也是发奖励的：人头算在真正的付款人名下，不是只付给了 pUSD 合约一个。中转合约自己也算一个地址。"""
    crowd = [wallet(0), *("0x" + f"{i:040x}" for i in range(1, others + 1))]
    many = [x for i, a in enumerate(crowd) for x in minted(a, PERSON, *hops, at=1 + 10 * i)]
    assert bool(groups({wallet(0): [many], wallet(1): [minted(wallet(1), PERSON, *hops)]})[0]) is linked


RELAY = "0x" + "b9" * 20


def test_a_relay_that_keeps_a_fee_does_not_lead_to_the_customer_before():
    """中转合约一笔里服务两个人：给钱包的那份扣过手续费，金额对不上。不能越过它，去认前面那个恰好同额的人。"""
    friend = "0x" + "7a" * 20
    logs = [*minted("0x" + "77" * 20, friend, RELAY), log(PERSON, RELAY, 6, USDCE, 11), *minted(wallet(0), RELAY, at=12)]
    assert groups({wallet(0): [logs], wallet(1): [[friend]]})[0] == {}


@pytest.mark.parametrize("code", ["0x" + "60" * 4720, "0x" + "36" * 124], ids=["长代码", "短代理"])
def test_a_relay_serving_one_customer_after_another_keeps_them_apart(code):
    """收一个人的钱、付清，再收下一个人的：即使金额相同也分得清，各是各的付款人，不会都停在中转合约。"""
    payers = ["0x" + f"{a}" * 20 for a in ("7a", "6b", "5c")]
    logs = [x for i, p in enumerate(payers) for x in minted(wallet(i), p, RELAY, at=1 + 10 * i)]
    got, _, chain = groups({**{wallet(i): [logs] for i in range(3)}, wallet(5): [[payers[2]]]}, code={RELAY: code})
    assert set(got) == {wallet(2), wallet(5)} and {a for _, a in chain.asked} == {payers[2]}


def test_a_relay_that_collects_equal_amounts_first_does_not_tell_who_paid_whom():
    """两个人付了一样的钱，中转合约收齐了再分别铸出去：分不清谁付给谁，停在中转合约，不是都算最后付钱的那个人。"""
    logs = [log("0x" + "7a" * 20, RELAY, 5, USDCE, 1), log(PERSON, RELAY, 5, USDCE, 2), *minted(wallet(0), RELAY, at=3),
            *minted(wallet(1), RELAY, at=13)]
    got, _, chain = groups({wallet(0): [logs], wallet(1): [logs]}, code={RELAY: "0x" + "60" * 4720})
    assert got == {} and {a for _, a in chain.asked} == {RELAY}


LONG = {"code": {RELAY: "0x" + "60" * 4720}}                                             # 中转合约的代码很长：本身不是证据


def test_one_payment_pays_for_only_one_deposit():
    """两个人的钱收齐了再付出去、扣了手续费：最近的那一笔恰好同额，但它只有一笔，不能既算给这个候选付的、又算给那个候选付的。"""
    logs = [log("0x" + "7a" * 20, RELAY, 6, USDCE, 1), log(PERSON, RELAY, 5, USDCE, 2), log(RELAY, "0x" + "fe" * 20, 1, USDCE, 3),
            *minted(wallet(0), RELAY, at=11), *minted(wallet(1), RELAY, at=21)]
    assert groups({wallet(0): [logs], wallet(1): [logs]}, **LONG)[0] == {}
    twice = [log(PERSON, RELAY, 5, USDCE, 1), log(PERSON, RELAY, 5, USDCE, 2), *minted(wallet(0), RELAY, at=11), *minted(wallet(1), RELAY, at=21)]
    assert len(groups({wallet(0): [twice], wallet(1): [twice]}, **LONG)[0]) == 2            # 真的付了两笔的，两份都是他付的


def test_one_withdrawal_payout_belongs_to_only_one_wallet():
    """反过来：两个候选各兑出同样的钱给中转合约，它只付给某人一笔同额的：不能两个候选都算付给了他。"""
    logs = [*redeemed(wallet(0), RELAY), *redeemed(wallet(1), RELAY, at=11), log(RELAY, PERSON, 5, USDCE, 21), log(RELAY, "0x" + "7a" * 20, 4, USDCE, 22)]
    assert groups({wallet(0): [logs], wallet(1): [logs]}, **LONG)[0] == {}


def test_a_relay_paid_by_one_person_only_leads_to_that_person():
    """中转合约这一笔里只收过一个人的钱：没有分不清的，后面又付过一小笔手续费、或者几份先付齐了再分别铸出去，都还是他。"""
    fee = lambda w: [log(PERSON, RELAY, 5, USDCE, 1), log(PERSON, RELAY, 1, USDCE, 2), *minted(w, RELAY, at=3)]    # noqa: E731
    both = [log(PERSON, RELAY, 5, USDCE, 1), log(PERSON, RELAY, 6, USDCE, 2), *minted(wallet(0), RELAY, at=3), *minted(wallet(1), RELAY, amount=6, at=13)]
    for pays in ({wallet(i): [fee(wallet(i))] for i in range(2)}, {wallet(i): [both] for i in range(2)}):
        got, _, chain = groups(pays, **LONG)
        assert len(got) == 2 and {a for _, a in chain.asked} == {PERSON}


def test_rewards_of_different_sizes_through_a_relay_are_still_rewards():
    """发奖励的把 30 份大小不同的钱先付齐给中转合约，再由它铸给 30 个人。"""
    people = [*("0x" + f"{i:040x}" for i in range(1, 30)), wallet(0)]
    logs = [log(PERSON, RELAY, 100 + i, USDCE, 1 + i) for i in range(30)]
    logs += [x for i, a in enumerate(people) for x in minted(a, RELAY, amount=100 + i, at=101 + 10 * i)]
    assert groups({wallet(0): [logs], wallet(1): [[PERSON]]}, **LONG)[0] == {}


@pytest.mark.parametrize("source", ["0x" + "44" * 20, CTF], ids=["别人刚付的", "刚赎回的"])
def test_a_candidate_paying_another_with_money_it_just_got_is_still_a_transfer_between_them(source):
    """候选把同一笔里刚收到、刚赎回的钱铸给另一个候选，或兑出来付给另一个候选、对方当场转走：付款人自己的钱从哪里来，不往前查。"""
    other = [["0x" + "77" * 20]]
    got, _, chain = groups({wallet(1): [[log(source, wallet(0), 5, USDCE, 1), *minted(wallet(1), wallet(0), at=2)]], wallet(0): other})
    assert len(got) == 2 and chain.asked == []
    assert len(groups({wallet(0): [[*redeemed(wallet(0), wallet(1)), log(wallet(1), "0x" + "44" * 20, 5, USDCE, 9)]], wallet(1): other})[0]) == 2


# ---------------------------------------------------------------------------- 存在本地的回执和地址类型：节点不通时照样用
class Stored(Chain):
    """回执、地址类型都走真的代码：先查本地的库，没有才问节点。down：节点一律限流。"""

    def __init__(self, receipts: dict, storage: Storage):
        super().__init__(receipts)
        self.storage, self.down, self.cfg, self.urls, self.node_failures = storage, False, load_config(None), ["x"], 0

    receipt = ChainCollector.receipt

    def rpc(self, method, params, urls=None):
        if self.down:
            self.asked.append((method, params[0]))
            raise NodeFailure("HTTP 429")
        return self.receipts[params[0]] if method == "eth_getTransactionReceipt" else super().rpc(method, params, urls)


def run(chain: Stored, pays: dict[str, list[str]]) -> tuple[dict, dict[str, dict]]:
    results = []
    for w, sources in pays.items():
        txs = [f"0x{w[2:6]}{i:060x}" for i in range(len(sources))]
        chain.receipts.update({t: {"transactionHash": t, "blockNumber": "0x1", "logs": [log(a, w)]} for t, a in zip(txs, sources)})
        results.append({"wallet": w, "stage": "full", "_entity_txs": txs})
    app = SimpleNamespace(cfg=load_config(None), chain=chain, client=SimpleNamespace(sleep=lambda s: None))
    return screening.entity_groups(app, results), {r["wallet"]: r for r in results}


@pytest.fixture
def stored():
    chain = Stored({}, Storage(load_config(None), db_path=":memory:"))
    first, _ = run(chain, {wallet(8): [PERSON], wallet(9): [PERSON]})
    assert len(first) == 2
    chain.asked.clear()
    chain.down = True
    return chain


def test_receipts_already_stored_are_used_when_the_node_gives_up(stored):
    """续跑时多了一个新算完的钱包，它的 8 笔回执节点都答不出来：后面的钱包存好的回执照样用，也不写成取不到。"""
    n = screening.ENTITY_GIVE_UP
    new = ["0x" + f"{0x60 + i:02x}" * 20 for i in range(n)]
    got, res = run(stored, {wallet(0): new, wallet(8): [PERSON], wallet(9): [PERSON], wallet(1): new[:3]})
    assert set(got) == {wallet(8), wallet(9)}
    assert [res[wallet(i)].get("entity_unchecked", 0) for i in (0, 8, 9, 1)] == [n, 0, 0, 3]
    assert len(stored.asked) == 2 * n                                                     # 两遍，每遍问到上限就停，读到存下的也不重新开始数


def test_address_kinds_already_stored_are_used_when_the_node_gives_up(stored):
    """前面有 8 个没问过的共用地址都问不到：后面存好了类型的那个照样用。"""
    new = ["0x" + f"{0x60 + i:02x}" * 20 for i in range(screening.ENTITY_GIVE_UP + 2)]
    pays = {wallet(0): new[:-2], wallet(1): new[:-2], wallet(8): [PERSON], wallet(9): [PERSON], wallet(2): new[-2:], wallet(3): new[-2:]}
    stored.down = False
    for w in (wallet(0), wallet(1), wallet(2), wallet(3)):                                # 新钱包的回执存好了，只是地址没问过
        for i, a in enumerate(pays[w]):
            t = f"0x{w[2:6]}{i:060x}"
            stored.receipts[t] = {"transactionHash": t, "blockNumber": "0x1", "logs": [log(a, w)]}
            stored.receipt(t)
    stored.down = True
    got, res = run(stored, pays)
    assert set(got) == {wallet(8), wallet(9)}
    assert sorted(res[wallet(0)]["entity_unknown"]) == new[:-2] and sorted(res[wallet(2)]["entity_unknown"]) == new[-2:]
    assert "entity_unknown" not in res[wallet(8)]
    assert len(stored.asked) == 2 * screening.ENTITY_GIVE_UP


# ---------------------------------------------------------------------------- 节点答的不是回执，或明确说没有这笔交易
GARBAGE = [pytest.param(x, id=repr(x)) for x in ("rate limited", {"message": "rate limited"}, {"logs": None}, ["rate limited"], True, {}, [], "", 0, False)]


@pytest.mark.parametrize("answer", GARBAGE)
def test_an_answer_that_is_not_a_receipt_goes_to_the_next_node(answer):
    """有的中转服务把“限流”当成结果返回：换下一个节点问，不当成回执，也不存下来。"""
    chain, good = Stored({}, Storage(load_config(None), db_path=":memory:")), {"blockNumber": "0x1", "logs": [log(PERSON, wallet(0))]}
    chain.urls = ["bad", "good"]
    chain.rpc = lambda method, params, urls=None: answer if urls == ["bad"] else good
    assert chain.receipt("0xAA") == good == chain.stored_receipt("0xaa")
    chain.urls = ["bad"]
    with pytest.raises(NodeFailure, match="不是回执"):
        chain.receipt("0xbb")
    assert chain.stored_receipt("0xbb") is None and chain.node_failures == 1


@pytest.mark.parametrize("answer", GARBAGE)
def test_one_garbage_receipt_leaves_only_that_one_unchecked(answer, stored):
    """原来整个核对中止，已经认出来的同一人也回到名单里。"""
    stored.down = False
    ask = stored.rpc
    stored.rpc = lambda method, params, urls=None: answer if method == "eth_getTransactionReceipt" else ask(method, params, urls)
    got, res = run(stored, {wallet(0): [PERSON], wallet(8): [PERSON], wallet(9): [PERSON]})
    assert set(got) == {wallet(8), wallet(9)}
    assert [res[wallet(i)].get("entity_unchecked", 0) for i in (0, 8, 9)] == [1, 0, 0]


def test_a_node_that_says_there_is_no_such_transaction_is_not_down(stored):
    """前面 8 笔节点都明确答“没有这笔交易”：它是通的，后面的照样问。原来以后每次续跑都从这 8 笔开始，后面的永远问不到。"""
    n = screening.ENTITY_GIVE_UP
    stored.down = False
    ask = stored.rpc
    stored.rpc = lambda method, params, urls=None: None if str(params[0]).startswith(f"0x{wallet(0)[2:6]}") else ask(method, params, urls)
    got, res = run(stored, {wallet(0): [PERSON] * n, wallet(1): [PERSON], wallet(2): [PERSON]})
    assert set(got) == {wallet(1), wallet(2)}
    assert [res[wallet(i)].get("entity_unchecked", 0) for i in range(3)] == [n, 0, 0]


def test_a_garbage_receipt_stored_by_an_older_version_is_asked_for_again():
    """1.0.0 会把这种回答当成回执存下来。沿用同一个数据目录时不能再当真：重新问，并换掉存着的那一份。"""
    chain, good = Stored({}, Storage(load_config(None), db_path=":memory:")), {"blockNumber": "0x1", "logs": [log(PERSON, wallet(0))]}
    chain.storage.insert_rows("raw_rpc_receipts", [{"tx_hash": "0xaa", "receipt_json": '{"message": "rate limited"}'}])
    assert chain.stored_receipt("0xaa") is None
    chain.receipts["0xaa"] = good
    assert chain.receipt("0xaa") == good == chain.stored_receipt("0xaa")


@pytest.mark.parametrize("answer", GARBAGE)
def test_garbage_from_one_of_two_nodes_does_not_stop_the_check_of_double_listed_rows(answer):
    """剔除接口多列的行之前要逐个节点问回执：答非所问的那个不算数，也不能当成“没有这笔交易”。"""
    good = {"blockNumber": "0x1", "logs": [log(PERSON, wallet(0))]}
    ask = lambda **said: ChainVerifier._agreed_receipt(SimpleNamespace(chain=SimpleNamespace(       # noqa: E731
        urls=list(said), rpc=lambda method, params, urls: said[urls[0]])), "0xaa")
    assert ask(a=answer, b=good) == good == ask(a=good, b=answer)
    for said in ({"a": answer, "b": answer}, {"a": answer, "b": None}, {"a": None, "b": answer}):
        with pytest.raises(NodeFailure):
            ask(**said)
    assert ask(a=None, b=None) is None

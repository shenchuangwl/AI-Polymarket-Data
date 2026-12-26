"""SYNTHETIC TEST FIXTURE — 不是 Polymarket 的真实数据。

一个放在内存里的迷你交易所：登记一个钱包的事件，然后像官方 Data API v2、Gamma、Polygon JSON-RPC
和区块浏览器的账户接口（Etherscan V2）那样应答（含它们的默认参数陷阱），供离线测试用
httpx.MockTransport 调用。地址、密钥都是编造的。
"""

from __future__ import annotations

import json
from collections import defaultdict
from decimal import Decimal
from itertools import groupby
from urllib.parse import parse_qs, urlparse

import httpx

WALLET = "0x" + "a1" * 20
OTHER = "0x" + "b2" * 20
EXCHANGE_V2 = "0xe111180000d2663c0091e4f400237545b87b996b"
EXCHANGE_V1 = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"
CTF = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045"
PUSD = "0xc011a7e12a19f7b1f670d46f03b03f3342e82dfb"
USDC_E = "0x2791bca1f2de4661ed88a30c99a7a9449aa84174"
T_ERC20 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
T_SINGLE = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
T_FILL_V1 = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"
T_FILL_V2 = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
T_BATCH = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb"
T_APPROVAL = "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925"
T_APPROVAL_ALL = "0x17307eab39ab6107e8899845ad3d59bd9653f200f220920489ca2b5937696c31"
T_SPLIT = "0x2e6bb91f8cbcda0c93623c54d0403a43514fabc40084ec96b6d5379a74786298"
T_MERGE = "0x6f13ca62553fcc2bcd2372180a43949c1e4cebba603901ede2f4e14f36b282ca"
T_REDEEMED = "0x1daec0b1f629de29b749a189499f43104a80df46a9f34d9ccf73aa59b85fc0c0"
ZERO = "0x" + "0" * 40
REDEEMER = "0xa1200000d0002264c9a1698e001292d00e1b00af"     # 赎回时份额转给它，现金从零地址铸给钱包
REWARDER = "0x" + "c3" * 20                                  # 发返佣的地址
RELAYER = "0x" + "d4" * 20                                   # 替钱包发交易的地址（账户接口 txlist 的 from）
MAKERS = ["0x" + f"{i:02x}" * 20 for i in (0xe5, 0xe6, 0xe7, 0xe8)]
ETHERSCAN_KEY = "FAKE-" + "explorer-key-0001"                # 假的区块浏览器密钥
SEL_BALANCE_OF_BATCH = "0x4e1273f4"
T0 = 1_780_000_000          # 2026-05-28：在 V2 合约分界之后
NOW = T0 + 200 * 86400
BLOCK0 = 90_000_000


def cid(n: int) -> str:
    return "0x" + f"{n:064x}"


def tok(n: int) -> str:
    return str(10 ** 70 + n)


def D(x) -> Decimal:
    return Decimal(str(x))


def _pad(addr: str) -> str:
    return "0x" + "0" * 24 + addr[2:]


def _u(n: int) -> str:
    return f"{n:064x}"


# ============================================================================ 两个公共扫描节点的真实应答
# 报错文字、代码和 HTTP 状态码照 2026-12-25 只读查询得到的应答原样抄写（TENDERLY_TOO_MANY 里的区块号也是原样的）。
TENDERLY_END_ABOVE_HEAD = {"code": 3, "message": "block range exceeds configured limit"}
TENDERLY_RANGE_ABOVE_HEAD = {"code": 3, "message": "invalid block range params"}
TENDERLY_TOO_MANY = {"code": -32602, "message": "invalid params",
                     "data": "Query returned more than 20000 results. Try with this block range [0x5f0235c, 0x5f049a3]."}
DRPC_TOO_WIDE = {"message": "ranges over 100 blocks are not supported on free plan", "code": 35}


def page_at(q: dict) -> str | None:
    """一次 /v2/positions 请求从哪里接着取：“已经给过多少行:每页多少行”；从第一页取是 None（游标的写法见 FakeExchange._positions）。"""
    return ":".join(q["cursor"].split(":")[:2]) if q.get("cursor") else None


def rpc_error_reply(error: dict, status: int = 200) -> httpx.Response:
    return httpx.Response(status, json={"jsonrpc": "2.0", "id": 1, "error": error})


class PublicNodes:
    """SYNTHETIC TEST FIXTURE。包在 FakeExchange 外面：让扫描节点像两个真实的公共节点那样应答 eth_blockNumber 和
    eth_getLogs。heads：主机名 -> 这个节点自己的高度（没写的用假交易所的最新区块）。

    - tenderly 里的节点：终点超过自己的高度，或整个范围都在高度之外，报错；结果超过 cap 条时 HTTP 200，真正的原因
      写在 data 里，并给出建议的区块范围（真实的上限是 20,000 条）。
    - drpc 里的节点：范围超过自己的高度时 HTTP 200、不报错。真实查到的是空列表；高度以内有日志时会不会带上没有试过，
      这里带上（更难发现的那一种）。一次超过 100 个区块返回 HTTP 400。"""

    def __init__(self, ex: FakeExchange, tenderly=(), drpc=(), heads: dict[str, int] | None = None, cap: int = 20000):
        self.ex, self.tenderly, self.drpc, self.heads, self.cap = ex, set(tenderly), set(drpc), dict(heads or {}), cap
        self.asked: list[tuple[str, str]] = []            # (主机名, 方法)
        self.above_head: list[tuple[str, int, int]] = []  # 问到了节点高度以外的查询：扫描器不应当这样问

    def handler(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if request.method != "POST" or host not in self.tenderly | self.drpc:
            return self.ex.handler(request)
        body = json.loads(request.content)
        self.asked.append((host, body["method"]))
        head = self.heads.get(host, self.ex.block(NOW))
        if body["method"] == "eth_blockNumber":
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(head)})
        if body["method"] != "eth_getLogs":
            return self.ex.handler(request)
        f = body["params"][0]
        lo, hi = int(f["fromBlock"], 16), int(f["toBlock"], 16)
        if hi > head:
            self.above_head.append((host, lo, hi))
        if host in self.drpc and hi - lo + 1 > 100:
            return rpc_error_reply(DRPC_TOO_WIDE, status=400)
        if host in self.tenderly and hi > head:
            return rpc_error_reply(TENDERLY_RANGE_ABOVE_HEAD if lo > head else TENDERLY_END_ABOVE_HEAD)
        res = self.ex._get_logs(host, f)
        if isinstance(res, httpx.Response):
            return res
        blocks = sorted(int(lg["blockNumber"], 16) for lg in res)
        if host in self.tenderly and len(blocks) > self.cap:
            end = max(lo, blocks[self.cap] - 1)            # 建议的范围：从同一个起点开始，结果不超过上限
            return rpc_error_reply({**TENDERLY_TOO_MANY, "data": f"Query returned more than {self.cap} results. "
                                                                 f"Try with this block range [{hex(lo)}, {hex(end)}]."})
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": [
            lg for lg in res if int(lg["blockNumber"], 16) <= head]})


class FakeExchange:
    def __init__(self, wallet: str = WALLET, tx_base: int = 0):
        """tx_base：交易哈希从这个数之后编号（几个钱包合用一个 FakeRouter 时让哈希互不相同）。"""
        self.wallet = wallet
        self.clock = lambda: NOW                                   # 链上最新的区块出到哪一刻
        self.markets: dict[str, dict] = {}
        self.activity: list[dict] = []        # 接口可见的活动行
        self.trades: list[dict] = []          # 接口可见的成交行（含 _taker 标记）
        self.chain: dict[str, dict] = {}      # tx -> {block, ts, cash, shares{token:Δ}, fills[...], cp}
        self.calls: list[tuple[str, dict]] = []
        self.rpc_calls: list[tuple[str, list]] = []
        self.fail_plan: dict[str, list[int]] = defaultdict(list)   # 路径 -> 第几次请求返回 fail_status
        self.fail_status = 500
        self.positions_heavy: tuple[int, int] | None = None        # (起始偏移, 每页上限)：更深、更大的页返回 503
        self.feed_deep: int | None = None                          # 成交、活动翻到这个偏移之后固定超时（503），重试多少次都一样
        self.prices: dict[str, Decimal] = {}                       # 没结算的代币现在的价格（没写的是 0.5）
        self.price_moves: dict[int, dict[str, Decimal]] = {}       # 第几次持仓请求到达时先改价格、再应答：{代币: 新价格}
        self.hits: dict[str, int] = defaultdict(int)
        self.rpc_fail_hosts: set[str] = set()
        self.receipt_fail: set[str] = set()               # 这些交易的回执，所有节点都报错
        self.node_receipts: dict[tuple[str, str], dict | None] = {}   # (主机名, 交易) -> 只有这个节点这样回答（None：说没有）
        self.code: dict[str, str] = {}                    # 地址 -> 合约代码；没写的是普通地址，没有代码
        self.sent: dict[str, int] = {}                    # 地址 -> 自己发出过几笔交易；没写的是 300 笔
        self.silent: set[str] = set()                     # 这几种请求节点一律报错
        self.official_overrides: dict[str, Decimal] = {}
        self.stats_trade_count: int | None = None
        # ---- 个人主页（--page-fetch）
        self.profile_status: int = 200                    # 改成 403 之类：页面被拦截
        self.profile_html: str | None = None              # 直接给出页面内容（例如结构变了的页面）
        self.profile_overrides: dict = {}                 # 改掉内嵌数据里的某几个数
        self.profile_requests: list[dict] = []            # 每次请求的请求头
        self._n = tx_base
        # ---- eth_getLogs 的行为（按节点主机名设置）
        self.log_span_limit: dict[str, int] = {}          # 单次最多多少个区块，超过就报错
        self.getlogs_fail_hosts: set[str] = set()         # 这些节点的 eth_getLogs 一律报错
        self.getlogs_fail_after: int | None = None        # 成功应答这么多次之后，所有节点都报错（模拟中断）
        self.getlogs_ok = 0
        self.getlogs_calls: list[tuple[str, int, int, list]] = []     # (主机, 起, 止, topics)
        self.drop_logs: dict[str, set[tuple[str, int]]] = {}          # 主机 -> 不返回的 (交易, 日志序号)
        self.last_trades: dict[str, tuple[str, str]] | None = None    # CLOB 最近成交价：代币 -> (价格, 方向)；None 时一律 404
        self.removed_logs: set[tuple[str, int]] = set()                # 标记 removed=true 的日志
        self.no_events: set[str] = set()                               # 这几笔的拆分、合并没有发事件（第一版适配器就不发）
        self.robots: dict[str, list] = {}                  # 由自动赎回的合约发起的赎回：{交易: 同一笔里别的钱包各得到多少}
        # ---- 区块浏览器的账户接口
        self.etherscan_key = ETHERSCAN_KEY
        self.etherscan_calls: list[dict] = []
        self.etherscan_rate_hits: set[int] = set()        # 第几次请求返回“超过限速”
        self.etherscan_error: str | None = None           # 设置后所有请求返回这个 NOTOK 文本
        self.etherscan_error_after: int | None = None     # 成功应答这么多次之后才开始返回上面的 NOTOK 文本
        self.etherscan_ok = 0
        self.etherscan_hide: set[str] = set()             # 账户接口不列出的交易
        self.etherscan_timeout_over: int | None = None    # 区块范围比这个数宽就返回“查询超时，请缩小范围”
        self.etherscan_max_rows: int | None = None        # 无论 offset 传多少，一次最多只给这么多行（免费档是 1,000）

    # ------------------------------------------------------------------ 登记
    def market(self, n: int, slug: str, closed: bool = True, prices=("1", "0"), **kw) -> str:
        c = cid(n)
        self.markets[c] = {"id": str(1000 + n), "conditionId": c, "slug": slug, "question": slug,
                           "closed": closed, "active": True, "outcomes": json.dumps(["Up", "Down"]),
                           "outcomePrices": json.dumps(list(prices)),
                           "clobTokenIds": json.dumps([tok(n * 10), tok(n * 10 + 1)]),
                           "closedTime": "2026-06-01 00:10:00+00", "endDate": "2026-06-01T00:05:00Z",
                           "negRisk": False, "feesEnabled": True, "feeType": "crypto_fees_v2",
                           "makerRebatesFeeShareBps": 10000, "version": "v1",
                           "events": [{"id": str(500 + n), "slug": slug}], **kw}
        return c

    def tokens(self, c: str) -> list[str]:
        return json.loads(self.markets[c]["clobTokenIds"])

    def _tx(self) -> str:
        self._n += 1
        return "0x" + f"{self._n:064x}"

    def block(self, ts: int) -> int:
        return BLOCK0 + (ts - T0) // 2

    def _chain(self, tx: str, ts: int, cash: Decimal = D(0), shares: dict | None = None, fill: dict | None = None,
               cp: str | None = None, kind: str = "") -> dict:
        rec = self.chain.setdefault(tx, {"block": self.block(ts), "ts": ts, "cash": D(0), "shares": defaultdict(D),
                                         "fills": [], "cp": cp or EXCHANGE_V2, "kind": kind, "batches": []})
        rec["cash"] += cash
        for t, q in (shares or {}).items():
            rec["shares"][t] = rec["shares"].get(t, D(0)) + q
        if fill:
            rec["fills"].append(fill)
        return rec

    def _act(self, ts: int, typ: str, tx: str, **kw) -> dict:
        row = {"proxy_wallet": self.wallet, "timestamp": ts, "condition_id": "", "type": typ, "size": 0.0,
               "usdc_size": 0.0, "transaction_hash": tx, "price": 0.0, "token_id": "", "side": "",
               "outcome_index": 999, "title": "", "slug": "", "event_slug": "", "outcome": ""}
        row.update(kw)
        self.activity.append(row)
        return row

    def deposit(self, ts: int, amount, api_amount=None, tx: str | None = None) -> str:
        """tx（下面几个方法也有）：放进已有的一笔交易里，一笔交易就有了几件事。"""
        tx = tx or self._tx()
        a = D(amount)
        self._act(ts, "DEPOSIT", tx, size=float(api_amount if api_amount is not None else a),
                  usdc_size=float(api_amount if api_amount is not None else a))
        self._moved(tx, ts, a)
        return tx

    def _moved(self, tx: str, ts: int, cash: Decimal) -> None:
        """与外面某个人之间的一条转账：同一笔交易里还有别的事时，它自己是一条日志，不与别的现金合成净额。"""
        self._chain(tx, ts)
        self.side_transfer(tx, OTHER, cash)

    def withdraw(self, ts: int, amount, tx: str | None = None) -> str:
        tx = tx or self._tx()
        self._act(ts, "WITHDRAWAL", tx, size=float(amount), usdc_size=float(amount))
        self._moved(tx, ts, -D(amount))
        return tx

    def reward(self, ts: int, amount, typ: str = "TAKER_REBATE") -> str:
        tx = self._tx()
        self._act(ts, typ, tx, size=float(amount), usdc_size=float(amount))
        self._chain(tx, ts, cash=D(amount), cp=REWARDER)
        return tx

    def trade(self, ts: int, c: str, outcome: int, side: str, size, price, usdc=None, role: str = "taker",
              gross_size=None, tx: str | None = None, in_api: bool = True, exchange: str = EXCHANGE_V2,
              chain_cash=None, v1_log_fee=None) -> str:
        """一笔成交。usdc：activity 的 usdc_size（默认 size×price，可加上手续费）；gross_size：旧合约吃单买入时
        activity 的 size（扣手续费之前）；in_api=False：只在链上有（接口空洞）；chain_cash：链上实际现金；
        v1_log_fee：旧合约日志里的 fee（退还之前的数，默认写 0）。"""
        tx = tx or self._tx()
        token = self.tokens(c)[outcome]
        size, price = D(size), D(price)
        usdc = D(usdc) if usdc is not None else size * price
        m = self.markets[c]
        meta = {"condition_id": c, "token_id": token, "side": side, "price": float(price), "slug": m["slug"],
                "event_slug": m["slug"], "title": m["slug"], "outcome": ["Up", "Down"][outcome],
                "outcome_index": outcome}
        if in_api:
            self._act(ts, "TRADE", tx, size=float(D(gross_size) if gross_size is not None else size),
                      usdc_size=float(usdc), **meta)
            self.trades.append({"proxy_wallet": self.wallet, "timestamp": ts, "size": float(size),
                                "transaction_hash": tx, "_taker": role == "taker", **meta})
        cash = D(chain_cash) if chain_cash is not None else usdc
        sign = 1 if side == "BUY" else -1
        gross = D(gross_size) if gross_size is not None else size
        # V2 的日志带手续费（买入多付、卖出少收的那部分）；旧合约的 fee 字段不可靠，这里一律写 0
        fee = (cash - gross * price) if side == "BUY" else (gross * price - cash)
        fill = {"maker": self.wallet, "taker": exchange if role == "taker" else OTHER, "side": side,
                "token": token, "shares": gross, "cash": gross * price, "exchange": exchange,
                "v1": exchange == EXCHANGE_V1, "fee": fee if fee > 0 and exchange != EXCHANGE_V1 else D(0),
                "v1_log_fee": D(v1_log_fee or 0), "others": []}
        self._chain(tx, ts, cash=-sign * cash, shares={token: sign * size}, fill=fill, kind="trade")
        return tx

    def sweep(self, ts: int, c: str, outcome: int, side: str, parts: list[tuple], fee=0) -> str:
        """一笔吃单吃掉多个挂单：接口只有一行（均价），链上是本钱包的一条 OrderFilled（合计）加每个挂单一条
        （maker 是对方，taker 是本钱包）。parts：[(份额, 价格), …]。"""
        size = sum((D(s) for s, _ in parts), D(0))
        notional = sum((D(s) * D(p) for s, p in parts), D(0))
        sign = 1 if side == "BUY" else -1
        tx = self.trade(ts, c, outcome, side, size, notional / size, usdc=notional + sign * D(fee))
        fill = self.chain[tx]["fills"][-1]
        fill["cash"] = notional
        fill["fee"] = D(fee)
        fill["others"] = [(MAKERS[i % len(MAKERS)], D(s), D(p)) for i, (s, p) in enumerate(parts)]
        return tx

    def split(self, ts: int, c: str, size, in_api: bool = True, tx: str | None = None) -> str:
        tx = tx or self._tx()
        if in_api:
            self._act(ts, "SPLIT", tx, condition_id=c, size=float(size), usdc_size=float(size),
                      slug=self.markets[c]["slug"])
        self._pair(tx, ts, c, D(size))
        return tx

    def _pair(self, tx: str, ts: int, c: str, size: Decimal) -> None:
        """拆分（size 为正）或合并：两个代币各一条份额转账。同一笔交易里有几次时逐次列出，不合成净额。"""
        shares = {t: size for t in self.tokens(c)}
        self._chain(tx, ts, cash=-size, shares=shares).setdefault("pairs", []).extend(shares.items())

    def merge(self, ts: int, c: str, size, tx: str | None = None) -> str:
        tx = tx or self._tx()
        self._act(ts, "MERGE", tx, condition_id=c, size=float(size), usdc_size=float(size),
                  slug=self.markets[c]["slug"])
        self._pair(tx, ts, c, -D(size))
        return tx

    def redeem(self, ts: int, c: str, outcome: int, size, usdc, with_token: bool = True, burn_other=0,
               tx: str | None = None) -> str:
        """一行赎回。with_token=False：接口的 token_id 为空（只有 outcome_index），另一侧被同时烧掉 burn_other 份。"""
        tx = tx or self._tx()
        toks = self.tokens(c)
        self._act(ts, "REDEEM", tx, condition_id=c, size=float(size), usdc_size=float(usdc),
                  token_id=toks[outcome] if with_token else "", outcome_index=outcome,
                  slug=self.markets[c]["slug"])
        shares = {toks[outcome]: -D(size)}
        if burn_other:
            shares[toks[1 - outcome]] = -D(burn_other)
        rec = self._chain(tx, ts, cash=D(usdc), shares=shares, kind="redeem")
        rec["batches"].append({"ids": toks, "values": dict(shares), "cash": D(usdc)})
        return tx

    def redeem_nothing(self, ts: int, c: str) -> str:
        """数量为 0 的赎回调用：链上有日志（数量都是 0），接口没有任何记录。"""
        tx = self._tx()
        rec = self._chain(tx, ts, kind="redeem")
        rec["batches"].append({"ids": self.tokens(c), "values": {}, "cash": D(0)})
        return tx

    def approval(self, ts: int) -> str:
        """只有授权的交易：不动资金和份额，接口没有任何记录。"""
        tx = self._tx()
        self._chain(tx, ts, kind="approval")
        return tx

    def failed_tx(self, ts: int) -> str:
        """执行失败的交易：没有日志，只在账户接口的 txlist 里出现（isError=1）。"""
        tx = self._tx()
        self._chain(tx, ts, kind="failed")
        return tx

    def token_transfer_in(self, ts: int, c: str, outcome: int, size) -> str:
        """只在链上有的份额转入（ERC-1155），接口没有任何记录。"""
        tx = self._tx()
        self._chain(tx, ts, shares={self.tokens(c)[outcome]: D(size)})
        return tx

    def conversion(self, ts: int, event_cid: str, event_slug: str, legs: dict, cash=0, tx: str | None = None) -> str:
        """多结果市场的转换：接口的行 token_id 为空、usdc_size 为 0、condition_id 是整个事件的编号。
        legs：{代币: 份额净变动}；cash：返还给钱包的现金。"""
        tx = tx or self._tx()
        self._act(ts, "CONVERSION", tx, condition_id=event_cid, event_slug=event_slug, size=0.0, usdc_size=0.0)
        self._chain(tx, ts, cash=D(cash), shares={t: D(q) for t, q in legs.items()})
        return tx

    def hidden_transfer(self, ts: int, amount, addr: str = OTHER) -> str:
        """只在链上有、接口没有列出的直接转账。"""
        tx = self._tx()
        self._chain(tx, ts, cash=D(amount), cp=addr)
        return tx

    def relist(self, tx: str, ts: int, feeds: tuple[str, ...] = ("activity", "trades"), counted: bool = False) -> None:
        """接口把同一笔交易按另一个出块时刻又列了一遍（链重组留下的）：除时刻以外与原来的行完全相同，链上仍然只有一次。
        官方的笔数、持仓和曲线默认不算多出来的行；counted=True 时也算进去。"""
        for name in feeds:
            rows = getattr(self, name)
            rows += [{**r, "timestamp": ts, "_copy": True, "_counted": counted} for r in rows
                     if r["transaction_hash"] == tx and not r.get("_copy")]

    def listed_at(self, tx: str, ts: int, nth: int | None = None) -> None:
        """把接口里这笔交易的行（nth：只改第几笔）改列到另一个时刻；链上的出块时间不变。"""
        for name in ("activity", "trades"):
            rows = [r for r in getattr(self, name) if r["transaction_hash"] == tx]
            for r in rows if nth is None else rows[nth:nth + 1]:
                r["timestamp"] = ts

    def mined_at(self, tx: str, ts: int) -> None:
        """把这笔交易最终的出块时间改成 ts；接口列出的时刻不变。"""
        self.chain[tx].update(ts=ts, block=self.block(ts))

    def side_transfer(self, tx: str, addr: str, amount, called: bool = False) -> None:
        """在同一笔交易里再加一条本钱包与 addr 之间的现金转账（收到为正）：手续费模块退还多收的手续费、第三方应用另收的
        佣金。called=True：addr 就是这笔交易调用的合约（回执的 to）。"""
        rec = self.chain[tx]
        rec["cash"] += D(amount)
        rec.setdefault("moves", []).append((addr, D(amount)))
        if called:
            rec["to"] = addr

    # ------------------------------------------------------------------ 官方口径（独立于被测代码的简单算法）
    def _official_rows(self) -> list[dict]:
        return [r for r in self.activity if not r.get("_copy") or r.get("_counted")]

    def official_positions(self) -> list[dict]:
        acc: dict[str, dict] = {}

        def a(token: str, c: str) -> dict:
            return acc.setdefault(token, {"cid": c, "bought": D(0), "cost": D(0), "proceeds": D(0), "net": D(0)})

        for r in sorted(self._official_rows(), key=lambda r: r["timestamp"]):
            c, typ = r["condition_id"], r["type"]
            if typ == "TRADE":
                t = next((x for x in self.trades if x["transaction_hash"] == r["transaction_hash"]
                          and x["token_id"] == r["token_id"]), r)
                x = a(r["token_id"], c)
                if r["side"] == "BUY":
                    x["bought"] += D(t["size"]); x["net"] += D(t["size"]); x["cost"] += D(r["usdc_size"])
                else:
                    x["net"] -= D(t["size"]); x["proceeds"] += D(r["usdc_size"])
            elif typ in ("SPLIT", "MERGE"):
                for token in self.tokens(c):
                    x = a(token, c)
                    half = D(r["size"]) / 2
                    if typ == "SPLIT":
                        x["bought"] += D(r["size"]); x["net"] += D(r["size"]); x["cost"] += half
                    else:
                        x["net"] -= D(r["size"]); x["proceeds"] += half
            elif typ == "REDEEM":
                toks = self.tokens(c)
                token = r["token_id"] or toks[r["outcome_index"]]
                x = a(token, c)
                x["net"] -= D(r["size"]); x["proceeds"] += D(r["usdc_size"])
                if not r["token_id"]:
                    a(toks[1 - r["outcome_index"]], c)["net"] = D(0)
        last: dict[str, int] = {}
        for r in self._official_rows():
            for token in ([r["token_id"]] if r["token_id"] else
                          (self.tokens(r["condition_id"]) if r["condition_id"] in self.markets else [])):
                last[token] = max(last.get(token, 0), r["timestamp"])
        rows = []
        for token, x in acc.items():
            m = self.markets[x["cid"]]
            toks = self.tokens(x["cid"])
            final = D(json.loads(m["outcomePrices"])[toks.index(token)]) if m["closed"] else \
                D(self.prices.get(token, "0.5"))
            net = max(x["net"], D(0))
            pnl = x["proceeds"] + net * final - x["cost"]
            pnl = self.official_overrides.get(token, pnl)
            status = "CLOSED" if net == 0 else ("REDEEMABLE" if m["closed"] else "OPEN")
            rows.append({"proxy_wallet": self.wallet, "token_id": token, "condition_id": x["cid"],
                         "current_size": float(net), "total_size": float(x["bought"]), "avg_price": 0.5,
                         "entry_cost_usdc": 0.0, "entry_fees_usdc": 0.0, "total_cost_usdc": float(x["cost"]),
                         "current_price": float(final), "current_value": float(net * final),
                         "realized_pnl": float(pnl), "unrealized_pnl": 0.0, "total_pnl": float(pnl),
                         "status": status, "redeemable": status == "REDEEMABLE", "mergeable": False,
                         "negative_risk": False, "metadata": {"module": "v1_ctf"}, "slug": m["slug"],
                         "event_slug": m["slug"], "event_id": m["events"][0]["id"], "title": m["slug"],
                         "outcome": ["Up", "Down"][toks.index(token)], "outcome_index": toks.index(token),
                         "opposite_token_id": toks[1 - toks.index(token)], "end_date": "2026-06-01",
                         "first_entry_at": T0, "last_event_at": last.get(token, T0)})
        return rows

    def user_stats(self) -> dict:
        pos = self.official_positions()
        listed = self._official_rows()
        fills = [r for r in listed if r["type"] == "TRADE"]
        income = sum(D(r["usdc_size"]) for r in listed if r["type"].endswith("REBATE"))
        pnl = sum(D(p["total_pnl"]) for p in pos)
        n = self.stats_trade_count if self.stats_trade_count is not None else len(fills)
        # 手续费：成交的实际收付与“份额 × 价格”的差；成交额：份额 × 价格的合计
        notional = sum((D(r["size"]) * D(r["price"]) for r in fills), D(0))
        fees = sum((abs(D(r["usdc_size"]) - D(r["size"]) * D(r["price"])) for r in fills), D(0))
        by_market: dict[str, Decimal] = defaultdict(lambda: D(0))
        for p in pos:
            by_market[p["condition_id"]] += D(p["total_pnl"])
        taker = sum(D(r["usdc_size"]) for r in listed if r["type"] == "TAKER_REBATE")
        return {"proxy_wallet": self.wallet, "trades": len({p["condition_id"] for p in pos}), "join_date": T0,
                "biggest_win": float(max([D(0)] + list(by_market.values()))),
                "all_time_pnl": {"timestamp": NOW, "source_block": self.block(NOW), "position_pnl": float(pnl),
                                 "realized_pnl": float(pnl), "trade_pnl": float(pnl + round(fees, 6)),
                                 "economic_pnl": float(pnl + income), "wallet_income": float(income),
                                 "taker_rebate": float(taker), "maker_rebate": float(income - taker),
                                 "realized_combo_pnl": 0.0, "realized_lp_pnl": 0.0, "unrealized_pnl": 0.0,
                                 "fees_paid": -float(round(fees, 6)), "volume_usdc": float(round(notional, 6)),
                                 "volume": float(sum((D(r["size"]) for r in fills), D(0))), "trade_count": n}}

    def profile_stats(self) -> tuple[dict, float]:
        """个人主页内嵌数据里的 proxyStats 和 positionsValue（官方统计换了一套字段名；只算未结算的持仓市值）。"""
        st = self.user_stats()
        atp = st["all_time_pnl"]
        stats = {"trades": st["trades"], "largestWin": st["biggest_win"], "views": 1,
                 "joinDate": "2026-05-28T20:26:40.000Z", "volume": atp["volume"], "headlinePnl": atp["trade_pnl"],
                 "takerRebateEarned": atp["taker_rebate"], "makerRebateEarned": atp["maker_rebate"]}
        stats.update(self.profile_overrides)
        value = sum(p["current_value"] for p in self.official_positions() if p["status"] == "OPEN")
        return stats, value

    def pnl_point(self, d: int) -> dict:
        """每日曲线上的一个点：截至 d 的累计值。盈亏按成交、拆分、合并和赎回的现金净额算（独立于被测代码）。"""
        rows = [r for r in self._official_rows() if r["timestamp"] <= d]
        fills = [r for r in rows if r["type"] == "TRADE"]
        sign = {"SELL": 1, "BUY": -1, "REDEEM": 1, "MERGE": 1, "SPLIT": -1}
        pnl = sum((sign.get(r["side"] if r["type"] == "TRADE" else r["type"], 0) * D(r["usdc_size"]) for r in rows), D(0))
        notional = sum((D(r["size"]) * D(r["price"]) for r in fills), D(0))
        fees = sum((abs(D(r["usdc_size"]) - D(r["size"]) * D(r["price"])) for r in fills), D(0))
        income = sum((D(r["usdc_size"]) for r in rows if r["type"].endswith("REBATE")), D(0))
        return {"timestamp": d, "source_block": self.block(d), "trade_count": len(fills),
                "realized_market_pnl": float(pnl), "realized_pnl": float(pnl), "position_pnl": float(pnl),
                "trade_pnl": float(pnl + fees), "fees_paid": -float(round(fees, 6)), "wallet_income": float(income),
                "economic_pnl": float(pnl + income), "volume_usdc": float(round(notional, 6))}

    # ------------------------------------------------------------------ HTTP
    def handler(self, request: httpx.Request) -> httpx.Response:
        url = urlparse(str(request.url))
        if request.method == "POST":
            return self._rpc(url.hostname or "", json.loads(request.content))
        q = {k: v if len(v) > 1 else v[0] for k, v in parse_qs(url.query).items()}
        self.calls.append((url.path, q))
        self.hits[url.path] += 1
        if url.path == "/v2/positions":
            self.prices.update(self.price_moves.get(self.hits[url.path], {}))
        if self.hits[url.path] in self.fail_plan.get(url.path, []):
            return httpx.Response(self.fail_status, json={"error": "boom"})
        if url.path == "/v2/api":
            return self._etherscan(q)
        if url.path in ("/v2/activity", "/v2/trades") and self.feed_deep is not None and q.get("cursor") \
                and int(q["cursor"].split(":")[0]) >= self.feed_deep:
            return httpx.Response(503, json={"error": "request timed out", "code": "request_timeout", "retryable": True})
        if url.path == "/v2/activity":
            if len(set((q.get("condition") or "").split(","))) > 20:       # 真实接口：一次最多 20 个市场
                return httpx.Response(400, json={"error": "'condition' accepts at most 20 distinct values",
                                                 "code": "invalid_request", "retryable": False})
            return self._feed(self._activity_rows(q), q, bool(q.get("sort_direction") == "ASC"))
        if url.path == "/v2/trades":
            return self._feed(self._trade_rows(q), q, False)
        if url.path == "/v2/positions":
            return self._positions(q)
        if url.path.startswith("/profile/"):
            self.profile_requests.append({k.lower(): v for k, v in request.headers.items()})
            if self.profile_status != 200:
                return httpx.Response(self.profile_status, text="<html><body>blocked</body></html>")
            return httpx.Response(200, text=self.profile_html if self.profile_html is not None
                                  else profile_page_html(*self.profile_stats()),
                                  headers={"content-type": "text/html; charset=utf-8"})
        if url.path == "/v2/leaderboard" and q.get("user"):
            if q.get("user") != self.wallet:
                return httpx.Response(200, json={"data": None})
            atp = self.user_stats()["all_time_pnl"]
            return httpx.Response(200, json={"data": {"user_id": self.wallet, "pnl": atp["position_pnl"],
                                                      "volume": atp["volume"], "rank_pnl": 1, "rank_volume": 1}})
        if url.path == "/v2/user-stats":
            return httpx.Response(200, json={"data": self.user_stats() if q.get("user") == self.wallet else None})
        if url.path == "/v2/user-pnl":
            interval = q.get("interval") or "max"
            if interval not in ("max", "all", "1m", "1w", "1d"):       # 真实接口：30d、month 之类返回 400
                return httpx.Response(400, json={"error": "invalid interval"})
            if interval == "1m":       # 最近 30 天每天 0 点一个点，再加“现在”一个点，共 31 个（都是累计值）
                midnight = NOW - NOW % 86400
                days = [midnight - k * 86400 for k in range(29, -1, -1)] + [NOW]
            else:
                days = list(range(T0 - T0 % 86400, NOW, 86400 * 20))
            return httpx.Response(200, json={"data": {"points": [self.pnl_point(d) for d in days]}})
        if url.path == "/v2/status":
            return httpx.Response(200, json={"data": {"ok": True}})
        if url.path == "/markets":
            return self._markets(q)
        if url.path == "/last-trade-price" and self.last_trades is not None:
            # 真实接口：从来没有成交过的代币也答 200，价格是默认的 0.5，side 是空的
            price, side = self.last_trades.get(q.get("token_id"), ("0.5", ""))
            return httpx.Response(200, json={"price": price, "side": side})
        if url.path in ("/book", "/last-trade-price", "/time"):
            return httpx.Response(404, json={"error": "no orderbook"})
        return httpx.Response(404, json={"error": "not found"})

    def _window(self, rows: list[dict], q: dict) -> list[dict]:
        start = int(q.get("start") or 0)
        end = int(q.get("end") or 0)
        if start == 0:
            start = NOW - 3 * 365 * 86400          # 缺省或为 0：只返回最近三年
        return [r for r in rows if start <= r["timestamp"] and (end == 0 or r["timestamp"] <= end)]

    def _activity_rows(self, q: dict) -> list[dict]:
        types = set(str(q["type"]).split(",")) if q.get("type") else None
        rows = [r for r in self.activity if (types is None and r["type"] != "TIP") or (types and r["type"] in types)]
        if str(q.get("exclude_deposits_withdrawals", "true")).lower() != "false":
            rows = [r for r in rows if r["type"] not in ("DEPOSIT", "WITHDRAWAL")]
        if q.get("condition"):                     # 真实接口：可以用逗号写几个市场
            rows = [r for r in rows if r["condition_id"] in q["condition"].split(",")]
        return self._public(self._window(rows, q))

    def _trade_rows(self, q: dict) -> list[dict]:
        rows = self.trades
        if str(q.get("taker_only", "true")).lower() != "false":
            rows = [r for r in rows if r["_taker"]]
        floor = D(q.get("filter_amount") or 0)
        if floor == 0:
            floor = D("0.01")                      # 默认 0.01，传 0 也一样
        rows = [r for r in rows if D(r["size"]) >= floor]
        if q.get("condition"):                     # 按市场查：只给这个市场的成交
            rows = [r for r in rows if r["condition_id"] == q["condition"]]
        if q.get("user"):
            rows = self._window(rows, q)
        return self._public(rows)

    @staticmethod
    def _public(rows: list[dict]) -> list[dict]:
        """去掉只给假交易所自己用的标记（下划线开头的键）。"""
        return [{k: v for k, v in r.items() if not k.startswith("_")} for r in rows]

    def _feed(self, rows: list[dict], q: dict, asc: bool) -> httpx.Response:
        order = sorted(range(len(rows)), key=lambda i: (rows[i]["timestamp"], i), reverse=not asc)
        return self._paged([rows[i] for i in order], q)

    def _positions(self, q: dict) -> httpx.Response:
        """/v2/positions 的一页。排序和游标照真实归档（OPEN、CLOSED 都逐页核对过）：没平的按 current_value、已平的按
        realized_pnl 从大到小排，并列的按代币编号的文字升序；游标不是“第几行”，它带着每页行数和这一页最后一行的排序值、
        代币编号，意思是“从这一行之后接着取”。两次请求之间挪到这一行前面去的行不会再返回，也不报错。
        这里写成 已经给过多少行:每页行数:排序值:代币编号（真实的是带签名的 JSON）。"""
        closed = q.get("status") == "CLOSED"
        name = "realized_pnl" if closed else "current_value"

        def rank(p: dict) -> tuple[Decimal, str]:
            return -D(p[name]), p["token_id"]
        rows = sorted((p for p in self.official_positions() if (p["status"] == "CLOSED") == closed), key=rank)
        given, limit = 0, int(q.get("limit") or 100)
        if q.get("cursor"):                            # 游标里带着每页行数，带游标时 limit 参数不起作用
            given, limit, value, token = q["cursor"].split(":")
            given, limit = int(given), int(limit)
            rows = [p for p in rows if rank(p) > (-D(value), token)]
        if self.positions_heavy is not None and given >= self.positions_heavy[0] and limit > self.positions_heavy[1]:
            return httpx.Response(503, text="upstream request timeout")      # 每页行数越多查询越久，超过服务端超时就是 503
        page, more = rows[:limit], len(rows) > limit
        cursor = f"{given + limit}:{limit}:{page[-1][name]}:{page[-1]['token_id']}" if more else None
        return httpx.Response(200, json={"data": page, "pagination": {
            "limit": limit, "offset": given, "has_more": more, "next_cursor": cursor}})

    @staticmethod
    def _paged(rows: list[dict], q: dict) -> httpx.Response:
        cur = q.get("cursor")
        if cur:
            off, limit = (int(x) for x in cur.split(":"))
        else:
            off, limit = 0, int(q.get("limit") or 100)
        page = rows[off:off + limit]
        more = off + limit < len(rows)
        return httpx.Response(200, json={"data": page, "pagination": {
            "limit": limit, "offset": 0, "has_more": more, "next_cursor": f"{off + limit}:{limit}" if more else None}})

    def _markets(self, q: dict) -> httpx.Response:
        ids = q.get("condition_ids")
        limit = int(q.get("limit") or 20)
        closed = str(q.get("closed", "false")).lower() == "true"
        toks = q.get("clob_token_ids")
        if q.get("slug"):
            rows = [m for m in self.markets.values() if m["slug"] == q["slug"]]
        elif toks is not None:
            toks = set(toks if isinstance(toks, list) else [toks])        # 逗号拼成的一个值同样找不到
            rows = [m for m in self.markets.values() if toks & set(json.loads(m["clobTokenIds"]))]
        elif ids is None:
            rows = list(self.markets.values())
        else:
            ids = ids if isinstance(ids, list) else [ids]      # 逗号拼成的一个值找不到任何市场
            rows = [self.markets[i] for i in ids if i in self.markets]
        rows = [m for m in rows if bool(m["closed"]) == closed]
        return httpx.Response(200, json=rows[:limit])

    # ------------------------------------------------------------------ JSON-RPC
    def _raw_logs(self, tx: str) -> list[tuple[str, list[str], str]]:
        """一笔交易的日志（地址, topics, data），还没有编号。"""
        rec = self.chain[tx]
        out: list[tuple[str, list[str], str]] = []
        kind = rec.get("kind")
        if kind == "failed":
            return out
        if kind == "approval":
            out.append((PUSD, [T_APPROVAL, _pad(self.wallet), _pad(EXCHANGE_V2)], _u(2 ** 256 - 1)))
            out.append((CTF, [T_APPROVAL_ALL, _pad(self.wallet), _pad(EXCHANGE_V2)], _u(1)))
            return out
        batched = rec["batches"]
        # 真实的赎回：一条 TransferBatch（市场的两个代币都列出，没有的那一侧数量是 0，份额转给赎回合约），
        # 加一条从零地址铸给钱包的现金转账（金额可以是 0），再加一条结算事件
        for b in batched:
            ids, vals = b["ids"], [int(abs(b["values"].get(t, D(0))) * 10 ** 6) for t in b["ids"]]
            n = len(ids)
            data = _u(64) + _u(64 + 32 * (n + 1)) + _u(n) + "".join(_u(int(t)) for t in ids) + _u(n) \
                + "".join(_u(v) for v in vals)
            out.append((CTF, [T_BATCH, _pad(REDEEMER), _pad(self.wallet), _pad(REDEEMER)], data))
            out.append((PUSD, [T_ERC20, _pad(ZERO), _pad(self.wallet)], _u(int(b["cash"] * 10 ** 6))))
            robot = self.robots.get(tx)                    # 自动赎回的合约替几个钱包一起赎回：事件的当事人是它，另有别的钱包的
            for paid in (int(b["cash"] * 10 ** 6), *(int(D(x) * 10 ** 6) for x in robot or [])):
                out.append((REDEEMER, [T_REDEEMED, _pad(REDEEMER if robot else self.wallet), self._market_of(ids[0])],
                            _u(64) + _u(paid) + _u(n) + "".join(_u(v) for v in vals)))
        moves = rec.get("moves") or []                     # 同一笔交易里另外的现金转账（见 side_transfer）
        main = [(rec["cp"], rec["cash"] - sum((m for _, m in moves), D(0)) - sum((b["cash"] for b in batched), D(0)))]
        for cp, cash in main + moves:
            if cash:
                amt = int(abs(cash) * 10 ** 6)
                frm, to = (cp, self.wallet) if cash > 0 else (self.wallet, cp)
                out.append((PUSD, [T_ERC20, _pad(frm), _pad(to)], _u(amt)))
        pairs = rec.get("pairs") or []                     # 拆分、合并逐次列出（见 _pair），其余的份额变动合成净额
        listed = pairs + [x for b in batched for x in b["values"].items()]
        rest = [(t, q - sum((x for other, x in listed if other == t), D(0))) for t, q in rec["shares"].items()]
        for token, q in rest + pairs:
            if q:
                frm, to = (CTF, self.wallet) if q > 0 else (self.wallet, CTF)
                out.append((CTF, [T_SINGLE, _pad(EXCHANGE_V2), _pad(frm), _pad(to)],
                            _u(int(token)) + _u(int(abs(q) * 10 ** 6))))
        for token, q in pairs[::2] if tx not in self.no_events else []:     # 每次拆分、合并还有一条 Conditional Tokens 的事件
            out.append((CTF, [T_SPLIT if q > 0 else T_MERGE, _pad(self.wallet), "0x" + "0" * 64, self._market_of(token)],
                        _u(int(PUSD, 16)) + _u(96) + _u(int(abs(q) * 10 ** 6)) + _u(2) + _u(1) + _u(2)))
        for f in rec["fills"]:
            buy = f["side"] == "BUY"
            for maker, size, price in f.get("others") or []:
                # 被吃掉的挂单：maker 是对方，taker 是本钱包，方向与本钱包相反
                m_amt, t_amt = (size, size * price) if buy else (size * price, size)
                out.append((f["exchange"], [T_FILL_V2, "0x" + "0" * 63 + "8", _pad(maker), _pad(self.wallet)],
                            _u(1 if buy else 0) + _u(int(f["token"])) + _u(int(m_amt * 10 ** 6))
                            + _u(int(t_amt * 10 ** 6)) + _u(0) + _u(0) + _u(0)))
            maker_asset, taker_asset = (0, int(f["token"])) if buy else (int(f["token"]), 0)
            maker_amt, taker_amt = (f["cash"], f["shares"]) if buy else (f["shares"], f["cash"])
            head = [T_FILL_V1 if f["v1"] else T_FILL_V2, "0x" + "0" * 63 + "9", _pad(f["maker"]), _pad(f["taker"])]
            amounts = _u(int(maker_amt * 10 ** 6)) + _u(int(taker_amt * 10 ** 6))
            if f["v1"]:      # V1：makerAssetId, takerAssetId, makerAmountFilled, takerAmountFilled, fee
                v1_fee = int((f.get("v1_log_fee") or D(0)) * 10 ** 6)
                out.append((f["exchange"], head, _u(maker_asset) + _u(taker_asset) + amounts + _u(v1_fee)))
            else:            # V2：side, tokenId, makerAmountFilled, takerAmountFilled, fee, builder, metadata
                fee = int((f.get("fee") or D(0)) * 10 ** 6)
                out.append((f["exchange"], head, _u(0 if buy else 1) + _u(int(f["token"])) + amounts + _u(fee)
                            + _u(0) + _u(0)))
        return out

    def _market_of(self, token: str) -> str:
        return next(c for c in self.markets if token in self.tokens(c))

    def _position(self, tx: str) -> tuple[int, int]:
        """(交易在区块里的序号, 它的第一条日志在区块里的序号)：日志序号在整个区块内连续编号。"""
        blk = self.chain[tx]["block"]
        idx = base = 0
        for other, rec in self.chain.items():
            if other == tx:
                break
            if rec["block"] == blk:
                idx += 1
                base += len(self._raw_logs(other))
        return idx, base

    def _receipt(self, tx: str) -> dict | None:
        rec = self.chain.get(tx)
        if rec is None:
            return None
        blk = hex(rec["block"])
        tx_index, base = self._position(tx)
        logs = [{"address": a, "topics": t, "data": "0x" + d, "blockNumber": blk, "blockTimestamp": hex(rec["ts"]),
                 "transactionHash": tx, "transactionIndex": hex(tx_index), "logIndex": hex(base + i),
                 "removed": (tx, base + i) in self.removed_logs}
                for i, (a, t, d) in enumerate(self._raw_logs(tx))]
        return {"transactionHash": tx, "blockNumber": blk, "transactionIndex": hex(tx_index),
                **({"to": rec["to"]} if rec.get("to") else {}),
                "gasUsed": hex(210000), "effectiveGasPrice": hex(30 * 10 ** 9),
                "status": "0x0" if rec.get("kind") == "failed" else "0x1", "logs": logs}

    def all_logs(self) -> list[dict]:
        return [lg for tx in self.chain for lg in self._receipt(tx)["logs"]]

    def wallet_logs(self) -> list[dict]:
        """主题位置 1、2、3 里出现本钱包地址的全部日志（按钱包地址扫描应当得到的集合）。"""
        w = _pad(self.wallet)
        return [lg for lg in self.all_logs() if w in lg["topics"][1:4]]

    def _get_logs(self, host: str, f: dict) -> httpx.Response | list:
        lo, hi = int(f["fromBlock"], 16), int(f["toBlock"], 16)
        topics = list(f.get("topics") or [])
        self.getlogs_calls.append((host, lo, hi, topics))
        err = None
        if host in self.getlogs_fail_hosts:
            err = "eth_getLogs is not available on this node"
        elif self.getlogs_fail_after is not None and self.getlogs_ok >= self.getlogs_fail_after:
            err = "upstream timeout"
        elif host in self.log_span_limit and hi - lo + 1 > self.log_span_limit[host]:
            err = f"block range too large, max {self.log_span_limit[host]}"
        if err:
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": {"code": -32602, "message": err}})
        self.getlogs_ok += 1
        addr = str(f.get("address") or "").lower()
        hidden = self.drop_logs.get(host, set())
        out = []
        for tx, rec in self.chain.items():
            if not (lo <= rec["block"] <= hi):
                continue
            for lg in self._receipt(tx)["logs"]:
                if addr and lg["address"].lower() != addr:
                    continue
                if (tx, int(lg["logIndex"], 16)) in hidden:
                    continue
                if all(t is None or (i < len(lg["topics"]) and lg["topics"][i] == t) for i, t in enumerate(topics)):
                    out.append(lg)
        return out

    def _eth_call(self, params: list) -> str:
        call, block = params[0], int(params[1], 16)
        token, data = call["to"].lower(), str(call.get("data") or "")
        if data.startswith(SEL_BALANCE_OF_BATCH):      # balanceOfBatch(address[], uint256[])
            words = [int(data[10 + i:10 + i + 64], 16) for i in range(0, len(data) - 10, 64)]
            ids_off = words[1] // 32
            ids = words[ids_off + 1: ids_off + 1 + words[ids_off]]
            vals = []
            for t in ids:
                bal = sum((r["shares"].get(str(t), D(0)) for r in self.chain.values() if r["block"] <= block), D(0)) \
                    if token == CTF else D(0)
                vals.append(int(bal * 10 ** 6))
            return "0x" + _u(32) + _u(len(vals)) + "".join(_u(v) for v in vals)
        bal = sum((r["cash"] for r in self.chain.values() if r["block"] <= block), D(0)) if token == PUSD else D(0)
        return "0x" + _u(int(bal * 10 ** 6))

    def _rpc(self, host: str, body: dict) -> httpx.Response:
        method, params = body["method"], body.get("params") or []
        self.rpc_calls.append((method, params))
        if host in self.rpc_fail_hosts:
            return httpx.Response(403, json={"error": "archive requests need a token"})
        if method in self.silent:
            return httpx.Response(403, json={"error": "limit"})
        result = None
        if method == "eth_chainId":
            result = hex(137)
        elif method == "eth_blockNumber":
            result = hex(self.block(self.clock()))
        elif method == "eth_getBlockByNumber":
            n = int(params[0], 16)
            result = {"number": params[0], "timestamp": hex(T0 + (n - BLOCK0) * 2)}
        elif method == "eth_getTransactionReceipt":
            tx = params[0]
            if tx in self.receipt_fail:
                return httpx.Response(403, json={"error": "archive requests need a token"})
            result = self.node_receipts[(host, tx)] if (host, tx) in self.node_receipts else self._receipt(tx)
        elif method == "eth_call":
            result = self._eth_call(params)
        elif method == "eth_getCode":
            result = self.code.get(params[0], "0x")
        elif method == "eth_getTransactionCount":
            result = hex(self.sent.get(params[0], 300))
        elif method == "eth_getLogs":
            result = self._get_logs(host, params[0])
            if isinstance(result, httpx.Response):
                return result
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body.get("id", 1), "result": result})

    # ------------------------------------------------------------------ 区块浏览器的账户接口（Etherscan V2）
    def _explorer_rows(self, action: str) -> list[dict]:
        w = _pad(self.wallet)
        rows: list[dict] = []
        for tx, rec in self.chain.items():
            if tx in self.etherscan_hide:
                continue
            base = {"blockNumber": str(rec["block"]), "timeStamp": str(rec["ts"]), "hash": tx}
            kind = rec.get("kind")
            if action == "txlist":
                # 钱包自己是交易的接收方时才出现在 txlist 里：授权、失败的交易、提现
                if kind in ("approval", "failed") or (rec["cash"] < 0 and not rec["fills"] and not rec["shares"]):
                    rows.append({**base, "from": RELAYER, "to": self.wallet, "value": "0",
                                 "isError": "1" if kind == "failed" else "0", "gasUsed": "210000",
                                 "gasPrice": "30000000000", "methodId": "0x", "functionName": ""})
                continue
            if action == "txlistinternal":
                continue
            for a, t, d in self._raw_logs(tx):
                if action == "tokentx" and t[0] == T_ERC20 and w in t[1:3]:
                    rows.append({**base, "from": "0x" + t[1][-40:], "to": "0x" + t[2][-40:], "contractAddress": a,
                                 "value": str(int(d, 16)), "tokenName": "Fake USD", "tokenSymbol": "FUSD",
                                 "tokenDecimal": "6"})
                elif action == "token1155tx" and t[0] in (T_SINGLE, T_BATCH) and w in t[2:4]:
                    words = [int(d[i:i + 64], 16) for i in range(0, len(d), 64)]
                    if t[0] == T_SINGLE:
                        pairs = [(words[0], words[1])]
                    else:
                        n = words[2]
                        pairs = list(zip(words[3:3 + n], words[4 + n:4 + 2 * n]))
                    for token, value in pairs:
                        rows.append({**base, "from": "0x" + t[2][-40:], "to": "0x" + t[3][-40:],
                                     "contractAddress": a, "tokenID": str(token), "tokenValue": str(value),
                                     "tokenName": "Fake Shares", "tokenSymbol": "FS"})
        return rows

    def _etherscan(self, q: dict) -> httpx.Response:
        self.etherscan_calls.append(dict(q))

        def reply(status: str, message: str, result) -> httpx.Response:
            return httpx.Response(200, json={"status": status, "message": message, "result": result})

        key = q.get("apikey")
        if not key:
            return reply("0", "NOTOK", "Missing/Invalid API Key")
        if key != self.etherscan_key:
            return reply("0", "NOTOK", "Invalid API Key")
        if len(self.etherscan_calls) in self.etherscan_rate_hits:
            return reply("0", "NOTOK", "Max calls per sec rate limit reached (5/sec)")
        if self.etherscan_error and (self.etherscan_error_after is None
                                     or self.etherscan_ok >= self.etherscan_error_after):
            return reply("0", "NOTOK", self.etherscan_error)
        self.etherscan_ok += 1
        if str(q.get("chainid")) != "137" or q.get("module") != "account":
            return reply("0", "NOTOK", "Missing or unsupported chainid parameter (required for v2 api)")
        if str(q.get("address") or "").lower() != self.wallet:
            return reply("0", "No transactions found", [])
        lo, hi = int(q.get("startblock") or 0), int(q.get("endblock") or 10 ** 9)
        page, offset = int(q.get("page") or 1), int(q.get("offset") or 10000)
        if self.etherscan_timeout_over is not None and offset > 1 and hi - lo + 1 > self.etherscan_timeout_over:
            return reply("0", "NOTOK", "Query Timeout occured. Please select a smaller result dataset")
        # 可选（默认没有这个属性）：offset=1 的探测请求在区块范围比这个数宽时也超时（交易极多的钱包）
        probe_over = getattr(self, "etherscan_probe_timeout_over", None)
        if probe_over is not None and offset == 1 and hi - lo + 1 > probe_over:
            return reply("0", "NOTOK", "Query Timeout occured. Please select a smaller result dataset")
        if page * offset > 10000:
            return reply("0", "NOTOK", "Result window is too large, PageNo x Offset size must be less than or "
                                       "equal to 10000")
        rows = [r for r in self._explorer_rows(str(q.get("action"))) if lo <= int(r["blockNumber"]) <= hi]
        rows.sort(key=lambda r: int(r["blockNumber"]))
        if q.get("sort") == "desc":                       # 真实归档里倒序是正序的严格反转（同一区块内也反过来）
            rows.reverse()
            if getattr(self, "etherscan_desc_keeps_block_order", False):      # 可选：只按区块反转，同一区块内的先后不变
                rows.sort(key=lambda r: -int(r["blockNumber"]))
                rows = [r for _, g in groupby(rows, key=lambda r: r["blockNumber"]) for r in reversed(list(g))]
        rows = rows[(page - 1) * offset: page * offset]
        if self.etherscan_max_rows is not None:
            rows = rows[:self.etherscan_max_rows]
        if not rows:
            return reply("0", "No transactions found", [])
        return reply("1", "OK", rows)


def _js_number(v):
    """像页面里那样写数字：整数值不带小数点。"""
    return int(v) if isinstance(v, float) and v == int(v) else v


def profile_page_html(stats: dict, positions_value: float = 0) -> str:
    """SYNTHETIC TEST FIXTURE。个人主页的最小片段，结构照真实页面：数据在若干个
    `self.__next_f.push([1,"<JSON 字符串转义的片段>"])` 里，逐段解码后拼接才是完整的文本；这里故意把
    proxyStats 切在两个片段之间。内容全部是编造的，不含任何真实页面的文字。"""
    body = {"proxyStats": {k: _js_number(v) for k, v in stats.items()}, "primaryStats": "$f2:proxyStats",
            "positionsValue": _js_number(positions_value)}
    stream = ('f0:["$","div",null,{"children":"synthetic profile"}]\n' + "f2:" + json.dumps(body, separators=(",", ":"))
              + '\nf4:{"page":{"data":[],"pagination":{"limit":100,"offset":0,"has_more":false}}}\n')
    cut1, cut2 = stream.index('"proxyStats"') + 6, stream.index('"primaryStats"') - 9
    parts = [stream[:cut1], stream[cut1:cut2], stream[cut2:]]
    scripts = "".join(f"<script>self.__next_f.push([1,{json.dumps(part)}])</script>" for part in parts)
    return ("<!DOCTYPE html><html><head><title>Synthetic profile</title></head><body><div id=\"root\">fixture</div>"
            "<script>self.__next_f=self.__next_f||[];self.__next_f.push([0])</script>" + scripts + "</body></html>")


class FakeRouter:
    """SYNTHETIC TEST FIXTURE。几个钱包各用一个 FakeExchange：带 user 的请求交给那个钱包的交易所（没登记的钱包
    按“官方没有它的数据”应答）；按市场查成交、查市场元数据时在全部交易所里找；节点请求按交易哈希找。"""

    def __init__(self, *exchanges: FakeExchange):
        self.exchanges = list(exchanges)
        self.by_wallet = {ex.wallet: ex for ex in exchanges}
        self.calls: list[tuple[str, dict]] = []
        self.leaderboard_rows: dict[str, list[dict]] = {}          # 榜单周期 -> 行

    def handler(self, request: httpx.Request) -> httpx.Response:
        url = urlparse(str(request.url))
        first = self.exchanges[0]
        if request.method == "POST":
            body = json.loads(request.content)
            params = body.get("params") or []
            if body.get("method") == "eth_getTransactionReceipt":
                owner = next((ex for ex in self.exchanges if params and params[0] in ex.chain), first)
                return owner._rpc(url.hostname or "", body)
            return first._rpc(url.hostname or "", body)
        q = {k: v if len(v) > 1 else v[0] for k, v in parse_qs(url.query).items()}
        self.calls.append((url.path, q))
        if url.path == "/v2/leaderboard" and not q.get("user"):
            rows = self.leaderboard_rows.get(str(q.get("time_period")), [])
            return FakeExchange._paged(rows, q)
        if q.get("user"):
            ex = self.by_wallet.get(str(q["user"]).lower())
            if ex is None and url.path == "/v2/user-stats":
                return httpx.Response(200, json={"data": None})           # 官方没有这个钱包的统计
            return (ex or FakeExchange(str(q["user"]).lower())).handler(request)
        if url.path == "/markets":
            merged = FakeExchange()
            for ex in self.exchanges:
                merged.markets.update(ex.markets)
            return merged._markets(q)
        if url.path == "/v2/trades":
            rows = [r for ex in self.exchanges for r in ex._trade_rows(q)]
            return first._feed(rows, q, False)
        return first.handler(request)

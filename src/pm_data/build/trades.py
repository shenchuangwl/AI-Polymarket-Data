"""阶段 B：由接口原样行生成 fact_trades 和 fact_activity。

两个成交接口要合起来用，缺一不可：
- 配对：`/v2/activity?type=TRADE` 和 `/v2/trades` 按（交易哈希、代币、方向、价格、时间）分组，组内按数量
  从小到大一一对应。两边笔数应当相同；配不上的说明数据没拿全。
- 份额取 `trades` 的 `size`（已扣除以份额收取的手续费）。
- 现金以 2026-04-28 11:02（UTC）为界：之后用 `activity` 的 `usdc_size`（已含手续费）；之前用
  `activity` 的 `size × price`，不用 `usdc_size`。
- 分界之前的吃单卖出，现金还要减去手续费：先看市场的 `feesEnabled`；收费的 crypto 市场按费率表算；
  其他类别以链上回执为准，取不到就标 unknown，不猜。
- 角色：`taker_only=true` 的成交与全部成交按（交易哈希、代币、方向、数量、价格、时间）做计数差集，
  匹配上的是 taker，其余是 maker。不拿 activity 来比（收费期吃单买入的 size 在两个接口里不同）。
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from pm_data.clean import D0, D1, dec, is_combo, parse_updown_slug, q6, ts_utc
from pm_data.config import Config
from pm_data.log import get_logger, log_event
from pm_data.storage import Storage

log = get_logger("build.trades")

NOISE = Decimal("0.000002")          # 价格字段有截断，size × price 与 usdc_size 的差在这个范围内视为没有手续费
SHORT_TIMEFRAMES = ("5m", "15m")


@dataclass
class FeeRules:
    fee_start: int
    sell_times_price_from: int
    sell_times_price_to: int
    v2_cutover: int
    rebate_flag_from: int
    rate_terms: dict[str, tuple[Decimal, int]]

    @classmethod
    def from_config(cls, cfg: Config) -> "FeeRules":
        terms = {k: (Decimal(str(v["coef"])), int(v["power"])) for k, v in (cfg.get("fees.rate_terms") or {}).items()}
        return cls(cfg.ts("fees.fee_start"), cfg.ts("fees.sell_times_price_from"), cfg.ts("fees.sell_times_price_to"),
                   cfg.ts("fees.v2_cutover"), cfg.ts("fees.rebate_flag_from"), terms)

    def rate_term(self, fee_type: str | None, price: Decimal) -> Decimal | None:
        """费率项：由市场的 feeType 决定，与成交时间无关。q = p × (1 - p)。"""
        spec = self.rate_terms.get(fee_type or "")
        if spec is None:
            return None
        coef, power = spec
        return coef * (price * (D1 - price)) ** power


def compute_fill(side: str, role: str, ts: int, a_size: Decimal, a_usdc: Decimal | None, price: Decimal,
                 t_size: Decimal, market: dict | None, rules: FeeRules) -> dict[str, Any]:
    """一笔配对好的成交 -> 实际收付的份额和现金、手续费及其来源。

    market：dim_markets 的一行（只在旧合约的吃单卖出时用到）；None 表示没有这个市场的元数据。"""
    gross = q6(a_size * price)
    if ts >= rules.v2_cutover:
        # V2 合约：手续费已含在 usdc_size 里（买入多付、卖出少收）；挂单也可能有第三方应用的 builder 费
        usdc = a_usdc if a_usdc is not None else gross
        fee = (usdc - a_size * price) if side == "BUY" else (a_size * price - usdc)
        if fee > NOISE:
            return {"token_amount": t_size, "usdc_amount": usdc, "fee_usdc": q6(fee), "fee_basis": "cash_diff"}
        return {"token_amount": t_size, "usdc_amount": usdc, "fee_usdc": D0, "fee_basis": "none"}
    # 旧合约
    if side == "BUY":
        fee_shares = a_size - t_size            # 买入的手续费从份额里扣：两个接口的份额差
        if fee_shares > 0:
            return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": q6(fee_shares * price),
                    "fee_basis": "share_diff"}
        return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": D0, "fee_basis": "none"}
    if role != "taker" or ts < rules.fee_start:
        return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": D0, "fee_basis": "none"}
    if market is None:
        return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": None, "fee_basis": "unknown"}
    if not market.get("fees_enabled"):
        return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": D0, "fee_basis": "none"}
    fee_type = market.get("fee_type") or ""
    if not fee_type.startswith("crypto"):
        # 其他类别：开始收费之前创建的市场一直没有收，却同样标着 feesEnabled=true，没有字段能区分。
        # 一律以链上回执为准（verify-chain 会补上），在那之前标 unknown。
        return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": None, "fee_basis": "unknown"}
    if (market.get("timeframe") in SHORT_TIMEFRAMES and ts >= rules.rebate_flag_from
            and market.get("maker_rebates_fee_share_bps") in (None, "")):
        # 例外：2026-01-08 以后的 5、15 分钟市场，makerRebatesFeeShareBps 为空就是没有收费
        return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": D0, "fee_basis": "none"}
    term = rules.rate_term(fee_type, price)
    if term is None:
        return {"token_amount": t_size, "usdc_amount": gross, "fee_usdc": None, "fee_basis": "unknown"}
    fee = t_size * term
    if rules.sell_times_price_from <= ts < rules.sell_times_price_to:
        fee = fee * price
    fee = q6(fee)
    return {"token_amount": t_size, "usdc_amount": gross - fee, "fee_usdc": fee, "fee_basis": "schedule"}


PAIR_SQL = """
WITH a AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY proxy_wallet, tx_hash, token_id, side, price, ts
                               ORDER BY size, dup_seq) AS rn
  FROM api_activity WHERE wallet = ? AND type = 'TRADE' AND ts > ? AND ts <= ?),
t AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY proxy_wallet, tx_hash, token_id, side, price, ts
                               ORDER BY size, dup_seq) AS rn,
            ROW_NUMBER() OVER (PARTITION BY proxy_wallet, tx_hash, token_id, side, size, price, ts
                               ORDER BY dup_seq) AS rk
  FROM api_trades WHERE wallet = ? AND variant = 'all' AND ts > ? AND ts <= ?),
k AS (
  SELECT proxy_wallet, tx_hash, token_id, side, size, price, ts, COUNT(*) AS n_taker
  FROM api_trades WHERE wallet = ? AND variant = 'taker' AND ts > ? AND ts <= ? GROUP BY ALL)
SELECT COALESCE(a.proxy_wallet, t.proxy_wallet) AS proxy_wallet, COALESCE(a.tx_hash, t.tx_hash) AS tx_hash,
       COALESCE(a.token_id, t.token_id) AS token_id, COALESCE(a.side, t.side) AS side,
       COALESCE(a.price, t.price) AS price, COALESCE(a.ts, t.ts) AS ts,
       a.size AS a_size, a.usdc_size AS a_usdc, t.size AS t_size,
       COALESCE(a.condition_id, t.condition_id) AS condition_id, COALESCE(a.outcome, t.outcome) AS outcome,
       COALESCE(a.outcome_index, t.outcome_index) AS outcome_index, COALESCE(a.slug, t.slug) AS slug,
       COALESCE(a.event_slug, t.event_slug) AS event_slug,
       CASE WHEN t.rk IS NOT NULL AND t.rk <= COALESCE(k.n_taker, 0) THEN 'taker'
            WHEN t.rk IS NOT NULL THEN 'maker' ELSE 'unknown' END AS role,
       a.size IS NULL AS only_trades, t.size IS NULL AS only_activity
FROM a FULL OUTER JOIN t USING (proxy_wallet, tx_hash, token_id, side, price, ts, rn)
LEFT JOIN k ON k.proxy_wallet = t.proxy_wallet AND k.tx_hash = t.tx_hash AND k.token_id = t.token_id
           AND k.side = t.side AND k.size = t.size AND k.price = t.price AND k.ts = t.ts
ORDER BY ts, tx_hash, token_id, side, price, a_size
"""


def time_chunks(storage: Storage, wallet: str, rows_per_chunk: int) -> list[tuple[int, int]]:
    """把这个钱包的成交按时间切成若干段 (起, 止]，每段大约 rows_per_chunk 行；同一秒的行不会被拆开。"""
    span = storage.rows("SELECT MIN(ts), MAX(ts) FROM (SELECT ts FROM api_activity WHERE wallet = ? AND type = 'TRADE' "
                        "UNION ALL SELECT ts FROM api_trades WHERE wallet = ?)", [wallet, wallet])[0]
    if span[0] is None:
        return []
    cuts = [r[0] for r in storage.rows(
        "SELECT ts FROM (SELECT ts, ROW_NUMBER() OVER (ORDER BY ts) AS rn FROM api_trades WHERE wallet = ? AND "
        "variant = 'all') WHERE rn % ? = 0 ORDER BY ts", [wallet, max(1, int(rows_per_chunk))])]
    bounds = sorted(set([int(span[0]) - 1] + [int(c) for c in cuts] + [int(span[1])]))
    return [(a, b) for a, b in zip(bounds, bounds[1:])]


def _markets(storage: Storage, wallet: str) -> dict[str, dict]:
    rows = storage.dicts(
        "SELECT m.condition_id, m.market_id, m.fee_type, m.fees_enabled, m.maker_rebates_fee_share_bps, "
        "m.timeframe, m.neg_risk FROM dim_markets m WHERE m.condition_id IN "
        "(SELECT DISTINCT condition_id FROM api_activity WHERE wallet = ? UNION "
        " SELECT DISTINCT condition_id FROM api_trades WHERE wallet = ?)", [wallet, wallet])
    return {r["condition_id"]: r for r in rows}


def build_fact_trades(storage: Storage, cfg: Config, wallet: str, run_id: str, source_version: str = "") -> dict:
    """重建这个钱包（查询地址）的 fact_trades / fact_activity。返回统计，其中 unpaired_* 不为 0 表示数据没拿全。"""
    rules = FeeRules.from_config(cfg)
    markets = _markets(storage, wallet)
    stats = {"wallet": wallet, "paired": 0, "unpaired_activity": 0, "unpaired_trades": 0, "taker": 0, "maker": 0,
             "fee_unknown": 0, "combo_fills": 0, "missing_market_meta": 0, "fees_usdc": D0, "chain_fills": 0}
    storage.execute("DELETE FROM fact_trades WHERE query_wallet = ?", [wallet])
    storage.execute("DELETE FROM fact_activity WHERE query_wallet = ?", [wallet])
    missing_meta: set[str] = set()
    chunk = 50000
    # 按时间分段配对（同一秒的行一定在同一段里）：百万笔的钱包不能一次读进内存，也不能让一个查询占满内存上限
    for lo_ts, hi_ts in time_chunks(storage, wallet, int(cfg.get("storage.pair_chunk_rows", 150000))):
        with storage.lock:
            storage.execute("CREATE OR REPLACE TEMP TABLE _pairs AS SELECT p.*, ROW_NUMBER() OVER () AS rid, "
                            "ROW_NUMBER() OVER (PARTITION BY tx_hash, proxy_wallet, token_id, side "
                            "ORDER BY price, a_size, t_size) - 1 AS fill_seq FROM (" + PAIR_SQL + ") p",
                            [wallet, lo_ts, hi_ts] * 3)
            total = int(storage.execute("SELECT COUNT(*) FROM _pairs")[0][0])
        for lo in range(1, total + 1, chunk):
            batch: list[dict] = []
            for r in storage.dicts("SELECT * FROM _pairs WHERE rid BETWEEN ? AND ? ORDER BY rid",
                                   [lo, lo + chunk - 1]):
                if r["only_trades"]:
                    stats["unpaired_trades"] += 1
                    continue
                if r["only_activity"]:
                    stats["unpaired_activity"] += 1
                    continue
                stats["paired"] += 1
                combo = is_combo(r["condition_id"], r["slug"])
                m = markets.get(r["condition_id"])
                calc = compute_fill(r["side"], r["role"], r["ts"], r["a_size"], r["a_usdc"], r["price"],
                                    r["t_size"], m, rules)
                if calc["fee_basis"] == "unknown":
                    stats["fee_unknown"] += 1
                    if m is None and not combo:
                        missing_meta.add(r["condition_id"])
                if combo:
                    stats["combo_fills"] += 1
                stats[r["role"]] = stats.get(r["role"], 0) + 1
                stats["fees_usdc"] += calc["fee_usdc"] or D0
                when = ts_utc(r["ts"])
                batch.append({
                    "chain_id": 137, "tx_hash": r["tx_hash"], "event_index": None, "fill_seq": r["fill_seq"],
                    "event_index_source": None, "block_number": None, "timestamp_utc": when,
                    "source_timestamp": when, "wallet": r["proxy_wallet"], "role": r["role"], "maker": None,
                    "taker": None, "token_id": r["token_id"], "condition_id": r["condition_id"],
                    "market_id": (m or {}).get("market_id"), "outcome": r["outcome"], "side": r["side"],
                    "price": r["price"], "token_amount": calc["token_amount"], "usdc_amount": calc["usdc_amount"],
                    "fee_usdc": calc["fee_usdc"], "fee_basis": calc["fee_basis"], "gas_used": None,
                    "gas_price": None, "source": "data_api_v2", "source_version": source_version,
                    "ingest_run_id": run_id, "recon_status": "api_only", "recon_detail": None, "ts": r["ts"],
                    "gross_size": r["a_size"], "outcome_index": r["outcome_index"], "slug": r["slug"],
                    "event_slug": r["event_slug"], "is_combo": combo, "query_wallet": wallet})
            storage.insert_rows("fact_trades", batch)
    storage.execute("DROP TABLE IF EXISTS _pairs")
    stats["missing_market_meta"] = len(missing_meta)
    stats["chain_fills"] = add_chain_fills(storage, wallet, run_id, source_version, markets)
    stats["activity_rows"] = build_fact_activity(storage, wallet, run_id, source_version)
    stats["fee_unknown"] = apply_fee_fixes(storage, wallet)
    stats["fees_usdc"] = storage.one("SELECT COALESCE(SUM(fee_usdc), 0) FROM fact_trades WHERE query_wallet = ?",
                                     [wallet])
    apply_chain_checks(storage, wallet)
    log_event(log, "fact_trades built", **{k: (str(v) if isinstance(v, Decimal) else v) for k, v in stats.items()})
    return stats


def add_chain_fills(storage: Storage, wallet: str, run_id: str, source_version: str,
                    markets: dict[str, dict] | None = None) -> int:
    """把从链上补回的成交（chain_extra_events 里 kind = 'FILL'）并入 fact_trades。
    这些行的 source 和 fee_basis 都是 chain，recon_status 是 verified_chain，没有 source_timestamp。"""
    rows = storage.dicts("SELECT * FROM chain_extra_events WHERE wallet IN (SELECT DISTINCT proxy_wallet FROM "
                         "api_activity WHERE wallet = ? UNION SELECT ?) AND kind = 'FILL' ORDER BY ts, tx_hash, log_index",
                         [wallet, wallet])
    if not rows:
        return 0
    markets = markets or {}
    tok = {r[0]: (r[1], r[2], r[3]) for r in storage.rows(
        "SELECT token_id, condition_id, outcome_index, outcome FROM dim_tokens")}
    pos = {r[0]: (r[1], r[2], r[3], r[4], r[5]) for r in storage.rows(
        "SELECT token_id, condition_id, outcome_index, outcome, slug, event_slug FROM api_positions WHERE wallet = ?",
        [wallet])}
    out, seq = [], {}
    for r in rows:
        cid, oi, outcome, slug, ev = None, None, None, None, None
        if r["token_id"] in pos:
            cid, oi, outcome, slug, ev = pos[r["token_id"]]
        elif r["token_id"] in tok:
            cid, oi, outcome = tok[r["token_id"]]
        cid = r.get("condition_id") or cid
        key = (r["tx_hash"], r["wallet"], r["token_id"], r["side"])
        n = seq.get(key, 0)
        seq[key] = n + 1
        out.append({
            "chain_id": 137, "tx_hash": r["tx_hash"], "event_index": r["log_index"], "fill_seq": 1000 + n,
            "event_index_source": "chain_log", "block_number": r["block_number"], "timestamp_utc": ts_utc(r["ts"]),
            "source_timestamp": None, "wallet": r["wallet"], "role": r["role"], "maker": r["maker"],
            "taker": r["taker"], "token_id": r["token_id"], "condition_id": cid,
            "market_id": (markets.get(cid) or {}).get("market_id"), "outcome": outcome, "side": r["side"],
            "price": r["price"], "token_amount": r["token_amount"], "usdc_amount": r["usdc_amount"],
            "fee_usdc": r["fee_usdc"], "fee_basis": "chain", "gas_used": None, "gas_price": None,
            "source": "chain", "source_version": source_version, "ingest_run_id": run_id,
            "recon_status": "verified_chain", "recon_detail": r.get("note"), "ts": r["ts"],
            "gross_size": r["token_amount"], "outcome_index": oi, "slug": slug, "event_slug": ev,
            "is_combo": False, "query_wallet": wallet})
    storage.insert_rows("fact_trades", out)
    return len(out)


def apply_fee_fixes(storage: Storage, wallet: str) -> int:
    """手续费来源未知的成交：套用由回执的实收现金倒推出的手续费（chain_extra_events 里 kind = 'FEE_FIX'）。"""
    with storage.lock:
        storage.execute(
            "UPDATE fact_trades SET fee_usdc = x.fee_usdc, usdc_amount = CASE WHEN fact_trades.side = 'SELL' THEN "
            "fact_trades.usdc_amount - x.fee_usdc ELSE fact_trades.usdc_amount + x.fee_usdc END, fee_basis = 'chain' "
            "FROM chain_extra_events x WHERE x.kind = 'FEE_FIX' AND fact_trades.query_wallet = ? AND "
            "fact_trades.fee_basis = 'unknown' AND x.wallet = fact_trades.wallet AND x.tx_hash = fact_trades.tx_hash "
            "AND x.token_id = fact_trades.token_id AND x.side = fact_trades.side AND "
            "x.log_index = fact_trades.fill_seq", [wallet])
    return storage.count("fact_trades", "query_wallet = ? AND fee_basis = 'unknown'", [wallet])


def apply_chain_checks(storage: Storage, wallet: str) -> None:
    """把已保存的链上核对结果（chain_tx_checks）套用到事实表：状态、区块号、区块时间、gas、对手方、日志序号。
    接口不返回这些字段，只有核对过的行才有；其余留空，不编造。"""
    with storage.lock:
        storage.execute(
            "UPDATE fact_trades SET recon_status = CASE WHEN c.status = 'verified_chain' AND c.timestamp_shift THEN "
            "'timestamp_shift' ELSE c.status END, recon_detail = c.detail, block_number = c.block_number, "
            "gas_used = c.gas_used, gas_price = c.gas_price, maker = COALESCE(c.maker, fact_trades.maker), "
            "taker = COALESCE(c.taker, fact_trades.taker), event_index = COALESCE(c.event_index, "
            "fact_trades.event_index), event_index_source = CASE WHEN c.event_index IS NOT NULL THEN 'chain_log' ELSE "
            "fact_trades.event_index_source END, timestamp_utc = CASE WHEN c.block_ts IS NOT NULL THEN "
            "to_timestamp(c.block_ts) AT TIME ZONE 'UTC' ELSE fact_trades.timestamp_utc END "
            "FROM chain_tx_checks c WHERE c.query_wallet = ? AND fact_trades.query_wallet = c.query_wallet AND "
            "fact_trades.tx_hash = c.tx_hash AND fact_trades.source <> 'chain'", [wallet])
        storage.execute(
            "UPDATE fact_activity SET recon_status = c.status, recon_detail = c.detail FROM chain_tx_checks c "
            "WHERE c.query_wallet = ? AND fact_activity.query_wallet = c.query_wallet AND "
            "fact_activity.tx_hash = c.tx_hash", [wallet])


def build_fact_activity(storage: Storage, wallet: str, run_id: str, source_version: str) -> int:
    """成交以外的全部活动，原样保存（没见过的新类型也保留，由账本记为 UNKNOWN 并计数）。"""
    with storage.lock:
        storage.execute(
            "INSERT INTO fact_activity SELECT 137, tx_hash, "
            "CAST(ROW_NUMBER() OVER (PARTITION BY proxy_wallet, tx_hash ORDER BY type, condition_id, outcome_index, "
            "token_id, size, dup_seq) - 1 AS INTEGER), to_timestamp(ts) AT TIME ZONE 'UTC', ts, proxy_wallet, type, "
            "token_id, condition_id, outcome_index, size, usdc_size, price, slug, event_slug, is_combo, source, ?, ?, "
            "'api_only', NULL, wallet, side FROM api_activity WHERE wallet = ? AND type <> 'TRADE'",
            [source_version, run_id, wallet])
    return storage.count("fact_activity", "query_wallet = ?", [wallet])


def proxy_wallets(storage: Storage, wallet: str) -> list[str]:
    """这个查询地址名下出现过的全部钱包（一个账户可以有多个钱包，每行的 proxy_wallet 写明是哪一个）。"""
    rows = storage.rows("SELECT DISTINCT proxy_wallet FROM api_activity WHERE wallet = ? UNION "
                        "SELECT DISTINCT proxy_wallet FROM api_trades WHERE wallet = ? UNION "
                        "SELECT DISTINCT proxy_wallet FROM api_positions WHERE wallet = ?", [wallet, wallet, wallet])
    out = sorted({r[0] for r in rows if r[0]})
    return out or [wallet]

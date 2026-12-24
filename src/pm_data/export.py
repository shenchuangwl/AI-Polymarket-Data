"""标准导出：trades、transfers、positions、prices、pnl_summary 五类文件，每类支持 CSV、JSON、JSONL、Parquet。

token_id 一律按字符串保存（CSV 里强制加引号），不会丢失精度。默认只导出 csv 和 parquet：
JSON 和 JSONL 每笔约 0.9 KB，几十万笔的钱包会很大，需要时再用 --format 指定。
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

from pm_data.storage import Storage

FORMATS = ("csv", "json", "jsonl", "parquet")

QUERIES = {
    "trades": (
        # 滑点（近似）：参考价取本钱包同一代币此前最近一笔成交价（5 分钟内；没有就放宽到 1 小时、1 天并标明）。
        # 含行情波动，只作参考，不从盈亏里扣。
        "WITH t AS (SELECT *, LAG(price) OVER w AS prev_price, ts - LAG(ts) OVER w AS prev_age FROM fact_trades "
        "WHERE query_wallet = ? WINDOW w AS (PARTITION BY wallet, token_id ORDER BY ts, tx_hash, fill_seq)), "
        "r AS (SELECT *, CASE WHEN prev_age <= 86400 THEN prev_price END AS ref_price, CASE WHEN prev_age <= 300 "
        "THEN '5m' WHEN prev_age <= 3600 THEN '1h' WHEN prev_age <= 86400 THEN '1d' END AS ref_price_staleness "
        "FROM t) "
        "SELECT chain_id, tx_hash, event_index, fill_seq, event_index_source, block_number, timestamp_utc, "
        "source_timestamp, wallet, role, maker, taker, token_id, condition_id, market_id, outcome, side, price, "
        "token_amount, usdc_amount, fee_usdc, fee_basis, gas_used, gas_price, source, source_version, "
        "ingest_run_id, recon_status, recon_detail, slug, ref_price, ref_price_staleness, "
        "CASE WHEN ref_price > 0 THEN CAST((CASE WHEN side = 'BUY' THEN price - ref_price ELSE ref_price - price "
        "END) / ref_price * 10000 AS DECIMAL(18,2)) END AS slippage_bps, "
        "CASE WHEN ref_price IS NOT NULL THEN CAST(GREATEST(0, CASE WHEN side = 'BUY' THEN price - ref_price ELSE "
        "ref_price - price END) * token_amount AS DECIMAL(38,6)) END AS slippage_cost_usdc "
        "FROM r ORDER BY ts, tx_hash, token_id, side, fill_seq"),
    "transfers": (
        "SELECT timestamp_utc, wallet, event_type, subtype, tx_hash, condition_id, token_id, cash_delta, "
        "share_delta, category, evidence_ref, flags FROM ledger_full WHERE wallet = ? AND event_type <> 'TRADE_FILL' "
        "ORDER BY ts, seq"),
    "positions": (
        "SELECT wallet, condition_id, token_id, slug, event_slug, outcome, bought_shares, sold_shares, split_shares, "
        "merged_shares, redeemed_shares, transfer_in_shares, transfer_out_shares, net_position, buy_cost_usdc, "
        "sell_proceeds_usdc, redeem_proceeds_usdc, merge_proceeds_usdc, split_cost_usdc, fees_usdc, status, flags "
        "FROM pnl_decomposition WHERE wallet = ? ORDER BY condition_id, token_id"),
    "prices": (
        "SELECT d.token_id, d.condition_id, d.slug, d.outcome, d.mark_price AS price, d.mark_source AS source, "
        "d.mark_time_utc AS as_of_utc, d.status FROM pnl_decomposition d WHERE d.wallet = ? AND "
        "d.mark_price IS NOT NULL ORDER BY d.condition_id, d.token_id"),
    "pnl_summary": (
        "SELECT wallet, condition_id, any_value(slug) AS slug, any_value(event_slug) AS event_slug, "
        "SUM(realized_fifo) AS realized_fifo, SUM(realized_avg) AS realized_avg, "
        "SUM(settled_unredeemed_fifo) AS settled_unredeemed_fifo, SUM(unrealized_fifo) AS unrealized_fifo, "
        "SUM(total_pnl_fifo) AS total_pnl_fifo, SUM(total_pnl_avg) AS total_pnl_avg, SUM(fees_usdc) AS fees_usdc, "
        "SUM(buy_cost_usdc) AS buy_cost_usdc, SUM(sell_proceeds_usdc) AS sell_proceeds_usdc, "
        "SUM(redeem_proceeds_usdc) AS redeem_proceeds_usdc FROM pnl_decomposition WHERE wallet = ? "
        "GROUP BY wallet, condition_id ORDER BY condition_id"),
}
QUOTED = ("token_id", "condition_id", "tx_hash", "market_id", "wallet", "maker", "taker")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def export_wallet(storage: Storage, wallet: str, out_dir: Path, formats: list[str] | None = None) -> dict[str, Any]:
    """导出一个钱包的五类文件。返回每个文件的行数和 SHA-256。"""
    formats = [f.lower() for f in (formats or ["csv", "parquet"])]
    bad = [f for f in formats if f not in FORMATS]
    if bad:
        raise ValueError(f"不支持的导出格式：{', '.join(bad)}（可用：{', '.join(FORMATS)}）")
    out_dir.mkdir(parents=True, exist_ok=True)
    files: dict[str, Any] = {}
    for name, sql in QUERIES.items():
        n = int(storage.one(f"SELECT COUNT(*) FROM ({sql})", [wallet]) or 0)
        cols = [d[0] for d in storage.con.execute(f"SELECT * FROM ({sql}) LIMIT 0", [wallet]).description]
        storage.execute("SELECT 1")
        for fmt in formats:
            path = out_dir / f"{name}.{fmt}"
            target = str(path).replace("'", "''")
            if fmt == "csv":
                fq = ", ".join(c for c in cols if c in QUOTED)
                opts = "FORMAT CSV, HEADER" + (f", FORCE_QUOTE ({fq})" if fq else "")
            elif fmt == "parquet":
                opts = "FORMAT PARQUET"
            elif fmt == "json":
                opts = "FORMAT JSON, ARRAY true"
            else:
                opts = "FORMAT JSON"
            storage.execute(f"COPY ({sql}) TO '{target}' ({opts})", [wallet])
            files[path.name] = {"rows": n, "sha256": sha256_file(path), "bytes": path.stat().st_size}
    return {"wallet": wallet, "dir": str(out_dir), "files": files}

"""运行清单：代码版本、命令、参数、时间范围、各表行数和 SHA-256、接口版本、已知限制。"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pm_data import __version__
from pm_data.log import redact
from pm_data.storage import Storage

WALLET_TABLES = {"fact_trades": "query_wallet", "fact_activity": "query_wallet", "ledger_full": "wallet",
                 "positions_event_driven": "wallet", "positions_event_driven_costed": "wallet",
                 "positions_snapshot_daily": "wallet", "pnl_decomposition": "wallet", "closings": "wallet",
                 "holding_period_breakdown": "wallet", "wallet_pnl_timeseries_daily": "wallet",
                 "anomalies_full": "wallet", "reconciliation": "wallet", "api_activity": "wallet",
                 "api_trades": "wallet", "api_positions": "wallet"}
LIMITS = [
    "接口不返回日志序号、区块号、对手方和 gas：只有经过链上核对或从链上补回的行才有这些字段，其余留空。",
    "订单层数据（挂单、撤单）在公开接口中不可得。",
    "滑点是近似值（参考价取本钱包同一代币此前最近一笔成交价），含行情波动，只作参考，不从盈亏里扣。",
    "官方统计每小时更新一次；钱包仍在交易时，总额以逐市场 total_pnl 合计为准。",
]


def table_digest(storage: Storage, table: str, column: str, wallet: str) -> dict[str, Any]:
    n = int(storage.one(f'SELECT COUNT(*) FROM {table} WHERE "{column}" = ?', [wallet]) or 0)
    digest = None
    if n:
        digest = storage.one(
            f'SELECT sha256(string_agg(h, \'\' ORDER BY h)) FROM (SELECT md5(CAST(t AS VARCHAR)) AS h FROM {table} t '
            f'WHERE "{column}" = ?)', [wallet])
    return {"rows": n, "sha256": digest}


def write_manifest(storage: Storage, wallet: str, run_id: str, command: str, args: dict, window: tuple[int, int],
                   extra: dict | None = None, out_dir: Path | None = None) -> Path:
    out_dir = out_dir or (storage.root / "manifests")
    out_dir.mkdir(parents=True, exist_ok=True)
    doc = {
        "manifest_version": run_id, "wallet": wallet, "code_version": __version__, "command": command,
        "args": json.loads(redact(json.dumps(args, default=str))), "generated_at_utc":
            datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "time_range": {"start": window[0], "end": window[1],
                       "start_utc": "all" if window[0] <= 1 else
                       datetime.fromtimestamp(window[0], tz=timezone.utc).isoformat(timespec="seconds"),
                       "end_utc": datetime.fromtimestamp(window[1], tz=timezone.utc).isoformat(timespec="seconds")},
        "api_versions": {"data_api": "v2", "gamma": "current", "chain_id": 137},
        "tables": {t: table_digest(storage, t, c, wallet) for t, c in WALLET_TABLES.items()},
        "known_limits": LIMITS, **(extra or {}),
    }
    path = out_dir / f"{run_id}.json"
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return path

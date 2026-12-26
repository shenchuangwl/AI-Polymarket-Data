"""存储：DuckDB（表结构见 defaults/schema.sql）+ Parquet 导出。

- 设置 memory_limit 和临时目录：DuckDB 默认会用掉大部分内存，这台机器上会超过可用内存。
- 所有写入都经过一把锁，三个数据流可以在线程里并行拉取。
- 写入时小数以字符串传入，再按表的列类型转换，金额和份额不经过双精度。
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable

import duckdb
import pandas as pd

from pm_data.config import Config, default_text
from pm_data.http import ensure_free_space
from pm_data.log import get_logger

log = get_logger("storage")


def utcnow_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Storage:
    def __init__(self, cfg: Config, db_path: str | Path | None = None, read_only: bool = False):
        self.cfg = cfg
        self.root = cfg.data_dir
        if db_path is None:
            db_path = self.root / str(cfg.get("storage.duckdb_file", "pm_data.duckdb"))
        self.db_path = Path(db_path) if str(db_path) != ":memory:" else None
        self.lock = threading.RLock()
        if self.db_path is not None:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            ensure_free_space(self.db_path.parent, float(cfg.get("storage.min_free_gb", 0) or 0))
        self.con = duckdb.connect(str(self.db_path) if self.db_path else ":memory:", read_only=read_only)
        self._run(f"SET memory_limit='{cfg.get('storage.duckdb_memory_limit', '1GB')}'")
        self._run(f"SET threads={int(cfg.get('storage.duckdb_threads', 2))}")
        self._run("SET preserve_insertion_order=false")       # 不需要保持插入顺序，省内存
        if self.db_path is not None:
            tmp = self.db_path.parent / "duckdb_tmp"
            tmp.mkdir(parents=True, exist_ok=True)
            self._run(f"SET temp_directory='{str(tmp)}'")
        self._types: dict[str, list[tuple[str, str]]] = {}
        if not read_only:
            for stmt in default_text("schema.sql").split(";"):
                if stmt.strip() and not all(ln.strip().startswith("--") or not ln.strip() for ln in stmt.splitlines()):
                    self._run(stmt)
            # 早期版本建的库没有这一列
            self._run("ALTER TABLE fact_activity ADD COLUMN IF NOT EXISTS side VARCHAR")

    def close(self) -> None:
        with self.lock:
            self.con.close()

    @property
    def raw_dir(self) -> Path:
        return self.root / "raw"

    # ------------------------------------------------------------------ 基础
    def columns(self, table: str) -> list[tuple[str, str]]:
        if table not in self._types:
            with self.lock:
                rows = self._run(
                    "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = ? "
                    "ORDER BY ordinal_position", [table])
            self._types[table] = [(r[0], r[1]) for r in rows]
        return self._types[table]

    def _run(self, sql: str, params: list | None = None) -> list[tuple]:
        """执行并取完全部结果（DuckDB 2.x 的结果是流式的，不取完会占住连接）。调用方已持有锁。"""
        cur = self.con.execute(sql, params or [])
        return cur.fetchall() if cur.description else []

    def execute(self, sql: str, params: list | None = None) -> list[tuple]:
        with self.lock:
            return self._run(sql, params)

    def rows(self, sql: str, params: list | None = None) -> list[tuple]:
        with self.lock:
            return self._run(sql, params)

    def dicts(self, sql: str, params: list | None = None) -> list[dict]:
        with self.lock:
            cur = self.con.execute(sql, params or [])
            names = [d[0] for d in cur.description]
            return [dict(zip(names, r)) for r in cur.fetchall()]

    def one(self, sql: str, params: list | None = None):
        with self.lock:
            rows = self._run(sql, params)
        return rows[0][0] if rows else None

    def df(self, sql: str, params: list | None = None) -> pd.DataFrame:
        with self.lock:
            return self.con.execute(sql, params or []).df()

    def count(self, table: str, where: str = "", params: list | None = None) -> int:
        return int(self.one(f"SELECT COUNT(*) FROM {table}" + (f" WHERE {where}" if where else ""), params) or 0)

    # ------------------------------------------------------------------ 写入
    def insert_rows(self, table: str, rows: Iterable[dict], *, ignore_existing: bool = False,
                    key: tuple[str, ...] | None = None) -> int:
        """按表的列对齐并转换类型后插入。ignore_existing=True 时跳过主键已存在的行（key 给出主键列）。
        返回新增的行数。"""
        rows = list(rows)
        if not rows:
            return 0
        cols = self.columns(table)
        data = {c: [_cell(r.get(c)) for r in rows] for c, _ in cols}
        frame = pd.DataFrame(data, dtype=object)
        select = ", ".join(f'CAST("{c}" AS {t}) AS "{c}"' for c, t in cols)
        with self.lock:
            self.con.register("_incoming", frame)
            try:
                before = int(self._run(f"SELECT COUNT(*) FROM {table}")[0][0])
                if ignore_existing and key:
                    cond = " AND ".join(f't."{k}" = i."{k}"' for k in key)
                    self._run(
                        f"INSERT INTO {table} SELECT i.* FROM (SELECT {select} FROM _incoming) i "
                        f"WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE {cond})")
                else:
                    self._run(f"INSERT INTO {table} SELECT {select} FROM _incoming")
                after = int(self._run(f"SELECT COUNT(*) FROM {table}")[0][0])
            finally:
                self.con.unregister("_incoming")
        return after - before

    def replace_wallet(self, table: str, wallet: str, rows: Iterable[dict], column: str = "wallet") -> int:
        """删掉这个钱包原有的行再写入（重新计算的派生表）。"""
        with self.lock:
            self._run(f'DELETE FROM {table} WHERE "{column}" = ?', [wallet])
            return self.insert_rows(table, rows)

    def checkpoint(self) -> None:
        with self.lock:
            try:
                self._run("CHECKPOINT")
            except duckdb.Error:  # pragma: no cover - 有其他事务时会失败，下次再做
                pass

    # ------------------------------------------------------------------ 数据流状态
    def feed_state(self, wallet: str, feed: str) -> dict | None:
        rows = self.dicts("SELECT * FROM feed_state WHERE wallet = ? AND feed = ?", [wallet, feed])
        return rows[0] if rows else None

    def save_feed_state(self, wallet: str, feed: str, **fields: Any) -> None:
        cur = self.feed_state(wallet, feed) or {"wallet": wallet, "feed": feed, "rows_returned": 0,
                                                "rows_stored": 0}
        cur.update(fields)
        cur["updated_at_utc"] = utcnow_naive()
        with self.lock:
            self._run("DELETE FROM feed_state WHERE wallet = ? AND feed = ?", [wallet, feed])
            self.insert_rows("feed_state", [cur])

    # ------------------------------------------------------------------ 构建做到哪一步
    def build_state(self, wallet: str) -> dict | None:
        rows = self.dicts("SELECT * FROM build_state WHERE wallet = ?", [wallet])
        return rows[0] if rows else None

    def save_build_state(self, wallet: str, **fields: Any) -> None:
        """只改写出来的几项。一条语句做完：在任何时刻被杀，这一行要么是改之前的，要么是改之后的，不会没有了。"""
        names = list(fields)
        self.execute(f"INSERT INTO build_state (wallet, {', '.join(names)}) VALUES (?{', ?' * len(names)}) ON CONFLICT (wallet) "
                     f"DO UPDATE SET {', '.join(f'{n} = excluded.{n}' for n in names)}", [wallet, *fields.values()])


class DuckFetchLog:
    """把请求记录写进 DuckDB 的 fetch_log（来源可追溯 + 游标断点）。"""

    def __init__(self, storage: Storage):
        self.s = storage
        self._seq = int(storage.one("SELECT COALESCE(MAX(seq), 0) FROM fetch_log") or 0)
        self._lock = threading.Lock()

    def record(self, *, source: str, endpoint: str, params_hash: str, params_json: str, page: int, cursor: str,
               rows: int, status: str, http_status: int | None = None, error: str | None = None,
               archive_path: str | None = None) -> None:
        with self._lock:
            self._seq += 1
            seq = self._seq
        self.s.execute("INSERT INTO fetch_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                       [source, endpoint, params_hash, params_json, page, cursor, rows, status, http_status, error,
                        archive_path, utcnow_naive(), seq])

    def last_state(self, source: str, endpoint: str, params_hash: str) -> dict | None:
        rows = self.s.rows("SELECT status, cursor, page FROM fetch_log WHERE source = ? AND endpoint = ? AND "
                           "params_hash = ? ORDER BY seq DESC LIMIT 1", [source, endpoint, params_hash])
        return None if not rows else {"status": rows[0][0], "cursor": rows[0][1], "page": rows[0][2]}


def _cell(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, Decimal):
        return format(v, "f")
    if isinstance(v, bool):
        return v
    if isinstance(v, (dict, list)):
        return json.dumps(v, default=str, ensure_ascii=False)
    if isinstance(v, datetime):
        return (v.astimezone(timezone.utc).replace(tzinfo=None) if v.tzinfo else v).isoformat(sep=" ")
    if isinstance(v, float) and v != v:
        return None
    return v


def to_json(value) -> str:
    return json.dumps(value, default=str, ensure_ascii=False)

"""配置：包内默认 YAML + 用户覆盖文件 + 环境变量（支持 .env）。

密钥只从环境变量读取（当前目录的 .env 由程序读入，已有的环境变量优先）；YAML 里不放任何密钥。
默认配置和建表脚本随包安装，用 importlib.resources 读取，所以用 wheel 安装后也能运行。
"""

from __future__ import annotations

import copy
import os
from datetime import datetime, timezone
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

try:  # 列在依赖里；缺少时只是不读 .env
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None

ENV_KEYS = ("POLYGON_RPC_URL", "ETHERSCAN_API_KEY", "PM_DATA_DIR")


def default_text(name: str) -> str:
    """包内 defaults/ 下的文件内容。"""
    return resources.files("pm_data").joinpath("defaults", name).read_text(encoding="utf-8")


def _merge(base: dict, over: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def iso_unix(value: Any) -> int:
    """'2026-04-28T11:02:00Z' 或整数秒 -> Unix 秒。"""
    if isinstance(value, (int, float)):
        return int(value)
    dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


class Config:
    """解析后的配置，支持 'a.b.c' 取值。"""

    def __init__(self, data: dict[str, Any], path: Path | None = None, data_dir: str | Path | None = None):
        self.data = data
        self.path = path
        self._data_dir = Path(data_dir) if data_dir else None

    def get(self, dotted: str, default: Any = None) -> Any:
        cur: Any = self.data
        for part in dotted.split("."):
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                return default
        return cur

    def ts(self, dotted: str) -> int:
        return iso_unix(self.get(dotted))

    def env(self, key: str) -> str | None:
        val = os.environ.get(key)
        return val if val else None

    @property
    def data_dir(self) -> Path:
        """数据目录：--data-dir > PM_DATA_DIR > 当前目录下的 data/。"""
        if self._data_dir is not None:
            return self._data_dir
        env = os.environ.get("PM_DATA_DIR")
        return Path(env) if env else Path.cwd() / "data"

    def with_data_dir(self, data_dir: str | Path | None) -> "Config":
        return Config(self.data, self.path, data_dir) if data_dir else self

    def with_overrides(self, overrides: dict[str, Any]) -> "Config":
        data = copy.deepcopy(self.data)
        for dotted, value in overrides.items():
            cur = data
            parts = dotted.split(".")
            for p in parts[:-1]:
                cur = cur.setdefault(p, {})
            cur[parts[-1]] = value
        return Config(data, self.path, self._data_dir)

    def rpc_urls(self) -> list[str]:
        urls = list(self.get("chain.rpc_urls", []) or [])
        own = self.env("POLYGON_RPC_URL")
        return ([own] if own else []) + [u for u in urls if u != own]

    def history_call_urls(self) -> list[str]:
        urls = list(self.get("chain.history_call_urls", []) or [])
        own = self.env("POLYGON_RPC_URL")
        return ([own] if own else []) + [u for u in urls if u != own]

    def contract(self, name: str) -> str:
        return str(self.get(f"chain.contracts.{name}", "")).lower()


def load_config(path: str | Path | None = None, env_file: str | Path | None = None,
                data_dir: str | Path | None = None) -> Config:
    """默认配置 +（可选）用户文件。环境变量 PM_DATA_CONFIG 也可以指定用户文件。"""
    if load_dotenv is not None:
        env_path = Path(env_file) if env_file else Path.cwd() / ".env"
        if env_path.is_file():
            load_dotenv(env_path, override=False)
    data = yaml.safe_load(default_text("config.yaml")) or {}
    user = path or os.environ.get("PM_DATA_CONFIG")
    cfg_path = None
    if user:
        cfg_path = Path(user)
        with open(cfg_path, "r", encoding="utf-8") as fh:
            data = _merge(data, yaml.safe_load(fh) or {})
    return Config(data, cfg_path.resolve() if cfg_path else None, data_dir)

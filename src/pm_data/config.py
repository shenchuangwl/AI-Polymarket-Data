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


def unreadable(exc: Exception) -> str:
    """读不出用户给的文件时，给用户看的原因。"""
    known = {FileNotFoundError: "没有这个文件", IsADirectoryError: "这是一个目录，不是文件", PermissionError: "没有读取权限",
             UnicodeDecodeError: "不是 UTF-8 编码的文本"}
    return known.get(type(exc)) or getattr(exc, "strerror", None) or type(exc).__name__


class ConfigError(ValueError):
    """配置里的值写错了。"""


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
        self.unknown: list[str] = []              # 用户文件里不认识的键（完整路径）：写错了的话，等于没有写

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


# 这几张表的键由使用者自己起名（地址、费率名、合约名），多出来的不是写错；screen.presets 里可以加自己的预设，预设里的键照样查
OPEN_TABLES = {"chain.recover.reward_senders", "chain.contracts", "fees.rate_terms", "fees.reference_terms", "screen.presets"}


# 这几张列表里每一项能写的键（默认配置里不一定都写出来）
LIST_KEYS = {"chain.logs_scan.nodes": {"url", "env", "max_span"},
             "chain.api_gaps": {"name", "start", "end", "from_block", "to_block", "exchange", "topic"},
             "schedule.jobs": {"name", "every_minutes", "at", "command"}}


def unknown_keys(mine: dict, base: dict, path: str = "") -> list[str]:
    """用户文件里、默认配置没有的键，写出完整路径；列表里的写成 名字[第几项].键。"""
    out = []
    if path == "screen.presets":                          # 各个预设能写的键一样，默认配置里没有都写出来
        base = dict.fromkeys(mine, {k: v for p in base.values() for k, v in p.items()})
    for k, v in mine.items():
        here = f"{path}.{k}" if path else str(k)
        if k not in base:
            out += [here] if path not in OPEN_TABLES else []
        elif isinstance(v, dict) and isinstance(base[k], dict):
            out += unknown_keys(v, base[k], here)
        elif here in LIST_KEYS and isinstance(v, list):
            out += [f"{here}[{i}].{x}" for i, it in enumerate(v, 1) if isinstance(it, dict) for x in it if x not in LIST_KEYS[here]]
    return out


def load_config(path: str | Path | None = None, env_file: str | Path | None = None,
                data_dir: str | Path | None = None) -> Config:
    """默认配置 +（可选）用户文件。环境变量 PM_DATA_CONFIG 也可以指定用户文件。"""
    if load_dotenv is not None:
        env_path = Path(env_file) if env_file else Path.cwd() / ".env"
        if env_path.is_file():
            load_dotenv(env_path, override=False)
    data = yaml.safe_load(default_text("config.yaml")) or {}
    user = path or os.environ.get("PM_DATA_CONFIG")
    cfg_path, unknown = None, []
    if user:
        cfg_path = Path(user)
        try:
            mine = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
        except (OSError, UnicodeDecodeError) as exc:
            raise ConfigError(f"读不出配置文件 {user}：{unreadable(exc)}") from exc
        except yaml.YAMLError as exc:
            where = getattr(exc, "problem_mark", None)
            raise ConfigError(f"配置文件 {user} 不是正确的 YAML" + (f"（第 {where.line + 1} 行附近）" if where else "")) from exc
        if not isinstance(mine, dict):
            raise ConfigError(f"配置文件 {user} 的内容应当是“键: 值”，只写要改的键（可以参考 config/config.example.yaml）")
        unknown = sorted(unknown_keys(mine, data))
        data = _merge(data, mine)
    cfg = Config(data, cfg_path.resolve() if cfg_path else None, data_dir)
    cfg.unknown = unknown
    digits = cfg.get("fees.fee_decimals")                  # 写错会让每一笔旧合约卖出的手续费都算错，而且不报错
    if not (isinstance(digits, list) and len(digits) == 2 and all(type(n) is int and 0 <= n <= 6 for n in digits)
            and digits[0] <= digits[1]):
        raise ConfigError(f"配置 fees.fee_decimals 要写两个 0 到 6 的整数，依次是 fees.fee_decimals_change 之前、之后手续费保留的小数"
                          f"位数，后一个不小于前一个，例如 [4, 5]（现在是 {digits!r}）")
    return cfg

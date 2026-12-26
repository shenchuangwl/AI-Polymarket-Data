"""Structured logging: JSON lines to a file + concise console output."""

from __future__ import annotations

import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import parse_qsl, quote, unquote, urlsplit

_CONFIGURED = False

# Env vars whose values must never reach logs, raw archives, fetch_log rows or error messages.
# POLYGON_RPC_URL often embeds a provider key in its path or query string.
SECRET_ENV_KEYS = ("POLYGON_RPC_URL", "ETHERSCAN_API_KEY", "POLYGONSCAN_API_KEY", "HTTP_PROXY", "HTTPS_PROXY",
                   "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")
# 运行中登记的变量名：扫描节点的地址可以来自任意名字的环境变量（配置 chain.logs_scan.nodes 的 env）
_REGISTERED_ENV_KEYS: set[str] = set()
# 查询串或文本里 "apikey=..." 一类的写法：不管值来自哪里，一律隐去
_KV_SECRET_RE = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?token|token|secret|password)=([^&\s\"']{6,})")


_SECRET_NAME_RE = re.compile(r"(?i)^(api[_-]?key|apikey|access[_-]?token|token|secret|password)$")
_QUERY_KEY_RE = re.compile(r"(?i)\b(api[_-]?key|apikey)=[^&\s\"']+")


def register_secret_env(name: str) -> None:
    """把一个环境变量登记进脱敏名单：从它读到的值不进日志、归档、请求记录和异常信息。"""
    _REGISTERED_ENV_KEYS.add(str(name))


@lru_cache(maxsize=64)
def _key_parts(value: str) -> tuple[str, ...]:
    """网址里像密钥的部分：路径里或查询串里 16 位以上、同时有字母和数字的一段。节点报错时常常只把这一段带回来。"""
    try:
        url = urlsplit(value)
    except ValueError:
        return ()
    if not url.scheme or not url.netloc:
        return ()
    parts = url.path.split("/") + [v for _, v in parse_qsl(url.query)]
    return tuple(p for p in parts if len(p) >= 16 and re.search(r"[A-Za-z]", p) and re.search(r"[0-9]", p))


def redact_env(text: str) -> str:
    """只把环境变量里的密钥值换掉，不碰内容里别的 key=value（用于保存响应原文）。"""
    for key in (*SECRET_ENV_KEYS, *sorted(_REGISTERED_ENV_KEYS)):
        secret = os.environ.get(key)
        for part in (secret, *_key_parts(secret)) if secret and len(secret) >= 6 else ():
            if part in text:
                text = text.replace(part, f"<redacted:{key.upper()}>")
    return text


def redact(value):
    """Replace any configured secret env value inside `value` (str or other) with <redacted:NAME>."""
    if value is None:
        return value
    text = redact_env(value if isinstance(value, str) else str(value))
    text = _KV_SECRET_RE.sub(lambda m: f"{m.group(1)}=<redacted>", text)
    return text if isinstance(value, str) or text != str(value) else value


def hide_address(text: str, url: str) -> str:
    """把 text 里属于这个网址的部分换成 ***：路径的每一段、查询串的每个值、用户名和密码，连同转义过和还原后的写法。节点报错时常把密钥那一段
    带回来；写在配置文件里的地址不在脱敏名单里，密钥也可能只有字母，所以不看它像不像密钥。"""
    try:
        parts = urlsplit(url)
        pieces = [*parts.path.split("/"), *(v for _, v in parse_qsl(parts.query)), parts.username or "", parts.password or ""]
    except ValueError:
        return "***"
    forms = {f for p in pieces for f in (p, unquote(p), quote(p, safe=""), quote(unquote(p)), quote(unquote(p), safe="")) if len(f) >= 5}
    for form in sorted(forms, key=len, reverse=True):
        text = text.replace(form, "***")
    return text


def mask_url(url: str) -> str:
    """网址查询串里的 apikey=… 换成 apikey=***。"""
    return _QUERY_KEY_RE.sub(lambda m: f"{m.group(1)}=***", str(url))


def mask_params(params):
    """请求参数里名字像密钥的项，值换成 ***（写原始归档之前用）。"""
    if isinstance(params, dict):
        return {k: ("***" if _SECRET_NAME_RE.match(str(k)) else v) for k, v in params.items()}
    if isinstance(params, (list, tuple)) and all(isinstance(x, (list, tuple)) and len(x) == 2 for x in params):
        return [(k, "***" if _SECRET_NAME_RE.match(str(k)) else v) for k, v in params]
    return params


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts_utc": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        extra = getattr(record, "fields", None)
        if isinstance(extra, dict):
            payload.update(extra)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return redact(json.dumps(payload, default=str, ensure_ascii=False))


class ConsoleFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        base = f"{datetime.now(timezone.utc).strftime('%H:%M:%SZ')} {record.levelname[:4]} {record.name}: {record.getMessage()}"
        extra = getattr(record, "fields", None)
        if isinstance(extra, dict) and extra:
            base += " " + " ".join(f"{k}={v}" for k, v in extra.items())
        return redact(base)


# Set by pm_data.progress: clear the terminal status line before a console log line and redraw it after.
CONSOLE_HOOKS: dict = {"before": None, "after": None}


class _ConsoleHandler(logging.StreamHandler):
    def emit(self, record: logging.LogRecord) -> None:
        before, after = CONSOLE_HOOKS.get("before"), CONSOLE_HOOKS.get("after")
        if before:
            before()
        super().emit(record)
        if after:
            after()


def setup_logging(logs_dir: str | Path | None = None, level: str = "INFO", filename: str = "pm_data.jsonl") -> None:
    global _CONFIGURED
    root = logging.getLogger("pm_data")
    root.setLevel(level.upper())
    if _CONFIGURED:
        return
    console = _ConsoleHandler(sys.stderr)
    console.setFormatter(ConsoleFormatter())
    root.addHandler(console)
    if logs_dir:
        Path(logs_dir).mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(Path(logs_dir) / filename, encoding="utf-8")
        fh.setFormatter(JsonFormatter())
        root.addHandler(fh)
    root.propagate = False
    _CONFIGURED = True


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(f"pm_data.{name}" if not name.startswith("pm_data") else name)


def log_event(logger: logging.Logger, msg: str, level: int = logging.INFO, **fields) -> None:
    logger.log(level, msg, extra={"fields": fields})

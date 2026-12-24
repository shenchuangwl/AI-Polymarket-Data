"""定时执行：按配置的任务表启动 `python -m pm_data <命令>`，失败写日志，并可调用用户配置的告警命令。

任务写在配置的 schedule.jobs 里，每项：
  {name: "daily", every_minutes: 1440, command: ["run", "0x…", "--since", "7d"]}
  {name: "morning", at: "02:30", command: ["fetch", "0x…"]}          # 每天 UTC 02:30
同一个时段内再次执行不会重跑（状态记在数据目录的 schedule_state.json）。
告警命令（schedule.alert_command）在任务失败时被调用，参数依次是：任务名、退出码、日志文件路径。
"""

from __future__ import annotations

import json
import shlex
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

from pm_data.config import Config
from pm_data.log import get_logger, log_event, redact

log = get_logger("scheduler")


def last_slot(job: dict, now: datetime) -> datetime:
    """这个任务最近一个应当执行的时刻（UTC）。"""
    if job.get("at"):
        hh, mm = (int(x) for x in str(job["at"]).split(":"))
        slot = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        return slot if slot <= now else slot - timedelta(days=1)
    every = max(1, int(job.get("every_minutes", 60))) * 60
    return datetime.fromtimestamp((int(now.timestamp()) // every) * every, tz=timezone.utc)


def is_due(job: dict, state: dict, now: datetime) -> bool:
    return state.get(job["name"], {}).get("slot") != last_slot(job, now).isoformat()


class Scheduler:
    def __init__(self, cfg: Config, config_path: str | None = None, data_dir: str | None = None,
                 runner: Callable[[list[str], Path], int] | None = None):
        self.cfg, self.config_path, self.data_dir = cfg, config_path, data_dir
        self.root = cfg.data_dir
        self.state_path = self.root / str(cfg.get("schedule.state_file", "schedule_state.json"))
        self.logs = self.root / "logs" / "schedule"
        self.runner = runner or self._subprocess

    def load_state(self) -> dict:
        try:
            return json.loads(self.state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def save_state(self, state: dict) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2), encoding="utf-8")
        tmp.replace(self.state_path)

    def _subprocess(self, args: list[str], log_path: Path) -> int:
        cmd = [sys.executable, "-m", "pm_data"]
        if self.config_path:
            cmd += ["--config", str(self.config_path)]
        if self.data_dir:
            cmd += ["--data-dir", str(self.data_dir)]
        with open(log_path, "w", encoding="utf-8") as fh:
            fh.write(redact("$ " + " ".join(shlex.quote(c) for c in cmd + args)) + "\n")
            fh.flush()
            return subprocess.run(cmd + args, stdout=fh, stderr=subprocess.STDOUT, check=False).returncode

    def alert(self, name: str, code: int, log_path: Path) -> int | None:
        cmd = self.cfg.get("schedule.alert_command")
        if not cmd:
            return None
        argv = (shlex.split(cmd) if isinstance(cmd, str) else list(cmd)) + [name, str(code), str(log_path)]
        try:
            return subprocess.run(argv, check=False, timeout=60).returncode
        except (OSError, subprocess.SubprocessError) as exc:
            log_event(log, "alert command failed", job=name, err=str(exc))
            return -1

    def run_due(self, now: datetime | None = None) -> list[dict]:
        now = now or datetime.now(timezone.utc)
        jobs = self.cfg.get("schedule.jobs") or []
        state = self.load_state()
        self.logs.mkdir(parents=True, exist_ok=True)
        results = []
        for job in jobs:
            if not is_due(job, state, now):
                results.append({"job": job["name"], "status": "skipped", "reason": "这个时段已经执行过"})
                continue
            log_path = self.logs / f"{job['name']}-{now.strftime('%Y%m%dT%H%M%SZ')}.log"
            code = self.runner([str(x) for x in job.get("command") or []], log_path)
            alerted = None
            if code != 0:
                alerted = self.alert(job["name"], code, log_path)
            state[job["name"]] = {"slot": last_slot(job, now).isoformat(), "exit_code": code,
                                  "ran_at": now.isoformat(), "log": str(log_path)}
            self.save_state(state)
            log_event(log, "job finished", job=job["name"], exit_code=code, log=str(log_path))
            results.append({"job": job["name"], "status": "ok" if code == 0 else "failed", "exit_code": code,
                            "log": str(log_path), "alerted": alerted is not None})
        return results

    def loop(self, poll_seconds: float = 30.0) -> None:  # pragma: no cover - 长时间运行
        while True:
            self.run_due()
            time.sleep(poll_seconds)

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone


def banner(github: str | None = None) -> str:
    login = github or os.environ.get("GITHUB_LOGIN") or os.environ.get("GH_USER") or "unknown"
    now = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    return f"{login} {now}"


def sh(cmd, compose_dir: str = ".", check: bool = True,
       timeout: int | None = None, extra_env: dict | None = None,
       services: list[str] | None = None) -> str:
    env = {**os.environ, **(extra_env or {})}
    full = ["docker", "compose", *cmd, *(services or [])]
    out = subprocess.run(full, cwd=compose_dir, env=env, capture_output=True,
                         text=True, timeout=timeout)
    if check and out.returncode != 0:
        raise RuntimeError(f"{' '.join(full)} -> {out.returncode}\n{out.stderr}")
    return out.stdout + out.stderr


def kafka_tool(tool: str, *args: str, container: str = "kafka-1",
               bootstrap: str = "localhost:9092", compose_dir: str = ".") -> str:
    return sh(["exec", "-T", container, f"/opt/kafka/bin/{tool}",
               "--bootstrap-server", bootstrap, *args],
              compose_dir=compose_dir, check=False)


def psql(sql: str, user: str = "events", db: str = "events",
         compose_dir: str = ".") -> str:
    return sh(["exec", "-T", "postgres", "psql", "-U", user, "-d", db,
               "-t", "-A", "-F", "|", "-c", sql], compose_dir=compose_dir)


def ensure_log_entry(github: str) -> None:
    line = banner(github)
    print(line)
    try:
        with open("verify_report.log", "a", encoding="utf-8") as fh:
            fh.write(f"\n### {line}\n")
    except OSError:
        pass


def add_common_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--github", default=None, help="GitHub-логин для первой строки")
    p.add_argument("--compose-dir", default=os.environ.get("COMPOSE_DIR", "."))
    p.add_argument("--dsn", default=os.environ.get(
        "SINK_DSN", "postgresql://events:events@localhost:5432/events"))
"""Эксперимент 3: сравнение KEY_MODE=user_id и KEY_MODE=none.

Запуск:  python tools/exp_keymode.py --mode none
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

from common import add_common_args, ensure_log_entry, kafka_tool, psql, sh


def reset(compose_dir: str) -> None:
    sh(["stop", "producer-0", "producer-1", "producer-2", "consumer-0",
        "consumer-1", "consumer-2"], compose_dir=compose_dir, check=False)
    kafka_tool("kafka-consumer-groups.sh", "--delete", "--group",
               "events-processor", compose_dir=compose_dir)
    psql("TRUNCATE processed_events;", compose_dir=compose_dir)


def main() -> int:
    ap = argparse.ArgumentParser()
    add_common_args(ap)
    ap.add_argument("--mode", choices=["user_id", "none"], required=True)
    ap.add_argument("--wait", type=int, default=40)
    ap.add_argument("--drain", type=int, default=60)
    ap.add_argument("--rate", type=float, default=15)
    a = ap.parse_args()

    ensure_log_entry(a.github)
    print(f"\n== Эксперимент 3: KEY_MODE={a.mode} ==")

    reset(a.compose_dir)

    env = {**os.environ, "KEY_MODE": a.mode, "EVENTS_PER_SEC": str(a.rate)}
    subprocess.run(["docker", "compose", "up", "-d", "--force-recreate",
                    "producer-0", "producer-1", "producer-2"],
                   cwd=a.compose_dir, env=env, check=True,
                   capture_output=True, text=True)
    sh(["up", "-d", "consumer-0", "consumer-1", "consumer-2"],
       compose_dir=a.compose_dir)

    print(f"продюсеры перезапущены, ждём {a.wait} с")
    time.sleep(a.wait)

    deadline = time.time() + a.drain
    while time.time() < deadline:
        text = kafka_tool("kafka-consumer-groups.sh", "--describe",
                          "--group", "events-processor", compose_dir=a.compose_dir)
        lags = [int(p[5]) for p in (l.split() for l in text.splitlines())
                if len(p) >= 6 and p[0] == "events-processor" and p[5].isdigit()]
        if lags and sum(lags) == 0:
            break
        time.sleep(5)
    print(f"лаг: {sum(lags) if lags else 'нет данных'}")

    return subprocess.call([sys.executable, "tools/verify.py",
                            *(["--github", a.github] if a.github else [])],
                           cwd=a.compose_dir)


if __name__ == "__main__":
    raise SystemExit(main())
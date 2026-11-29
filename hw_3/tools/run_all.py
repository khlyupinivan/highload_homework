#!/usr/bin/env python3
"""Полный прогон: сброс -> baseline -> kill -> брокеры -> keymode.

Запуск:  python tools/run_all.py
         python tools/run_all.py --skip brokers keymode
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

from common import add_common_args, ensure_log_entry, sh

REPORT = Path(__file__).resolve().parent.parent / "report"

PRODUCERS = ["producer-0", "producer-1", "producer-2"]
CONSUMERS = ["consumer-0", "consumer-1", "consumer-2"]

# нагрузка для эксперимента 1: 45 событий/с против ~60 у консьюмеров
KILL_RATE = "30"
KILL_RUN = "60"
# штатная нагрузка для остальных проверок
BASE_RATE = "15"
BASE_RUN = "30"


def producers(compose_dir: str, rate: str, run_seconds: str) -> None:
    """Пересоздать продюсеры с нужной скоростью."""
    sh(["stop", *PRODUCERS], compose_dir=compose_dir, check=False)
    for pod in PRODUCERS:
        sh(["up", "-d", "--force-recreate"],
           compose_dir=compose_dir, check=False,
           extra_env={"EVENTS_PER_SEC": rate, "RUN_SECONDS": run_seconds,
                      "KEY_MODE": "user_id"},
           services=[pod])


def step(title: str, cmd: list[str], cwd: str, log: list[str]) -> int:
    print(f"\n{'=' * 60}\n### {title}\n{'=' * 60}")
    rc = subprocess.call(cmd, cwd=cwd)
    log.append(f"### {title} (код {rc})\n")
    return rc


def wait_producers(compose_dir: str, timeout: int = 200) -> None:
    """Ждёт, пока все продюсеры завершатся по RUN_SECONDS."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        out = sh(["ps", "-a", "--format", "{{.Service}} {{.State}}", *PRODUCERS],
                 compose_dir=compose_dir, check=False)
        states = [line.split(None, 1)[1] for line in out.splitlines()
                  if line.strip() and len(line.split(None, 1)) == 2]
        if len(states) == 3 and all(s.startswith("exited") for s in states):
            return
        time.sleep(5)
    print("[!] продюсеры не завершились за отведённое время")

def wait_kafka(compose_dir: str, timeout: int = 60) -> None:
    """Ждёт, пока kafka-init создаст топик events."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        out = sh(["exec", "-T", "kafka-1",
                  "/opt/kafka/bin/kafka-topics.sh",
                  "--bootstrap-server", "localhost:9092", "--list"],
                 compose_dir=compose_dir, check=False)
        if "events" in out:
            return
        time.sleep(3)
    print("[!] Kafka не поднялась за отведённое время")

def main() -> int:
    ap = argparse.ArgumentParser()
    add_common_args(ap)
    ap.add_argument("--skip", nargs="*", default=[],
                    choices=["kill", "brokers", "keymode"])
    ap.add_argument("--no-reset", action="store_true")
    a = ap.parse_args()
    py = sys.executable
    gh = ["--github", a.github] if a.github else []

    ensure_log_entry(a.github)
    REPORT.mkdir(exist_ok=True)

    if not a.no_reset:
        print(">>> чистый старт: down -v, поднимаем сервисы")
        sh(["down", "-v"], compose_dir=a.compose_dir, check=False, timeout=300)
        sh(["up", "-d", "postgres", "kafka-1", "kafka-2", "kafka-3", "kafka-init"],
           compose_dir=a.compose_dir, timeout=300)
        wait_kafka(a.compose_dir)
        sh(["up", "-d", *CONSUMERS], compose_dir=a.compose_dir)
        time.sleep(5)

    log: list[str] = []

    # 1. baseline на штатной нагрузке
    producers(a.compose_dir, BASE_RATE, BASE_RUN)
    wait_producers(a.compose_dir)
    step("baseline", [py, "tools/verify.py", *gh], a.compose_dir, log)

    # 2. kill -9: нагрузка выше, чем тянут два оставшихся консьюмера
    if "kill" not in a.skip:
        producers(a.compose_dir, KILL_RATE, KILL_RUN)
        step("эксперимент 1: kill -9",
             [py, "tools/exp_kill.py", "--min-lag", "150", "--wait", "15"],
             a.compose_dir, log)
        wait_producers(a.compose_dir, timeout=90)
        step("verify после kill", [py, "tools/verify.py", *gh], a.compose_dir, log)

    # 3. брокеры: продюсеры остановлены, чтобы не копить лаг
    if "brokers" not in a.skip:
        sh(["stop", *PRODUCERS], compose_dir=a.compose_dir, check=False)
        step("эксперимент 2: брокеры",
             [py, "tools/exp_brokers.py"], a.compose_dir, log)
        step("verify после брокеров", [py, "tools/verify.py", *gh], a.compose_dir, log)

    # 4. keymode на штатной нагрузке, свои продюсеры внутри
    if "keymode" not in a.skip:
        for mode in ("user_id", "none"):
            step(f"эксперимент 3: {mode}",
                 [py, "tools/exp_keymode.py", "--mode", mode], a.compose_dir, log)

    (REPORT / "run_all.log").write_text("".join(log), encoding="utf-8")
    print(f"\nлог: {REPORT / 'run_all.log'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
"""Эксперимент 2: остановка брокеров, лидеры, ISR, восстановление.

Запуск:  python tools/exp_brokers.py
"""
from __future__ import annotations

import argparse
import time

from common import add_common_args, ensure_log_entry, kafka_tool, sh

KEYS = ("NOT_ENOUGH", "TIMEOUT", "LEADER_", "UnknownTopic", "error")


def topic(compose_dir: str) -> str:
    return kafka_tool("kafka-topics.sh", "--describe", "--topic", "events",
                      compose_dir=compose_dir)


def snapshot(title: str, compose_dir: str) -> None:
    print(f"\n-- {title} --")
    print(topic(compose_dir).strip())
    tail = sh(["logs", "--tail", "15", "producer-0"],
              compose_dir=compose_dir, check=False)
    for line in tail.splitlines():
        if any(k in line for k in KEYS):
            print("producer:", line)


def main() -> int:
    ap = argparse.ArgumentParser()
    add_common_args(ap)
    ap.add_argument("--wait", type=int, default=15)
    a = ap.parse_args()

    ensure_log_entry(a.github)
    print("\n== Эксперимент 2: отказ брокеров ==")

    snapshot("до отказа", a.compose_dir)

    sh(["stop", "kafka-3"], compose_dir=a.compose_dir)
    time.sleep(a.wait)
    snapshot("после остановки kafka-3", a.compose_dir)

    sh(["stop", "kafka-2"], compose_dir=a.compose_dir)
    time.sleep(a.wait)
    snapshot("после остановки kafka-2", a.compose_dir)

    sh(["start", "kafka-2", "kafka-3"], compose_dir=a.compose_dir)
    time.sleep(a.wait + 10)
    snapshot("после восстановления", a.compose_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
"""Эксперимент 1: kill -9 одного консьюмера.

Запуск:  python tools/exp_kill.py --pod consumer-1
"""
from __future__ import annotations

import argparse
import re
import time

from common import add_common_args, ensure_log_entry, kafka_tool, sh

GROUP = "events-processor"
TOPIC = "events"


def describe(compose_dir: str) -> str:
    return kafka_tool("kafka-consumer-groups.sh", "--describe",
                      "--group", GROUP, compose_dir=compose_dir)


def parse_offsets(text: str) -> dict[int, tuple[int | None, int, int | None]]:
    rows = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 6 or parts[0] != GROUP or parts[1] != TOPIC:
            continue
        try:
            part = int(parts[2])
            cur = int(parts[3]) if parts[3].isdigit() else None
            end = int(parts[4]) if parts[4].isdigit() else 0
            lag = int(parts[5]) if parts[5].isdigit() else None
        except (ValueError, IndexError):
            continue
        rows[part] = (cur, end, lag)
    return rows


def total_lag(rows: dict[int, tuple[int | None, int, int | None]]) -> int:
    return sum(lag or 0 for _, _, lag in rows.values())


def wait_for_assign(compose_dir: str, timeout: int) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        text = describe(compose_dir)
        if "rebalancing" not in text.lower() and parse_offsets(text):
            return True
        time.sleep(3)
    return False


def main() -> int:
    ap = argparse.ArgumentParser()
    add_common_args(ap)
    ap.add_argument("--pod", default="consumer-1")
    ap.add_argument("--wait", type=int, default=40)
    ap.add_argument("--min-lag", type=int, default=0)
    a = ap.parse_args()

    survivors = [p for p in ("consumer-0", "consumer-1", "consumer-2") if p != a.pod]

    ensure_log_entry(a.github)
    print(f"\n== Эксперимент 1: kill -9 {a.pod} ==")

    if a.min_lag:
        deadline = time.time() + 60
        while time.time() < deadline:
            if total_lag(parse_offsets(describe(a.compose_dir))) >= a.min_lag:
                break
            time.sleep(5)
        else:
            print("[!] лаг не достиг порога, продолжаем")

    before_text = describe(a.compose_dir)
    before = parse_offsets(before_text)
    print("\n-- оффсеты ДО --")
    print(before_text.strip())
    print(f"суммарный лаг ДО: {total_lag(before)}")
    if total_lag(before) == 0:
        print("[!] лаг нулевой — эксперимент неинформативен")

    sh(["kill", "-s", "SIGKILL", a.pod], compose_dir=a.compose_dir, check=False)
    print(sh(["ps", "-a", a.pod], compose_dir=a.compose_dir, check=False).strip())

    started = time.time()
    ready = wait_for_assign(a.compose_dir, a.wait)
    print(f"ребаланс завершён: {'да' if ready else 'нет'} "
          f"({round(time.time() - started, 1)} с)")

    after_text = describe(a.compose_dir)
    after = parse_offsets(after_text)
    print("\n-- оффсеты ПОСЛЕ --")
    print(after_text.strip())
    print(f"суммарный лаг ПОСЛЕ: {total_lag(after)}")

    rollback = [(p, before[p][0], after[p][0]) for p in before
                if p in after and before[p][0] is not None
                and after[p][0] is not None and after[p][0] < before[p][0]]
    logs = sh(["logs", "--since", f"{a.wait*2 + 60}s", *survivors],
              compose_dir=a.compose_dir, check=False)
    assigns = len(re.findall(r"assign:", logs))
    revokes = len(re.findall(r"revoke:", logs))
    dups = len(re.findall(r"дубль пропущен", logs))

    print(f"\nоткат оффсета назад: {len(rollback)}")
    for part, b, af in rollback:
        print(f"  партиция {part}: было {b}, стало {af}")
    print(f"assign: {assigns}  revoke: {revokes}  дубль: {dups}")

    print(f"\n>>> возвращаем {a.pod}")
    sh(["up", "-d", a.pod], compose_dir=a.compose_dir, check=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
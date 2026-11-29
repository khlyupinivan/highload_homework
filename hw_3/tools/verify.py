#!/usr/bin/env python3
"""verify.py — проверка целостности обработки событий в sink и DLT.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone

import psycopg

# ----------------------------------------------------------------------------
DSN = os.environ.get(
    "SINK_DSN",
    "postgresql://events:events@localhost:5432/events",  # поправьте пароль
)
KAFKA_CONTAINER = os.environ.get("KAFKA_CONTAINER", "kafka-1")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
DLT_TOPIC = os.environ.get("DLT_TOPIC", "events.dlt")
COMPOSE_DIR = os.environ.get("COMPOSE_DIR", ".")
GITHUB_LOGIN = os.environ.get("GITHUB_LOGIN", "<ваш-github-логин>")
# ----------------------------------------------------------------------------

def read_dlt() -> list[dict]:
    group = f"verify-{uuid.uuid4()}"
    cmd = [
        "docker", "compose", "exec", "-T", "-e", "KAFKA_OPTS=", KAFKA_CONTAINER,
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server", BOOTSTRAP,
        "--topic", DLT_TOPIC,
        "--group", group,
        "--from-beginning",
        "--timeout-ms", "5000",
        "--property", "print.headers=true",
        "--property", "print.key=true",
        "--property", "key.separator=\t",
    ]

    try:
        out = subprocess.run(
            cmd, cwd=COMPOSE_DIR, capture_output=True, text=True, timeout=45
        )
        stdout = out.stdout
    except subprocess.TimeoutExpired as exc:
        stdout = (exc.stdout or b"")
        stdout = stdout.decode("utf-8", "replace") if isinstance(stdout, bytes) else stdout
    
    HEADERS_MARK = "headers:["

    records: list[dict] = []
    for line in stdout.splitlines():
        line = line.rstrip("\r")
        if not line or line.startswith("Processed a total"):
            continue

        payload_pos = line.rfind('{"event_id"')
        if payload_pos < 0:
            continue
        head = line[:payload_pos].rstrip()
        try:
            payload = json.loads(line[payload_pos:])
        except json.JSONDecodeError:
            continue

        headers: dict[str, str] = {}
        idx = head.find(HEADERS_MARK)
        if idx >= 0:
            block = head[idx + len(HEADERS_MARK):].rstrip()
            if block.endswith("]"):
                block = block[:-1]
            for item in block.split(","):
                if ":" in item:
                    k, v = item.split(":", 1)
                    headers[k.strip().strip('"')] = v.strip().strip('"')

        records.append({
            "event_id": payload.get("event_id"),
            "user_id": payload.get("user_id"),
            "seq": payload.get("seq"),
            "error": headers.get("error"),
            "topic": headers.get("original_topic"),
            "partition": headers.get("original_partition"),
            "offset": headers.get("original_offset"),
        })
    return records

def main() -> int:
    started = datetime.now(timezone.utc).astimezone()
    print(f"{GITHUB_LOGIN} {started.strftime('%Y-%m-%d %H:%M:%S %Z')}")

    with psycopg.connect(DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT user_id, seq, event_id, processed_at, kafka_partition, "
                "kafka_offset FROM processed_events"
            )
            sink_rows = cur.fetchall()

    dlt = read_dlt()
    dlt_keys = {(r["user_id"], r["seq"]) for r in dlt
                if r["user_id"] is not None and r["seq"] is not None}
    
    # 1. пропуски seq
    by_user: dict[str, list[int]] = defaultdict(list)
    for user_id, seq, *_ in sink_rows:
        by_user[str(user_id)].append(int(seq))

    total_missing = 0
    total_poison = 0
    per_user_report: list[tuple[str, int, int, list[int]]] = []
    for user_id, seqs in sorted(by_user.items()):
        present = set(seqs)
        lo, hi = min(present), max(present)
        holes = [s for s in range(lo, hi + 1) if s not in present]
        poison_holes = [s for s in holes if (user_id, s) in dlt_keys]
        unexplained = [s for s in holes if (user_id, s) not in dlt_keys]
        total_missing += len(unexplained)
        total_poison += len(poison_holes)
        per_user_report.append((user_id, len(present), len(poison_holes), unexplained))

    # 2. дубли
    seen: Counter[str] = Counter()
    for _, _, event_id, *_ in sink_rows:
        seen[str(event_id)] += 1
    dup_in_sink = sum(c - 1 for c in seen.values() if c > 1)

    # 3. нарушения порядка
    order_violations = 0
    violations_sample: list[tuple] = []
    by_user_ordered = defaultdict(list)
    for user_id, seq, event_id, processed_at, partition, offset in sink_rows:
        by_user_ordered[str(user_id)].append((processed_at, int(seq), offset))
    for user_id, items in by_user_ordered.items():
        items.sort(key=lambda t: t[0])          # хронология записи
        max_seq = -1
        for ts, seq, offset in items:
            if seq < max_seq:
                order_violations += 1
                if len(violations_sample) < 12:
                    violations_sample.append((user_id, seq, max_seq, offset, ts))
            max_seq = max(max_seq, seq)

    # вывод
    print(f"\n== Sink ==")
    print(f"строк в processed_events : {len(sink_rows)}")
    print(f"уникальных event_id      : {len(seen)}")
    print(f"пользователей в sink     : {len(by_user)}")

    print(f"\n== events.dlt ==")
    print(f"сообщений в DLT          : {len(dlt)}")
    reasons = Counter(r["error"] for r in dlt)
    for reason, cnt in reasons.most_common():
        print(f"  {reason}: {cnt}")

    print(f"\n== 1. Пропуски seq ==")
    bad = [r for r in per_user_report if r[3]]
    print(f"объяснено DLT (ядовитые) : {total_poison}")
    print(f"НЕобъяснённых пропусков  : {total_missing}")
    for user_id, present, poison, unexplained in bad[:20]:
        print(f"  user={user_id} есть={present} poison={poison} дыры={unexplained[:10]}")

    print(f"\n== 2. Дубли ==")
    print(f"повторов отброшено дедупликацией (в sink) : {dup_in_sink}")
    print(f"уникальных событий, встречавшихся >1 раза  : "
          f"{sum(1 for c in seen.values() if c > 1)}")

    print(f"\n== 3. Нарушения порядка ==")
    print(f"нарушений (меньший seq записан позже) : {order_violations}")
    for user_id, seq, max_seq, offset, ts in violations_sample:
        print(f"  user={user_id} seq={seq} после seq={max_seq} "
              f"(offset={offset}, {ts:%H:%M:%S.%f})")

    ok = total_missing == 0 and dup_in_sink == 0
    print(f"\nИТОГ: {'OK' if ok else 'ЕСТЬ ПРОБЛЕМЫ'}")
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
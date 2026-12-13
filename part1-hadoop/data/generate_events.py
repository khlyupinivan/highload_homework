#!/usr/bin/env python3
"""Генератор событий для части 1.

Пишет CSV с полями: event_id, user_id, type, produced_at, amount.

Что важно для задания:
  * размер файла настраивается (по умолчанию 200 МБ) — чтобы HDFS разбил его на блоки;
  * типы событий идут с разными весами, у view/click amount = 0;
  * часть строк намеренно битая — на этапе 3 они попадут в Counter.

Генератор детерминированный: одинаковые --seed и --rows дают одинаковый файл.
Скрипт совместим с python3.6 (в образе Hadoop стоит именно он).
"""

import argparse
import hashlib
import os
import random
import sys
import time
from datetime import datetime, timedelta

# (тип события, вес) — веса в процентах, в сумме 100
TYPES = [
    ("view", 58),
    ("click", 25),
    ("add_to_cart", 8),
    ("purchase", 7),
    ("refund", 2),
]
TYPE_NAMES = [name for name, _ in TYPES]

START = datetime(2026, 9, 1, 0, 0, 0)
SPAN_SECONDS = 90 * 24 * 3600  # три месяца


def pick_type(u):
    """u — число в [0, 100)."""
    edge = 0
    for name, weight in TYPES:
        edge += weight
        if u < edge:
            return name
    return TYPES[-1][0]


def make_good_row(i, rnd):
    event_id = "e%010d" % i
    user_id = rnd.randint(1, 100000)
    etype = pick_type(rnd.random() * 100.0)
    produced_at = START + timedelta(seconds=rnd.randrange(SPAN_SECONDS))
    ts = produced_at.strftime("%Y-%m-%dT%H:%M:%SZ")

    if etype in ("view", "click"):
        amount = 0.0
    else:
        # логнормальное распределение: медиана ~240, редкие крупные суммы
        amount = round(2.718281828 ** rnd.gauss(5.5, 1.0), 2)

    return "%s,%d,%s,%s,%.2f" % (event_id, user_id, etype, ts, amount)


def make_bad_row(i, rnd):
    """Три вида битых строк — по одному на типичную ошибку парсинга."""
    event_id = "e%010d" % i
    user_id = rnd.randint(1, 100000)
    ts = (START + timedelta(seconds=rnd.randrange(SPAN_SECONDS))).strftime("%Y-%m-%dT%H:%M:%SZ")
    kind = rnd.randrange(3)
    if kind == 0:
        # пустой amount
        return "%s,%d,%s,%s," % (event_id, user_id, pick_type(rnd.random() * 100.0), ts)
    if kind == 1:
        # неизвестный тип события
        return "%s,%d,%s,%s,%.2f" % (event_id, user_id, "unknown_event", ts, 5.00)
    # обрезанная строка
    return "%s,%d,purchase" % (event_id, user_id)


def main():
    parser = argparse.ArgumentParser(description="Генератор событий для части 1")
    parser.add_argument("--out", default="/tmp/events.csv", help="куда писать CSV")
    parser.add_argument("--target-mb", type=float, default=200.0,
                        help="целевой размер файла в МБ (пока не достигнут — генерируем строки)")
    parser.add_argument("--rows", type=int, default=0,
                        help="если > 0 — сделать ровно столько строк (для проверок)")
    parser.add_argument("--seed", type=int, default=42, help="зерно генератора")
    parser.add_argument("--bad-rate", type=float, default=0.002,
                        help="доля намеренно битых строк: 0.002 = 0.2 процента")
    args = parser.parse_args()

    target_bytes = None if args.rows > 0 else int(args.target_mb * 1024 * 1024)

    rnd = random.Random(args.seed)
    started = time.time()

    digest = hashlib.sha256()
    rows = 0
    written = 0
    buffer = []
    chunk_size = 10000

    with open(args.out, "wb") as fh:
        while True:
            if target_bytes is None:
                if rows >= args.rows:
                    break
            elif written >= target_bytes:
                break

            if rnd.random() < args.bad_rate:
                line = make_bad_row(rows, rnd)
            else:
                line = make_good_row(rows, rnd)

            raw = (line + "\n").encode("utf-8")
            buffer.append(raw)
            written += len(raw)
            rows += 1

            if len(buffer) >= chunk_size:
                chunk = b"".join(buffer)
                fh.write(chunk)
                digest.update(chunk)
                buffer = []

            if target_bytes is not None and rows % 500000 == 0:
                # Пишем по-английски: в контейнере stdout/stderr может быть ASCII,
                # и русский текст роняет печать (UnicodeEncodeError).
                sys.stderr.write("[generate] %d rows, %.1f MB\n" % (rows, written / 1048576.0))
                sys.stderr.flush()

        if buffer:
            chunk = b"".join(buffer)
            fh.write(chunk)
            digest.update(chunk)

    size = os.path.getsize(args.out)
    elapsed = time.time() - started
    print("[generate] done: %d rows, %.1f MB, %.1f s, sha256=%s"
          % (rows, size / 1048576.0, elapsed, digest.hexdigest()))


if __name__ == "__main__":
    main()

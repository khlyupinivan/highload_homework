#!/usr/bin/env python3
"""Mapper для Hadoop Streaming.

Читает строки CSV: event_id,user_id,type,produced_at,amount.
Хорошая строка превращается в "type\t1\tamount" (count=1 — чтобы reducer
работал одинаково и с combiner, и без него).
Битая строка не роняет задачу: пишем в счётчик EventStats/MALFORMED_LINES
и идём дальше.
"""

import io
import sys

TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}
BAD_LINE_COUNTER = "reporter:counter:EventStats,MALFORMED_LINES,1\n"


def main():
    if hasattr(sys.stdin, "buffer"):
        sys.stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace")

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue

        parts = line.split(",")
        if len(parts) != 5:
            sys.stderr.write(BAD_LINE_COUNTER)
            continue

        event_id, user_id, event_type, produced_at, amount = parts

        if event_type not in TYPES:
            sys.stderr.write(BAD_LINE_COUNTER)
            continue

        try:
            value = float(amount)
        except ValueError:
            sys.stderr.write(BAD_LINE_COUNTER)
            continue

        # produced_at должен быть в формате 2026-09-01T00:00:00Z
        if len(produced_at) != 20 or not produced_at.endswith("Z"):
            sys.stderr.write(BAD_LINE_COUNTER)
            continue

        print("%s\t1\t%.2f" % (event_type, value))


if __name__ == "__main__":
    main()

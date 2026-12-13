#!/usr/bin/env python3
"""Combiner для Hadoop Streaming.

Получает строки "type\tcount\tamount" от mapper (или уже от другого combiner)
и складывает их в "type\tcount\tamount". Логика ровно та же, что у reducer.py:
количество и сумма — ассоциативные операции, поэтому предварительное
сворачивание на стороне map не меняет итог, но резко уменьшает объём данных,
которые едут через shuffle.
"""

import io
import sys


def main():
    if hasattr(sys.stdin, "buffer"):
        sys.stdin = io.TextIOWrapper(sys.stdin.buffer, encoding="utf-8", errors="replace")

    current = None
    count = 0
    total = 0.0

    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        try:
            event_type, part_count, part_amount = line.split("\t")
            part_count = int(part_count)
            part_amount = float(part_amount)
        except ValueError:
            continue

        if event_type != current:
            if current is not None:
                print("%s\t%d\t%.2f" % (current, count, total))
            current = event_type
            count = 0
            total = 0.0

        count += part_count
        total += part_amount

    if current is not None:
        print("%s\t%d\t%.2f" % (current, count, total))


if __name__ == "__main__":
    main()

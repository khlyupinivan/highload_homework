#!/usr/bin/env python3
"""Проверяет выборку строк из сгенерированного CSV.

Печатает результат в виде key=value, чтобы bash-гейт мог их разобрать:
    sampled=5000
    bad=3
    types=5
    zero_violations=0
    min_ts=2026-09-01T00:00:41Z
    max_ts=2026-11-30T23:57:12Z
"""

import sys
from datetime import datetime

TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}


def main():
    path = sys.argv[1]
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else 5000

    sampled = 0
    bad = 0
    zero_violations = 0
    types = set()
    min_ts = None
    max_ts = None

    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            if sampled >= limit:
                break
            sampled += 1
            parts = line.rstrip("\n").split(",")
            if len(parts) != 5:
                bad += 1
                continue

            event_id, user_id, etype, ts, amount = parts
            try:
                if not event_id.startswith("e") or len(event_id) != 11:
                    raise ValueError("event_id")
                int(user_id)
                if etype not in TYPES:
                    raise ValueError("type")
                datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")
                value = float(amount)
            except (ValueError, TypeError):
                bad += 1
                continue

            types.add(etype)
            if etype in ("view", "click") and abs(value) > 1e-9:
                zero_violations += 1
            if min_ts is None or ts < min_ts:
                min_ts = ts
            if max_ts is None or ts > max_ts:
                max_ts = ts

    print("sampled=%d" % sampled)
    print("bad=%d" % bad)
    print("types=%d" % len(types))
    print("zero_violations=%d" % zero_violations)
    print("min_ts=%s" % (min_ts or ""))
    print("max_ts=%s" % (max_ts or ""))


if __name__ == "__main__":
    main()

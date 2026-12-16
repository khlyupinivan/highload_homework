#!/usr/bin/env bash
# Выполняет три аналитических запроса под analyst_ro, печатает результаты.

set -euo pipefail

HOST=clickhouse
USER=analyst_ro
PASS="${CH_ANALYST_PASSWORD:-analyst_ro_2026}"
DIR=/work/part2-clickhouse/queries
OUT=/work/docs/experiments/queries

mkdir -p "$OUT"
: > "$OUT/timings.txt"

client() { clickhouse-client --host "$HOST" --user "$USER" --password "$PASS" "$@"; }

run_query() {
  local file="$1"
  local name start end ms result
  name="$(basename "$file" .sql)"

  start=$(date +%s%N)
  result="$(client --format PrettyCompact < "$file")"
  end=$(date +%s%N)
  ms=$(( (end - start) / 1000000 ))

  printf '%s\n' "$result" > "$OUT/$name.pretty.txt"
  printf '%-28s %6d ms\n' "$name" "$ms" | tee -a "$OUT/timings.txt"

  echo
  echo "== $name (${ms} ms) =="
  printf '%s\n' "$result"
  echo
}

for f in "$DIR"/q1_*.sql "$DIR"/q2_*.sql "$DIR"/q3_*.sql; do
  run_query "$f"
done

echo "[queries] результаты сохранены в $OUT"

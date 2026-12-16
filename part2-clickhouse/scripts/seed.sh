#!/usr/bin/env bash
# Одноразовый сервис clickhouse-seed: заливает 10 000 000 строк в analytics.events.
# Если строк уже достаточно, ничего не делает.

set -euo pipefail

HOST=clickhouse
PASS="${CH_DEFAULT_PASSWORD:-change-me-please}"
SQL=/work/part2-clickhouse/seed/03_seed.sql
TARGET=10000000

client() { clickhouse-client --host "$HOST" --user default --password "$PASS" "$@"; }

if [ ! -f "$SQL" ]; then
  echo "[seed] ОШИБКА: нет $SQL" >&2
  exit 1
fi

current="$(client -q "SELECT count() FROM analytics.events")"
echo "[seed] строк в таблице до заливки: $current"

if [ "$current" -ge "$TARGET" ]; then
  echo "[seed] уже $current строк - сид не нужен"
  exit 0
fi

if [ "$current" -gt 0 ]; then
  echo "[seed] в таблице $current < $TARGET строк - очищаю таблицу и заливаю заново"
  client -q "TRUNCATE TABLE analytics.events"
fi

start=$(date +%s)
echo "[seed] заливаю $TARGET строк..."
client --multiquery < "$SQL"
elapsed=$(( $(date +%s) - start ))

after="$(client -q "SELECT count() FROM analytics.events")"
echo "[seed] готово: $after строк за ${elapsed} с"

if [ "$after" -lt "$TARGET" ]; then
  echo "[seed] ОШИБКА: строк меньше, чем нужно ($after < $TARGET)" >&2
  exit 1
fi

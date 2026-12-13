#!/usr/bin/env bash
# Init-сервис части 1.
#  * создаёт каталоги в HDFS;
#  * если файла событий ещё нет - генерирует его и загружает в HDFS;
#  * считает статистику (байты, строки, sha256) и кладёт её в docs/experiments/ingest.json.
# Запускается один раз при `docker compose up` и завершается с кодом 0.
set -euo pipefail

HDFS_PATH=/data/input/events.csv
LOCAL=/tmp/events.csv
TARGET_MB="${EVENTS_TARGET_MB:-200}"
BAD_RATE="${EVENTS_BAD_RATE:-0.002}"
STATS=/work/docs/experiments/ingest.json

echo "[init] ждём, пока NameNode начнёт отвечать..."
for _ in $(seq 1 60); do
  if hdfs dfsadmin -safemode get > /dev/null 2>&1; then
    break
  fi
  sleep 2
done

# Если NameNode ещё в safemode — просто ждём выхода.
hdfs dfsadmin -safemode wait || true

for dir in /data /data/input /data/output /tmp; do
  hdfs dfs -mkdir -p "$dir"
  hdfs dfs -chmod 777 "$dir"
done

if hdfs dfs -test -e "$HDFS_PATH"; then
  echo "[init] $HDFS_PATH уже лежит в HDFS — генерировать не нужно"
else
  # Понятная ошибка вместо "can't open file", если файл не попал в репозиторий.
  if [ ! -f /work/part1-hadoop/data/generate_events.py ]; then
    echo "[init] ОШИБКА: нет /work/part1-hadoop/data/generate_events.py" >&2
    echo "[init] проверьте, что файл закоммичен (git ls-files part1-hadoop/data)" >&2
    exit 1
  fi

  echo "[init] генерирую события (~${TARGET_MB} МБ, битых строк: ${BAD_RATE})..."
  python3 /work/part1-hadoop/data/generate_events.py \
    --out "$LOCAL" \
    --target-mb "$TARGET_MB" \
    --bad-rate "$BAD_RATE" \
    --seed 42

  echo "[init] загружаю файл в HDFS..."
  hdfs dfs -put -f "$LOCAL" "$HDFS_PATH"
fi

# Если файла нет локально - скачиваем, чтобы посчитать статистику.
if [ ! -f "$LOCAL" ]; then
  echo "[init] скачиваю файл из HDFS, чтобы посчитать статистику..."
  hdfs dfs -get -f "$HDFS_PATH" "$LOCAL"
fi

bytes=$(wc -c < "$LOCAL")
rows=$(wc -l < "$LOCAL")
sha=$(sha256sum "$LOCAL" | awk '{print $1}')

mkdir -p "$(dirname "$STATS")"
cat > "$STATS" <<EOF
{
  "path": "$HDFS_PATH",
  "bytes": $bytes,
  "rows": $rows,
  "sha256": "$sha",
  "target_mb": $TARGET_MB,
  "bad_rate": $BAD_RATE
}
EOF

rm -f "$LOCAL"

echo "[init] $HDFS_PATH: $bytes байт, $rows строк, sha256=$sha"
hdfs dfs -ls -h /data/input
echo "[init] done"

#!/usr/bin/env bash
# Init-сервис: создаёт в HDFS каталоги, которые понадобятся дальше.
# Запускается при `docker compose up` и завершается с кодом 0.
set -euo pipefail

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

echo "[init] каталоги в HDFS готовы:"
hdfs dfs -ls /
echo "[init] done"

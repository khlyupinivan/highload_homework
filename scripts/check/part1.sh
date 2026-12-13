#!/usr/bin/env bash
# Кластер HDFS поднялся и настроен так, как требует задание.
set -uo pipefail

fail=0
ok()  { echo "  OK   $*"; }
bad() { echo "  FAIL $*"; fail=1; }

echo "== 1. NameNode отвечает =="
if hdfs dfsadmin -safemode get > /dev/null 2>&1; then
  ok "RPC NameNode доступен"
else
  bad "NameNode не отвечает"
fi

web_ok=0
for _ in $(seq 1 15); do
  if python3 -c "import urllib.request; urllib.request.urlopen('http://namenode:9870/', timeout=5).read(200)" 2>/dev/null; then
    web_ok=1
    break
  fi
  sleep 2
done
if [ "$web_ok" = "1" ]; then
  ok "веб-интерфейс http://namenode:9870 отвечает"
else
  bad "веб-интерфейс http://namenode:9870 недоступен"
fi

echo "== 2. DataNode-ы =="
# После `up` DataNode-ам нужно несколько секунд, чтобы отметиться. Ждём до 60 с.
report=""
live=""
for _ in $(seq 1 30); do
  report="$(hdfs dfsadmin -report 2>/dev/null || true)"
  live="$(printf '%s\n' "$report" | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' | head -n1)"
  if [ "${live:-0}" = "3" ]; then
    break
  fi
  sleep 2
done

if [ "${live:-0}" = "3" ]; then
  ok "живых DataNode: 3"
else
  bad "живых DataNode: ${live:-неизвестно}, ожидалось 3"
fi

hosts="$(printf '%s\n' "$report" | sed -n 's/^Hostname: //p' | sort -u | tr '\n' ' ')"
host_count="$(printf '%s\n' "$report" | sed -n 's/^Hostname: //p' | sort -u | wc -l | tr -d ' ')"
if [ "$host_count" = "3" ]; then
  ok "зарегистрированы узлы: $hosts"
else
  bad "зарегистрировано уникальных DataNode: $host_count, ожидалось 3 (${hosts:-пусто})"
fi

echo "== 3. Настройки из задания =="
defaultfs="$(hdfs getconf -confKey fs.defaultFS 2>/dev/null || echo '?')"
if [ "$defaultfs" = "hdfs://namenode:9000" ]; then
  ok "fs.defaultFS = hdfs://namenode:9000"
else
  bad "fs.defaultFS = $defaultfs, ожидалось hdfs://namenode:9000 (конфиг не применился?)"
fi

replication="$(hdfs getconf -confKey dfs.replication 2>/dev/null || echo '?')"
if [ "$replication" = "3" ]; then
  ok "dfs.replication = 3"
else
  bad "dfs.replication = $replication, ожидалось 3"
fi

blocksize="$(hdfs getconf -confKey dfs.blocksize 2>/dev/null || echo '?')"
if [ "$blocksize" = "16777216" ]; then
  ok "dfs.blocksize = 16 МБ (16777216 байт)"
else
  bad "dfs.blocksize = $blocksize, ожидалось 16777216"
fi

echo "== 4. Каталоги, созданные init-сервисом =="
# Даём init-сервису немного времени, если проверку запустили сразу после up.
for _ in $(seq 1 15); do
  if hdfs dfs -test -d /data/input; then
    break
  fi
  sleep 2
done

for dir in /data/input /data/output /tmp; do
  if hdfs dfs -test -d "$dir"; then
    ok "каталог $dir существует"
  else
    bad "каталога $dir нет (init-сервис не отработал?)"
  fi
done

echo "== 5. Гигиена репозитория =="
if grep -Eq 'image:[[:space:]]+[^[:space:]]+:latest' /work/docker-compose.yml; then
  bad "в docker-compose.yml найден образ с тегом :latest"
else
  ok "образы зафиксированы (тега :latest нет)"
fi

if [ -f /work/docker/hadoop/conf/hdfs-site.xml ]; then
  ok "конфиг HDFS смонтирован"
else
  bad "конфиг HDFS не смонтирован"
fi

echo
if [ "$fail" -eq 0 ]; then
  echo "ALL CHECKS PASSED"
  exit 0
else
  echo "SOME CHECKS FAILED"
  exit 1
fi

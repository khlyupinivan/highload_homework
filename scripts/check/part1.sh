#!/usr/bin/env bash
# Кластер HDFS поднялся и данные загружены.
set -uo pipefail

fail=0
ok()  { echo "  OK   $*"; }
bad() { echo "  FAIL $*"; fail=1; }

json_field() { # json_field <файл> <поле>
  python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])" "$1" "$2"
}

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

echo "== 5. Данные в HDFS =="
DATA_PATH=/data/input/events.csv
STATS=/work/docs/experiments/ingest.json
TARGET_MB="${EVENTS_TARGET_MB:-200}"

echo "  ... ждём, пока init-сервис положит файл в HDFS (генерация ~1-2 минуты)"
data_ready=0
for i in $(seq 1 120); do
  if hdfs dfs -test -e "$DATA_PATH"; then
    data_ready=1
    break
  fi
  if [ "$(( i % 10 ))" = "0" ]; then
    echo "  ... ещё ждём: $(( i * 2 )) с"
  fi
  sleep 2
done

if [ "$data_ready" = "0" ]; then
  bad "за 4 минуты в HDFS так и не появился $DATA_PATH - init-сервис упал. Смотрите: docker compose logs hdfs-init"
else
  ok "файл $DATA_PATH есть в HDFS"

  for _ in $(seq 1 60); do
    if [ -f "$STATS" ]; then
      break
    fi
    sleep 2
  done

  tmp=/tmp/check_events.csv
  if ! hdfs dfs -get -f "$DATA_PATH" "$tmp" 2>/dev/null; then
    bad "не удалось скачать $DATA_PATH из HDFS"
  else
    bytes=$(wc -c < "$tmp")
    rows=$(wc -l < "$tmp")
    sha=$(sha256sum "$tmp" | awk '{print $1}')
    target_bytes=$(awk -v mb="$TARGET_MB" 'BEGIN { printf "%d", mb * 1024 * 1024 }')

    if [ "$bytes" -ge "$target_bytes" ]; then
      ok "размер файла: $bytes байт (нужно >= $target_bytes)"
    else
      bad "размер файла: $bytes байт, нужно >= $target_bytes"
    fi

    if [ "$rows" -gt 100000 ]; then
      ok "строк в файле: $rows"
    else
      bad "строк в файле: $rows - подозрительно мало"
    fi

    if [ -f "$STATS" ]; then
      stats_bytes=$(json_field "$STATS" bytes)
      stats_sha=$(json_field "$STATS" sha256)
      if [ "$stats_bytes" = "$bytes" ] && [ "$stats_sha" = "$sha" ]; then
        ok "sha256 и размер совпадают с docs/experiments/ingest.json"
      else
        bad "файл в HDFS не совпадает с ingest.json (в json: $stats_bytes байт, $stats_sha)"
      fi
    else
      bad "нет $STATS - init-сервис не записал статистику"
    fi

    sample_out=$(python3 /work/scripts/check/validate_events.py "$tmp" 5000 || true)
    sampled=$(printf '%s\n' "$sample_out" | sed -n 's/^sampled=//p')
    bad_lines=$(printf '%s\n' "$sample_out" | sed -n 's/^bad=//p')
    types=$(printf '%s\n' "$sample_out" | sed -n 's/^types=//p')
    zero_bad=$(printf '%s\n' "$sample_out" | sed -n 's/^zero_violations=//p')
    min_ts=$(printf '%s\n' "$sample_out" | sed -n 's/^min_ts=//p')
    max_ts=$(printf '%s\n' "$sample_out" | sed -n 's/^max_ts=//p')

    allowed_bad=$(( ${sampled:-0} / 100 ))
    if [ "${bad_lines:-0}" -le "$allowed_bad" ]; then
      ok "битых строк в выборке: ${bad_lines:-0} из ${sampled:-0} (допустимо <= 1%)"
    else
      bad "битых строк в выборке: ${bad_lines:-0} из ${sampled:-0} - больше 1%"
    fi

    if [ "${types:-0}" = "5" ]; then
      ok "в выборке встречаются все 5 типов событий"
    else
      bad "типов событий в выборке: ${types:-?}, ожидалось 5"
    fi

    if [ "${zero_bad:-1}" = "0" ]; then
      ok "у view/click amount = 0"
    else
      bad "у view/click ненулевой amount в ${zero_bad} строках"
    fi

    if [[ "$min_ts" > "2026-08-31" && "$max_ts" < "2026-12-02" ]]; then
      ok "даты в пределах трёх месяцев: $min_ts .. $max_ts"
    else
      bad "даты вне диапазона трёх месяцев: $min_ts .. $max_ts"
    fi

    # Блоки и реплики: ровно столько блоков, сколько получается из размера файла.
    expected_blocks=$(( (bytes + 16777215) / 16777216 ))
    fsck_out=$(hdfs fsck "$DATA_PATH" -files -blocks -locations 2>&1 || true)

    fsck_status=$(printf '%s\n' "$fsck_out" | sed -n 's/^Status: //p' | head -n1)
    under=$(printf '%s\n' "$fsck_out" | sed -n 's/^[[:space:]]*Under-replicated blocks:[[:space:]]*\([0-9]*\).*/\1/p' | head -n1)
    missing=$(printf '%s\n' "$fsck_out" | sed -n 's/^[[:space:]]*Missing blocks:[[:space:]]*\([0-9]*\).*/\1/p' | head -n1)
    dn_count=$(printf '%s\n' "$fsck_out" | sed -n 's/^[[:space:]]*Number of data-nodes:[[:space:]]*\([0-9]*\).*/\1/p' | head -n1)
    fsck_blocks=$(printf '%s\n' "$fsck_out" | sed -n 's/^[[:space:]]*Total blocks (validated):[[:space:]]*\([0-9]*\).*/\1/p' | head -n1)
    # Строки блоков выглядят как "0. BP-...", "1. BP-...", "2. BP-..." - 
    # поэтому шаблон "[0-9]+\. BP-", а не "0.".
    block_lines=$(printf '%s\n' "$fsck_out" | grep -cE '^[0-9]+\. BP-' || true)
    wrong_repl=$(printf '%s\n' "$fsck_out" | grep -E '^[0-9]+\. BP-' | grep -vc 'Live_repl=3' || true)
    dn_unique=$(printf '%s\n' "$fsck_out" | grep -o 'DatanodeInfoWithStorage\[[0-9.]*' | sed 's/.*\[//' | sort -u | wc -l | tr -d ' ')

    if [ "$fsck_status" = "HEALTHY" ]; then
      ok "fsck: Status = HEALTHY"
    else
      bad "fsck: Status = ${fsck_status:-?}, ожидалось HEALTHY"
    fi

    if [ "${fsck_blocks:-0}" = "$expected_blocks" ]; then
      ok "fsck: блоков ${fsck_blocks} (ровно ceil(${bytes} / 16 МБ))"
    else
      bad "fsck: блоков ${fsck_blocks:-?}, ожидалось ${expected_blocks}"
    fi

    if [ "${block_lines:-0}" = "${fsck_blocks:-0}" ]; then
      ok "в отчёте перечислены все ${block_lines} блоков"
    else
      bad "в отчёте ${block_lines:-?} строк блоков, а валидировано ${fsck_blocks:-?}"
    fi

    if [ "${expected_blocks:-0}" -gt 1 ]; then
      ok "файл разбит на несколько блоков (${expected_blocks})"
    else
      bad "файл уместился в один блок - при таком размере это неинтересно для эксперимента E4"
    fi

    if [ "${wrong_repl:-1}" = "0" ]; then
      ok "у каждого блока Live_repl = 3"
    else
      bad "у ${wrong_repl} блоков реплик не 3"
    fi

    if [ "${under:-1}" = "0" ] && [ "${missing:-1}" = "0" ]; then
      ok "under-replicated = 0, missing = 0"
    else
      bad "under-replicated = ${under:-?}, missing = ${missing:-?}"
    fi

    if [ "${dn_count:-0}" = "3" ] && [ "${dn_unique:-0}" = "3" ]; then
      ok "реплики лежат на трёх разных DataNode"
    else
      bad "DataNode в отчёте: ${dn_count:-?}, уникальных адресов: ${dn_unique:-?}"
    fi

    rm -f "$tmp"
  fi
fi

echo "== 6. Гигиена репозитория =="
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

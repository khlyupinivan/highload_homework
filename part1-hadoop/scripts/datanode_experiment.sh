#!/usr/bin/env bash
# Сценарий:
#   0. фиксируем исходное состояние (under-replicated = 0, 3 живых DataNode);
#   1. останавливаем контейнер datanode-3;
#   2. ждём, пока NameNode заметит потерю (under-replicated > 0);
#   3. читаем файл из HDFS и сверяем sha256 с ingest.json;
#   4. запускаем ту же MapReduce-задачу и сверяем результат с эталоном;
#   5. поднимаем DataNode обратно;
#   6. ждём восстановления репликации (under-replicated = 0).
set -uo pipefail

source /work/part1-hadoop/scripts/lib.sh

FS=/data/input/events.csv
DOCS=/work/docs/experiments
INGEST=$DOCS/ingest.json
REFERENCE=$DOCS/events_agg.tsv
OUT=/data/output/experiment_dn
LOG=$DOCS/datanode_experiment.log
JSON=$DOCS/datanode_experiment.json
DN_CONTAINER=hw4-datanode-3

DETECT_TIMEOUT=300
RECOVERY_TIMEOUT=600

mkdir -p "$DOCS"
: > "$LOG"

log() { echo "[$(date -u '+%H:%M:%S')] $*" | tee -a "$LOG"; }

dn_stopped=0
cleanup() {
  if [ "$dn_stopped" = "1" ]; then
    log "cleanup: поднимаем $DN_CONTAINER обратно"
    python3 /work/scripts/docker_ctl.py start "$DN_CONTAINER" || true
  fi
}
trap cleanup EXIT

fsck_state() {
  local out under live
  out="$(hdfs fsck "$FS" -files -blocks -locations 2>&1 || true)"
  under="$(printf '%s\n' "$out" | sed -n 's/^[[:space:]]*Under-replicated blocks:[[:space:]]*\([0-9]*\).*/\1/p' | head -n1)"
  live="$(hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p' | head -n1)"
  echo "${under:-0} ${live:-0}"
}

if [ ! -S /var/run/docker.sock ]; then
  log "ОШИБКА: внутри контейнера нет /var/run/docker.sock - управлять DataNode не получится"
  exit 1
fi
if [ ! -f "$INGEST" ]; then
  log "ОШИБКА: нет $INGEST (его пишет init-сервис)"
  exit 1
fi

log "== 0. Исходное состояние =="
read -r baseline_under baseline_dn <<< "$(fsck_state)"
log "under-replicated = $baseline_under, живых DataNode = $baseline_dn"
if [ "$baseline_under" != "0" ] || [ "$baseline_dn" != "3" ]; then
  log "ОШИБКА: кластер не в норме, эксперимент не имеет смысла"
  exit 1
fi

log "== 1. Останавливаем $DN_CONTAINER =="
if ! python3 /work/scripts/docker_ctl.py stop "$DN_CONTAINER"; then
  log "ОШИБКА: не удалось остановить контейнер"
  exit 1
fi
dn_stopped=1
stopped_at=$(date -u +%s)

log "== 2. Ждём, пока NameNode заметит потерю (до ${DETECT_TIMEOUT} с) =="
during_under=0
during_dn=0
detection_seconds=0
while :; do
  read -r during_under during_dn <<< "$(fsck_state)"
  now=$(date -u +%s)
  if [ "${during_under:-0}" -gt 0 ] 2>/dev/null; then
    detection_seconds=$(( now - stopped_at ))
    break
  fi
  if [ $(( now - stopped_at )) -ge "$DETECT_TIMEOUT" ]; then
    log "ОШИБКА: за ${DETECT_TIMEOUT} с under-replicated так и остался 0"
    exit 1
  fi
  sleep 5
done
log "under-replicated = $during_under, живых DataNode = $during_dn (замечено через ${detection_seconds} с)"

log "== 3. Читаем файл из HDFS без одного DataNode =="
expected_sha="$(json_field "$INGEST" sha256)"
read_started=$(date -u +%s)
actual_sha="$(hdfs dfs -cat "$FS" 2>/dev/null | sha256sum | awk '{print $1}')"
read_seconds=$(( $(date -u +%s) - read_started ))
read_ok=0
read_matches=0
if [ -n "$actual_sha" ]; then
  read_ok=1
fi
if [ "$actual_sha" = "$expected_sha" ]; then
  read_matches=1
fi
log "чтение: удалось=$read_ok, sha256 совпал=$read_matches, время ${read_seconds} с"

log "== 4. Запускаем MapReduce без одного DataNode =="
job_started=$(date -u +%s)
job_ok=0
if run_streaming_job "$FS" "$OUT" -combiner "python3 combiner.py" >> "$LOG" 2>&1; then
  job_ok=1
fi
job_seconds=$(( $(date -u +%s) - job_started ))
log "задача: успешно=$job_ok, время ${job_seconds} с"

job_matches=0
if [ "$job_ok" = "1" ] && [ -f "$REFERENCE" ]; then
  if hdfs dfs -cat "$OUT/part-*" 2>/dev/null | sort | diff -q - "$REFERENCE" > /dev/null 2>&1; then
    job_matches=1
  fi
fi
log "результат задачи совпал с эталоном: $job_matches"

log "== 5. Возвращаем $DN_CONTAINER =="
if ! python3 /work/scripts/docker_ctl.py start "$DN_CONTAINER"; then
  log "ОШИБКА: не удалось запустить контейнер"
  exit 1
fi
dn_stopped=0
started_at=$(date -u +%s)

log "== 6. Ждём восстановления репликации (до ${RECOVERY_TIMEOUT} с) =="
final_under=-1
final_dn=0
recovery_seconds=0
while :; do
  read -r final_under final_dn <<< "$(fsck_state)"
  now=$(date -u +%s)
  if [ "${final_under:-1}" = "0" ] && [ "${final_dn:-0}" = "3" ]; then
    recovery_seconds=$(( now - started_at ))
    break
  fi
  if [ $(( now - started_at )) -ge "$RECOVERY_TIMEOUT" ]; then
    log "ОШИБКА: репликация не восстановилась за ${RECOVERY_TIMEOUT} с"
    exit 1
  fi
  sleep 5
done
log "восстановление: under-replicated = 0, живых DataNode = 3 (за ${recovery_seconds} с)"

hdfs dfs -rm -r -f "$OUT" > /dev/null 2>&1 || true

cat > "$JSON" <<EOF
{
  "stopped_container": "$DN_CONTAINER",
  "baseline_under": $baseline_under,
  "baseline_live_dn": $baseline_dn,
  "during_under": ${during_under:-0},
  "during_live_dn": ${during_dn:-0},
  "detection_seconds": $detection_seconds,
  "read_ok": $read_ok,
  "read_sha256_matches": $read_matches,
  "read_seconds": $read_seconds,
  "job_ok": $job_ok,
  "job_result_matches": $job_matches,
  "job_seconds": $job_seconds,
  "recovery_seconds": $recovery_seconds,
  "final_under": ${final_under:-1},
  "final_live_dn": ${final_dn:-0}
}
EOF

echo
echo "== итог эксперимента =="
printf '%-26s %s\n' "исходное состояние:" "under-replicated=0, DataNode=3"
printf '%-26s %s\n' "во время отказа:" "under-replicated=$during_under, DataNode=$during_dn (за ${detection_seconds} с)"
printf '%-26s %s\n' "чтение файла:" "sha256 совпал=$read_matches (${read_seconds} с)"
printf '%-26s %s\n' "MapReduce:" "успешно=$job_ok, совпало с эталоном=$job_matches (${job_seconds} с)"
printf '%-26s %s\n' "восстановление:" "under-replicated=0, DataNode=3 (за ${recovery_seconds} с)"
echo
log "готово. JSON: $JSON, лог: $LOG"

#!/usr/bin/env bash
set -euo pipefail

FILE="${1:-/data/input/events.csv}"
OUT=/work/docs/experiments/fsck.txt

mkdir -p "$(dirname "$OUT")"

echo "== hdfs fsck $FILE -files -blocks -locations =="
echo
hdfs fsck "$FILE" -files -blocks -locations | tee "$OUT"

echo
echo "== короткая сводка =="
grep -E 'Status:|Total blocks \(validated\)|Under-replicated blocks|Missing blocks|Average block replication|Number of data-nodes' "$OUT" || true

declare -A dn_name=()
while read -r ip host; do
  if [ -n "$ip" ]; then
    dn_name["$ip"]="$host"
  fi
done < <(hdfs dfsadmin -report 2>/dev/null | awk '
  /^Name: / {
    ip = $2
    sub(/:.*/, "", ip)
    host = $3
    gsub(/[()]/, "", host)
    if (host == "") host = ip
    print ip, host
  }')

echo
echo "== блоки: размер, реплики, узлы =="
# Строки блоков выглядят как "0. BP-...", "1. BP-...".
while IFS= read -r line; do
  idx=$(printf '%s' "$line" | sed -n 's/^\([0-9]*\)\..*/\1/p')
  size=$(printf '%s' "$line" | sed -n 's/.*len=\([0-9]*\).*/\1/p')
  repl=$(printf '%s' "$line" | sed -n 's/.*Live_repl=\([0-9]*\).*/\1/p')
  nodes=""
  for ip in $(printf '%s' "$line" | grep -o 'DatanodeInfoWithStorage\[[0-9.]*' | sed 's/.*\[//' | sort -u); do
    nodes="$nodes ${dn_name[$ip]:-$ip}"
  done
  printf '  блок %2s: %9s байт, реплик %s, узлы:%s\n' "$idx" "$size" "$repl" "$nodes"
done < <(grep -E '^[0-9]+\. BP-' "$OUT" || true)

echo
echo "== блоков в отчёте: $(grep -cE '^[0-9]+\. BP-' "$OUT" || true) =="

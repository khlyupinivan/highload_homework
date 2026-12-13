#!/usr/bin/env bash
# Запускает MapReduce-задачу дважды на одном и том же входе
set -euo pipefail

INPUT="${INPUT:-/data/input/events.csv}"
MR_DIR=/work/part1-hadoop/mapreduce
DOCS=/work/docs/experiments
OUT_BASE=/data/output

mkdir -p "$DOCS"

find_streaming_jar() {
  hadoop classpath 2>/dev/null \
    | tr ':' '\n' \
    | grep -E 'hadoop-streaming-[0-9][^/]*\.jar$' \
    | grep -v 'sources' \
    | head -n1
}

STREAMING_JAR="$(find_streaming_jar || true)"
if [ -z "$STREAMING_JAR" ] || [ ! -f "$STREAMING_JAR" ]; then
  STREAMING_JAR="$(find /opt /usr/local /usr/share -maxdepth 7 -name 'hadoop-streaming-[0-9]*.jar' 2>/dev/null \
    | grep -v 'sources' | head -n1 || true)"
fi
if [ -z "$STREAMING_JAR" ] || [ ! -f "$STREAMING_JAR" ]; then
  echo "[job] не нашёл hadoop-streaming jar — проверьте HADOOP_HOME" >&2
  exit 1
fi
echo "[job] hadoop-streaming: $STREAMING_JAR"

FILES="$MR_DIR/mapper.py,$MR_DIR/reducer.py,$MR_DIR/combiner.py"

run_streaming() {
  local out="$1"
  shift
  hdfs dfs -rm -r -f "$out" > /dev/null 2>&1 || true
  hadoop jar "$STREAMING_JAR" \
    -D mapreduce.framework.name=local \
    -D mapreduce.job.reduces=1 \
    -D mapreduce.job.name="$(basename "$out")" \
    -files "$FILES" \
    "$@" \
    -input "$INPUT" \
    -output "$out" \
    -mapper "python3 mapper.py" \
    -reducer "python3 reducer.py"
}

echo "[job] прогон 1/2: с combiner"
run_streaming "$OUT_BASE/events_with_combiner" -combiner "python3 combiner.py" \
  2>&1 | tee "$DOCS/job_with_combiner.log"

echo "[job] прогон 2/2: без combiner"
run_streaming "$OUT_BASE/events_no_combiner" \
  2>&1 | tee "$DOCS/job_no_combiner.log"

# Счётчики
WITH_LOG="$DOCS/job_with_combiner.log"
NO_LOG="$DOCS/job_no_combiner.log"

counter() {
  sed -n "s/.*$2=\([0-9]*\).*/\1/p" "$1" | sort -n | tail -n1
}

value_or_zero() {
  local v
  v="$(counter "$1" "$2")"
  echo "${v:-0}"
}

map_input_w=$(value_or_zero "$WITH_LOG" "Map input records")
map_output_w=$(value_or_zero "$WITH_LOG" "Map output records")
combine_input_w=$(value_or_zero "$WITH_LOG" "Combine input records")
combine_output_w=$(value_or_zero "$WITH_LOG" "Combine output records")
reduce_input_w=$(value_or_zero "$WITH_LOG" "Reduce input records")
malformed_w=$(value_or_zero "$WITH_LOG" "MALFORMED_LINES")

map_input_n=$(value_or_zero "$NO_LOG" "Map input records")
map_output_n=$(value_or_zero "$NO_LOG" "Map output records")
combine_input_n=$(value_or_zero "$NO_LOG" "Combine input records")
combine_output_n=$(value_or_zero "$NO_LOG" "Combine output records")
reduce_input_n=$(value_or_zero "$NO_LOG" "Reduce input records")
malformed_n=$(value_or_zero "$NO_LOG" "MALFORMED_LINES")

cat > "$DOCS/combiner_counters.json" <<EOF
{
  "with_combiner": {
    "map_input": $map_input_w,
    "map_output": $map_output_w,
    "combine_input": $combine_input_w,
    "combine_output": $combine_output_w,
    "reduce_input": $reduce_input_w,
    "malformed": $malformed_w
  },
  "without_combiner": {
    "map_input": $map_input_n,
    "map_output": $map_output_n,
    "combine_input": $combine_input_n,
    "combine_output": $combine_output_n,
    "reduce_input": $reduce_input_n,
    "malformed": $malformed_n
  }
}
EOF

echo
echo "== сравнение счётчиков =="
printf '%-24s %14s %14s\n' "счётчик" "с combiner" "без combiner"
printf '%-24s %14s %14s\n' "Map input records"      "$map_input_w"      "$map_input_n"
printf '%-24s %14s %14s\n' "Map output records"     "$map_output_w"     "$map_output_n"
printf '%-24s %14s %14s\n' "Combine input records"  "$combine_input_w"  "$combine_input_n"
printf '%-24s %14s %14s\n' "Combine output records" "$combine_output_w" "$combine_output_n"
printf '%-24s %14s %14s\n' "Reduce input records"   "$reduce_input_w"   "$reduce_input_n"
printf '%-24s %14s %14s\n' "MALFORMED_LINES"        "$malformed_w"      "$malformed_n"

# Результаты
hdfs dfs -cat "$OUT_BASE/events_with_combiner/part-*" | sort > "$DOCS/events_agg.tsv"
hdfs dfs -cat "$OUT_BASE/events_no_combiner/part-*" | sort > /tmp/events_no_combiner.tsv

echo
echo "== результат (type, количество, сумма amount) =="
cat "$DOCS/events_agg.tsv"

awk -F'\t' '{ c += $2; s += $3 } END { printf "итого событий: %d, сумма amount: %.2f\n", c, s }' \
  "$DOCS/events_agg.tsv"

if diff -q "$DOCS/events_agg.tsv" /tmp/events_no_combiner.tsv > /dev/null; then
  echo "[job] OK: результаты с combiner и без него совпадают"
else
  echo "[job] ОШИБКА: результаты различаются" >&2
  diff "$DOCS/events_agg.tsv" /tmp/events_no_combiner.tsv || true
  exit 1
fi

echo "[job] готово. Счётчики: $DOCS/combiner_counters.json"

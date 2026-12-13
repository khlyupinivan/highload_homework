#!/usr/bin/env bash
# MapReduce-задача и сравнение прогонов с combiner и без.
set -uo pipefail

fail=0
ok()  { echo "  OK   $*"; }
bad() { echo "  FAIL $*"; fail=1; }

MR=/work/part1-hadoop/mapreduce
MINI=/work/part1-hadoop/tests/mini_events.csv
EXPECTED=/work/part1-hadoop/tests/expected_aggs.tsv
DOCS=/work/docs/experiments
JSON=$DOCS/combiner_counters.json
INGEST=$DOCS/ingest.json

jget() {
  python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print(d[sys.argv[2]][sys.argv[3]])" "$1" "$2" "$3"
}

counter_from_log() {
  sed -n "s/.*$2=\([0-9]*\).*/\1/p" "$1" | sort -n | tail -n1
}

STREAMING_JAR="$(hadoop classpath 2>/dev/null | tr ':' '\n' \
  | grep -E 'hadoop-streaming-[0-9][^/]*\.jar$' | grep -v 'sources' | head -n1 || true)"
if [ -z "$STREAMING_JAR" ] || [ ! -f "$STREAMING_JAR" ]; then
  STREAMING_JAR="$(find /opt /usr/local /usr/share -maxdepth 7 -name 'hadoop-streaming-[0-9]*.jar' 2>/dev/null \
    | grep -v 'sources' | head -n1 || true)"
fi

echo "== 1. Задача на мини-фикстуре =="
if [ -z "$STREAMING_JAR" ] || [ ! -f "$STREAMING_JAR" ]; then
  bad "не нашёл hadoop-streaming jar"
else
  hdfs dfs -mkdir -p /data/input/mini
  hdfs dfs -put -f "$MINI" /data/input/mini/mini_events.csv
  hdfs dfs -rm -r -f /data/output/mini_check > /dev/null 2>&1 || true

  mini_log=/tmp/mini_check.log
  if hadoop jar "$STREAMING_JAR" \
      -D mapreduce.framework.name=local \
      -D mapreduce.job.reduces=1 \
      -files "$MR/mapper.py,$MR/reducer.py,$MR/combiner.py" \
      -input /data/input/mini/mini_events.csv \
      -output /data/output/mini_check \
      -mapper "python3 mapper.py" \
      -combiner "python3 combiner.py" \
      -reducer "python3 reducer.py" > "$mini_log" 2>&1; then
    ok "мини-задача завершилась успешно"
  else
    bad "мини-задача упала (лог: $mini_log внутри контейнера)"
    tail -n 20 "$mini_log" || true
  fi

  if hdfs dfs -cat /data/output/mini_check/part-* 2>/dev/null | sort > /tmp/mini_out.tsv \
      && diff -q /tmp/mini_out.tsv "$EXPECTED" > /dev/null 2>&1; then
    ok "агрегаты на фикстуре совпадают с expected_aggs.tsv"
  else
    bad "агрегаты на фикстуре не совпали с ожидаемыми:"
    diff /tmp/mini_out.tsv "$EXPECTED" || true
  fi

  malformed_mini="$(counter_from_log "$mini_log" "MALFORMED_LINES")"
  if [ "${malformed_mini:-x}" = "3" ]; then
    ok "Counter MALFORMED_LINES на фикстуре = 3 (все три битые строки посчитаны)"
  else
    bad "Counter MALFORMED_LINES на фикстуре = ${malformed_mini:-?}, ожидалось 3"
  fi

  combine_out_mini="$(counter_from_log "$mini_log" "Combine output records")"
  if [ "${combine_out_mini:-0}" -gt 0 ] 2>/dev/null; then
    ok "combiner реально работал (Combine output records = $combine_out_mini)"
  else
    bad "Combine output records = ${combine_out_mini:-?}, combiner не сработал"
  fi
fi

echo "== 2. Артефакты полного прогона =="
if [ ! -f "$JSON" ]; then
  bad "нет $JSON — сначала запустите: docker compose --profile check run --rm mr-job"
else
  map_output_w=$(jget "$JSON" with_combiner map_output)
  reduce_input_w=$(jget "$JSON" with_combiner reduce_input)
  combine_input_w=$(jget "$JSON" with_combiner combine_input)
  combine_output_w=$(jget "$JSON" with_combiner combine_output)
  malformed_w=$(jget "$JSON" with_combiner malformed)

  map_output_n=$(jget "$JSON" without_combiner map_output)
  reduce_input_n=$(jget "$JSON" without_combiner reduce_input)
  malformed_n=$(jget "$JSON" without_combiner malformed)

  if [ "$map_output_w" = "$map_output_n" ]; then
    ok "Map output records одинаков: $map_output_w"
  else
    bad "Map output records различаются: $map_output_w / $map_output_n"
  fi

  if [ "$combine_output_w" -gt 0 ] 2>/dev/null && [ "$combine_input_w" -gt 0 ] 2>/dev/null; then
    ok "с combiner: Combine input = $combine_input_w, Combine output = $combine_output_w"
  else
    bad "счётчики combiner нулевые (combine_input=$combine_input_w, combine_output=$combine_output_w)"
  fi

  if [ "$reduce_input_w" -lt "$reduce_input_n" ] 2>/dev/null; then
    ok "Reduce input records упал: $reduce_input_w вместо $reduce_input_n"
  else
    bad "Reduce input records не уменьшился: $reduce_input_w / $reduce_input_n"
  fi

  if [ "$malformed_w" = "$malformed_n" ] && [ "${malformed_w:-0}" -gt 0 ] 2>/dev/null; then
    ok "MALFORMED_LINES одинаков в обоих прогонах: $malformed_w"
  else
    bad "MALFORMED_LINES: $malformed_w / $malformed_n (должны совпадать и быть > 0)"
  fi

  if [ -f "$DOCS/events_agg.tsv" ]; then
    if hdfs dfs -cat /data/output/events_with_combiner/part-* 2>/dev/null | sort > /tmp/check_with.tsv \
        && hdfs dfs -cat /data/output/events_no_combiner/part-* 2>/dev/null | sort > /tmp/check_no.tsv \
        && diff -q /tmp/check_with.tsv /tmp/check_no.tsv > /dev/null 2>&1; then
      ok "результаты прогонов с combiner и без совпадают"
    else
      bad "результаты прогонов различаются"
    fi

    if diff -q /tmp/check_with.tsv "$DOCS/events_agg.tsv" > /dev/null 2>&1; then
      ok "docs/experiments/events_agg.tsv совпадает с выводом задачи в HDFS"
    else
      bad "docs/experiments/events_agg.tsv не совпадает с выводом задачи"
    fi

    types_in_output=$(wc -l < "$DOCS/events_agg.tsv" | tr -d ' ')
    if [ "$types_in_output" = "5" ]; then
      ok "в результате ровно 5 типов событий"
    else
      bad "в результате $types_in_output строк, ожидалось 5"
    fi

    # Все хорошие строки посчитаны ровно один раз.
    if [ -f "$INGEST" ]; then
      rows=$(python3 -c "import json;print(json.load(open('$INGEST'))['rows'])")
      map_input_w=$(jget "$JSON" with_combiner map_input)
      if [ "$map_input_w" = "$rows" ]; then
        ok "Map input records совпадает со строками в файле: $rows"
      else
        bad "Map input records = $map_input_w, а в файле $rows строк (счётчики распарсены неверно?)"
      fi

      counted=$(awk -F'\t' '{ c += $2 } END { print c }' "$DOCS/events_agg.tsv")
      expected_counted=$(( rows - malformed_w ))
      if [ "${counted:-0}" = "$expected_counted" ]; then
        ok "сумма количеств ($counted) + битые ($malformed_w) = строк в файле ($rows)"
      else
        bad "сумма количеств ($counted) + битые ($malformed_w) != строк в файле ($rows)"
      fi
    else
      bad "нет $INGEST — не могу сверить число строк"
    fi
  else
    bad "нет $DOCS/events_agg.tsv — прогон не сохранил результат"
  fi
fi

echo
if [ "$fail" -eq 0 ]; then
  echo "ALL CHECKS PASSED"
  exit 0
else
  echo "SOME CHECKS FAILED"
  exit 1
fi

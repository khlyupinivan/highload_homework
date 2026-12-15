#!/usr/bin/env bash
# Общие функции

MR_SCRIPTS=/work/part1-hadoop/mapreduce

find_streaming_jar() {
  local jar
  jar="$(hadoop classpath 2>/dev/null | tr ':' '\n' \
    | grep -E 'hadoop-streaming-[0-9][^/]*\.jar$' | grep -v 'sources' | head -n1 || true)"
  if [ -z "$jar" ] || [ ! -f "$jar" ]; then
    jar="$(find /opt /usr/local /usr/share -maxdepth 7 -name 'hadoop-streaming-[0-9]*.jar' 2>/dev/null \
      | grep -v 'sources' | head -n1 || true)"
  fi
  printf '%s' "$jar"
}

run_streaming_job() {
  local input="$1"
  local output="$2"
  shift 2

  local jar
  jar="$(find_streaming_jar)"
  if [ -z "$jar" ] || [ ! -f "$jar" ]; then
    echo "[hadoop] не нашёл hadoop-streaming jar" >&2
    return 1
  fi

  hdfs dfs -rm -r -f "$output" > /dev/null 2>&1 || true
  hadoop jar "$jar" \
    -D mapreduce.framework.name=local \
    -D mapreduce.job.reduces=1 \
    -D mapreduce.job.name="$(basename "$output")" \
    -files "$MR_SCRIPTS/mapper.py,$MR_SCRIPTS/reducer.py,$MR_SCRIPTS/combiner.py" \
    "$@" \
    -input "$input" \
    -output "$output" \
    -mapper "python3 mapper.py" \
    -reducer "python3 reducer.py"
}

counter_max() {
  sed -n "s/.*$2=\([0-9]*\).*/\1/p" "$1" | sort -n | tail -n1
}

json_field() {
  python3 -c "import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])" "$1" "$2"
}

#!/usr/bin/env bash
set -euo pipefail

PROPS=/tmp/server.properties
LOG_DIR=/opt/kafka/logs
JAVA_BIN="${JAVA_HOME:-/opt/java/openjdk}/bin/java"

: "${CLUSTER_ID:?CLUSTER_ID is required}"
: "${BROKER_ID:?BROKER_ID is required}"
: "${BROKER_HOST:?BROKER_HOST is required}"
: "${EXTERNAL_HOST_PORT:?EXTERNAL_HOST_PORT is required}"

printf '%s\n' \
  "process.roles=broker,controller" \
  "node.id=${BROKER_ID}" \
  "controller.quorum.voters=1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093" \
  "controller.listener.names=CONTROLLER" \
  "listener.security.protocol.map=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT" \
  "inter.broker.listener.name=INTERNAL" \
  "listeners=INTERNAL://:9092,CONTROLLER://:9093,EXTERNAL://:${EXTERNAL_HOST_PORT}" \
  "advertised.listeners=INTERNAL://${BROKER_HOST}:9092,EXTERNAL://localhost:${EXTERNAL_HOST_PORT}" \
  "log.dirs=/var/lib/kafka/data" \
  "auto.create.topics.enable=false" \
  "num.partitions=3" \
  "default.replication.factor=3" \
  "offsets.topic.replication.factor=3" \
  "transaction.state.log.replication.factor=3" \
  "transaction.state.log.min.isr=2" \
  "group.initial.rebalance.delay.ms=0" \
  > "$PROPS"

echo "=== generated $PROPS ==="
cat "$PROPS"
echo "========================"

CP=$(find /opt/kafka -name '*.jar' -type f | sort | tr '\n' ':')
echo "classpath entries: $(echo "$CP" | tr ':' '\n' | grep -c jar)"

LOG_OPT="-Dlog4j.configuration=file:/opt/kafka/config/log4j.properties"

echo "=== formatting storage ==="
"$JAVA_BIN" -Xms512m -Xmx512m $LOG_OPT -Dkafka.logs.dir="$LOG_DIR" -cp "$CP" \
  kafka.tools.StorageTool format \
    -t "$CLUSTER_ID" \
    --config "$PROPS" \
    --ignore-formatted

echo "=== starting broker ${BROKER_ID} (${BROKER_HOST}) ==="
exec "$JAVA_BIN" -Xms512m -Xmx512m $LOG_OPT -Dkafka.logs.dir="$LOG_DIR" -cp "$CP" \
  kafka.Kafka "$PROPS"
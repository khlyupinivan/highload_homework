#!/usr/bin/env python3
from __future__ import annotations

import json
import logging
import os
import signal
import socket
import sys
import threading
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, KafkaException

from sink import Sink

LOG = logging.getLogger("consumer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events")
DLT_TOPIC = os.getenv("KAFKA_DLT_TOPIC", "events.dlt")
GROUP = os.getenv("CONSUMER_GROUP", "events-processor")
CONSUMER_ID = os.getenv("CONSUMER_ID", socket.gethostname())
PROCESSING_DELAY_MS = int(os.getenv("PROCESSING_DELAY_MS", "50"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
COMMIT_INTERVAL_MS = int(os.getenv("COMMIT_INTERVAL_MS", "5000"))
# При первом старте группы читаем весь журнал,
# а то можно потерять события, до поднятия
AUTO_OFFSET_RESET = os.getenv("AUTO_OFFSET_RESET", "earliest")

_stop = threading.Event()
_rebalance_requested = threading.Event()
_stats = {"processed": 0, "duplicates": 0, "dlt": 0, "errors": 0}


def build_consumer() -> Consumer:
    return Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "client.id": f"{GROUP}-{CONSUMER_ID}",
        "auto.offset.reset": AUTO_OFFSET_RESET,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "partition.assignment.strategy": "range",
        "session.timeout.ms": 30000,
        "heartbeat.interval.ms": 3000,
        "max.poll.interval.ms": 300000,
        "isolation.level": "read_committed",
    })


def _is_no_offset(exc: KafkaException) -> bool:
    return getattr(exc.args[0], "code", lambda: None)() == KafkaError._NO_OFFSET


def build_dlt_producer() -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "message.timeout.ms": 10000,
        "compression.type": "snappy",
    })


def on_assign(consumer: Consumer, partitions) -> None:
    LOG.warning("assign: %s", [f"{p.topic}-{p.partition}" for p in partitions])


def on_revoke(consumer: Consumer, partitions) -> None:
    LOG.warning("revoke: %s — коммитим обработанное перед отдачей",
                [f"{p.topic}-{p.partition}" for p in partitions])
    try:
        consumer.commit(asynchronous=False)
    except KafkaException as exc:
        if getattr(exc.args[0], "code", lambda: None)() != KafkaError._NO_OFFSET:
            LOG.error("commit в revoke не удался: %s", exc)


def process(sink: Sink, raw: bytes) -> dict[str, Any]:
    """Эмуляция обработки: пауза + разбор. Бросает исключение на poison."""
    time.sleep(PROCESSING_DELAY_MS / 1000.0)
    ev = json.loads(raw.decode("utf-8"))
    for field in ("event_id", "user_id", "type", "seq", "produced_at", "payload"):
        if field not in ev:
            raise ValueError(f"missing field: {field}")
    if ev["payload"].get("poison"):
        raise ValueError("poison payload flag is set")
    return ev


def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s [%(hostname)s] %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger().handlers[0].setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s [pod=%(process)d] %(message)s"))

    signal.signal(signal.SIGTERM, lambda *_: _stop.set())
    signal.signal(signal.SIGINT, lambda *_: _stop.set())

    sink = Sink()
    for attempt in range(1, 31):
        try:
            sink.init_schema()
            break
        except Exception as exc:
            LOG.warning("ждём Postgres (%d/30): %s", attempt, exc)
            time.sleep(2)
    else:
        LOG.critical("Postgres недоступен")
        return 1

    consumer = build_consumer()
    dlt = build_dlt_producer()
    consumer.subscribe([TOPIC], on_assign=on_assign, on_revoke=on_revoke)

    LOG.info("старт: consumer_id=%s group=%s topic=%s dlt=%s reset=%s delay=%dms",
             CONSUMER_ID, GROUP, TOPIC, DLT_TOPIC, AUTO_OFFSET_RESET, PROCESSING_DELAY_MS)

    last_commit = time.monotonic()
    try:
        while not _stop.is_set():
            msg = consumer.poll(0.5)
            if msg is None:
                if (time.monotonic() - last_commit) * 1000 >= COMMIT_INTERVAL_MS:
                    try:
                        consumer.commit(asynchronous=False)
                    except KafkaException as exc:
                        if getattr(exc.args[0], "code", lambda: None)() != KafkaError._NO_OFFSET:
                            LOG.error("commit: %s", exc)
                    last_commit = time.monotonic()
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                LOG.error("kafka error: %s", msg.error())
                _stats["errors"] += 1
                continue

            topic, part, offset = msg.topic(), msg.partition(), msg.offset()
            raw = msg.value() or b""

            try:
                ev = None
                last_exc: Exception | None = None
                for attempt in range(1, MAX_ATTEMPTS + 1):
                    try:
                        ev = process(sink, raw)
                        break
                    except Exception as exc:
                        last_exc = exc
                        LOG.warning("попытка %d/%d не удалась %s-%d@%d: %s",
                                    attempt, MAX_ATTEMPTS, topic, part, offset, exc)
                        if attempt < MAX_ATTEMPTS:
                            time.sleep(0.2 * attempt)

                if ev is None:                          # 3 попытки исчерпаны -> DLT
                    reason = f"{type(last_exc).__name__}: {last_exc}"
                    dlt.produce(
                        topic=DLT_TOPIC,
                        key=msg.key(),
                        value=raw,
                        headers=[
                            ("error", reason.encode()),
                            ("original_topic", topic.encode()),
                            ("original_partition", str(part).encode()),
                            ("original_offset", str(offset).encode()),
                            ("attempts", str(MAX_ATTEMPTS).encode()),
                        ],
                    )
                    dlt.flush(5)
                    _stats["dlt"] += 1
                    LOG.error("-> DLT %s-%d@%d: %s", topic, part, offset, reason)
                else:
                    written = sink.write(ev, CONSUMER_ID, topic, part, offset)
                    if written:
                        _stats["processed"] += 1
                    else:
                        _stats["duplicates"] += 1
                        LOG.info("дубль пропущен event_id=%s", ev["event_id"])

                consumer.store_offsets(message=msg)

            except Exception as exc:
                _stats["errors"] += 1
                LOG.error("не обработали %s-%d@%d: %s", topic, part, offset, exc)

            if (time.monotonic() - last_commit) * 1000 >= COMMIT_INTERVAL_MS:
                try:
                    consumer.commit(asynchronous=False)
                except KafkaException as exc:
                    LOG.error("commit: %s", exc)
                last_commit = time.monotonic()

    finally:
        LOG.warning("остановка — финальный коммит")
        try:
            consumer.commit(asynchronous=False)
        except KafkaException as exc:
            LOG.error("финальный commit: %s", exc)
        dlt.flush(5)
        consumer.close()
        sink.close()
        LOG.info("итог: processed=%d duplicates=%d dlt=%d errors=%d",
                 _stats["processed"], _stats["duplicates"],
                 _stats["dlt"], _stats["errors"])
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KafkaException as exc:
        LOG.critical("фатальная ошибка Kafka: %s", exc)
        sys.exit(1)
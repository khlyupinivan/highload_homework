#!/usr/bin/env python3
"""Продюсер событий. Один под = один диапазон user_id (hash-модулярно)."""
from __future__ import annotations

import json
import logging
import os
import random
import signal
import sys
import threading
import time
from typing import Any

from confluent_kafka import Producer
from confluent_kafka import KafkaException

from events import Event, EVENT_TYPES, new_event_id, now_iso

# конфиг в окружении
LOG = logging.getLogger("producer")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events")
POD_INDEX = int(os.getenv("POD_INDEX", "0"))
POD_COUNT = int(os.getenv("POD_COUNT", "3"))
USERS_TOTAL = int(os.getenv("USERS_TOTAL", "1000"))
EVENTS_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "20"))
POISON_RATE = float(os.getenv("POISON_RATE", "0.02"))
KEY_MODE = os.getenv("KEY_MODE", "user_id")
FLUSH_TIMEOUT = float(os.getenv("FLUSH_TIMEOUT", "30"))
RUN_SECONDS = float(os.getenv("RUN_SECONDS", "0"))
SEED = int(os.getenv("RANDOM_SEED", str(42 + POD_INDEX)))

if KEY_MODE not in ("user_id", "none"):
    raise SystemExit(f"KEY_MODE must be user_id|none, got {KEY_MODE!r}")

# состояние процесса 
_stop = threading.Event()
_seq: dict[str, int] = {}
_lock = threading.Lock()    # для счётчик seq
_stats = {"sent": 0, "acked": 0, "failed": 0}
_producer: Producer | None = None


def my_users() -> list[str]:
    """Детерминированный непересекающийся набор: user-XXXXXX."""
    return [f"user-{i:06d}"
            for i in range(USERS_TOTAL)
            if i % POD_COUNT == POD_INDEX]


def next_seq(user_id: str) -> int:
    """Атомарно выдать следующий seq для пользователя (старт с 1)."""
    with _lock:
        seq = _seq.get(user_id, 0) + 1
        _seq[user_id] = seq
        return seq


def build_payload(rnd: random.Random, etype: str, poison: bool) -> dict[str, Any]:
    payload: dict[str, Any] = {"poison": poison}
    if etype == "page_view":
        payload["page"] = rnd.choice(["/", "/catalog", "/product/1", "/cart", "/checkout"])
    elif etype == "add_to_cart":
        payload["product_id"] = f"SKU-{rnd.randint(1000, 9999)}"
        payload["qty"] = rnd.randint(1, 3)
        payload["price"] = round(rnd.uniform(199, 9999), 2)
    else:  # purchase
        payload["order_id"] = f"ORD-{rnd.randint(100000, 999999)}"
        payload["amount"] = round(rnd.uniform(299, 29999), 2)
        payload["currency"] = "RUB"
    return payload


def on_delivery(err, msg) -> None:
    """Callback доставки: НИЧЕГО не теряем молча."""
    if err is not None:
        _stats["failed"] += 1
        LOG.error("delivery failed: %s | topic=%s part=%s key=%s value=%s",
                  err, msg.topic(), msg.partition(), msg.key(), msg.value()[:200])
        return
    _stats["acked"] += 1


def make_producer() -> Producer:
    cfg = {
        "bootstrap.servers": BOOTSTRAP,
        "client.id": f"producer-{POD_INDEX}",
        # durability + идемпотентность
        "acks": "all",
        "enable.idempotence": True,
        "max.in.flight.requests.per.connection": 5,
        "retries": 10,
        "retry.backoff.ms": 200,
        "delivery.timeout.ms": 120000,
        "request.timeout.ms": 30000,
        # буферизация
        "linger.ms": 20,
        "batch.size": 32768,
        "buffer.memory": 32 * 1024 * 1024,
        # ошибки в лог
        "error_cb": lambda e: LOG.error("kafka error: %s", e),
        "stats_cb": lambda s: LOG.debug("kafka stats: %s", json.loads(s).get("msg_cnt", "?")),
    }
    return Producer(cfg)


def handle_sigterm(signum, _frame) -> None:
    LOG.warning("получен сигнал %s — прекращаю генерацию, флашу буфер", signum)
    _stop.set()


def main() -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s [pod=%(process)d] %(message)s",
        stream=sys.stdout,
    )
    global _producer
    rnd = random.Random(SEED)

    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)

    users = my_users()
    if not users:
        LOG.error("POD_INDEX=%d POD_COUNT=%d даёт пустой набор пользователей", POD_INDEX, POD_COUNT)
        return 2

    _producer = make_producer()
    LOG.info("старт: pod=%d/%d users=%d (first=%s last=%s) rate=%.1f/s key_mode=%s topic=%s",
             POD_INDEX, POD_COUNT, len(users), users[0], users[-1], EVENTS_PER_SEC, KEY_MODE, TOPIC)

    interval = 1.0 / EVENTS_PER_SEC if EVENTS_PER_SEC > 0 else 0.0
    started = time.monotonic()
    next_tick = started

    while not _stop.is_set():
        if RUN_SECONDS and (time.monotonic() - started) >= RUN_SECONDS:
            LOG.info("исчерпан RUN_SECONDS=%.1f — завершаюсь штатно", RUN_SECONDS)
            break

        user_id = rnd.choice(users)
        etype = rnd.choices(EVENT_TYPES, weights=(0.6, 0.3, 0.1))[0]
        poison = rnd.random() < POISON_RATE

        ev = Event(
            event_id=new_event_id(),
            user_id=user_id,
            type=etype,
            seq=next_seq(user_id),
            produced_at=now_iso(),
            payload=build_payload(rnd, etype, poison),
        )
        key = ev.user_id if KEY_MODE == "user_id" else None

        try:
            _producer.produce(
                topic=TOPIC,
                key=key.encode() if key is not None else None,
                value=ev.to_bytes(),
                on_delivery=on_delivery,
            )
            _stats["sent"] += 1
        except BufferError:
            # локальный буфер полон -> отдаём накопленное, дальше повторяем
            LOG.error("buffer full, flushing then retrying event_id=%s user=%s seq=%d",
                      ev.event_id, ev.user_id, ev.seq)
            _producer.poll(0.5)
            try:
                _producer.produce(topic=TOPIC,
                                  key=key.encode() if key else None,
                                  value=ev.to_bytes(),
                                  on_delivery=on_delivery)
                _stats["sent"] += 1
            except Exception as exc:
                _stats["failed"] += 1
                LOG.error("send failed (drop, event_id=%s user=%s seq=%d): %s",
                          ev.event_id, ev.user_id, ev.seq, exc)
        except Exception as exc:
            _stats["failed"] += 1
            LOG.error("send failed (event_id=%s user=%s seq=%d): %s",
                      ev.event_id, ev.user_id, ev.seq, exc)

        _producer.poll(0)      # обслужить delivery-callbacks

        next_tick += interval
        sleep_for = next_tick - time.monotonic()
        if sleep_for > 0:
            _stop.wait(sleep_for)

    pending = _producer.flush(FLUSH_TIMEOUT)
    if pending:
        LOG.error("flush timeout: %d сообщений не подтверждены за %.1fs", pending, FLUSH_TIMEOUT)
    else:
        LOG.info("flush ok: все буферизованные сообщения подтверждены")
    left = _producer.flush(0)
    if left:
        LOG.error("после close осталось неотправленных: %d", left)
    _producer.close()

    LOG.info("итог: sent=%d acked=%d failed=%d users_touched=%d seq_max=%d",
             _stats["sent"], _stats["acked"], _stats["failed"], len(_seq),
             max(_seq.values()) if _seq else 0)
    return 0 if _stats["failed"] == 0 else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KafkaException as exc:
        LOG.critical("фатальная ошибка Kafka: %s", exc)
        sys.exit(1)
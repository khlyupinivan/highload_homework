from __future__ import annotations

import logging
from typing import Any

import psycopg

LOG = logging.getLogger("sink")

DSN = "postgresql://events:events@postgres:5432/events"

DDL = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id    UUID        PRIMARY KEY,
    user_id     TEXT        NOT NULL,
    seq         BIGINT      NOT NULL,
    consumer_id TEXT        NOT NULL,       -- ПОД
    kafka_topic     TEXT    NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset    BIGINT  NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS processed_events_user_seq
    ON processed_events (user_id, seq);
"""

INSERT = """
INSERT INTO processed_events
    (event_id, user_id, seq, consumer_id,
     kafka_topic, kafka_partition, kafka_offset)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


class Sink:
    def __init__(self) -> None:
        self._conn = psycopg.connect(DSN, autocommit=True)

    def init_schema(self) -> None:
        with self._conn.cursor() as cur:
            cur.execute(DDL)

    def write(self, ev: dict[str, Any], consumer_id: str,
              topic: str, partition: int, offset: int) -> bool:
        """True — записали, False — дубль (event_id уже есть)."""
        with self._conn.cursor() as cur:
            cur.execute(INSERT, (ev["event_id"], ev["user_id"], ev["seq"],
                                 consumer_id, topic, partition, offset))
            return cur.rowcount == 1

    def close(self) -> None:
        self._conn.close()
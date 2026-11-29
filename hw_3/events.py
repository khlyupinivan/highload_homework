from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Any, Literal

EventType = Literal["page_view", "add_to_cart", "purchase"]
EVENT_TYPES: tuple[EventType, ...] = ("page_view", "add_to_cart", "purchase")

VALID_TYPES = set(EVENT_TYPES)


@dataclass(slots=True)
class Event:
    event_id: str
    user_id: str
    type: EventType
    seq: int
    produced_at: str          # ISO-8601, UTC, с миллисекундами и "Z"
    payload: dict[str, Any] = field(default_factory=dict)

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False, separators=(",", ":"))

    def to_bytes(self) -> bytes:
        return self.to_json().encode("utf-8")

    @classmethod
    def from_bytes(cls, raw: bytes) -> "Event":
        return cls.from_dict(json.loads(raw.decode("utf-8")))

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Event":
        return cls(
            event_id=d["event_id"],
            user_id=d["user_id"],
            type=d["type"],
            seq=int(d["seq"]),
            produced_at=d["produced_at"],
            payload=d.get("payload") or {},
        )

    def validate(self) -> None:
        uuid.UUID(self.event_id)
        if not self.user_id:
            raise ValueError("user_id пуст")
        if self.type not in VALID_TYPES:
            raise ValueError(f"неизвестный тип события: {self.type}")
        if self.seq < 1:
            raise ValueError(f"seq должен быть >= 1, получено {self.seq}")
        datetime.fromisoformat(self.produced_at.replace("Z", "+00:00"))
        if not isinstance(self.payload, dict):
            raise ValueError("payload должен быть объектом JSON")

    @property
    def is_poison(self) -> bool:
        return bool(self.payload.get("poison", False))


def now_iso() -> str:
    """Текущее UTC-время в формате 2026-11-29T12:34:56.789Z."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_event_id() -> str:
    return str(uuid.uuid4())
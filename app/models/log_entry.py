from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

LogLevel = Literal["debug", "info", "warn", "error", "fatal"]

LEVEL_TO_INT: dict[LogLevel, int] = {
    "debug": 1,
    "info": 2,
    "warn": 3,
    "error": 4,
    "fatal": 5,
}
INT_TO_LEVEL: dict[int, LogLevel] = {v: k for k, v in LEVEL_TO_INT.items()}


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def level_to_int(level: LogLevel) -> int:
    return LEVEL_TO_INT[level]


def level_from_int(value: int) -> LogLevel:
    # ClickHouse Enum8 can return int; map back to our string enum.
    return INT_TO_LEVEL.get(int(value), "info")


class LogEntryCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    service: str = Field(..., min_length=1, max_length=256)
    level: LogLevel
    message: str = Field(max_length=16384)
    trace_id: str | None = Field(default=None, max_length=256)
    span_id: str | None = Field(default=None, max_length=256)
    metadata: dict[str, Any] = Field(default_factory=dict)
    host: str | None = Field(default=None, max_length=256)
    # Optional idempotency key. A client that can repeat a delivery (the root relay)
    # sends its canonical event id; logs without one keep a random id and are not deduplicated.
    log_id: str | None = Field(default=None, max_length=64)

    @field_validator("log_id")
    @classmethod
    def validate_log_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        try:
            return str(UUID(value))
        except ValueError:
            raise ValueError("log_id must be a UUID") from None

    def to_record(self, timestamp: datetime) -> dict[str, Any]:
        return {
            "log_id": self.log_id or str(uuid4()),
            "content_hash": self.content_hash(),
            "timestamp": timestamp,
            "service": self.service,
            "level": level_to_int(self.level),
            "message": self.message,
            "trace_id": self.trace_id or "",
            "span_id": self.span_id or "",
            "metadata": json.dumps(self.metadata, ensure_ascii=False),
            "host": self.host or "",
        }

    def content_hash(self) -> str:
        """Stable content identity for a keyed duplicate; the server timestamp is excluded."""
        payload = json.dumps(
            {
                "service": self.service,
                "level": self.level,
                "message": self.message,
                "trace_id": self.trace_id or "",
                "span_id": self.span_id or "",
                "metadata": self.metadata,
                "host": self.host or "",
            },
            sort_keys=True,
            ensure_ascii=False,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class LogEntryResponse(BaseModel):
    timestamp: datetime
    service: str
    level: LogLevel
    message: str
    trace_id: str = ""
    span_id: str = ""
    metadata: dict[str, Any] = Field(default_factory=dict)
    host: str = ""

    @classmethod
    def from_db_row(cls, row: dict[str, Any]) -> "LogEntryResponse":
        metadata_raw = row.get("metadata") or "{}"
        if isinstance(metadata_raw, str):
            try:
                metadata_parsed = json.loads(metadata_raw)
            except Exception:
                metadata_parsed = {}
        elif isinstance(metadata_raw, dict):
            metadata_parsed = metadata_raw
        else:
            metadata_parsed = {}

        level_raw = row.get("level")
        if isinstance(level_raw, int):
            level_parsed = level_from_int(level_raw)
        else:
            # If clickhouse already returns the string enum, keep it.
            level_parsed = level_raw
        return cls(
            timestamp=row["timestamp"],
            service=row["service"],
            level=level_parsed,  # type: ignore[arg-type]
            message=row["message"],
            trace_id=row.get("trace_id") or "",
            span_id=row.get("span_id") or "",
            metadata=metadata_parsed,
            host=row.get("host") or "",
        )


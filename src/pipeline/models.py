"""Typed event contracts, DLQ envelopes, and canonical UTC timestamp helpers."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator


ALLOWED_EVENT_TYPES = frozenset(
    {
        "order.created",
        "order.paid",
        "order.fulfilled",
        "order.refunded",
        "order.cancelled",
    }
)

ErrorCode = Literal[
    "MALFORMED_JSON",
    "SCHEMA_VALIDATION_ERROR",
    "DESERIALIZATION_ERROR",
    "FUTURE_TIMESTAMP_ERROR",
    "POISON_NON_RETRYABLE",
]


def normalize_utc_dt(value: datetime | str) -> datetime:
    """Parse an ISO-8601 timestamp and normalize to timezone-aware UTC.

    Rejects timezone-naive timestamps to prevent silent local-vs-UTC drift
    (e.g., IST +05:30 misread as UTC in event-time watermarks).
    """
    if isinstance(value, str):
        raw = value.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
    elif isinstance(value, datetime):
        dt = value
    else:
        raise ValueError(f"Expected ISO-8601 datetime string or datetime, got {type(value).__name__}")

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must include an explicit timezone offset (e.g. 'Z' or '+00:00')")
    return dt.astimezone(UTC)


def normalize_utc_iso(value: datetime | str) -> str:
    """Format a timestamp as fixed-width canonical UTC ISO-8601.

    Fixed-width fractional seconds make SQLite TEXT comparisons mathematically
    identical to chronological UTC comparisons across mixed source timezones.
    """
    if isinstance(value, str) and len(value) == 32 and value.endswith("+00:00") and value[10] == "T" and value[19] == ".":
        return value
    return normalize_utc_dt(value).isoformat(timespec="microseconds")


def make_dlq_id(topic: str, partition: int, offset: int) -> str:
    """Return a deterministic, replay-safe DLQ identifier per Kafka record."""
    return f"dlq_{topic}_p{partition}_o{offset}"


class OrderEvent(BaseModel):
    """Canonical order lifecycle payload validated prior to MERGE."""

    event_id: str = Field(min_length=4, max_length=128)
    event_type: str
    order_id: str = Field(min_length=4, max_length=128)
    customer_id: str = Field(min_length=4, max_length=128)
    amount_cents: int = Field(ge=0)
    currency: str = Field(min_length=3, max_length=3)
    event_ts: datetime
    produced_at: datetime
    schema_version: int = Field(default=1, ge=1)
    payment_method: str | None = None
    region: str = "ap-south-1"

    @field_validator("event_id", "order_id", "customer_id", mode="before")
    @classmethod
    def validate_non_blank_id(cls, v: object) -> str:
        if not isinstance(v, str):
            raise ValueError("Identifier must be a string")
        stripped = v.strip()
        if len(stripped) < 4 or len(stripped) > 128:
            raise ValueError("Identifier length must be between 4 and 128 non-whitespace characters")
        return stripped

    @field_validator("amount_cents", mode="before")
    @classmethod
    def validate_strict_int_amount(cls, v: object) -> int:
        # Reject bools (True == 1 in Python) and silent float/string coercions
        if isinstance(v, bool) or not isinstance(v, int):
            raise ValueError(f"amount_cents must be a strict integer, got {type(v).__name__}")
        return v

    @field_validator("schema_version", mode="before")
    @classmethod
    def validate_strict_schema_version(cls, v: object) -> int:
        if isinstance(v, bool) or not isinstance(v, int):
            raise ValueError(f"schema_version must be a strict integer, got {type(v).__name__}")
        return v

    @field_validator("event_type")
    @classmethod
    def validate_event_type(cls, v: str) -> str:
        if v not in ALLOWED_EVENT_TYPES:
            raise ValueError(f"Unsupported event_type: {v}")
        return v

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        if not (len(v) == 3 and v.isascii() and v.isalpha() and v.isupper()):
            raise ValueError(f"Invalid ISO-4217 currency code: {v!r}")
        return v

    @field_validator("event_ts", "produced_at", mode="before")
    @classmethod
    def validate_tz_aware_utc(cls, v: object) -> datetime:
        if not isinstance(v, (str, datetime)):
            raise ValueError(f"Timestamp must be ISO-8601 string or datetime, got {type(v).__name__}")
        return normalize_utc_dt(v)


class DeadLetterEnvelope(BaseModel):
    """Structured wrapper published to orders.events.dlq on poison pill failures."""

    dlq_id: str
    original_topic: str
    original_partition: int
    original_offset: int
    raw_payload_b64: str
    error_code: ErrorCode
    error_message: str
    failed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    retry_count: int = 0

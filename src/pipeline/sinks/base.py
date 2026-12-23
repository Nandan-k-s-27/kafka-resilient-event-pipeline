"""The contract every cloud sink implements, and the row they all store."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from pydantic import ValidationError

from pipeline.broker import BrokerMessage
from pipeline.models import OrderEvent
from pipeline.serde import EventDecoder, UndecodableEvent

MAX_FUTURE_SKEW = timedelta(minutes=5)


class RowsRejected(RuntimeError):
    """The destination accepted a batch but dropped rows from it. Retrying cannot fix this."""


class CloudSink(Protocol):
    name: str

    def committed_offset(self, partition: int) -> int | None:
        """Last Kafka offset the destination holds for this partition.

        Called when a partition is assigned and again after any failed write, so it must also
        discard whatever was in flight. None means the destination does not store offsets (or
        holds nothing yet) and the consumer group's offset decides where to start.
        """
        ...

    def write_batch(self, partition: int, rows: list[dict[str, Any]], first: int, last: int) -> None:
        """Return only once the rows are durable. `first`/`last` are the Kafka offsets covered,
        including events that were skipped and so have no row."""
        ...

    def close(self) -> None: ...


def to_row(msg: BrokerMessage, decoder: EventDecoder) -> dict[str, Any] | None:
    """Build the destination row, or None for an event the core consumer sends to the DLQ."""
    try:
        obj = decoder.decode(msg.value_bytes)
        obj.pop("_dlq_replay_id", None)
        event = OrderEvent.model_validate(obj)
    except (UndecodableEvent, ValidationError):
        return None
    # Judged against the record's own timestamp, not the clock, so that every sink and every
    # replay reaches the same verdict on the same record.
    if event.event_ts > datetime.fromtimestamp(msg.timestamp_ms / 1000, UTC) + MAX_FUTURE_SKEW:
        return None
    return {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "order_id": event.order_id,
        "customer_id": event.customer_id,
        "amount_cents": event.amount_cents,
        "currency": event.currency,
        "event_ts": event.event_ts.isoformat(timespec="microseconds"),
        "produced_at": event.produced_at.isoformat(timespec="microseconds"),
        "schema_version": event.schema_version,
        "payment_method": event.payment_method,
        "region": event.region,
        "_kafka_partition": msg.partition,
        "_kafka_offset": msg.offset,
        "_ingested_at": datetime.now(UTC).isoformat(timespec="microseconds"),
    }

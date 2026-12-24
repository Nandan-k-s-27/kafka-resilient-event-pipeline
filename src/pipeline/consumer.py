"""Resilient Kafka consumer with manual offset commit, atomic idempotent MERGE,
persisted 10-minute event-time watermarks, future clock-skew protection,
exponential backoff retries, and Dead-Letter Queue (DLQ) routing.
"""

from __future__ import annotations

import base64
import json
import os
import sqlite3
import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, TypeVar

from pydantic import ValidationError

from pipeline.broker import BrokerClient, BrokerMessage
from pipeline.metrics import PipelineMetrics
from pipeline.models import REPLAY_MARKER, DeadLetterEnvelope, OrderEvent, make_dlq_id, record_time
from pipeline.serde import EventDecoder, UndecodableEvent
from pipeline.sink import BatchCommitResult, SinkBackend

# Kafka clients and brokers refuse messages over about 1 MB by default
MAX_ENVELOPE_BYTES = 950_000

T = TypeVar("T")


def _is_transient_sink_error(exc: Exception) -> bool:
    if isinstance(exc, (sqlite3.OperationalError, TimeoutError, ConnectionError, OSError)):
        return True
    # Walk the MRO: deadlocks and serialization failures subclass OperationalError. UniqueViolation
    # means that another consumer has just merged the same new event: the retry finds it and updates it.
    return any(
        cls.__module__.startswith("psycopg")
        and cls.__name__ in {"OperationalError", "InterfaceError", "UniqueViolation"}
        for cls in type(exc).__mro__
    )


def _envelope_bytes(env: DeadLetterEnvelope) -> bytes:
    """Serialize for the DLQ. Base64 adds a third, so a large poison event can outgrow its own topic."""
    data = env.model_dump_json().encode("utf-8")
    if len(data) <= MAX_ENVELOPE_BYTES:
        return data
    raw = base64.b64decode(env.raw_payload_b64)
    return env.model_copy(
        update={
            "raw_payload_b64": base64.b64encode(raw[:1024]).decode("ascii"),
            "error_message": (
                f"[only the first 1024 of {len(raw)} bytes are kept here; read the whole event from "
                f"{env.original_topic} partition {env.original_partition} offset {env.original_offset}] "
                f"{env.error_message}"
            ),
        }
    ).model_dump_json().encode("utf-8")


class ResilientOrderConsumer:
    """At-least-once consumer guaranteeing zero duplicate rows and zero poison crashes."""

    def __init__(
        self,
        broker: BrokerClient,
        sink: SinkBackend,
        topic: str = "orders.events.v1",
        dlq_topic: str = "orders.events.dlq",
        late_topic: str = "orders.events.late",
        group_id: str = "orders-mergesink-v1",
        watermark_minutes: int = 10,
        max_future_skew_minutes: int = 5,
        batch_size: int = 500,
        max_db_retries: int = 3,
        retry_backoff_s: float = 0.05,
        allow_late_dlq_replay: bool = True,
        metrics: PipelineMetrics | None = None,
        decoder: EventDecoder | None = None,
    ) -> None:
        self.broker = broker
        self.sink = sink
        self.topic = topic
        self.dlq_topic = dlq_topic
        self.late_topic = late_topic
        self.group_id = group_id
        self.watermark_delta = timedelta(minutes=watermark_minutes)
        self.max_future_skew = timedelta(minutes=max_future_skew_minutes)
        self.batch_size = batch_size
        self.max_db_retries = max_db_retries
        self.retry_backoff_s = retry_backoff_s
        self.allow_late_dlq_replay = allow_late_dlq_replay
        self.metrics = metrics if metrics is not None else PipelineMetrics(sink=sink.name)
        self.decoder = decoder if decoder is not None else EventDecoder()

        # Persisted watermarks survive a crash. process_batch reads them again for every batch
        self.partition_max_event_ts: dict[int, datetime] = self.sink.load_watermarks(
            self.group_id, self.topic
        )

        self.broker.ensure_topic(self.topic, partitions=3)
        self.broker.ensure_topic(self.dlq_topic, partitions=3)
        self.broker.ensure_topic(self.late_topic, partitions=3)

    def _parse_and_validate(
        self,
        msg: BrokerMessage,
    ) -> tuple[OrderEvent | None, str | None, DeadLetterEnvelope | None]:
        raw_b64 = base64.b64encode(msg.value_bytes).decode("ascii")
        dlq_id = make_dlq_id(msg.topic, msg.partition, msg.offset)

        try:
            obj = self.decoder.decode(msg.value_bytes)
        except UndecodableEvent as exc:
            return (
                None,
                None,
                DeadLetterEnvelope(
                    dlq_id=dlq_id,
                    original_topic=msg.topic,
                    original_partition=msg.partition,
                    original_offset=msg.offset,
                    raw_payload_b64=raw_b64,
                    error_code=exc.error_code,
                    error_message=str(exc),
                ),
            )

        replay_marker = obj.pop("_dlq_replay_id", None)
        # Only the replay CLI writes this marker, and always in this form
        is_replay = isinstance(replay_marker, str) and REPLAY_MARKER.fullmatch(replay_marker)
        replay_id = replay_marker if is_replay else None

        try:
            event = OrderEvent.model_validate(obj)
            return event, replay_id, None
        except ValidationError as exc:
            return (
                None,
                None,
                DeadLetterEnvelope(
                    dlq_id=dlq_id,
                    original_topic=msg.topic,
                    original_partition=msg.partition,
                    original_offset=msg.offset,
                    raw_payload_b64=raw_b64,
                    error_code="SCHEMA_VALIDATION_ERROR",
                    error_message=str(exc).replace("\n", " "),
                ),
            )

    def _commit_sink_with_retry(
        self,
        valid_rows: list[dict[str, Any]],
        late_rows: list[dict[str, Any]],
        next_watermarks: dict[int, datetime],
    ) -> BatchCommitResult:
        return self._with_retry(
            lambda: self.sink.commit_batch(
                valid_records=valid_rows,
                late_records=late_rows,
                group_id=self.group_id,
                topic=self.topic,
                watermarks=next_watermarks,
            )
        )

    def _current_watermarks(self) -> dict[int, datetime]:
        """Ours, or the stored ones where another consumer owned the partition and got further."""
        merged = dict(self.partition_max_event_ts)
        stored = self._with_retry(lambda: self.sink.load_watermarks(self.group_id, self.topic))
        for partition, event_ts in stored.items():
            merged[partition] = max(merged.get(partition, event_ts), event_ts)
        return merged

    def _with_retry(self, call: Callable[[], T]) -> T:
        for attempt in range(self.max_db_retries + 1):
            try:
                return call()
            except Exception as exc:
                self.metrics.commit_failures += 1
                print(
                    f"[{self.sink.name}] database call failed (attempt {attempt + 1}): {exc!r}",
                    file=sys.stderr, flush=True,
                )
                if not _is_transient_sink_error(exc) or attempt >= self.max_db_retries:
                    raise
                self.metrics.retries_total += 1
                time.sleep(self.retry_backoff_s * (2**attempt))
        raise RuntimeError("Unreachable retry loop termination")

    def process_batch(
        self,
        messages: list[BrokerMessage],
        crash_after_db_write: bool = False,
        hard_kill_after_db_write: bool = False,
    ) -> dict[str, int]:
        """Process one micro-batch: validate -> watermark -> atomic MERGE/DLQ -> commit offsets."""
        if not messages:
            return {"processed": 0, "dlq": 0, "late": 0}

        valid_rows: list[dict[str, Any]] = []
        late_rows: list[dict[str, Any]] = []
        dlq_envelopes: list[DeadLetterEnvelope] = []
        max_offsets: dict[int, int] = {}
        self.partition_max_event_ts = self._current_watermarks()
        next_watermarks: dict[int, datetime] = dict(self.partition_max_event_ts)

        for msg in messages:
            max_offsets[msg.partition] = max(max_offsets.get(msg.partition, 0), msg.offset + 1)

            evt, dlq_replay_id, dlq = self._parse_and_validate(msg)
            if dlq is not None:
                dlq_envelopes.append(dlq)
                continue

            assert evt is not None
            evt_ts = evt.event_ts
            prod_ts = evt.produced_at
            evt_ts_iso = evt_ts.isoformat(timespec="microseconds")
            prod_ts_iso = prod_ts.isoformat(timespec="microseconds")

            # Guard watermark against poisoned future timestamps (clock skew / corrupted date)
            future_cutoff = record_time(msg.timestamp_ms) + self.max_future_skew
            if evt_ts > future_cutoff:
                dlq_envelopes.append(
                    DeadLetterEnvelope(
                        dlq_id=make_dlq_id(msg.topic, msg.partition, msg.offset),
                        original_topic=msg.topic,
                        original_partition=msg.partition,
                        original_offset=msg.offset,
                        raw_payload_b64=base64.b64encode(msg.value_bytes).decode("ascii"),
                        error_code="FUTURE_TIMESTAMP_ERROR",
                        error_message=(
                            f"event_ts {evt_ts_iso} exceeds future skew guard "
                            f"{future_cutoff.isoformat()}"
                        ),
                    )
                )
                continue

            prev_max = next_watermarks.get(msg.partition)
            if prev_max is None or evt_ts > prev_max:
                next_watermarks[msg.partition] = evt_ts
                prev_max = evt_ts

            watermark = prev_max - self.watermark_delta
            is_authorized_replay = bool(dlq_replay_id and self.allow_late_dlq_replay)

            if evt_ts < watermark and not is_authorized_replay:
                lateness_sec = (watermark - evt_ts).total_seconds()
                late_rows.append(
                    {
                        "event_id": evt.event_id,
                        "event_type": evt.event_type,
                        "order_id": evt.order_id,
                        "customer_id": evt.customer_id,
                        "amount_cents": evt.amount_cents,
                        "currency": evt.currency,
                        "event_ts": evt_ts_iso,
                        "produced_at": prod_ts_iso,
                        "watermark_ts": watermark.isoformat(timespec="microseconds"),
                        "lateness_seconds": round(lateness_sec, 3),
                        "partition_id": msg.partition,
                        "kafka_offset": msg.offset,
                        "schema_version": evt.schema_version,
                        "payment_method": evt.payment_method,
                        "region": evt.region,
                    }
                )
            else:
                valid_rows.append(
                    {
                        "event_id": evt.event_id,
                        "event_type": evt.event_type,
                        "order_id": evt.order_id,
                        "customer_id": evt.customer_id,
                        "amount_cents": evt.amount_cents,
                        "currency": evt.currency,
                        "event_ts": evt_ts_iso,
                        "produced_at": prod_ts_iso,
                        "_produced_dt": prod_ts,
                        "partition_id": msg.partition,
                        "kafka_offset": msg.offset,
                        "schema_version": evt.schema_version,
                        "payment_method": evt.payment_method,
                        "region": evt.region,
                        "is_late_within_wm": evt_ts < prev_max,
                    }
                )

        # 1. Atomically commit valid MERGE + late quarantine + watermarks (with backoff retries)
        changed_watermarks = {
            p: ts
            for p, ts in next_watermarks.items()
            if self.partition_max_event_ts.get(p) != ts
        }
        commit_res = self._commit_sink_with_retry(valid_rows, late_rows, changed_watermarks)

        # Advance in-memory watermark ONLY after the DB transaction durably commits
        self.partition_max_event_ts = next_watermarks
        for partition, event_ts in next_watermarks.items():
            self.metrics.record_watermark(partition, event_ts)

        # 2. Emit late events to their original partition on the late topic. A redelivered one is sent
        # again: we may have died after the database commit and before sending it the first time.
        to_emit = set(commit_res.late_offsets_to_emit)
        new_late_emitted = 0
        for lr in late_rows:
            if (lr["partition_id"], lr["kafka_offset"]) in to_emit:
                self.broker.produce(
                    self.late_topic,
                    lr["order_id"],
                    json.dumps(lr, separators=(",", ":")).encode("utf-8"),
                    partition=int(lr["partition_id"]),
                )
                new_late_emitted += 1

        # 3. Publish poison pills to Dead-Letter Queue topic BEFORE committing source offsets
        for env in dlq_envelopes:
            self.broker.produce(
                self.dlq_topic,
                env.dlq_id,
                _envelope_bytes(env),
            )
        if dlq_envelopes or new_late_emitted > 0:
            self.broker.flush()

        # Measure true end-to-end latency AFTER durable DB commit + side-output flushes
        commit_done_dt = datetime.now(UTC)
        for row in valid_rows:
            latency_ms = max(0.01, (commit_done_dt - row["_produced_dt"]).total_seconds() * 1000.0)
            self.metrics.record_latency(latency_ms)

        # Update conservation counters atomically so a scrape never sees a half-counted batch
        self.metrics.record_batch(
            rows_in=len(messages),
            inserted=commit_res.merge_stats.inserted,
            updated=commit_res.merge_stats.updated,
            duplicates=commit_res.merge_stats.duplicates + commit_res.late_duplicates_deduped,
            late=len(commit_res.newly_quarantined_ids),
            dlq=len(dlq_envelopes),
        )

        # Chaos hooks: simulate crash/SIGKILL AFTER durable DB write, BEFORE offset commit!
        if hard_kill_after_db_write:
            os._exit(137)
        if crash_after_db_write:
            raise RuntimeError("CHAOS_INJECTED_CRASH_BEFORE_OFFSET_COMMIT")

        # 4. Manual synchronous offset commit ONLY after durable DB + DLQ completion
        self.broker.commit_offsets(self.topic, self.group_id, max_offsets)
        self.metrics.batches_committed += 1
        return {
            "processed": len(valid_rows),
            "dlq": len(dlq_envelopes),
            "late": len(commit_res.newly_quarantined_ids),
        }

    def drain_all(
        self,
        max_batches: int | None = None,
        crash_on_batch: int | None = None,
        hard_kill_on_batch: int | None = None,
    ) -> PipelineMetrics:
        """Consume until topic lag hits 0 across all partitions (or chaos hook fires)."""
        if self.metrics.started_at_epoch <= 0.0:
            self.metrics.started_at_epoch = time.perf_counter()
        batch_num = 0
        while True:
            if max_batches is not None and batch_num >= max_batches:
                break
            msgs = self.broker.poll_batch(
                self.topic, self.group_id, max_messages=self.batch_size, timeout_s=0.01
            )
            if not msgs:
                self._refresh_lag()
                if sum(self.metrics.partition_lag.values()) == 0:
                    break
                continue
            batch_num += 1
            should_crash = crash_on_batch is not None and batch_num == crash_on_batch
            should_kill = hard_kill_on_batch is not None and batch_num == hard_kill_on_batch
            self.process_batch(
                msgs,
                crash_after_db_write=should_crash,
                hard_kill_after_db_write=should_kill,
            )

        self.metrics.finished_at_epoch = time.perf_counter()
        self._refresh_lag()
        return self.metrics

    def _refresh_lag(self) -> None:
        self.metrics.record_offsets(self.broker.get_offsets(self.topic, self.group_id))

    def run_until_stopped(
        self,
        stop_event: threading.Event,
        drain_after_stop: bool = True,
        poll_timeout_s: float = 0.02,
        lag_refresh_s: float = 5.0,
    ) -> PipelineMetrics:
        """Continuously consume alongside a live producer until stop_event is set."""
        self.metrics.started_at_epoch = time.perf_counter()
        # Freshness is measured from startup until the first write, so a silent topic still alerts
        self.metrics.mark_sink_write()
        next_lag_refresh = 0.0
        while not stop_event.is_set():
            self.metrics.beat()
            if time.monotonic() >= next_lag_refresh:
                # Keeps the Prometheus lag and throughput gauges live, not just set at shutdown
                try:
                    self._refresh_lag()
                except Exception as exc:
                    # Only a gauge depends on this. Reading and writing have their own error handling
                    print(f"[{self.sink.name}] lag check failed: {exc}", file=sys.stderr, flush=True)
                self.metrics.finished_at_epoch = time.perf_counter()
                next_lag_refresh = time.monotonic() + lag_refresh_s
            msgs = self.broker.poll_batch(
                self.topic, self.group_id, max_messages=self.batch_size, timeout_s=poll_timeout_s
            )
            if msgs:
                self.process_batch(msgs)
        if drain_after_stop:
            self.drain_all()
        else:
            self.metrics.finished_at_epoch = time.perf_counter()
            self._refresh_lag()
        return self.metrics

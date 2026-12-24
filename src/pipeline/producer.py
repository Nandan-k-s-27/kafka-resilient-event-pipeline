"""Controlled-rate Order event replay producer (synthetic or JSONL log) with fault injection."""

from __future__ import annotations

import json
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pipeline.broker import BrokerClient, LocalPartitionedBroker
from pipeline.models import ALLOWED_EVENT_TYPES
from pipeline.schema_registry import register_schema_with_registry, serialize_avro_wire

# Turns a valid event into record bytes. The default is JSON; see `avro_encoder` for Avro.
Encoder = Callable[[dict[str, Any]], bytes]


def json_encoder(event: dict[str, Any]) -> bytes:
    return json.dumps(event, separators=(",", ":")).encode("utf-8")


def avro_encoder(registry_url: str, subject: str, schema: dict[str, Any]) -> Encoder:
    """Register `schema` (the registry refuses a breaking one) and frame events with its id."""
    schema_id = register_schema_with_registry(
        registry_url, subject, schema, compatibility="BACKWARD_TRANSITIVE"
    )
    return lambda event: serialize_avro_wire(event, schema, schema_id)


EVENT_TYPES = sorted(ALLOWED_EVENT_TYPES)
CURRENCIES = ["USD", "INR", "EUR", "GBP"]
PAYMENT_METHODS = ["card", "upi", "bank_transfer", None]


def build_valid_event(
    seq: int,
    rng: random.Random,
    base_ts: datetime,
    schema_version: int = 1,
    late_beyond_watermark: bool = False,
    produced_at: datetime | None = None,
) -> dict[str, Any]:
    event_id = f"evt_{seq:08d}"
    order_id = f"ord_{rng.randint(100000, 999999)}"
    customer_id = f"cus_{rng.randint(1000, 9999)}"

    if late_beyond_watermark:
        # 12-20 minutes behind current event-time frontier (crosses 10-minute watermark)
        event_dt = base_ts - timedelta(minutes=rng.randint(12, 20))
    else:
        # Normal jitter within 0-45 seconds behind event-time frontier
        event_dt = base_ts - timedelta(seconds=rng.randint(0, 45))

    prod_dt = produced_at if produced_at is not None else datetime.now(UTC)
    payload: dict[str, Any] = {
        "event_id": event_id,
        "event_type": rng.choice(EVENT_TYPES),
        "order_id": order_id,
        "customer_id": customer_id,
        "amount_cents": rng.randint(500, 150000),
        "currency": rng.choice(CURRENCIES),
        "event_ts": event_dt.isoformat(),
        "produced_at": prod_dt.isoformat(),
        "schema_version": schema_version,
    }
    if schema_version >= 2:
        payload["payment_method"] = rng.choice(PAYMENT_METHODS)
        payload["region"] = rng.choice(["ap-south-1", "us-east-1", "eu-west-1"])
    return payload


def inject_malformed_payload(seq: int, rng: random.Random) -> tuple[str, bytes, str]:
    """Generate realistic poison pill payloads covering recoverable, unrecoverable,
    and clock-skew failure modes.

    Returns `(key, raw_bytes, poison_kind)`.
    """
    kind = seq % 6
    key = f"poison_{seq:08d}"
    now_iso = datetime.now(UTC).isoformat()

    if kind == 0:
        # Unrecoverable truncated JSON syntax
        return key, b'{"event_id": "evt_broken", "amount_cents": ', "truncated_json"
    if kind == 1:
        # Recoverable negative monetary amount violating domain constraint
        bad = {
            "event_id": f"evt_bad_amt_{seq:08d}",
            "event_type": "order.paid",
            "order_id": f"ord_bad_{seq:06d}",
            "customer_id": "cus_1001",
            "amount_cents": -4200,
            "currency": "USD",
            "event_ts": now_iso,
            "produced_at": now_iso,
        }
        return key, json.dumps(bad).encode("utf-8"), "negative_amount"
    if kind == 2:
        # Recoverable missing required field `customer_id`
        bad2 = {
            "event_id": f"evt_missing_cust_{seq:08d}",
            "event_type": "order.created",
            "order_id": f"ord_nocust_{seq:06d}",
            "amount_cents": 1999,
            "currency": "USD",
            "event_ts": now_iso,
            "produced_at": now_iso,
        }
        return key, json.dumps(bad2).encode("utf-8"), "missing_customer_id"
    if kind == 3:
        # Recoverable lowercase ISO currency code
        bad3 = {
            "event_id": f"evt_bad_curr_{seq:08d}",
            "event_type": "order.created",
            "order_id": f"ord_curr_{seq:06d}",
            "customer_id": "cus_2002",
            "amount_cents": 3499,
            "currency": "inr",
            "event_ts": now_iso,
            "produced_at": now_iso,
        }
        return key, json.dumps(bad3).encode("utf-8"), "lowercase_currency"
    if kind == 4:
        # Unrecoverable non-object JSON payload (array)
        return key, b'["unexpected", "array", 123]', "non_object_json"
    # Future clock-skewed timestamp (+24 hours) that must NOT poison the watermark
    future_iso = (datetime.now(UTC) + timedelta(hours=24)).isoformat()
    bad5 = {
        "event_id": f"evt_future_ts_{seq:08d}",
        "event_type": "order.paid",
        "order_id": f"ord_fut_{seq:06d}",
        "customer_id": "cus_3003",
        "amount_cents": 7500,
        "currency": "USD",
        "event_ts": future_iso,
        "produced_at": now_iso,
    }
    return key, json.dumps(bad5).encode("utf-8"), "future_timestamp_skew"


def _choose_exact_indices(total: int, count: int, rng: random.Random, reserved: set[int]) -> set[int]:
    candidates = [i for i in range(total) if i not in reserved]
    if count <= 0 or not candidates:
        return set()
    return set(rng.sample(candidates, min(count, len(candidates))))


def replay_events(
    broker: BrokerClient,
    topic: str,
    total_events: int,
    rate_eps: float = 0.0,
    duplicate_rate: float = 0.0,
    malformed_rate: float = 0.0,
    late_rate: float = 0.0,
    exact_fault_counts: bool = False,
    schema_version: int = 1,
    seed: int = 42,
    batch_size: int = 500,
    encode: Encoder = json_encoder,
    first_seq: int = 1,
) -> dict[str, Any]:
    """Produce a controlled stream with deterministic fault injection.

    Stamps `produced_at` at send-time per batch (not upfront during list creation)
    so end-to-end latency reflects real broker+consumer+sink latency rather than
    pre-produce serialization buffering.
    """
    broker.ensure_topic(topic, partitions=3)
    rng = random.Random(seed)
    base_ts = datetime.now(UTC)

    dup_indices: set[int] = set()
    malformed_indices: set[int] = set()
    late_indices: set[int] = set()
    if exact_fault_counts:
        # Reserve slot 0 as valid so duplicate injection always has history to replay
        reserved: set[int] = {0}
        mal_n = round(total_events * malformed_rate)
        late_n = round(total_events * late_rate)
        dup_n = round(total_events * duplicate_rate)
        malformed_indices = _choose_exact_indices(total_events, mal_n, rng, reserved)
        reserved |= malformed_indices
        late_indices = _choose_exact_indices(total_events, late_n, rng, reserved)
        reserved |= late_indices
        dup_indices = _choose_exact_indices(total_events, dup_n, rng, reserved)

    valid_history: list[tuple[str, bytes]] = []
    valid_count = 0
    duplicate_count = 0
    malformed_count = 0
    late_count = 0
    poison_breakdown: dict[str, int] = {}
    seq = first_seq  # event ids are derived from this, so separate runs need separate ranges
    malformed_seq = first_seq - 1

    t_start = time.perf_counter()
    pending_batch: list[tuple[str | None, bytes]] = []

    def _flush_pending() -> None:
        if not pending_batch:
            return
        if isinstance(broker, LocalPartitionedBroker) and rate_eps <= 0:
            broker.produce_batch(topic, pending_batch)
        else:
            for k, raw in pending_batch:
                broker.produce(topic, k, raw)
        pending_batch.clear()

    for idx in range(total_events):
        send_now = datetime.now(UTC)

        should_dup = (
            (idx in dup_indices)
            if exact_fault_counts
            else (bool(valid_history) and duplicate_rate > 0 and rng.random() < duplicate_rate)
        )
        if should_dup and valid_history:
            dup_key, dup_bytes = rng.choice(valid_history)
            pending_batch.append((dup_key, dup_bytes))
            duplicate_count += 1
        else:
            should_mal = (
                (idx in malformed_indices)
                if exact_fault_counts
                else (malformed_rate > 0 and rng.random() < malformed_rate)
            )
            if should_mal:
                key, raw_bytes, pkind = inject_malformed_payload(malformed_seq, rng)
                pending_batch.append((key, raw_bytes))
                malformed_count += 1
                malformed_seq += 1
                poison_breakdown[pkind] = poison_breakdown.get(pkind, 0) + 1
            else:
                is_late = (
                    (idx in late_indices)
                    if exact_fault_counts
                    else (late_rate > 0 and rng.random() < late_rate)
                )
                evt = build_valid_event(
                    seq=seq,
                    rng=rng,
                    base_ts=base_ts + timedelta(milliseconds=min(idx + 1, 10_000)),
                    schema_version=schema_version,
                    late_beyond_watermark=is_late,
                    produced_at=send_now,
                )
                raw_bytes = encode(evt)
                key = evt["order_id"]
                pending_batch.append((key, raw_bytes))
                if len(valid_history) < 2000:
                    valid_history.append((key, raw_bytes))
                valid_count += 1
                if is_late:
                    late_count += 1
                seq += 1

        if rate_eps > 0:
            _flush_pending()
            target_elapsed = (idx + 1) / rate_eps
            actual_elapsed = time.perf_counter() - t_start
            if target_elapsed > actual_elapsed:
                time.sleep(target_elapsed - actual_elapsed)
        elif len(pending_batch) >= batch_size:
            _flush_pending()

    _flush_pending()
    broker.flush()
    elapsed_s = max(0.001, time.perf_counter() - t_start)

    return {
        "total_messages_produced": total_events,
        "valid_unique_intended": valid_count,
        "injected_duplicates": duplicate_count,
        "injected_malformed": malformed_count,
        "poison_breakdown": poison_breakdown,
        "injected_late_beyond_wm": late_count,
        "elapsed_seconds": round(elapsed_s, 4),
        "produce_rate_eps": round(total_events / elapsed_s, 2),
    }


def replay_events_from_jsonl(
    broker: BrokerClient,
    topic: str,
    input_path: Path,
    rate_eps: float = 0.0,
    restamp_produced_at: bool = True,
    batch_size: int = 500,
    encode: Encoder = json_encoder,
) -> dict[str, Any]:
    """Replay a real JSONL event log file onto Kafka/WAL at a controlled rate.

    Preserves malformed lines verbatim so downstream poison-pill/DLQ paths are
    exercised realistically. An object that `encode` cannot express is sent as JSON.
    """
    broker.ensure_topic(topic, partitions=3)
    t_start = time.perf_counter()
    sent = 0
    raw_passthrough = 0
    pending: list[tuple[str | None, bytes]] = []

    def _flush() -> None:
        if not pending:
            return
        if isinstance(broker, LocalPartitionedBroker) and rate_eps <= 0:
            broker.produce_batch(topic, pending)
        else:
            for k, val in pending:
                broker.produce(topic, k, val)
        pending.clear()

    with Path(input_path).open("rb") as f:
        for line in f:
            stripped = line.removeprefix(b"\xef\xbb\xbf" if sent == 0 else b"").strip()
            if not stripped:
                continue
            key: str | None = None
            raw_bytes: bytes
            try:
                obj = json.loads(stripped.decode("utf-8"))
                if isinstance(obj, dict):
                    if restamp_produced_at:
                        obj["produced_at"] = datetime.now(UTC).isoformat()
                    key = str(obj["order_id"]) if obj.get("order_id") is not None else None
                    try:
                        raw_bytes = encode(obj)
                    except Exception:  # each encoder has its own errors for a field that does not fit
                        raw_bytes = json_encoder(obj)
                else:
                    raw_bytes = stripped
                    raw_passthrough += 1
            except (ValueError, RecursionError):
                raw_bytes = stripped
                raw_passthrough += 1

            pending.append((key, raw_bytes))
            sent += 1

            if rate_eps > 0:
                _flush()
                target_elapsed = sent / rate_eps
                actual_elapsed = time.perf_counter() - t_start
                if target_elapsed > actual_elapsed:
                    time.sleep(target_elapsed - actual_elapsed)
            elif len(pending) >= batch_size:
                _flush()

    _flush()
    broker.flush()
    elapsed_s = max(0.001, time.perf_counter() - t_start)
    return {
        "input_file": str(input_path),
        "total_messages_produced": sent,
        "unparsed_lines_forwarded_raw": raw_passthrough,
        "elapsed_seconds": round(elapsed_s, 4),
        "produce_rate_eps": round(sent / elapsed_s, 2),
    }

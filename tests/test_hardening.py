"""Regression tests for poison pills, crash/replay correctness, and observability."""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from cli.dlq_replay import replay_dlq_messages
from pipeline.broker import LocalPartitionedBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.sink import SqliteMergeSink

TOPIC = "orders.events.v1"
DLQ = "orders.events.dlq"
SRC = Path(__file__).resolve().parents[1] / "src"


def _event(event_id: str = "evt_0001", ts: datetime | None = None, **overrides: object) -> bytes:
    now = datetime.now(UTC)
    payload = {
        "event_id": event_id,
        "event_type": "order.paid",
        "order_id": "ord_0001",
        "customer_id": "cus_1001",
        "amount_cents": 100,
        "currency": "USD",
        "event_ts": (ts or now).isoformat(),
        "produced_at": now.isoformat(),
    }
    payload.update(overrides)
    return json.dumps(payload).encode("utf-8")


@pytest.fixture
def pipeline(tmp_path: Path):
    broker = LocalPartitionedBroker(tmp_path / "broker")
    sink = SqliteMergeSink(tmp_path / "sink.db")
    yield broker, sink
    sink.close()
    broker.close()


@pytest.mark.parametrize(
    "payload",
    [
        _event(amount_cents=2**70),
        _event(schema_version=2**40),
        _event(event_ts="0001-01-01T00:00:00+00:00"),
        _event(event_ts="0001-01-01T00:00:00+05:30"),
        _event(region="\ud800"),
        _event(region="x" * 33),
        _event(payment_method="x" * 65),
        _event(payment_method="a\x00b"),
        b"[" * 200_000,
    ],
    ids=[
        "int64-overflow",
        "int32-overflow",
        "year-one",
        "year-one-offset",
        "lone-surrogate",
        "long-region",
        "long-payment-method",
        "nul-byte",
        "deep-nesting",
    ],
)
def test_poison_pill_goes_to_dlq_and_does_not_block_partition(pipeline, payload: bytes) -> None:
    broker, sink = pipeline
    broker.produce(TOPIC, "a", payload, partition=0)
    broker.produce(TOPIC, "b", _event("evt_good"), partition=0)

    metrics = ResilientOrderConsumer(broker, sink).drain_all()

    assert (metrics.dlq_routed, metrics.rows_inserted) == (1, 1)


def test_redelivery_of_processed_events_is_not_quarantined_as_late(pipeline) -> None:
    broker, sink = pipeline
    now = datetime.now(UTC)
    for i, minutes_ago in enumerate((60, 30, 0)):
        ts = now - timedelta(minutes=minutes_ago)
        broker.produce(TOPIC, "a", _event(f"evt_{i:04d}", ts), partition=0)

    with pytest.raises(RuntimeError, match="CHAOS"):
        ResilientOrderConsumer(broker, sink).drain_all(crash_on_batch=1)
    metrics = ResilientOrderConsumer(broker, sink).drain_all()

    assert metrics.late_quarantined == 0
    assert metrics.duplicates_deduped == 3
    assert metrics.conservation_ok
    assert sink.get_summary_counts()["late_quarantined_events"] == 0


def test_torn_tail_from_killed_writer_is_ignored_then_repaired(tmp_path: Path) -> None:
    writer = LocalPartitionedBroker(tmp_path)
    writer.produce("t", "k", b"first", partition=0)
    with (tmp_path / "t" / "partition-0.jsonl").open("ab") as f:
        f.write(b'{"offset":1,"ts_')

    reader = LocalPartitionedBroker(tmp_path)
    assert [m.value_bytes for m in reader.read_all_messages("t")] == [b"first"]
    assert reader.get_lag("t", "g")[0] == 1
    assert len(reader.poll_batch("t", "g")) == 1

    assert reader.produce("t", "k", b"second", partition=0) == (0, 1)
    assert [m.value_bytes for m in reader.read_all_messages("t")] == [b"first", b"second"]
    writer.close()
    reader.close()


def test_concurrent_processes_assign_unique_offsets(tmp_path: Path) -> None:
    code = (
        "import sys; sys.path.insert(0, sys.argv[1]); "
        "from pathlib import Path; from pipeline.broker import LocalPartitionedBroker; "
        "b = LocalPartitionedBroker(Path(sys.argv[2])); "
        "[b.produce('t', 'k', b'x', partition=0) for _ in range(150)]"
    )
    procs = [subprocess.Popen([sys.executable, "-c", code, str(SRC), str(tmp_path)]) for _ in range(4)]
    assert [p.wait(timeout=60) for p in procs] == [0, 0, 0, 0]

    offsets = [m.offset for m in LocalPartitionedBroker(tmp_path).read_all_messages("t")]
    assert offsets == list(range(600))


def test_failed_replay_delivery_is_not_marked_replayed(pipeline) -> None:
    broker, sink = pipeline
    broker.produce(TOPIC, "a", _event(amount_cents=-5), partition=0)
    ResilientOrderConsumer(broker, sink).drain_all()

    def failing_flush() -> None:
        raise RuntimeError("delivery failed")

    broker.flush = failing_flush
    with pytest.raises(RuntimeError, match="delivery failed"):
        replay_dlq_messages(broker, sink)

    assert sink.get_replayed_dlq_ids() == set()


def test_replay_skips_foreign_records_and_duplicate_envelopes(pipeline) -> None:
    broker, sink = pipeline
    broker.produce(TOPIC, "a", _event(amount_cents=-5), partition=0)
    ResilientOrderConsumer(broker, sink).drain_all()
    envelope = broker.read_all_messages(DLQ)[0].value_bytes
    broker.produce(DLQ, "junk", b"not an envelope")
    broker.produce(DLQ, "dup", envelope)

    stats = replay_dlq_messages(broker, sink)

    assert stats["invalid_envelopes"] == 1
    assert stats["repaired_and_replayed"] == 1
    assert stats["skipped_already_replayed"] == 1


def test_long_running_consumer_exposes_lag_and_staleness(pipeline) -> None:
    broker, sink = pipeline
    broker.produce(TOPIC, "a", _event(), partition=0)
    consumer = ResilientOrderConsumer(broker, sink)
    stop = threading.Event()
    thread = threading.Thread(target=consumer.run_until_stopped, args=(stop,))
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while consumer.metrics.rows_in < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        live = consumer.metrics.export_prometheus_text()
    finally:
        stop.set()
        thread.join(timeout=10)

    assert 'pipeline_consumer_lag{sink="sqlite",partition="0"}' in live
    assert 'pipeline_freshness_staleness_seconds{sink="sqlite"}' in live

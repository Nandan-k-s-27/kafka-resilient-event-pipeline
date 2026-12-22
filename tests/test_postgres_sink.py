"""PostgreSQL sink integration tests. Set PIPELINE_TEST_PG_DSN to a disposable database."""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from pipeline.broker import LocalPartitionedBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.producer import replay_events
from pipeline.sink import PostgresMergeSink, SqliteMergeSink

DSN = os.environ.get("PIPELINE_TEST_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="PIPELINE_TEST_PG_DSN not set")

INIT_SQL = Path(__file__).resolve().parents[1] / "sql" / "postgres_init.sql"


@pytest.fixture
def sink():
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(INIT_SQL.read_text(encoding="utf-8"))
        conn.execute(
            "TRUNCATE processed_events, late_events_quarantine, consumer_watermarks, dlq_replay_audit"
        )
    pg = PostgresMergeSink(DSN)
    yield pg
    pg.close()


def test_crash_replay_is_idempotent(sink: PostgresMergeSink, tmp_path: Path) -> None:
    broker = LocalPartitionedBroker(tmp_path)
    replay_events(
        broker, "orders.events.v1", total_events=600, duplicate_rate=0.05, malformed_rate=0.02,
        late_rate=0.05, exact_fault_counts=True, seed=9,
    )
    with pytest.raises(RuntimeError, match="CHAOS"):
        ResilientOrderConsumer(broker, sink).drain_all(crash_on_batch=1)
    before = sink.get_summary_counts()

    metrics = ResilientOrderConsumer(broker, sink).drain_all()
    summary = sink.get_summary_counts()

    # Reference: the same log consumed once, crash-free, by the SQLite sink
    reference = SqliteMergeSink(tmp_path / "reference.db")
    ResilientOrderConsumer(broker, reference, group_id="reference").drain_all()
    expected = reference.get_summary_counts()
    reference.close()

    assert metrics.conservation_ok
    assert before["processed_unique_events"] > 0
    assert expected["late_quarantined_events"] > 0
    for key in ("processed_unique_events", "late_quarantined_events"):
        assert summary[key] == expected[key], key
    broker.close()


def test_reads_do_not_leave_a_transaction_open(sink: PostgresMergeSink) -> None:
    from psycopg.pq import TransactionStatus

    sink.load_watermarks("g", "t")
    sink.get_summary_counts()
    sink.get_dlq_audit_map()
    sink.get_replayed_dlq_ids()

    assert sink._conn.info.transaction_status == TransactionStatus.IDLE


def test_merge_keeps_newest_version_and_audit_upserts(sink: PostgresMergeSink) -> None:
    now = datetime.now(UTC)

    def row(ts: datetime, amount: int) -> dict:
        return {
            "event_id": "evt_pg01", "event_type": "order.paid", "order_id": "ord_0001",
            "customer_id": "cus_1001", "amount_cents": amount, "currency": "USD",
            "event_ts": ts.isoformat(), "produced_at": ts.isoformat(),
            "partition_id": 0, "kafka_offset": 1,
        }

    assert sink.merge_events([row(now, 100)]).inserted == 1
    assert sink.merge_events([row(now + timedelta(seconds=1), 200)]).updated == 1
    assert sink.merge_events([row(now - timedelta(seconds=1), 50)]).duplicates == 1

    for status in ("UNRECOVERABLE", "REPLAYED"):
        sink.record_dlq_replay("dlq_x", "t", 0, 0, "MALFORMED_JSON", "m", status)
    assert sink.get_dlq_audit_map() == {"dlq_x": "REPLAYED"}

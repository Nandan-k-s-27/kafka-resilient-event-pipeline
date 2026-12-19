"""Unit, edge-case, and chaos integration tests for the resilient Kafka pipeline."""

from __future__ import annotations

import base64
import json
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from cli.dlq_replay import repair_dlq_payload, replay_dlq_messages
from monitoring.freshness_check import evaluate_freshness
from pipeline.broker import BrokerMessage, LocalPartitionedBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.models import DeadLetterEnvelope, OrderEvent, make_dlq_id
from pipeline.producer import replay_events, replay_events_from_jsonl
from pipeline.schema_registry import (
    check_avro_backward_compatibility,
    check_avro_backward_transitive,
    decode_confluent_wire_bytes,
    encode_confluent_wire_bytes,
    load_schema,
    validate_record_against_avro_schema,
)
from pipeline.sink import SqliteMergeSink
from scripts.run_chaos_suite import (
    run_chaos_1_kill_mid_batch,
    run_chaos_2_duplicates,
    run_chaos_3_malformed_and_dlq_replay,
    run_chaos_4_burst_ceiling,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_event_dict(
    event_id: str = "evt_0001",
    order_id: str = "ord_0001",
    amount_cents: int = 1000,
    event_type: str = "order.created",
    currency: str = "USD",
    event_ts: str | None = None,
    produced_at: str | None = None,
    schema_version: int = 1,
) -> dict:
    now = datetime.now(UTC).isoformat()
    return {
        "event_id": event_id,
        "event_type": event_type,
        "order_id": order_id,
        "customer_id": "cus_1001",
        "amount_cents": amount_cents,
        "currency": currency,
        "event_ts": event_ts or now,
        "produced_at": produced_at or now,
        "schema_version": schema_version,
    }


def test_schema_registry_backward_compatibility_gate() -> None:
    v1 = load_schema(PROJECT_ROOT / "schemas" / "order_event_v1.avsc")
    v2_compat = load_schema(PROJECT_ROOT / "schemas" / "order_event_v2_compatible.avsc")
    v2_break = load_schema(PROJECT_ROOT / "schemas" / "order_event_v2_breaking.avsc")

    assert check_avro_backward_compatibility(v1, v2_compat).compatible is True
    assert check_avro_backward_transitive([v1, v2_compat], v2_compat).compatible is True

    bad = check_avro_backward_compatibility(v1, v2_break)
    assert bad.compatible is False
    assert len(bad.errors) >= 2


def test_schema_registry_edge_cases() -> None:
    base = {
        "type": "record",
        "name": "OrderEvent",
        "namespace": "com.shop.v1",
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW", "PAID"]}},
        ],
    }

    # Namespace change must fail
    ns_change = {**base, "namespace": "com.shop.v2"}
    assert check_avro_backward_compatibility(base, ns_change).compatible is False

    # Bad union default (does NOT match first branch `null`) must fail
    bad_union_default = {
        **base,
        "fields": [
            *base["fields"],
            {"name": "note", "type": ["null", "string"], "default": "wrong-first-branch"},
        ],
    }
    assert check_avro_backward_compatibility(base, bad_union_default).compatible is False

    # Removed enum symbol must fail
    bad_enum = {
        **base,
        "fields": [
            {"name": "id", "type": "string"},
            {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["NEW"]}},
        ],
    }
    assert check_avro_backward_compatibility(base, bad_enum).compatible is False

    # Field rename WITH alias is BACKWARD compatible
    renamed_with_alias = {
        **base,
        "fields": [
            {"name": "order_id", "type": "string", "aliases": ["id"]},
            base["fields"][1],
        ],
    }
    assert check_avro_backward_compatibility(base, renamed_with_alias).compatible is True

    # Confluent wire format framing round-trip
    framed = encode_confluent_wire_bytes(42, b"\x01\x02\x03")
    sid, payload = decode_confluent_wire_bytes(framed)
    assert sid == 42 and payload == b"\x01\x02\x03"


def test_order_event_and_avro_contract_parity() -> None:
    v1 = load_schema(PROJECT_ROOT / "schemas" / "order_event_v1.avsc")
    v2 = load_schema(PROJECT_ROOT / "schemas" / "order_event_v2_compatible.avsc")
    ev1 = _make_event_dict(schema_version=1)
    ev2 = {**_make_event_dict(schema_version=2), "payment_method": None, "region": "ap-south-1"}
    assert validate_record_against_avro_schema(ev1, v1) == []
    assert validate_record_against_avro_schema(ev2, v2) == []
    assert validate_record_against_avro_schema({**ev2, "payment_method": "upi"}, v2) == []

    # Strict validation rejects bools, numeric coercion, numeric currency, blank IDs, naive timestamps
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**ev1, "amount_cents": True})
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**ev1, "amount_cents": "500"})
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**ev1, "currency": "123"})
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**ev1, "customer_id": "     "})
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**ev1, "event_ts": "2026-12-19T10:00:00"})


def test_local_broker_fair_polling_skew_and_thread_safety(tmp_path: Path) -> None:
    broker = LocalPartitionedBroker(tmp_path / "broker")
    broker.ensure_topic("orders.events.v1", partitions=3)

    # All 500 messages placed on partition 1 only -> poll_batch(500) must still return all 500
    for i in range(500):
        broker.produce("orders.events.v1", f"k{i}", b"{}", partition=1)
    msgs = broker.poll_batch("orders.events.v1", "g1", max_messages=500)
    assert len(msgs) == 500
    assert all(m.partition == 1 for m in msgs)

    # Concurrent multi-threaded producers must assign strictly unique monotonic offsets
    broker2 = LocalPartitionedBroker(tmp_path / "broker_mt")

    def writer(tid: int) -> None:
        for i in range(100):
            broker2.produce("t", f"key_{tid}_{i}", f"{tid}:{i}".encode("utf-8"))

    threads = [threading.Thread(target=writer, args=(t,)) for t in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    all_msgs = broker2.read_all_messages("t")
    assert len(all_msgs) == 400
    seen_pairs = {(m.partition, m.offset) for m in all_msgs}
    assert len(seen_pairs) == 400


def test_watermark_persistence_and_future_clock_skew_guard(tmp_path: Path) -> None:
    broker = LocalPartitionedBroker(tmp_path / "broker")
    sink = SqliteMergeSink(tmp_path / "sink.db")

    now = datetime.now(UTC)
    # 1. Poison future event (+24h) on partition 0 must NOT poison watermark
    fut = _make_event_dict(
        event_id="evt_future",
        event_ts=(now + timedelta(hours=24)).isoformat(),
        produced_at=now.isoformat(),
    )
    valid_now = _make_event_dict(
        event_id="evt_current",
        event_ts=now.isoformat(),
        produced_at=now.isoformat(),
    )
    broker.produce("orders.events.v1", "ord_a", json.dumps(fut).encode("utf-8"), partition=0)
    broker.produce("orders.events.v1", "ord_b", json.dumps(valid_now).encode("utf-8"), partition=0)

    c1 = ResilientOrderConsumer(broker, sink, watermark_minutes=10, max_future_skew_minutes=5)
    m1 = c1.drain_all()
    assert m1.dlq_routed == 1
    assert m1.rows_inserted == 1
    assert m1.late_quarantined == 0
    assert m1.conservation_ok is True

    # 2. Restart a brand-new consumer instance -> must reload persisted watermark from sink
    late_old = _make_event_dict(
        event_id="evt_late_after_restart",
        event_ts=(now - timedelta(minutes=25)).isoformat(),
        produced_at=now.isoformat(),
    )
    broker.produce("orders.events.v1", "ord_c", json.dumps(late_old).encode("utf-8"), partition=0)
    c2 = ResilientOrderConsumer(broker, sink, watermark_minutes=10)
    m2 = c2.drain_all()
    assert m2.late_quarantined == 1
    assert m2.rows_inserted == 0

    # Verify late event landed on its original partition (0), NOT a leaked loop variable
    late_msgs = broker.read_all_messages("orders.events.late")
    assert len(late_msgs) == 1
    assert late_msgs[0].partition == 0
    sink.close()


def test_late_event_partition_routing_and_dedup(tmp_path: Path) -> None:
    broker = LocalPartitionedBroker(tmp_path / "broker")
    sink = SqliteMergeSink(tmp_path / "sink.db")
    now = datetime.now(UTC)

    # Late event on partition 0, followed by current event on partition 2 (tests leaked loop var fix!)
    fresh_p0 = _make_event_dict("evt_p0_fresh", event_ts=now.isoformat(), produced_at=now.isoformat())
    late_p0 = _make_event_dict(
        "evt_p0_late", event_ts=(now - timedelta(minutes=30)).isoformat(), produced_at=now.isoformat()
    )
    fresh_p2 = _make_event_dict("evt_p2_fresh", event_ts=now.isoformat(), produced_at=now.isoformat())
    batch = [
        BrokerMessage("orders.events.v1", 0, 0, "o1", json.dumps(fresh_p0).encode(), 0),
        BrokerMessage("orders.events.v1", 0, 1, "o2", json.dumps(late_p0).encode(), 0),
        BrokerMessage("orders.events.v1", 0, 2, "o2", json.dumps(late_p0).encode(), 0),  # dup late
        BrokerMessage("orders.events.v1", 2, 0, "o3", json.dumps(fresh_p2).encode(), 0),
    ]
    c = ResilientOrderConsumer(broker, sink, watermark_minutes=10)
    c.process_batch(batch)

    late_msgs = broker.read_all_messages("orders.events.late")
    assert len(late_msgs) == 1
    assert late_msgs[0].partition == 0
    assert c.metrics.late_quarantined == 1
    assert c.metrics.duplicates_deduped == 1
    assert c.metrics.conservation_ok is True
    sink.close()


def test_merge_out_of_order_mixed_timezone_updates_all_columns(tmp_path: Path) -> None:
    sink = SqliteMergeSink(tmp_path / "sink.db")
    # 10:00:00Z expressed in IST (+05:30) is 15:30:00+05:30
    ts_1000_ist = "2026-12-19T15:30:00+05:30"
    ts_1005_utc = "2026-12-19T10:05:00Z"
    ts_0955_utc = "2026-12-19T09:55:00Z"

    s1 = sink.merge_events(
        [
            {
                **_make_event_dict("evt_tz", amount_cents=100, event_type="order.created", event_ts=ts_1000_ist, produced_at=ts_1000_ist),
                "partition_id": 0,
                "kafka_offset": 1,
            }
        ]
    )
    assert s1.inserted == 1

    # Strictly newer 10:05Z (even though lexicographically "10:05" < "15:30"!) must overwrite ALL columns
    s2 = sink.merge_events(
        [
            {
                **_make_event_dict("evt_tz", amount_cents=999, event_type="order.paid", event_ts=ts_1005_utc, produced_at=ts_1005_utc),
                "partition_id": 0,
                "kafka_offset": 2,
            }
        ]
    )
    assert s2.updated == 1

    # Older 09:55Z must be suppressed and bump duplicate_count without overwriting payload
    s3 = sink.merge_events(
        [
            {
                **_make_event_dict("evt_tz", amount_cents=50, event_type="order.cancelled", event_ts=ts_0955_utc, produced_at=ts_0955_utc),
                "partition_id": 0,
                "kafka_offset": 3,
            }
        ]
    )
    assert s3.duplicates == 1

    conn = sink._get_conn()
    row = conn.execute(
        "SELECT event_type, amount_cents, update_count, duplicate_count FROM processed_events WHERE event_id='evt_tz'"
    ).fetchone()
    assert row == ("order.paid", 999, 2, 1)
    sink.close()


def test_dlq_deterministic_id_idempotent_replay_and_patch_file(tmp_path: Path) -> None:
    broker = LocalPartitionedBroker(tmp_path / "broker")
    sink = SqliteMergeSink(tmp_path / "sink.db")

    assert make_dlq_id("orders.events.v1", 2, 77) == make_dlq_id("orders.events.v1", 2, 77)

    # Non-integer amount_cents must NOT crash repair_dlq_payload
    bad_type = DeadLetterEnvelope(
        dlq_id="dlq_bad_type",
        original_topic="orders.events.v1",
        original_partition=0,
        original_offset=1,
        raw_payload_b64=base64.b64encode(json.dumps({**_make_event_dict(), "amount_cents": "abc"}).encode()).decode(),
        error_code="SCHEMA_VALIDATION_ERROR",
        error_message="bad amount",
    )
    fixed, reason = repair_dlq_payload(bad_type)
    assert fixed is None and "validation_still_failing" in reason

    # Aged poison pill (2 hours old!) repaired and replayed via _dlq_replay_id bypasses watermark
    now = datetime.now(UTC)
    fresh = _make_event_dict("evt_now", event_ts=now.isoformat(), produced_at=now.isoformat())
    old_bad = _make_event_dict(
        "evt_old_neg",
        event_type="order.paid",
        amount_cents=-500,
        event_ts=(now - timedelta(hours=2)).isoformat(),
        produced_at=(now - timedelta(hours=2)).isoformat(),
    )
    trunc_raw = b'{"event_id": "evt_trunc", "amount_cents": '
    broker.produce("orders.events.v1", "o1", json.dumps(fresh).encode(), partition=0)
    broker.produce("orders.events.v1", "o2", json.dumps(old_bad).encode(), partition=0)
    broker.produce("orders.events.v1", "o3", trunc_raw, partition=0)

    c1 = ResilientOrderConsumer(broker, sink, watermark_minutes=10)
    m1 = c1.drain_all()
    assert m1.rows_inserted == 1 and m1.dlq_routed == 2

    # Replay 1: negative amount repaired & replayed; truncated JSON marked UNRECOVERABLE
    r1 = replay_dlq_messages(broker, sink)
    assert r1["repaired_and_replayed"] == 1
    assert r1["unrecoverable"] == 1

    # Replay 2: already-REPLAYED item skipped!
    r2 = replay_dlq_messages(broker, sink)
    assert r2["skipped_already_replayed"] == 1
    assert r2["repaired_and_replayed"] == 0

    # Drain repaired aged event -> must land in processed_events (NOT late quarantine!)
    c2 = ResilientOrderConsumer(broker, sink, watermark_minutes=10)
    m2 = c2.drain_all()
    assert m2.rows_inserted == 1 and m2.late_quarantined == 0

    # Operator supplies manual patch for the truncated JSON record
    trunc_dlq_id = make_dlq_id("orders.events.v1", 0, 2)
    patch = {trunc_dlq_id: _make_event_dict("evt_trunc_patched", amount_cents=2500)}
    r3 = replay_dlq_messages(broker, sink, patch_map=patch)
    assert r3["repaired_and_replayed"] == 1
    c3 = ResilientOrderConsumer(broker, sink, watermark_minutes=10)
    m3 = c3.drain_all()
    assert m3.rows_inserted == 1
    assert sink.get_summary_counts()["processed_unique_events"] == 3
    sink.close()


def test_real_jsonl_log_replay_and_readonly_freshness_check(tmp_path: Path) -> None:
    # Read-only freshness check on missing paths must NOT create files/dirs
    missing_broker = tmp_path / "does_not_exist_broker"
    missing_db = tmp_path / "does_not_exist.db"
    alert = evaluate_freshness(missing_broker, missing_db)
    assert alert["status"] == "ALERT"
    assert "BROKER_OR_SINK_MISSING" in alert["alert_reasons"]
    assert not missing_broker.exists()
    assert not missing_db.exists()

    # Replay bundled real JSONL fixture
    broker = LocalPartitionedBroker(tmp_path / "broker")
    sink = SqliteMergeSink(tmp_path / "sink.db")
    sample = PROJECT_ROOT / "examples" / "sample_orders.jsonl"
    pstats = replay_events_from_jsonl(broker, "orders.events.v1", sample)
    assert pstats["total_messages_produced"] == 12
    assert pstats["unparsed_lines_forwarded_raw"] == 1

    consumer = ResilientOrderConsumer(broker, sink, watermark_minutes=10)
    metrics = consumer.drain_all()
    assert metrics.conservation_ok is True
    assert metrics.dlq_routed == 4  # lowercase curr, missing customer_id, truncated json, negative amount
    assert metrics.late_quarantined == 1
    assert metrics.duplicates_deduped == 1

    # Skew check triggers alert even if total lag threshold isn't breached
    broker.produce("orders.events.v1", "skew", b"{}", partition=2)
    skew_res = evaluate_freshness(
        tmp_path / "broker",
        tmp_path / "sink.db",
        max_lag_messages=100,
        max_partition_lag=0,
        max_staleness_seconds=60.0,
    )
    assert skew_res["partition_skew_breach"] is True
    sink.close()


def test_postgres_sql_schema_parity() -> None:
    sql_text = (PROJECT_ROOT / "sql" / "postgres_init.sql").read_text(encoding="utf-8")
    for required_token in (
        "CREATE TABLE IF NOT EXISTS processed_events",
        "CREATE TABLE IF NOT EXISTS late_events_quarantine",
        "CREATE TABLE IF NOT EXISTS consumer_watermarks",
        "CREATE TABLE IF NOT EXISTS dlq_replay_audit",
        "payment_method",
        "duplicate_count",
        "replay_attempts",
        "MERGE INTO processed_events",
    ):
        assert required_token in sql_text, f"Missing {required_token!r} in postgres_init.sql"


def test_10_minute_watermark_quarantines_only_late_events(tmp_path: Path) -> None:
    broker = LocalPartitionedBroker(tmp_path / "broker")
    sink = SqliteMergeSink(tmp_path / "sink.db")

    replay_events(
        broker,
        "orders.events.v1",
        total_events=400,
        late_rate=0.10,
        exact_fault_counts=True,
        seed=77,
    )
    consumer = ResilientOrderConsumer(broker, sink, watermark_minutes=10, batch_size=200)
    metrics = consumer.drain_all()
    summary = sink.get_summary_counts()

    assert metrics.conservation_ok is True
    assert metrics.late_quarantined == 40
    assert summary["late_quarantined_events"] == 40
    sink.close()


def test_chaos_1_consumer_kill_and_replay(tmp_path: Path) -> None:
    res = run_chaos_1_kill_mid_batch(tmp_path)
    assert res["zero_duplicate_rows"] is True
    assert res["final_lag"] == 0
    assert res["rows_in_db_before_offset_commit"] == 500
    assert res["persisted_watermark_partitions_on_crash"] == 3
    assert res["replayed_duplicate_merges_suppressed"] == 500
    assert res["row_conservation_ok"] is True


def test_chaos_2_duplicate_injection(tmp_path: Path) -> None:
    res = run_chaos_2_duplicates(tmp_path)
    assert res["row_conservation_ok"] is True
    assert res["injected_duplicates"] == 50
    assert res["duplicates_deduped_consumer"] == 50
    assert res["duplicates_deduped_db_audit"] == 50
    assert res["final_unique_rows_in_sink"] == 4950


def test_chaos_3_malformed_dlq_and_replay(tmp_path: Path) -> None:
    res = run_chaos_3_malformed_and_dlq_replay(tmp_path)
    assert res["row_conservation_pass1_ok"] is True
    assert res["row_conservation_pass2_ok"] is True
    assert res["injected_malformed"] == 10
    assert res["dlq_routed"] == 10
    assert res["dlq_repaired_and_replayed"] == 6
    assert res["dlq_unrecoverable_audited"] == 4
    assert res["second_replay_skipped_already_replayed"] == 6
    assert res["second_replay_republished"] == 0
    assert res["replayed_rows_inserted"] == 6
    assert res["watermark_protected_from_future_skew"] is True
    assert res["dlq_pending_after_triage"] == 0


def test_chaos_4_10x_burst(tmp_path: Path) -> None:
    res = run_chaos_4_burst_ceiling(tmp_path)
    assert res["row_conservation_ok"] is True
    assert res["final_lag"] == 0
    assert res["freshness_status"] == "OK"
    assert res["sustained_consume_eps"] > 100
    assert res["steady_state_concurrent"]["row_conservation_ok"] is True
    assert res["steady_state_concurrent"]["rows_in"] == 4500
    assert res["steady_state_concurrent"]["rows_inserted"] == 4500
    assert res["steady_state_concurrent"]["e2e_latency_p99_ms"] > 0.0
    assert res["steady_state_concurrent"]["final_lag"] == 0

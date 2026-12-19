# Kafka Pipeline Chaos Engineering Log (`CHAOS_LOG.md`)

Measured runs executed end-to-end by `scripts/run_chaos_suite.py` against the local
3-partition append-only WAL broker (`LocalPartitionedBroker`), manual-offset consumer,
atomic SQLite WAL idempotent `UPSERT`/`MERGE` sink, persisted 10-minute event-time watermark
(with +5m future clock-skew guard), and idempotent DLQ replay CLI.

> **Environment note:** These benchmarks ran in local WAL + SQLite mode without a live Docker daemon.
> Live Docker Compose (Apache Kafka KRaft 7.7.1 + Confluent Schema Registry + PostgreSQL 16 + Prometheus)
> uses the same `BrokerClient` and `SinkBackend` contracts; run `docker compose up -d` for live-cluster runs.

## Summary Matrix

| Chaos Scenario | Key Outcome | Invariant Verified |
| :--- | :--- | :--- |
| 1. Consumer Hard-Kill Mid-Batch | `os._exit(137)` after 500 rows + 3 partition watermarks persisted | `final_unique_rows = 1500` (0 duplicates), lag `1500` -> `0` |
| 2. 1% Duplicate Injection | 50 injected (exact), 50 deduped in DB audit | `rows_in = 5000` == `rows_out`, conservation `True` |
| 3. 0.1% Malformed + Future Skew + Watermark | 10 routed to DLQ, 6 replayed, 4 unrecoverable audited; 50 late quarantined | Future skew blocked (`True`), 2nd replay skipped `6` |
| 4A. Concurrent Steady-State Stream | **1,266.2 events/sec** end-to-end | p50 = `1562.881 ms`, p99 = `1959.251 ms`, lag = `0` |
| 4B. 10x Backlog Burst Drain Ceiling | **3,117.8 events/sec** catch-up drain | Backlog p50 = `4004.317 ms`, p99 = `4944.598 ms`, lag `15000` -> `0` |

---

## 1. Consumer Hard-Kill Mid-Batch & Offset Replay

```json
{
  "scenario": "1. Consumer Hard-Kill Mid-Batch & Offset Replay",
  "kill_mechanism": "os._exit(137) after atomic DB+watermark commit, before offset commit",
  "exit_code": 137,
  "events_produced": 1500,
  "rows_in_db_before_offset_commit": 500,
  "persisted_watermark_partitions_on_crash": 3,
  "lag_remaining_on_crash": 1500,
  "replayed_duplicate_merges_suppressed": 500,
  "final_unique_rows_in_sink": 1500,
  "final_lag": 0,
  "zero_duplicate_rows": true,
  "row_conservation_ok": true,
  "p99_latency_ms": 2451.608
}
```

## 2. 1% Duplicate Event Injection

```json
{
  "scenario": "2. 1% Duplicate Event Injection",
  "messages_produced": 5000,
  "unique_events_intended": 4950,
  "injected_duplicates": 50,
  "rows_in": 5000,
  "rows_inserted": 4950,
  "duplicates_deduped_consumer": 50,
  "duplicates_deduped_db_audit": 50,
  "final_unique_rows_in_sink": 4950,
  "row_conservation_ok": true,
  "p50_latency_ms": 708.965,
  "p99_latency_ms": 1074.351
}
```

## 3. 0.1% Malformed Poison Pills + Future Skew + 10m Watermark + Idempotent DLQ Replay

```json
{
  "scenario": "3. 0.1% Malformed Poison Pills + Future Skew + 10m Watermark + Idempotent DLQ Replay",
  "messages_produced": 10000,
  "injected_malformed": 10,
  "poison_breakdown": {
    "truncated_json": 2,
    "negative_amount": 2,
    "missing_customer_id": 2,
    "lowercase_currency": 2,
    "non_object_json": 1,
    "future_timestamp_skew": 1
  },
  "injected_late_beyond_wm": 50,
  "dlq_routed": 10,
  "late_quarantined": 50,
  "dlq_repaired_and_replayed": 6,
  "dlq_unrecoverable_audited": 4,
  "second_replay_skipped_already_replayed": 6,
  "second_replay_republished": 0,
  "replayed_rows_inserted": 6,
  "final_unique_rows_in_sink": 9946,
  "dlq_pending_after_triage": 0,
  "row_conservation_pass1_ok": true,
  "row_conservation_pass2_ok": true,
  "watermark_protected_from_future_skew": true,
  "zero_pipeline_crashes": true
}
```

## 4. Concurrent Steady-State + 10x Burst Throughput Ceiling Benchmark

```json
{
  "scenario": "4. Concurrent Steady-State + 10x Burst Throughput Ceiling Benchmark",
  "steady_state_concurrent": {
    "events_streamed": 4500,
    "rows_in": 4500,
    "rows_inserted": 4500,
    "produce_duration_sec": 1.8984,
    "wall_duration_sec": 3.5538,
    "sustained_end_to_end_eps": 1266.24,
    "e2e_latency_p50_ms": 1562.881,
    "e2e_latency_p95_ms": 1870.692,
    "e2e_latency_p99_ms": 1959.251,
    "row_conservation_ok": true,
    "final_lag": 0
  },
  "burst_events": 15000,
  "burst_duplicates_injected": 75,
  "produce_time_sec": 2.5323,
  "peak_consumer_lag_before_drain": 15000,
  "sustained_consume_eps": 3117.85,
  "e2e_latency_p50_ms": 4004.317,
  "e2e_latency_p95_ms": 4892.53,
  "e2e_latency_p99_ms": 4944.598,
  "final_lag": 0,
  "freshness_status": "OK",
  "row_conservation_ok": true,
  "metrics_prometheus_sample": "# HELP pipeline_rows_in_total Total messages polled from Kafka\n# TYPE pipeline_rows_in_total counter\npipeline_rows_in_total 15000\n# HELP pipeline_rows_inserted_total Unique new events inserted via MERGE\n# TYPE pipeline_rows_inserted_total counter\npipeline_rows_inserted_total 14925\n# HELP pipeline_rows_updated_total Existing events updated with strictly newer event_ts\n# TYPE pipeline_rows_updated_total counter\npipeline_rows_updated_total 0\n# HELP pipeline_duplicates_deduped_total Duplicate or stale events suppressed by idempotent MERGE\n# TYPE pipeline_duplicates_deduped_total counter\npipeline_duplicates_deduped_total 75"
}
```

## Failure & Recovery Narrative (Interview Reference)

- **What Broke (Chaos 1)**: An isolated consumer subprocess called `os._exit(137)` immediately after
  atomically committing 500 rows and 3
  partition watermarks, *before* committing broker offsets (`lag = 1,500`).
- **How We Detected It**: `src/monitoring/freshness_check.py` (read-only SLA monitor) flags uncommitted
  lag, partition skew, DLQ pending items, and sink commit staleness with non-zero exit code `2`.
- **How Recovery Worked**: A restarted consumer loaded persisted watermarks from `consumer_watermarks`,
  resumed from offset `0` (at-least-once delivery), re-read the uncommitted rows, and suppressed
  `500` duplicates via idempotent `ON CONFLICT(event_id)` / `MERGE INTO`,
  ending at `1,500` exact unique rows with zero duplicate inflation.
- **Why Poison Pills Didn't Corrupt Data (Chaos 3)**: Recoverable errors (negative amount, missing
  `customer_id`, lowercase currency) were deterministically repaired and tagged with `_dlq_replay_id`.
  Corrupted/truncated JSON, non-object arrays, and +24h future clock-skewed events were safely audited
  as `UNRECOVERABLE` (never fabricated as `$0.00` orders!) and never poisoned the 10-minute watermark.
- **Steady-State vs Backlog Burst (Chaos 4A vs 4B)**: In concurrent steady-state (4A), producer and
  consumer overlap continuously so true commit latency stays well below the backlog drain latency seen
  when 15,000 events are pre-buffered before starting a single-worker consumer (4B). Scaling to 3
  parallel consumer-group workers (1 per partition) multiplies catch-up ceiling up to the sink IOPS limit.

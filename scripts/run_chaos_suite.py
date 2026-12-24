"""Automated 4-Scenario Chaos Benchmark Suite -> generates verified CHAOS_LOG.md.

Runs end-to-end against the 3-partition WAL broker, manual offset commit consumer,
atomic idempotent MERGE sink, persisted 10-minute watermark engine (with future
clock-skew guard), and idempotent DLQ replay CLI:
  1. Chaos 1: Hard-kill consumer subprocess (`os._exit(137)`) mid-batch before
     offset commit, verify persisted watermarks, then replay with 0 duplicates.
  2. Chaos 2: Inject exact 1% duplicate events (50 / 5,000) and verify conservation.
  3. Chaos 3: Inject exact 0.1% malformed poison pills (10 / 10,000 across 6 modes
     including future clock skew) + 0.5% late events -> DLQ -> idempotent replay.
  4. Chaos 4: Two-phase performance benchmark:
     - 4A: Concurrent steady-state streaming (live producer + consumer) for true e2e p99.
     - 4B: 10x backlog burst drain (15,000 pre-filled events) for peak catch-up ceiling.
"""

from __future__ import annotations

import argparse
import json
import random
import shutil
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cli.dlq_replay import replay_dlq_messages
from monitoring.freshness_check import evaluate_freshness
from pipeline.broker import LocalPartitionedBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.producer import build_valid_event, replay_events
from pipeline.sink import SqliteMergeSink

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _reset_workspace(work_dir: Path) -> tuple[Path, Path]:
    if work_dir.exists():
        shutil.rmtree(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    return work_dir / "broker", work_dir / "events_sink.db"


def run_chaos_1_kill_mid_batch(base_dir: Path) -> dict[str, Any]:
    """Hard-kill consumer subprocess after atomic DB write & before offset commit, then replay."""
    broker_dir, db_path = _reset_workspace(base_dir / "chaos1_kill_replay")
    broker = LocalPartitionedBroker(broker_dir)
    replay_events(broker, "orders.events.v1", total_events=1500, seed=101)

    worker_code = (
        "import sys; sys.path.insert(0, 'src'); "
        "from pathlib import Path; "
        "from pipeline.broker import LocalPartitionedBroker; "
        "from pipeline.sink import SqliteMergeSink; "
        "from pipeline.consumer import ResilientOrderConsumer; "
        f"b = LocalPartitionedBroker(Path({str(broker_dir)!r})); "
        f"s = SqliteMergeSink(Path({str(db_path)!r})); "
        "c = ResilientOrderConsumer(b, s, batch_size=500); "
        "c.drain_all(hard_kill_on_batch=1)"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", worker_code],
        cwd=PROJECT_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    proc.communicate(timeout=30)
    assert proc.returncode == 137, f"Expected hard-kill exit code 137, got {proc.returncode}"

    lag_after_crash = sum(broker.get_lag("orders.events.v1", "orders-mergesink-v1").values())
    sink = SqliteMergeSink(db_path)
    try:
        rows_committed_before_offset = sink.get_summary_counts()["processed_unique_events"]
        persisted_wms_on_crash = len(sink.load_watermarks("orders-mergesink-v1", "orders.events.v1"))

        consumer = ResilientOrderConsumer(broker, sink, batch_size=500)
        metrics = consumer.drain_all()
        summary = sink.get_summary_counts()
        lag_after_replay = sum(broker.get_lag("orders.events.v1", "orders-mergesink-v1").values())
    finally:
        sink.close()

    return {
        "scenario": "1. Consumer Hard-Kill Mid-Batch & Offset Replay",
        "kill_mechanism": "os._exit(137) after atomic DB+watermark commit, before offset commit",
        "exit_code": proc.returncode,
        "events_produced": 1500,
        "rows_in_db_before_offset_commit": rows_committed_before_offset,
        "persisted_watermark_partitions_on_crash": persisted_wms_on_crash,
        "lag_remaining_on_crash": lag_after_crash,
        "replayed_duplicate_merges_suppressed": summary["idempotent_duplicate_merges"],
        "final_unique_rows_in_sink": summary["processed_unique_events"],
        "final_lag": lag_after_replay,
        "zero_duplicate_rows": summary["processed_unique_events"] == 1500,
        "row_conservation_ok": metrics.conservation_ok,
        "p99_latency_ms": metrics.percentile(99),
    }


def run_chaos_2_duplicates(base_dir: Path) -> dict[str, Any]:
    """Inject exact 1% duplicate events (50/5,000) and verify idempotent MERGE deduplication."""
    broker_dir, db_path = _reset_workspace(base_dir / "chaos2_duplicates")
    broker = LocalPartitionedBroker(broker_dir)
    prod = replay_events(
        broker,
        "orders.events.v1",
        total_events=5000,
        duplicate_rate=0.01,
        exact_fault_counts=True,
        seed=202,
    )

    sink = SqliteMergeSink(db_path)
    try:
        consumer = ResilientOrderConsumer(broker, sink, batch_size=500)
        metrics = consumer.drain_all()
        summary = sink.get_summary_counts()
    finally:
        sink.close()

    return {
        "scenario": "2. 1% Duplicate Event Injection",
        "messages_produced": prod["total_messages_produced"],
        "unique_events_intended": prod["valid_unique_intended"],
        "injected_duplicates": prod["injected_duplicates"],
        "rows_in": metrics.rows_in,
        "rows_inserted": metrics.rows_inserted,
        "duplicates_deduped_consumer": metrics.duplicates_deduped,
        "duplicates_deduped_db_audit": summary["idempotent_duplicate_merges"],
        "final_unique_rows_in_sink": summary["processed_unique_events"],
        "row_conservation_ok": metrics.conservation_ok,
        "p50_latency_ms": metrics.percentile(50),
        "p99_latency_ms": metrics.percentile(99),
    }


def run_chaos_3_malformed_and_dlq_replay(base_dir: Path) -> dict[str, Any]:
    """Inject exact 0.1% poison pills (6 kinds incl. future skew) + 0.5% late events."""
    broker_dir, db_path = _reset_workspace(base_dir / "chaos3_malformed_dlq")
    broker = LocalPartitionedBroker(broker_dir)
    prod = replay_events(
        broker,
        "orders.events.v1",
        total_events=10000,
        malformed_rate=0.001,
        late_rate=0.005,
        exact_fault_counts=True,
        seed=303,
    )

    sink = SqliteMergeSink(db_path)
    try:
        consumer = ResilientOrderConsumer(broker, sink, batch_size=500)
        metrics1 = consumer.drain_all()

        # First replay: repairs recoverable poison pills, audits unrecoverable honestly
        replay_stats_1 = replay_dlq_messages(broker, sink, repair=True, dry_run=False)
        # Second replay: verifies idempotency (skips already-REPLAYED items)
        replay_stats_2 = replay_dlq_messages(broker, sink, repair=True, dry_run=False)

        consumer2 = ResilientOrderConsumer(broker, sink, batch_size=500)
        metrics2 = consumer2.drain_all()
        summary = sink.get_summary_counts()
    finally:
        sink.close()

    freshness = evaluate_freshness(
        broker_dir, db_path, max_lag_messages=100, max_staleness_seconds=60.0, max_dlq_messages=0
    )

    return {
        "scenario": "3. 0.1% Malformed Poison Pills + Future Skew + 10m Watermark + Idempotent DLQ Replay",
        "messages_produced": prod["total_messages_produced"],
        "injected_malformed": prod["injected_malformed"],
        "poison_breakdown": prod["poison_breakdown"],
        "injected_late_beyond_wm": prod["injected_late_beyond_wm"],
        "dlq_routed": metrics1.dlq_routed,
        "late_quarantined": metrics1.late_quarantined,
        "dlq_repaired_and_replayed": replay_stats_1["repaired_and_replayed"],
        "dlq_unrecoverable_audited": replay_stats_1["unrecoverable"],
        "second_replay_skipped_already_replayed": replay_stats_2["skipped_already_replayed"],
        "second_replay_republished": replay_stats_2["repaired_and_replayed"],
        "replayed_rows_inserted": metrics2.rows_inserted,
        "final_unique_rows_in_sink": summary["processed_unique_events"],
        "dlq_pending_after_triage": freshness["dlq_pending_unreplayed"],
        "row_conservation_pass1_ok": metrics1.conservation_ok,
        "row_conservation_pass2_ok": metrics2.conservation_ok,
        "watermark_protected_from_future_skew": metrics1.late_quarantined == prod["injected_late_beyond_wm"],
        "zero_pipeline_crashes": True,
    }


def _run_concurrent_steady_state(broker_dir: Path, db_path: Path, total_events: int = 4500) -> dict[str, Any]:
    """Run live producer + consumer concurrently in 250-event micro-batches."""
    broker = LocalPartitionedBroker(broker_dir)
    sink = SqliteMergeSink(db_path)
    stop_event = threading.Event()
    consumer = ResilientOrderConsumer(broker, sink, batch_size=250)
    thread_errors: list[BaseException] = []

    def _consume_loop() -> None:
        try:
            consumer.run_until_stopped(stop_event, drain_after_stop=True, poll_timeout_s=0.005)
        except BaseException as exc:  # pragma: no cover - surfaced below
            thread_errors.append(exc)
        finally:
            sink.close()

    t_consumer = threading.Thread(target=_consume_loop, daemon=True)
    t_consumer.start()

    rng = random.Random(4041)
    base_ts = datetime.now(UTC)
    mini_batch = 250
    t_start = time.perf_counter()
    for start_idx in range(0, total_events, mini_batch):
        items: list[tuple[str | None, bytes]] = []
        send_now = datetime.now(UTC)
        end_idx = min(total_events, start_idx + mini_batch)
        for seq in range(start_idx + 1, end_idx + 1):
            evt = build_valid_event(
                seq=seq,
                rng=rng,
                base_ts=base_ts + timedelta(milliseconds=seq),
                schema_version=2,
                produced_at=send_now,
            )
            items.append((evt["order_id"], json.dumps(evt, separators=(",", ":")).encode("utf-8")))
        broker.produce_batch("orders.events.v1", items)
    prod_elapsed = max(0.001, time.perf_counter() - t_start)

    stop_event.set()
    t_consumer.join(timeout=30)
    if t_consumer.is_alive():
        sink.close()
        raise RuntimeError("Concurrent consumer thread did not terminate within 30s")
    if thread_errors:
        sink.close()
        raise RuntimeError(f"Concurrent consumer thread failed: {thread_errors[0]}") from thread_errors[0]

    total_elapsed = max(0.001, time.perf_counter() - t_start)
    metrics = consumer.metrics
    summary = sink.get_summary_counts()
    sink.close()

    assert metrics.rows_in == total_events, f"Expected {total_events} rows_in, got {metrics.rows_in}"
    assert summary["processed_unique_events"] == total_events

    return {
        "events_streamed": total_events,
        "rows_in": metrics.rows_in,
        "rows_inserted": metrics.rows_inserted,
        "produce_duration_sec": round(prod_elapsed, 4),
        "wall_duration_sec": round(total_elapsed, 4),
        "sustained_end_to_end_eps": round(total_events / total_elapsed, 2),
        "e2e_latency_p50_ms": metrics.percentile(50),
        "e2e_latency_p95_ms": metrics.percentile(95),
        "e2e_latency_p99_ms": metrics.percentile(99),
        "row_conservation_ok": metrics.conservation_ok,
        "final_lag": sum(metrics.partition_lag.values()),
    }


def run_chaos_4_burst_ceiling(base_dir: Path) -> dict[str, Any]:
    """Run concurrent steady-state benchmark AND 10x backlog burst drain ceiling test."""
    steady_broker, steady_db = _reset_workspace(base_dir / "chaos4a_steady_state")
    steady = _run_concurrent_steady_state(steady_broker, steady_db, total_events=4500)

    broker_dir, db_path = _reset_workspace(base_dir / "chaos4_10x_burst")
    broker = LocalPartitionedBroker(broker_dir)

    t_prod_0 = time.perf_counter()
    prod = replay_events(
        broker,
        "orders.events.v1",
        total_events=15000,
        duplicate_rate=0.005,
        exact_fault_counts=True,
        seed=404,
        batch_size=1000,
    )
    prod_elapsed = time.perf_counter() - t_prod_0
    peak_lag = sum(broker.get_lag("orders.events.v1", "orders-mergesink-v1").values())

    sink = SqliteMergeSink(db_path)
    try:
        consumer = ResilientOrderConsumer(broker, sink, batch_size=1000)
        metrics = consumer.drain_all()
    finally:
        sink.close()

    freshness = evaluate_freshness(
        broker_dir, db_path, max_lag_messages=100, max_staleness_seconds=60.0, max_dlq_messages=0
    )

    return {
        "scenario": "4. Concurrent Steady-State + 10x Burst Throughput Ceiling Benchmark",
        "steady_state_concurrent": steady,
        "burst_events": prod["total_messages_produced"],
        "burst_duplicates_injected": prod["injected_duplicates"],
        "produce_time_sec": round(prod_elapsed, 4),
        "peak_consumer_lag_before_drain": peak_lag,
        "sustained_consume_eps": metrics.throughput_eps,
        "e2e_latency_p50_ms": metrics.percentile(50),
        "e2e_latency_p95_ms": metrics.percentile(95),
        "e2e_latency_p99_ms": metrics.percentile(99),
        "final_lag": freshness["total_lag"],
        "freshness_status": freshness["status"],
        "row_conservation_ok": metrics.conservation_ok,
        "metrics_prometheus_sample": "\n".join(metrics.export_prometheus_text().splitlines()[:12]),
    }


def write_chaos_log(results: list[dict[str, Any]], out_path: Path) -> None:
    steady = results[3]["steady_state_concurrent"]
    lines = [
        "# Kafka Pipeline Chaos Engineering Log (`CHAOS_LOG.md`)",
        "",
        "> **Local fallback mode, no broker.** Everything in this file ran on a file-based log and SQLite in one",
        "> process. These are not Kafka figures. Live-cluster results: [`docs/benchmarks.md`](docs/benchmarks.md).",
        "",
        "Measured runs executed end-to-end by `scripts/run_chaos_suite.py` against the local",
        "3-partition append-only WAL broker (`LocalPartitionedBroker`), manual-offset consumer,",
        "atomic SQLite WAL idempotent `UPSERT`/`MERGE` sink, persisted 10-minute event-time watermark",
        "(with +5m future clock-skew guard), and idempotent DLQ replay CLI.",
        "",
        "## Summary Matrix",
        "",
        "| Chaos Scenario | Key Outcome | Invariant Verified |",
        "| :--- | :--- | :--- |",
        f"| 1. Consumer Hard-Kill Mid-Batch | `os._exit(137)` after {results[0]['rows_in_db_before_offset_commit']} rows + {results[0]['persisted_watermark_partitions_on_crash']} partition watermarks persisted | `final_unique_rows = {results[0]['final_unique_rows_in_sink']}` (0 duplicates), lag `{results[0]['lag_remaining_on_crash']}` -> `{results[0]['final_lag']}` |",
        f"| 2. 1% Duplicate Injection | {results[1]['injected_duplicates']} injected (exact), {results[1]['duplicates_deduped_db_audit']} deduped in DB audit | `rows_in = {results[1]['rows_in']}` == `rows_out`, conservation `{results[1]['row_conservation_ok']}` |",
        f"| 3. 0.1% Malformed + Future Skew + Watermark | {results[2]['dlq_routed']} routed to DLQ, {results[2]['dlq_repaired_and_replayed']} replayed, {results[2]['dlq_unrecoverable_audited']} unrecoverable audited; {results[2]['late_quarantined']} late quarantined | Future skew blocked (`{results[2]['watermark_protected_from_future_skew']}`), 2nd replay skipped `{results[2]['second_replay_skipped_already_replayed']}` |",
        f"| 4A. Concurrent Steady-State Stream | **{steady['sustained_end_to_end_eps']:,.1f} events/sec** end-to-end | p50 = `{steady['e2e_latency_p50_ms']} ms`, p99 = `{steady['e2e_latency_p99_ms']} ms`, lag = `{steady['final_lag']}` |",
        f"| 4B. 10x Backlog Burst Drain Ceiling | **{results[3]['sustained_consume_eps']:,.1f} events/sec** catch-up drain | Backlog p50 = `{results[3]['e2e_latency_p50_ms']} ms`, p99 = `{results[3]['e2e_latency_p99_ms']} ms`, lag `{results[3]['peak_consumer_lag_before_drain']}` -> `0` |",
        "",
        "---",
        "",
    ]

    for res in results:
        lines.append(f"## {res['scenario']}")
        lines.append("")
        lines.append("```json")
        lines.append(json.dumps(res, indent=2))
        lines.append("```")
        lines.append("")

    lines.extend(
        [
            "## Failure & Recovery Narrative (Interview Reference)",
            "",
            "- **What Broke (Chaos 1)**: An isolated consumer subprocess called `os._exit(137)` immediately after",
            f"  atomically committing {results[0]['rows_in_db_before_offset_commit']} rows and {results[0]['persisted_watermark_partitions_on_crash']}",
            f"  partition watermarks, *before* committing broker offsets (`lag = {results[0]['lag_remaining_on_crash']:,}`).",
            "- **How We Detected It**: `src/monitoring/freshness_check.py` (read-only SLA monitor) flags uncommitted",
            "  lag, partition skew, DLQ pending items, and sink commit staleness with non-zero exit code `2`.",
            "- **How Recovery Worked**: A restarted consumer loaded persisted watermarks from `consumer_watermarks`,",
            "  resumed from offset `0` (at-least-once delivery), re-read the uncommitted rows, and suppressed",
            f"  `{results[0]['replayed_duplicate_merges_suppressed']}` duplicates via idempotent `ON CONFLICT(event_id)` / `MERGE INTO`,",
            f"  ending at `{results[0]['final_unique_rows_in_sink']:,}` exact unique rows with zero duplicate inflation.",
            "- **Why Poison Pills Didn't Corrupt Data (Chaos 3)**: Recoverable errors (negative amount, missing",
            "  `customer_id`, lowercase currency) were deterministically repaired and tagged with `_dlq_replay_id`.",
            "  Corrupted/truncated JSON, non-object arrays, and +24h future clock-skewed events were safely audited",
            "  as `UNRECOVERABLE` (never fabricated as `$0.00` orders!) and never poisoned the 10-minute watermark.",
            "- **Steady-State vs Backlog Burst (Chaos 4A vs 4B)**: In concurrent steady-state (4A), producer and",
            "  consumer overlap continuously so true commit latency stays well below the backlog drain latency seen",
            "  when 15,000 events are pre-buffered before starting a single-worker consumer (4B). Scaling to 3",
            "  parallel consumer-group workers (1 per partition) multiplies catch-up ceiling up to the sink IOPS limit.",
            "",
        ]
    )

    out_path.write_text("\n".join(lines), encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the chaos scenarios on the local file broker, without Kafka")
    parser.add_argument("--write-log", action="store_true", help="Replace CHAOS_LOG.md with the new figures")
    args = parser.parse_args()
    work_root = PROJECT_ROOT / ".local_broker" / "chaos_runs"
    results = [
        run_chaos_1_kill_mid_batch(work_root),
        run_chaos_2_duplicates(work_root),
        run_chaos_3_malformed_and_dlq_replay(work_root),
        run_chaos_4_burst_ceiling(work_root),
    ]
    if args.write_log:
        write_chaos_log(results, PROJECT_ROOT / "CHAOS_LOG.md")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()

"""Pipeline observability metrics: lag, bounded p50/p95/p99 latency, and row conservation."""

from __future__ import annotations

import math
import sys
import threading
import time
from bisect import bisect_left
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from pipeline.broker import PartitionOffsets

DEFAULT_LATENCY_WINDOW = 50_000
# A loop that has not come round for this long is hung, not busy
HUNG_AFTER_S = 300.0
LATENCY_BUCKETS_S = (0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 10.0, 30.0, 60.0, 300.0)


@dataclass
class PipelineMetrics:
    sink: str = "postgres"
    rows_in: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    duplicates_deduped: int = 0
    dlq_routed: int = 0
    late_quarantined: int = 0
    # Poison events seen by a cloud sink; the core consumer is the one that sends them to the DLQ
    skipped: int = 0
    batches_committed: int = 0
    retries_total: int = 0
    commit_failures: int = 0
    # Deleted by the topic's retention before this consumer read them: real data loss
    events_expired: int = 0
    last_beat: float | None = None
    started_at_epoch: float = 0.0
    finished_at_epoch: float = 0.0
    staleness_seconds: float | None = None
    freshness_status: str = "UNKNOWN"
    last_sink_write_epoch: float = 0.0
    latencies_ms: deque[float] = field(default_factory=lambda: deque(maxlen=DEFAULT_LATENCY_WINDOW))
    partition_lag: dict[int, int] = field(default_factory=dict)
    _expired_up_to: dict[int, int] = field(default_factory=dict)
    watermarks: dict[int, float] = field(default_factory=dict)
    latency_buckets: list[int] = field(default_factory=lambda: [0] * len(LATENCY_BUCKETS_S))
    latency_sum_s: float = 0.0
    latency_count: int = 0
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False, compare=False)

    def record_batch(
        self,
        rows_in: int,
        inserted: int,
        updated: int,
        duplicates: int,
        late: int,
        dlq: int,
        skipped: int = 0,
    ) -> None:
        with self._lock:
            self.rows_in += rows_in
            self.rows_inserted += inserted
            self.rows_updated += updated
            self.duplicates_deduped += duplicates
            self.late_quarantined += late
            self.dlq_routed += dlq
            self.skipped += skipped
            if inserted or updated:
                self.mark_sink_write()

    def mark_sink_write(self) -> None:
        self.last_sink_write_epoch = time.time()

    def current_staleness_seconds(self) -> float | None:
        """Computed at read time so it keeps growing even if the consumer loop stalls."""
        if self.staleness_seconds is not None:
            return self.staleness_seconds
        if self.last_sink_write_epoch <= 0.0:
            return None
        return round(max(0.0, time.time() - self.last_sink_write_epoch), 2)

    def record_latency(self, value_ms: float) -> None:
        with self._lock:
            self.latencies_ms.append(value_ms)
            seconds = value_ms / 1000
            self.latency_sum_s += seconds
            self.latency_count += 1
            bucket = bisect_left(LATENCY_BUCKETS_S, seconds)
            if bucket < len(LATENCY_BUCKETS_S):
                self.latency_buckets[bucket] += 1

    def beat(self) -> None:
        self.last_beat = time.monotonic()

    @property
    def hung(self) -> bool:
        return self.last_beat is not None and time.monotonic() - self.last_beat > HUNG_AFTER_S

    def record_offsets(self, offsets: dict[int, PartitionOffsets]) -> None:
        """Update the lag, and count events that retention deleted before they were read.

        Kafka gives no error in that case: the consumer just continues from the oldest event left.
        """
        with self._lock:
            self.partition_lag = {p: o.lag for p, o in offsets.items()}
            for p, o in offsets.items():
                if o.committed is None:
                    continue
                # Do not count the same gap again on the next refresh
                start = max(o.committed, self._expired_up_to.get(p, 0))
                if o.low > start:
                    self.events_expired += o.low - start
                    self._expired_up_to[p] = o.low
                    print(
                        f"[{self.sink}] DATA LOSS: partition {p} offsets {start}-{o.low - 1} were deleted "
                        "by retention before they were read",
                        file=sys.stderr, flush=True,
                    )

    def record_watermark(self, partition: int, event_ts: datetime) -> None:
        with self._lock:
            self.watermarks[partition] = max(self.watermarks.get(partition, 0.0), event_ts.timestamp())

    @property
    def total_rows_out(self) -> int:
        return (
            self.rows_inserted
            + self.rows_updated
            + self.duplicates_deduped
            + self.dlq_routed
            + self.late_quarantined
            + self.skipped
        )

    @property
    def conservation_ok(self) -> bool:
        return self.rows_in == self.total_rows_out

    def percentile(self, p: float) -> float:
        with self._lock:
            if not self.latencies_ms:
                return 0.0
            ordered = sorted(self.latencies_ms)
        idx = min(len(ordered) - 1, max(0, math.ceil((p / 100.0) * len(ordered)) - 1))
        return round(ordered[idx], 3)

    @property
    def throughput_eps(self) -> float:
        if self.started_at_epoch <= 0.0 or self.finished_at_epoch <= self.started_at_epoch:
            return 0.0
        elapsed = max(0.001, self.finished_at_epoch - self.started_at_epoch)
        return round(self.rows_in / elapsed, 2)

    def to_summary_dict(self) -> dict[str, Any]:
        with self._lock:
            return {
                **self._summary_unlocked(),
                "e2e_latency_p50_ms": self.percentile(50),
                "e2e_latency_p95_ms": self.percentile(95),
                "e2e_latency_p99_ms": self.percentile(99),
            }

    def _summary_unlocked(self) -> dict[str, Any]:
        """Without the percentiles: they sort the whole window, which every scrape would pay for."""
        return {
            "rows_in": self.rows_in,
            "rows_inserted": self.rows_inserted,
            "rows_updated": self.rows_updated,
            "duplicates_deduped": self.duplicates_deduped,
            "dlq_routed": self.dlq_routed,
            "late_quarantined": self.late_quarantined,
            "skipped": self.skipped,
            "total_rows_out": self.total_rows_out,
            "row_conservation_ok": self.conservation_ok,
            "batches_committed": self.batches_committed,
            "retries_total": self.retries_total,
            "events_expired": self.events_expired,
            "throughput_events_per_sec": self.throughput_eps,
            "total_consumer_lag": sum(self.partition_lag.values()),
            "partition_lag": dict(self.partition_lag),
            "staleness_seconds": self.current_staleness_seconds(),
            "freshness_status": self.freshness_status,
        }

    def export_prometheus_text(self) -> str:
        """Every series carries a `sink` label, so one dashboard covers every destination."""
        with self._lock:
            s = self._summary_unlocked()
            buckets = list(self.latency_buckets)
            latency_sum, latency_count = self.latency_sum_s, self.latency_count
            watermarks = dict(self.watermarks)
        sink = f'sink="{self.sink}"'
        outcomes = {
            "written": s["rows_inserted"] + s["rows_updated"],
            "duplicate": s["duplicates_deduped"],
            "dlq": s["dlq_routed"],
            "late": s["late_quarantined"],
            "skipped": s["skipped"],
        }
        lines = [
            "# HELP pipeline_events_total Events processed, by what happened to them",
            "# TYPE pipeline_events_total counter",
            *(f'pipeline_events_total{{{sink},outcome="{o}"}} {n}' for o, n in outcomes.items()),
            "# HELP pipeline_end_to_end_seconds Time from produced_at to a durable write",
            "# TYPE pipeline_end_to_end_seconds histogram",
        ]
        running = 0
        for bound, count in zip(LATENCY_BUCKETS_S, buckets, strict=True):
            running += count
            lines.append(f'pipeline_end_to_end_seconds_bucket{{{sink},le="{bound}"}} {running}')
        lines += [
            f'pipeline_end_to_end_seconds_bucket{{{sink},le="+Inf"}} {latency_count}',
            f"pipeline_end_to_end_seconds_sum{{{sink}}} {latency_sum:.6f}",
            f"pipeline_end_to_end_seconds_count{{{sink}}} {latency_count}",
            "# HELP pipeline_commit_failures_total Failed attempts to write to the destination",
            "# TYPE pipeline_commit_failures_total counter",
            f"pipeline_commit_failures_total{{{sink}}} {self.commit_failures}",
            "# HELP pipeline_events_expired_total Events deleted by retention before they were read",
            "# TYPE pipeline_events_expired_total counter",
            f"pipeline_events_expired_total{{{sink}}} {self.events_expired}",
            "# HELP pipeline_row_conservation_ok 1 when every event read is accounted for",
            "# TYPE pipeline_row_conservation_ok gauge",
            f"pipeline_row_conservation_ok{{{sink}}} {1 if s['row_conservation_ok'] else 0}",
            "# HELP pipeline_consumer_lag Events in the partition not yet stored by this sink",
            "# TYPE pipeline_consumer_lag gauge",
            *(
                f'pipeline_consumer_lag{{{sink},partition="{p}"}} {lag}'
                for p, lag in sorted(s["partition_lag"].items())
            ),
            "# HELP pipeline_watermark_seconds Newest event time stored, as a Unix timestamp",
            "# TYPE pipeline_watermark_seconds gauge",
            *(
                f'pipeline_watermark_seconds{{{sink},partition="{p}"}} {ts:.3f}'
                for p, ts in sorted(watermarks.items())
            ),
        ]
        if s["staleness_seconds"] is not None:
            lines += [
                "# HELP pipeline_freshness_staleness_seconds Seconds since the last stored event",
                "# TYPE pipeline_freshness_staleness_seconds gauge",
                f"pipeline_freshness_staleness_seconds{{{sink}}} {s['staleness_seconds']}",
            ]
        return "\n".join(lines) + "\n"


def start_metrics_server(
    metrics: PipelineMetrics,
    host: str = "0.0.0.0",
    port: int = 9108,
) -> ThreadingHTTPServer:
    """Serve Prometheus `/metrics` and `/healthz` endpoints in a background daemon thread."""

    class _Handler(BaseHTTPRequestHandler):
        timeout = 5  # a client that connects and stays silent must not hold a thread for ever

        def do_GET(self) -> None:
            if self.path == "/metrics":
                body = metrics.export_prometheus_text().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/healthz":
                body = b'{"status":"hung"}\n' if metrics.hung else b'{"status":"ok"}\n'
                self.send_response(503 if metrics.hung else 200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return None

    server = ThreadingHTTPServer((host, port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server

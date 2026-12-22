"""Pipeline observability metrics: lag, bounded p50/p95/p99 latency, and row conservation."""

from __future__ import annotations

import json
import math
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any


DEFAULT_LATENCY_WINDOW = 50_000


@dataclass
class PipelineMetrics:
    rows_in: int = 0
    rows_inserted: int = 0
    rows_updated: int = 0
    duplicates_deduped: int = 0
    dlq_routed: int = 0
    late_quarantined: int = 0
    batches_committed: int = 0
    retries_total: int = 0
    started_at_epoch: float = 0.0
    finished_at_epoch: float = 0.0
    staleness_seconds: float | None = None
    freshness_status: str = "UNKNOWN"
    last_sink_write_epoch: float = 0.0
    latencies_ms: deque[float] = field(default_factory=lambda: deque(maxlen=DEFAULT_LATENCY_WINDOW))
    partition_lag: dict[int, int] = field(default_factory=dict)
    _lock: threading.RLock = field(default_factory=threading.RLock, repr=False, compare=False)

    def record_batch(
        self, rows_in: int, inserted: int, updated: int, duplicates: int, late: int, dlq: int
    ) -> None:
        with self._lock:
            self.rows_in += rows_in
            self.rows_inserted += inserted
            self.rows_updated += updated
            self.duplicates_deduped += duplicates
            self.late_quarantined += late
            self.dlq_routed += dlq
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

    @property
    def total_rows_out(self) -> int:
        return (
            self.rows_inserted
            + self.rows_updated
            + self.duplicates_deduped
            + self.dlq_routed
            + self.late_quarantined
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
            return self._summary_unlocked()

    def _summary_unlocked(self) -> dict[str, Any]:
        return {
            "rows_in": self.rows_in,
            "rows_inserted": self.rows_inserted,
            "rows_updated": self.rows_updated,
            "duplicates_deduped": self.duplicates_deduped,
            "dlq_routed": self.dlq_routed,
            "late_quarantined": self.late_quarantined,
            "total_rows_out": self.total_rows_out,
            "row_conservation_ok": self.conservation_ok,
            "batches_committed": self.batches_committed,
            "retries_total": self.retries_total,
            "throughput_events_per_sec": self.throughput_eps,
            "e2e_latency_p50_ms": self.percentile(50),
            "e2e_latency_p95_ms": self.percentile(95),
            "e2e_latency_p99_ms": self.percentile(99),
            "total_consumer_lag": sum(self.partition_lag.values()),
            "partition_lag": dict(self.partition_lag),
            "staleness_seconds": self.current_staleness_seconds(),
            "freshness_status": self.freshness_status,
        }

    def export_prometheus_text(self) -> str:
        s = self.to_summary_dict()
        lines = [
            "# HELP pipeline_rows_in_total Total messages polled from Kafka",
            "# TYPE pipeline_rows_in_total counter",
            f"pipeline_rows_in_total {s['rows_in']}",
            "# HELP pipeline_rows_inserted_total Unique new events inserted via MERGE",
            "# TYPE pipeline_rows_inserted_total counter",
            f"pipeline_rows_inserted_total {s['rows_inserted']}",
            "# HELP pipeline_rows_updated_total Existing events updated with strictly newer event_ts",
            "# TYPE pipeline_rows_updated_total counter",
            f"pipeline_rows_updated_total {s['rows_updated']}",
            "# HELP pipeline_duplicates_deduped_total Duplicate or stale events suppressed by idempotent MERGE",
            "# TYPE pipeline_duplicates_deduped_total counter",
            f"pipeline_duplicates_deduped_total {s['duplicates_deduped']}",
            "# HELP pipeline_dlq_routed_total Poison messages routed to DLQ",
            "# TYPE pipeline_dlq_routed_total counter",
            f"pipeline_dlq_routed_total {s['dlq_routed']}",
            "# HELP pipeline_late_quarantined_total Events older than 10m watermark quarantined",
            "# TYPE pipeline_late_quarantined_total counter",
            f"pipeline_late_quarantined_total {s['late_quarantined']}",
            "# HELP pipeline_sink_retries_total Transient sink write retries executed",
            "# TYPE pipeline_sink_retries_total counter",
            f"pipeline_sink_retries_total {s['retries_total']}",
            "# HELP pipeline_row_conservation_ok 1 when rows_in equals total_rows_out else 0",
            "# TYPE pipeline_row_conservation_ok gauge",
            f"pipeline_row_conservation_ok {1 if s['row_conservation_ok'] else 0}",
            "# HELP pipeline_throughput_events_per_sec Measured sustained consume rate",
            "# TYPE pipeline_throughput_events_per_sec gauge",
            f"pipeline_throughput_events_per_sec {s['throughput_events_per_sec']}",
            "# HELP pipeline_e2e_latency_ms End-to-end commit latency percentiles in ms",
            "# TYPE pipeline_e2e_latency_ms gauge",
            f'pipeline_e2e_latency_ms{{quantile="0.50"}} {s["e2e_latency_p50_ms"]}',
            f'pipeline_e2e_latency_ms{{quantile="0.95"}} {s["e2e_latency_p95_ms"]}',
            f'pipeline_e2e_latency_ms{{quantile="0.99"}} {s["e2e_latency_p99_ms"]}',
            "# HELP kafka_consumer_lag_total Total uncommitted lag across all partitions",
            "# TYPE kafka_consumer_lag_total gauge",
            f"kafka_consumer_lag_total {s['total_consumer_lag']}",
            "# HELP kafka_consumer_lag Per-partition uncommitted consumer lag",
            "# TYPE kafka_consumer_lag gauge",
        ]
        for pid, lag_val in sorted(s["partition_lag"].items()):
            lines.append(f'kafka_consumer_lag{{partition="{pid}"}} {lag_val}')
        if s["staleness_seconds"] is not None:
            lines.extend(
                [
                    "# HELP pipeline_freshness_staleness_seconds Seconds since last committed sink write",
                    "# TYPE pipeline_freshness_staleness_seconds gauge",
                    f"pipeline_freshness_staleness_seconds {s['staleness_seconds']}",
                ]
            )
        return "\n".join(lines) + "\n"

    def persist_snapshot(self, out_path: Path) -> None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(self.to_summary_dict(), indent=2), encoding="utf-8")


def start_metrics_server(
    metrics: PipelineMetrics,
    host: str = "0.0.0.0",
    port: int = 9108,
) -> ThreadingHTTPServer:
    """Serve Prometheus `/metrics` and `/healthz` endpoints in a background daemon thread."""

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path == "/metrics":
                body = metrics.export_prometheus_text().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/healthz":
                body = b'{"status":"ok"}\n'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return None

    server = ThreadingHTTPServer((host, port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server

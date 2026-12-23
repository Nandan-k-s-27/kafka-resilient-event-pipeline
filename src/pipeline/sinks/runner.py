"""Moves events from the topic into one cloud sink, and survives being killed at any point.

Order of operations per partition batch: write to the destination, wait until it is durable,
then commit the Kafka offset. For sinks that store offsets themselves the Kafka commit is only
a progress marker for lag dashboards; the destination decides where to resume.
"""

from __future__ import annotations

import sys
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime

from pipeline.broker import BrokerMessage
from pipeline.metrics import PipelineMetrics
from pipeline.serde import EventDecoder, SchemaRegistryUnavailable
from pipeline.sinks.base import CloudSink, RowsRejected, to_row
from pipeline.sinks.source import Source, StartOffset


class SinkRunner:
    def __init__(
        self,
        open_source: Callable[[StartOffset], Source],
        sink: CloudSink,
        metrics: PipelineMetrics,
        decoder: EventDecoder | None = None,
        batch_size: int = 500,
        linger_s: float = 0.5,
        backoff_s: float = 0.5,
        max_backoff_s: float = 30.0,
        lag_refresh_s: float = 2.0,
    ) -> None:
        self.sink = sink
        self.metrics = metrics
        self.decoder = decoder or EventDecoder()
        self.batch_size = batch_size
        self.linger_s = linger_s
        self.backoff_s = backoff_s
        self.max_backoff_s = max_backoff_s
        self.lag_refresh_s = lag_refresh_s
        self._failures_in_a_row = 0
        # Partitions whose last write failed: it may or may not have reached the destination
        self._unsure: set[int] = set()
        self.source = open_source(self._start_offset)

    def _start_offset(self, partition: int) -> int | None:
        last = self.sink.committed_offset(partition)
        self._unsure.discard(partition)
        return None if last is None else last + 1

    def _log(self, message: str) -> None:
        print(f"[{self.sink.name}] {message}", file=sys.stderr, flush=True)

    def _process(self, partition: int, msgs: list[BrokerMessage]) -> bool:
        """Store one partition's messages. Returns False if they must be read again."""
        first, last = msgs[0].offset, msgs[-1].offset
        if partition in self._unsure:
            # Ask what really landed before sending anything again. Resending blindly after an
            # ambiguous failure (a timeout, say) is how duplicates are made.
            resume = self._start_offset(partition)
            if resume is not None and resume != first:
                self.source.seek(partition, resume)
                return False

        rows = [row for row in (to_row(m, self.decoder) for m in msgs) if row is not None]
        if rows:
            self.sink.write_batch(partition, rows, first, last)

        done = datetime.now(UTC)
        for row in rows:
            produced = datetime.fromisoformat(row["produced_at"])
            self.metrics.record_latency(max(0.01, (done - produced).total_seconds() * 1000))
        self.metrics.record_batch(
            rows_in=len(msgs), inserted=len(rows), updated=0, duplicates=0, late=0, dlq=0,
            skipped=len(msgs) - len(rows),
        )
        if rows:
            self.metrics.record_watermark(
                partition, max(datetime.fromisoformat(row["event_ts"]) for row in rows)
            )
        try:
            self.source.commit(partition, last + 1)
        except Exception as exc:
            # Harmless: the rows are durable, and the next commit covers this one too
            self._log(f"offset commit failed, continuing: {exc}")
        return True

    def step(self) -> int:
        """Poll once and store what arrived. Returns the number of messages polled."""
        msgs = self.source.poll(self.batch_size, self.linger_s)
        by_partition: dict[int, list[BrokerMessage]] = {}
        for m in msgs:
            by_partition.setdefault(m.partition, []).append(m)

        failed = False
        for partition, batch in by_partition.items():
            try:
                self._process(partition, batch)
            except (RowsRejected, SchemaRegistryUnavailable):
                raise  # retrying cannot help, and skipping would lose data
            except Exception as exc:
                failed = True
                self._unsure.add(partition)
                self.metrics.commit_failures += 1
                self.source.seek(partition, batch[0].offset)
                self._log(f"write failed for partition {partition}, will retry: {exc!r}")
        if failed:
            delay = min(self.max_backoff_s, self.backoff_s * 2**self._failures_in_a_row)
            self._failures_in_a_row = min(self._failures_in_a_row + 1, 10)
            time.sleep(delay)
        elif msgs:
            self._failures_in_a_row = 0
        return len(msgs)

    def _refresh_lag(self) -> bool:
        try:
            self.metrics.record_offsets(self.source.offsets())
            return True
        except Exception as exc:
            self._log(f"lag check failed: {exc}")
            return False

    def run(self, stop: threading.Event, drain: bool = False) -> None:
        """Run until `stop` is set, or until the topic is fully stored when `drain` is true."""
        self.metrics.mark_sink_write()
        next_refresh = 0.0
        while not stop.is_set():
            self.metrics.beat()
            if time.monotonic() >= next_refresh:
                self._refresh_lag()
                next_refresh = time.monotonic() + self.lag_refresh_s
            if self.step() == 0 and drain and self._refresh_lag():
                lag = self.metrics.partition_lag
                if lag and sum(lag.values()) == 0:
                    return

    def close(self) -> None:
        self.source.close()
        self.sink.close()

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
from dataclasses import replace
from datetime import UTC, datetime

from pipeline.broker import BrokerMessage, PartitionOffsets
from pipeline.metrics import PipelineMetrics
from pipeline.serde import EventDecoder, SchemaRegistryUnavailable
from pipeline.sinks.base import CloudSink, RowsRejected, to_row
from pipeline.sinks.source import Source, StartOffset

# Kafka expels a consumer that does not poll for 5 minutes, so stop starting new writes well before
MAX_WRITING_S = 120.0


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
        # The next offset to store, for every partition where we know it better than the Kafka group
        self._position: dict[int, int] = {}
        # Group offsets still to be committed: the group is behind what is stored
        self._to_commit: dict[int, int] = {}
        # Partitions whose offsets were looked at since they were assigned
        self._checked: set[int] = set()
        self._offsets: dict[int, PartitionOffsets] = {}
        # Where `drain` stops: the end of each partition when this run first saw it
        self._targets: dict[int, int] = {}
        self.source = open_source(self._on_assigned)

    def _on_assigned(self, partition: int) -> int | None:
        """Called by the source. Must not fail: an error here would end the process."""
        self._checked.discard(partition)
        self._position.pop(partition, None)
        self._to_commit.pop(partition, None)
        try:
            return self._start_offset(partition)
        except RowsRejected:
            raise
        except Exception as exc:
            # Start at the group's offset. `_process` asks again before it writes anything
            self._unsure.add(partition)
            self.metrics.commit_failures += 1
            self._log(f"could not ask where to resume partition {partition}, will retry: {exc!r}")
            return None

    def _start_offset(self, partition: int) -> int | None:
        last = self.sink.committed_offset(partition)
        self._unsure.discard(partition)
        if last is None:
            return None
        self._position[partition] = self._to_commit[partition] = last + 1
        return last + 1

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
        self._position[partition] = self._to_commit[partition] = last + 1
        self._commit_offsets()
        return True

    def _commit_offsets(self) -> None:
        for partition, offset in list(self._to_commit.items()):
            if partition not in self._checked:
                continue  # the group may be ahead of us, see `_refresh_lag`
            try:
                self.source.commit(partition, offset)
                del self._to_commit[partition]
            except Exception as exc:
                # Harmless: the rows are durable, and the next step tries again
                self._log(f"offset commit failed, continuing: {exc}")

    def step(self) -> int:
        """Poll once and store what arrived. Returns the number of messages polled."""
        msgs = self.source.poll(self.batch_size, self.linger_s)
        by_partition: dict[int, list[BrokerMessage]] = {}
        for m in msgs:
            by_partition.setdefault(m.partition, []).append(m)
        if by_partition.keys() - self._checked:
            # Before the first commit hides a gap between the group's offset and the oldest event left
            self._refresh_lag()
        if self._to_commit:
            self._commit_offsets()

        failed = False
        started = time.monotonic()
        # Partitions that failed last time go last, so a broken one cannot starve the others
        for partition, batch in sorted(by_partition.items(), key=lambda item: item[0] in self._unsure):
            if time.monotonic() - started > MAX_WRITING_S:
                self.source.seek(partition, batch[0].offset)
                continue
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
            offsets = self.source.offsets()
            # Partitions that moved away are the new owner's to commit
            self._to_commit = {p: offset for p, offset in self._to_commit.items() if p in offsets}
            self._offsets = {}
            for p, o in offsets.items():
                # The group is ahead of the destination after poison events, which leave no row there.
                # Moving it back would report those as lost once Kafka deletes them.
                known = [offset for offset in (self._position.get(p), o.committed) if offset is not None]
                self._offsets[p] = replace(o, committed=max(known, default=None))
                if o.committed is not None and o.committed >= self._to_commit.get(p, o.committed):
                    self._to_commit.pop(p, None)
                self._targets.setdefault(p, o.high)
                self._checked.add(p)
            self.metrics.record_offsets(self._offsets)
            return True
        except Exception as exc:
            self._log(f"lag check failed: {exc}")
            return False

    def _drained(self) -> bool:
        """Every assigned partition is stored up to where it ended when we first saw it."""
        return bool(self._offsets) and all(
            max(o.low, self._position.get(p, o.committed or 0)) >= self._targets[p]
            for p, o in self._offsets.items()
        )

    def run(self, stop: threading.Event, drain: bool = False) -> None:
        """Run until `stop` is set or, when `drain` is true, until everything that was in the topic
        at the start is stored. Events that arrive meanwhile are left for the next run."""
        self.metrics.mark_sink_write()
        self._targets, self._offsets = {}, {}  # an earlier run ended where the topic ended then
        next_refresh = 0.0
        while not stop.is_set():
            self.metrics.beat()
            if time.monotonic() >= next_refresh:
                self._refresh_lag()
                next_refresh = time.monotonic() + self.lag_refresh_s
            polled = self.step()
            if not drain or (polled and not self._drained()):
                continue
            # Ask Kafka again before stopping: partitions may have been added since the last look
            if self._refresh_lag() and self._drained() and not self._to_commit:
                return

    def close(self) -> None:
        self.source.close()
        self.sink.close()

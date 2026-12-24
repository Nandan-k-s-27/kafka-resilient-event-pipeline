"""Dual-mode partitioned event broker (Kafka KRaft + disk-backed 3-partition WAL).

Provides a unified Topic/Partition/Offset abstraction for:
1. Live Apache Kafka (KRaft mode, 3 partitions) via `confluent-kafka`.
2. Local disk-backed 3-partition append-only WAL logs with atomic manual offset
   commits, supporting multi-process hard-kill crash & replay chaos tests
   without requiring a live Docker daemon.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, BinaryIO, Protocol, TypeVar

T = TypeVar("T")


class BrokerMode(StrEnum):
    """An enum, so that a mistyped `--mode Kafka` is refused instead of quietly meaning `local`."""

    local = "local"
    kafka = "kafka"


@dataclass(frozen=True)
class BrokerMessage:
    topic: str
    partition: int
    offset: int
    key: str | None
    value_bytes: bytes
    timestamp_ms: int


@dataclass(frozen=True)
class PartitionOffsets:
    """`low` is the oldest offset the topic still holds; `committed` is None for a new group."""

    low: int
    committed: int | None
    high: int

    @property
    def lag(self) -> int:
        return max(0, self.high - max(self.low, self.committed or 0))


class BrokerClient(Protocol):
    def ensure_topic(self, topic: str, partitions: int = 3) -> None: ...
    def produce(
        self,
        topic: str,
        key: str | None,
        value_bytes: bytes,
        partition: int | None = None,
    ) -> tuple[int, int]: ...
    def flush(self) -> None: ...
    def poll_batch(
        self,
        topic: str,
        group_id: str,
        max_messages: int = 500,
        timeout_s: float = 0.05,
    ) -> list[BrokerMessage]: ...
    def commit_offsets(self, topic: str, group_id: str, offsets: dict[int, int]) -> None: ...
    def get_offsets(self, topic: str, group_id: str) -> dict[int, PartitionOffsets]: ...
    def get_lag(self, topic: str, group_id: str) -> dict[int, int]: ...
    def read_all_messages(self, topic: str) -> list[BrokerMessage]: ...
    def iter_all_messages(self, topic: str) -> Iterator[BrokerMessage]: ...
    def seek_offsets(self, topic: str, group_id: str, offsets: dict[int, int]) -> None: ...
    def close(self) -> None: ...


def kafka_client_config(bootstrap_servers: str) -> dict[str, Any]:
    """Connection settings shared by every Kafka client.

    TLS and SASL come from the environment so credentials never appear in a command line:
    KAFKA_SECURITY_PROTOCOL, KAFKA_SASL_MECHANISM, KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD,
    KAFKA_SSL_CA_LOCATION.
    """
    config: dict[str, Any] = {"bootstrap.servers": bootstrap_servers}
    for key in (
        "security.protocol", "sasl.mechanism", "sasl.username", "sasl.password", "ssl.ca.location",
    ):
        value = os.environ.get("KAFKA_" + key.replace(".", "_").upper())
        if value:
            config[key] = value
    return config


# Normal while a broker restarts or leadership moves. `KafkaError.retriable()` cannot be used for
# this: the client only sets it for transactional calls and reports False for all of these.
TRANSIENT_KAFKA_ERRORS = (
    "NOT_COORDINATOR",
    "COORDINATOR_NOT_AVAILABLE",
    "COORDINATOR_LOAD_IN_PROGRESS",
    "NOT_LEADER_FOR_PARTITION",
    "LEADER_NOT_AVAILABLE",
    "REPLICA_NOT_AVAILABLE",
    "REQUEST_TIMED_OUT",
    "NETWORK_EXCEPTION",
    "_TIMED_OUT",
    "_TRANSPORT",
    "_ALL_BROKERS_DOWN",
    "_WAIT_COORD",
    "_RESOLVE",
)


# The group moved on while a batch was being written. The commit is void, but nothing is lost: the
# events are delivered again to whichever member owns the partition now, and the write ignores repeats.
REBALANCE_ERRORS = ("REBALANCE_IN_PROGRESS", "ILLEGAL_GENERATION", "UNKNOWN_MEMBER_ID")


def _is_kafka_error(err: Any, names: tuple[str, ...]) -> bool:
    from confluent_kafka import KafkaError

    return err.code() in {getattr(KafkaError, name) for name in names}


def is_transient_kafka_error(err: Any) -> bool:
    return _is_kafka_error(err, TRANSIENT_KAFKA_ERRORS)


def is_transient_poll_error(err: Any) -> bool:
    """After a write that outlasted `max.poll.interval.ms`, the client rejoins the group on its next poll."""
    return is_transient_kafka_error(err) or _is_kafka_error(err, ("_MAX_POLL_EXCEEDED",))


def retry_transient(call: Callable[[], T], timeout_s: float = 45.0) -> T:
    """Ride out a leader election or broker restart instead of crashing on it."""
    from confluent_kafka import KafkaException

    deadline = time.monotonic() + timeout_s
    while True:
        try:
            return call()
        except KafkaException as exc:
            if not is_transient_kafka_error(exc.args[0]) or time.monotonic() >= deadline:
                raise
            time.sleep(0.25)


def read_offsets(consumer: Any, partitions: list[Any]) -> dict[int, PartitionOffsets]:
    committed = {tp.partition: tp.offset for tp in consumer.committed(partitions, timeout=5)}
    out: dict[int, PartitionOffsets] = {}
    for tp in partitions:
        low, high = consumer.get_watermark_offsets(tp, timeout=5)
        offset = committed[tp.partition]
        # Negative means the group has never committed here
        out[tp.partition] = PartitionOffsets(low, offset if offset >= 0 else None, high)
    return out


def stable_partition(key: str | None, num_partitions: int = 3) -> int:
    if not key:
        return 0
    digest = hashlib.md5(key.encode("utf-8"), usedforsecurity=False).digest()
    return int.from_bytes(digest[:4], "big") % num_partitions


def _atomic_write_text(path: Path, text: str, max_retries: int = 5) -> None:
    """Atomically replace file contents (handles transient Windows sharing locks)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    tmp.write_text(text, encoding="utf-8")
    for attempt in range(max_retries):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if attempt == max_retries - 1:
                tmp.unlink(missing_ok=True)
                raise
            time.sleep(0.01 * (attempt + 1))


@contextmanager
def _interprocess_lock(f: BinaryIO) -> Iterator[None]:
    """Exclusive advisory lock so concurrent processes never assign the same offset."""
    if os.name == "nt":
        import msvcrt

        f.seek(0)
        while True:
            try:
                msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                break
            except OSError:
                time.sleep(0.005)
        try:
            yield
        finally:
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(f.fileno(), fcntl.LOCK_UN)


def _truncate_torn_tail(path: Path) -> None:
    """Drop a half-written final frame left by a killed writer. Call only under the lock."""
    with path.open("r+b") as f:
        size = f.seek(0, os.SEEK_END)
        if size == 0:
            return
        f.seek(size - 1)
        if f.read(1) == b"\n":
            return
        f.seek(0)
        f.truncate(f.read().rfind(b"\n") + 1)


class LocalPartitionedBroker:
    """Thread-safe 3-partition append-only WAL broker with O(1) cached offsets.

    Caches `(file_size, line_count)` for appends and `(offset, byte_pos)` hints
    for polling; automatically invalidates caches when another process writes
    to or rewrites a partition log.
    """

    def __init__(
        self,
        root_dir: Path,
        num_partitions: int = 3,
        create_if_missing: bool = True,
    ) -> None:
        self.root_dir = Path(root_dir)
        self.num_partitions = num_partitions
        self._lock = threading.RLock()
        self._hwm_cache: dict[tuple[str, int], tuple[int, int]] = {}
        self._poll_cursor: dict[tuple[str, str, int], tuple[int, int]] = {}
        self._first_partition = -1  # of the previous poll
        self._lock_files: dict[tuple[str, int], BinaryIO] = {}
        if create_if_missing:
            self.root_dir.mkdir(parents=True, exist_ok=True)
            (self.root_dir / "_offsets").mkdir(parents=True, exist_ok=True)

    def exists(self) -> bool:
        return self.root_dir.exists()

    def has_topic(self, topic: str) -> bool:
        return self._partition_path(topic, 0).exists()

    @contextmanager
    def _write_locked(self, topic: str, partition: int) -> Iterator[None]:
        """Hold the partition's cross-process lock and leave its log ending on a whole frame."""
        key = (topic, partition)
        pp = self._partition_path(topic, partition)
        handle = self._lock_files.get(key)
        if handle is None:
            handle = self._lock_files[key] = pp.with_suffix(".lock").open("a+b")
        with _interprocess_lock(handle):
            cached = self._hwm_cache.get(key)
            # An unchanged size means our own complete write is still the tail
            if cached is None or cached[0] != pp.stat().st_size:
                _truncate_torn_tail(pp)
            yield

    def _partition_path(self, topic: str, partition: int) -> Path:
        return self.root_dir / topic / f"partition-{partition}.jsonl"

    def _offset_path(self, group_id: str, topic: str, partition: int, create: bool = True) -> Path:
        d = self.root_dir / "_offsets" / group_id
        if create:
            d.mkdir(parents=True, exist_ok=True)
        return d / f"{topic}_p{partition}.offset"

    def _validate_partition(self, partition: int) -> None:
        if partition < 0 or partition >= self.num_partitions:
            raise ValueError(f"Partition {partition} out of range [0, {self.num_partitions - 1}]")

    def ensure_topic(self, topic: str, partitions: int = 3) -> None:
        with self._lock:
            tdir = self.root_dir / topic
            tdir.mkdir(parents=True, exist_ok=True)
            for p in range(max(partitions, self.num_partitions)):
                pp = self._partition_path(topic, p)
                if not pp.exists():
                    pp.touch()

    def _get_hwm_and_size(self, topic: str, partition: int) -> tuple[int, int]:
        pp = self._partition_path(topic, partition)
        if not pp.exists():
            return 0, 0
        size = pp.stat().st_size
        cached = self._hwm_cache.get((topic, partition))
        if cached is not None and cached[0] == size:
            return cached[1], size

        with pp.open("rb") as f:
            # Only newline-terminated frames count; a partial tail is still being written
            count = 0
            last = b"\n"
            for last in f:
                count += last.endswith(b"\n")
        # A cached size vouches for a clean tail (see _write_locked), so never cache a torn one
        if last.endswith(b"\n"):
            self._hwm_cache[(topic, partition)] = (size, count)
        return count, size

    def produce(
        self,
        topic: str,
        key: str | None,
        value_bytes: bytes,
        partition: int | None = None,
    ) -> tuple[int, int]:
        with self._lock:
            self.ensure_topic(topic, self.num_partitions)
            p = partition if partition is not None else stable_partition(key, self.num_partitions)
            self._validate_partition(p)
            pp = self._partition_path(topic, p)

            with self._write_locked(topic, p):
                offset, size_before = self._get_hwm_and_size(topic, p)
                record = {
                    "offset": offset,
                    "ts_ms": int(time.time() * 1000),
                    "key": key,
                    "b64": base64.b64encode(value_bytes).decode("ascii"),
                }
                line = (json.dumps(record, separators=(",", ":")) + "\n").encode("utf-8")
                with pp.open("ab") as f:
                    f.write(line)
                    f.flush()
                self._hwm_cache[(topic, p)] = (size_before + len(line), offset + 1)
            return p, offset

    def produce_batch(
        self,
        topic: str,
        items: list[tuple[str | None, bytes]],
    ) -> list[tuple[int, int]]:
        """Thread-safe high-throughput batched append across partitions."""
        if not items:
            return []
        with self._lock:
            self.ensure_topic(topic, self.num_partitions)
            grouped: dict[int, list[tuple[int, str | None, bytes]]] = {
                p: [] for p in range(self.num_partitions)
            }
            for idx, (key, val) in enumerate(items):
                grouped[stable_partition(key, self.num_partitions)].append((idx, key, val))

            results: list[tuple[int, int]] = [(0, 0)] * len(items)
            now_ms = int(time.time() * 1000)
            for p, bucket in grouped.items():
                if not bucket:
                    continue
                pp = self._partition_path(topic, p)
                with self._write_locked(topic, p):
                    offset, size_before = self._get_hwm_and_size(topic, p)
                    chunks: list[bytes] = []
                    for orig_idx, key, val in bucket:
                        rec = {
                            "offset": offset,
                            "ts_ms": now_ms,
                            "key": key,
                            "b64": base64.b64encode(val).decode("ascii"),
                        }
                        chunks.append((json.dumps(rec, separators=(",", ":")) + "\n").encode("utf-8"))
                        results[orig_idx] = (p, offset)
                        offset += 1
                    payload = b"".join(chunks)
                    with pp.open("ab") as f:
                        f.write(payload)
                        f.flush()
                    self._hwm_cache[(topic, p)] = (size_before + len(payload), offset)
            return results

    def flush(self) -> None:
        return None

    def _read_committed_offset(
        self,
        group_id: str,
        topic: str,
        partition: int,
        create_dir: bool = True,
    ) -> int:
        op = self._offset_path(group_id, topic, partition, create=create_dir)
        if not op.exists():
            return 0
        txt = op.read_text(encoding="utf-8").strip()
        return int(txt) if txt else 0

    def commit_offsets(self, topic: str, group_id: str, offsets: dict[int, int]) -> None:
        """Commit next-to-read offset per partition atomically via temp file replace."""
        with self._lock:
            for p, next_offset in offsets.items():
                self._validate_partition(p)
                if next_offset < 0:
                    raise ValueError(f"Offset cannot be negative: {next_offset}")
                op = self._offset_path(group_id, topic, p, create=True)
                _atomic_write_text(op, str(next_offset))

    def seek_offsets(self, topic: str, group_id: str, offsets: dict[int, int]) -> None:
        """Reset consumer group offset cursor for explicit replay/backfill."""
        with self._lock:
            for p, target_offset in offsets.items():
                self._validate_partition(p)
                if target_offset < 0:
                    raise ValueError(f"Target offset cannot be negative: {target_offset}")
                op = self._offset_path(group_id, topic, p, create=True)
                _atomic_write_text(op, str(target_offset))
                self._poll_cursor.pop((group_id, topic, p), None)

    def _read_partition_slice(
        self,
        group_id: str,
        topic: str,
        partition: int,
        committed: int,
        limit: int,
    ) -> list[BrokerMessage]:
        if limit <= 0:
            return []
        pp = self._partition_path(topic, partition)
        if not pp.exists():
            return []

        file_size = pp.stat().st_size
        cursor = self._poll_cursor.get((group_id, topic, partition))
        start_offset = 0
        start_byte = 0
        if cursor is not None and cursor[0] == committed and cursor[1] <= file_size:
            start_offset, start_byte = cursor

        msgs: list[BrokerMessage] = []
        with pp.open("rb") as f:
            if start_byte > 0:
                f.seek(start_byte)
            current_offset = start_offset
            pos = start_byte
            while len(msgs) < limit:
                line_start = pos
                raw_line = f.readline()
                if not raw_line.endswith(b"\n"):
                    break
                pos += len(raw_line)
                if current_offset < committed:
                    current_offset += 1
                    continue
                stripped = raw_line.strip()
                if not stripped:
                    current_offset += 1
                    continue
                try:
                    rec = json.loads(stripped)
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise RuntimeError(
                        f"Corrupt WAL frame in {pp} at offset {current_offset} (byte {line_start}): {exc}"
                    ) from exc
                msgs.append(
                    BrokerMessage(
                        topic=topic,
                        partition=partition,
                        offset=int(rec["offset"]),
                        key=rec.get("key"),
                        value_bytes=base64.b64decode(rec["b64"]),
                        timestamp_ms=int(rec["ts_ms"]),
                    )
                )
                current_offset += 1

        # Also when nothing is new, or a caught-up consumer reads the whole log again on every poll
        if msgs or current_offset == committed:
            self._poll_cursor[(group_id, topic, partition)] = (current_offset, pos)
        return msgs

    def poll_batch(
        self,
        topic: str,
        group_id: str,
        max_messages: int = 500,
        timeout_s: float = 0.05,
    ) -> list[BrokerMessage]:
        """Fair, work-conserving multi-partition poll with exact batch fill.

        Pass 1 distributes `max_messages` evenly with remainder (e.g. 500 ->
        167, 167, 166). Pass 2 fills any remaining budget from partitions that
        still have backlog so skewed partitions never starve consumer capacity.
        The first partition changes on every poll, or a small batch would always
        come from the same one.
        """
        with self._lock:
            self.ensure_topic(topic, self.num_partitions)
            base_quota, remainder = divmod(max_messages, self.num_partitions)
            self._first_partition = (self._first_partition + 1) % self.num_partitions
            order = [(self._first_partition + i) % self.num_partitions for i in range(self.num_partitions)]
            quotas = {p: base_quota + (1 if i < remainder else 0) for i, p in enumerate(order)}

            batch: list[BrokerMessage] = []
            part_end_offsets: dict[int, int] = {}
            saturated_partitions: set[int] = set()

            for p in order:
                committed = self._read_committed_offset(group_id, topic, p)
                sliced = self._read_partition_slice(group_id, topic, p, committed, quotas[p])
                batch.extend(sliced)
                part_end_offsets[p] = committed + len(sliced)
                if len(sliced) == quotas[p]:
                    saturated_partitions.add(p)

            remaining = max_messages - len(batch)
            if remaining > 0 and saturated_partitions:
                for p in (p for p in order if p in saturated_partitions):
                    if remaining <= 0:
                        break
                    extra = self._read_partition_slice(
                        group_id, topic, p, part_end_offsets[p], remaining
                    )
                    batch.extend(extra)
                    part_end_offsets[p] += len(extra)
                    remaining -= len(extra)

            # Reset poll cursor back to committed offset? No: cursor tracks end of last read
            # and falls back automatically if caller did NOT commit and polls again.
            if batch:
                return batch

        if timeout_s > 0:
            time.sleep(timeout_s)
        return []

    def get_offsets(
        self,
        topic: str,
        group_id: str,
        create_missing: bool = True,
    ) -> dict[int, PartitionOffsets]:
        with self._lock:
            if create_missing:
                self.ensure_topic(topic, self.num_partitions)
            return {
                p: PartitionOffsets(
                    low=0,
                    committed=self._read_committed_offset(group_id, topic, p, create_dir=create_missing),
                    high=self._get_hwm_and_size(topic, p)[0],
                )
                for p in range(self.num_partitions)
            }

    def get_lag(self, topic: str, group_id: str, create_missing: bool = True) -> dict[int, int]:
        return {p: o.lag for p, o in self.get_offsets(topic, group_id, create_missing).items()}

    def read_all_messages(
        self,
        topic: str,
        create_missing: bool = True,
    ) -> list[BrokerMessage]:
        """Read entire topic across all partitions ordered by partition and offset."""
        with self._lock:
            return list(self.iter_all_messages(topic, create_missing))

    def iter_all_messages(self, topic: str, create_missing: bool = True) -> Iterator[BrokerMessage]:
        """The same, one message at a time, for topics that do not fit in memory."""
        if create_missing:
            self.ensure_topic(topic, self.num_partitions)
        for p in range(self.num_partitions):
            pp = self._partition_path(topic, p)
            if not pp.exists():
                continue
            with pp.open("rb") as f:
                for line in f:
                    if not line.endswith(b"\n"):
                        break
                    if not line.strip():
                        continue
                    rec = json.loads(line)
                    yield BrokerMessage(
                        topic=topic,
                        partition=p,
                        offset=int(rec["offset"]),
                        key=rec.get("key"),
                        value_bytes=base64.b64decode(rec["b64"]),
                        timestamp_ms=int(rec["ts_ms"]),
                    )

    def close(self) -> None:
        with self._lock:
            for handle in self._lock_files.values():
                handle.close()
            self._lock_files.clear()


class KafkaKRaftBroker:
    """Live Apache Kafka (KRaft) adapter using confluent-kafka with manual offset commit."""

    def __init__(
        self,
        bootstrap_servers: str,
        instance_id: str | None = None,
        flush_timeout_s: float = 60.0,
    ) -> None:
        from confluent_kafka import Producer

        self.bootstrap_servers = bootstrap_servers
        # Static group membership: a restarted consumer gets its partitions back at once
        # instead of waiting for the dead member's session to time out
        self.instance_id = instance_id
        # Must outlast a leader election, or losing one broker looks like losing data
        self.flush_timeout_s = flush_timeout_s
        self._delivery_errors: list[str] = []
        self._producer = Producer(
            {
                **kafka_client_config(bootstrap_servers),
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 5,
                "batch.num.messages": 1000,
                "retries": 5,
                "compression.type": "lz4",
            }
        )
        self._consumers: dict[tuple[str, str], object] = {}
        self._observers: dict[str, object] = {}

    def _on_delivery(self, err: object, msg: object) -> None:
        if err is not None:
            self._delivery_errors.append(f"Delivery failed for {msg}: {err}")

    def ensure_topic(self, topic: str, partitions: int = 3) -> None:
        from confluent_kafka import KafkaError, KafkaException
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient(kafka_client_config(self.bootstrap_servers))
        md = admin.list_topics(timeout=10)
        if topic in md.topics:
            return
        replicas = min(3, len(md.brokers))
        # With 3 replicas, 2 must confirm each write: one broker can die without losing it
        config = {"min.insync.replicas": "2"} if replicas == 3 else {}
        new_topic = NewTopic(
            topic, num_partitions=partitions, replication_factor=replicas, config=config
        )
        for future in admin.create_topics([new_topic]).values():
            try:
                future.result()
            except KafkaException as exc:
                # Another process created it between our check and our request
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise

    def produce(
        self,
        topic: str,
        key: str | None,
        value_bytes: bytes,
        partition: int | None = None,
    ) -> tuple[int, int]:
        kwargs: dict[str, object] = {
            "key": key.encode("utf-8") if key else None,
            "value": value_bytes,
            "on_delivery": self._on_delivery,
        }
        if partition is not None:
            kwargs["partition"] = partition
        while True:
            try:
                self._producer.produce(topic, **kwargs)
                break
            except BufferError:
                # Local queue full: serve delivery callbacks to free space, then retry
                self._producer.poll(0.1)
        self._producer.poll(0)
        return (partition if partition is not None else -1, -1)

    def flush(self) -> None:
        remaining = self._producer.flush(self.flush_timeout_s)
        if remaining > 0:
            raise RuntimeError(f"Kafka flush timed out with {remaining} undelivered messages")
        if self._delivery_errors:
            errors = list(self._delivery_errors)
            self._delivery_errors.clear()
            raise RuntimeError(f"Kafka delivery errors: {errors[:5]}")

    def _get_observer(self, group_id: str):
        """A client that can read (or reset) a group's offsets without being a member of it.

        `subscribe()` alone joins the group, so a monitor that subscribed would take partitions
        away from the running consumer.
        """
        from confluent_kafka import Consumer

        if group_id not in self._observers:
            self._observers[group_id] = Consumer(
                {
                    **kafka_client_config(self.bootstrap_servers),
                    "group.id": group_id,
                    "enable.auto.commit": False,
                }
            )
        return self._observers[group_id]

    def _get_consumer(self, topic: str, group_id: str):
        from confluent_kafka import Consumer

        ck = (topic, group_id)
        if ck not in self._consumers:
            config = {
                **kafka_client_config(self.bootstrap_servers),
                "group.id": group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "enable.partition.eof": False,
                "session.timeout.ms": 15000,
            }
            if self.instance_id:
                config["group.instance.id"] = self.instance_id
            c = Consumer(config)
            c.subscribe([topic])
            self._consumers[ck] = c
        return self._consumers[ck]

    def poll_batch(
        self,
        topic: str,
        group_id: str,
        max_messages: int = 500,
        timeout_s: float = 0.2,
    ) -> list[BrokerMessage]:
        consumer = self._get_consumer(topic, group_id)
        msgs = consumer.consume(num_messages=max_messages, timeout=timeout_s)
        out: list[BrokerMessage] = []
        for m in msgs:
            if m is None:
                continue
            err = m.error()
            if err is not None:
                if is_transient_poll_error(err):
                    continue
                raise RuntimeError(f"Kafka consumer error on {topic}: {err}")
            out.append(self.to_message(m))
        return out

    @staticmethod
    def to_message(m) -> BrokerMessage:
        """Never raise on record content: tombstones and binary keys must reach the DLQ path."""
        key = m.key()
        return BrokerMessage(
            topic=m.topic(),
            partition=m.partition(),
            offset=m.offset(),
            key=key.decode("utf-8", errors="replace") if key else None,
            value_bytes=m.value() or b"",
            timestamp_ms=m.timestamp()[1],
        )

    def commit_offsets(self, topic: str, group_id: str, offsets: dict[int, int]) -> None:
        from confluent_kafka import KafkaException, TopicPartition

        consumer = self._get_consumer(topic, group_id)
        tps = [TopicPartition(topic, p, off) for p, off in offsets.items()]
        try:
            retry_transient(lambda: consumer.commit(offsets=tps, asynchronous=False))
        except KafkaException as exc:
            if not _is_kafka_error(exc.args[0], REBALANCE_ERRORS):
                raise
            print(f"[broker] offset commit skipped, the group is rebalancing: {exc}", file=sys.stderr, flush=True)

    def seek_offsets(self, topic: str, group_id: str, offsets: dict[int, int]) -> None:
        from confluent_kafka import TopicPartition

        tps = [TopicPartition(topic, p, off) for p, off in offsets.items()]
        consumer = self._consumers.get((topic, group_id))
        if consumer is None:
            # Kafka refuses this while the group has running members, which is what we want:
            # stop the consumer before moving its offsets
            self._get_observer(group_id).commit(offsets=tps, asynchronous=False)
            return
        consumer.commit(offsets=tps, asynchronous=False)
        for tp in tps:
            consumer.seek(tp)

    def get_offsets(self, topic: str, group_id: str) -> dict[int, PartitionOffsets]:
        return retry_transient(lambda: self._get_offsets_once(topic, group_id))

    def _get_offsets_once(self, topic: str, group_id: str) -> dict[int, PartitionOffsets]:
        from confluent_kafka import TopicPartition

        observer = self._get_observer(group_id)
        md = observer.list_topics(topic, timeout=5)
        if topic not in md.topics:
            return {}
        return read_offsets(observer, [TopicPartition(topic, p) for p in sorted(md.topics[topic].partitions)])

    def get_lag(self, topic: str, group_id: str) -> dict[int, int]:
        return {p: o.lag for p, o in self.get_offsets(topic, group_id).items()}

    def read_all_messages(self, topic: str, timeout_s: float = 1.0) -> list[BrokerMessage]:
        """Read all retained messages across partitions using an ephemeral inspector group."""
        return list(self.iter_all_messages(topic, timeout_s))

    def iter_all_messages(self, topic: str, timeout_s: float = 1.0) -> Iterator[BrokerMessage]:
        """The same, one message at a time, for topics that do not fit in memory."""
        from confluent_kafka import Consumer, TopicPartition

        inspector = Consumer(
            {
                **kafka_client_config(self.bootstrap_servers),
                "group.id": f"inspector-{os.getpid()}-{int(time.time() * 1000)}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        try:
            md = inspector.list_topics(topic, timeout=5)
            if topic not in md.topics:
                return
            tps = []
            highs: dict[int, int] = {}
            for p in sorted(md.topics[topic].partitions):
                low, high = inspector.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
                if high > low:
                    tps.append(TopicPartition(topic, p, low))
                    highs[p] = high
            if not tps:
                return
            inspector.assign(tps)
            done: set[int] = set()
            empty_polls = 0
            while len(done) < len(tps):
                batch = inspector.consume(num_messages=500, timeout=timeout_s)
                if not batch:
                    empty_polls += 1
                    if empty_polls >= 5:
                        raise RuntimeError(f"Timed out reading {topic} up to its high watermark")
                    continue
                empty_polls = 0
                for m in batch:
                    if m is None or m.error():
                        continue
                    msg = self.to_message(m)
                    # Newer than the start of this read: a busy partition must not outrun the others
                    if msg.offset < highs[msg.partition]:
                        yield msg
                    if msg.offset + 1 >= highs[msg.partition]:
                        done.add(msg.partition)
        finally:
            inspector.close()

    def close(self) -> None:
        try:
            self.flush()
        finally:
            for consumer in (*self._consumers.values(), *self._observers.values()):
                consumer.close()
            self._consumers.clear()
            self._observers.clear()

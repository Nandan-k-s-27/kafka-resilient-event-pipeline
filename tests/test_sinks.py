"""Cloud sinks: no lost rows and no repeats, however and whenever the process dies."""

from __future__ import annotations

import random
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from chaos.standins import REJECTED_AMOUNT, StandInSnowflake, read_snowflake, read_volume
from pipeline.broker import LocalPartitionedBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.metrics import PipelineMetrics
from pipeline.producer import json_encoder, replay_events
from pipeline.reconcile import expected_offsets, reconcile_query, reconcile_rows, unique_query
from pipeline.serde import EventDecoder
from pipeline.sink import SqliteMergeSink
from pipeline.sinks.base import RowsRejected
from pipeline.sinks.databricks_files import DatabricksFilesSink, LocalVolume
from pipeline.sinks.databricks_zerobus import DatabricksZerobusSink
from pipeline.sinks.runner import SinkRunner
from pipeline.sinks.snowflake_named import SnowflakeNamedChannelSink
from pipeline.sinks.source import LocalSource

TOPIC = "orders.events.v1"


class Killed(BaseException):
    """Stands for SIGKILL: not an Exception, so no handler in the runner can catch it."""


@pytest.fixture
def broker(tmp_path: Path):
    b = LocalPartitionedBroker(tmp_path / "broker")
    yield b
    b.close()


def _fill(broker: LocalPartitionedBroker, total: int = 600, **faults: float) -> None:
    replay_events(broker, TOPIC, total_events=total, exact_fault_counts=True, seed=7, **faults)


def _run(broker: LocalPartitionedBroker, sink, batch_size: int = 60) -> SinkRunner:
    runner = SinkRunner(
        lambda start: LocalSource(broker, TOPIC, "sink", start),
        sink, PipelineMetrics(sink=sink.name), batch_size=batch_size, linger_s=0, backoff_s=0,
    )
    while sum(o.lag for o in runner.source.offsets().values()) > 0:
        runner.step()
    return runner


def _check(broker: LocalPartitionedBroker, stored):
    return reconcile_rows(expected_offsets(broker.read_all_messages(TOPIC), EventDecoder()), stored)


def _kill_somewhere(obj: object, method: str, rng: random.Random) -> None:
    """Make `obj.method` die on a random call, either just before or just after doing its work."""
    original: Callable = getattr(obj, method)
    calls_left, after = rng.randint(0, 6), rng.random() < 0.5

    def wrapper(*args, **kwargs):
        nonlocal calls_left
        calls_left -= 1
        if calls_left >= 0:
            return original(*args, **kwargs)
        if after:
            original(*args, **kwargs)
        raise Killed

    setattr(obj, method, wrapper)


@pytest.mark.parametrize("seed", range(10))
@pytest.mark.parametrize("kind", ["snowflake", "files"])
def test_random_kills_store_every_offset_exactly_once(broker, tmp_path, kind: str, seed: int) -> None:
    rng = random.Random(seed)
    _fill(broker, malformed_rate=0.02, late_rate=0.02)
    db, volume_dir = tmp_path / "snowflake.db", tmp_path / "volume"

    def new_process(kill: bool):
        """Everything in memory is lost; only the destination and the broker survive."""
        if kind == "snowflake":
            client = StandInSnowflake(db)
            sink = SnowflakeNamedChannelSink(client, TOPIC)
            target, method = client, "after_commit"
        else:
            target, method = LocalVolume(), "upload"
            sink = DatabricksFilesSink(target, str(volume_dir), TOPIC)
        if kill and rng.random() < 0.5:
            # The other dangerous moment: rows durable, Kafka offset not yet committed
            target, method = broker, "commit_offsets"
        if kill:
            _kill_somewhere(target, method, rng)
        return sink

    kills = 0
    for _ in range(8):
        original_commit = broker.commit_offsets
        try:
            _run(broker, new_process(kill=True), batch_size=rng.choice([7, 40, 90]))
        except Killed:
            kills += 1
        broker.commit_offsets = original_commit
    _run(broker, new_process(kill=False))

    result = _check(broker, read_snowflake(db) if kind == "snowflake" else read_volume(volume_dir))
    assert kills > 0
    assert result.expected_rows == 588  # 600 minus 12 poison events
    assert result.exact, result


@pytest.mark.parametrize("rows_per_append", [1000, 10])
def test_timeout_after_the_write_landed_does_not_duplicate(
    broker, tmp_path, monkeypatch, rows_per_append: int
) -> None:
    """The write worked but the client saw an error. With small appends only part of it worked."""
    monkeypatch.setattr("pipeline.sinks.snowflake_named.ROWS_PER_APPEND", rows_per_append)
    _fill(broker)
    client = StandInSnowflake(tmp_path / "sf.db")
    failures = iter([True, False, True, True] + [False] * 1000)

    def flaky() -> None:
        if next(failures):
            raise TimeoutError("commit confirmation lost")

    client.after_commit = flaky
    runner = _run(broker, SnowflakeNamedChannelSink(client, TOPIC))

    assert runner.metrics.commit_failures == 3
    result = _check(broker, read_snowflake(tmp_path / "sf.db"))
    assert result.exact, result


def test_rejected_rows_stop_the_sink(broker, tmp_path) -> None:
    now = datetime.now(UTC).isoformat()
    event = {
        "event_id": "evt_bad1", "event_type": "order.paid", "order_id": "ord_0001",
        "customer_id": "cus_0001", "amount_cents": REJECTED_AMOUNT, "currency": "USD",
        "event_ts": now, "produced_at": now,
    }
    broker.produce(TOPIC, "k", json_encoder(event))
    with pytest.raises(RowsRejected, match="rejected 1 row"):
        _run(broker, SnowflakeNamedChannelSink(StandInSnowflake(tmp_path / "sf.db"), TOPIC))


def test_zerobus_retries_lose_nothing_and_send_epoch_micros(broker) -> None:
    import json

    _fill(broker)
    landed: list[dict] = []
    failures = iter([True, False, True] + [False] * 1000)

    class Stream:
        def ingest_records_offset(self, payloads: list[str]) -> int:
            landed.extend(map(json.loads, payloads))
            return len(landed)

        def wait_for_offset(self, _offset: int, _timeout: float) -> None:
            if next(failures):
                raise ConnectionError("ack lost")

        def close(self) -> None: ...

    _run(broker, DatabricksZerobusSink(Stream))
    result = _check(broker, landed)
    assert result.nothing_lost
    assert result.repeated, "a lost ack must cause a resend, which the unique view removes"
    age = datetime.now(UTC) - datetime.fromtimestamp(landed[0]["produced_at"] / 1e6, UTC)
    assert timedelta(0) <= age < timedelta(minutes=5)


def test_cloud_sink_and_core_consumer_agree_on_what_is_valid(broker, tmp_path) -> None:
    _fill(broker, malformed_rate=0.05, late_rate=0.05, duplicate_rate=0.05)
    core = SqliteMergeSink(tmp_path / "core.db")
    ResilientOrderConsumer(broker, core).drain_all()
    conn = sqlite3.connect(tmp_path / "core.db")
    core_ids = {
        r[0]
        for r in conn.execute(
            "SELECT event_id FROM processed_events UNION SELECT event_id FROM late_events_quarantine"
        )
    }
    conn.close()
    core.close()

    runner = _run(broker, DatabricksFilesSink(LocalVolume(), str(tmp_path / "vol"), TOPIC))
    stored = list(read_volume(tmp_path / "vol"))
    assert {r["event_id"] for r in stored} == core_ids
    assert runner.metrics.skipped == 30
    assert runner.metrics.conservation_ok


@pytest.mark.parametrize(
    ("damage", "is_wrong"),
    [
        ("SELECT 1", False),
        ("DELETE FROM t WHERE _kafka_offset = 0 AND _kafka_partition = 0", True),
        ("DELETE FROM t WHERE _kafka_offset = (SELECT MAX(_kafka_offset) FROM t)", True),
        ("DELETE FROM t WHERE _kafka_partition = 1", True),
        ("INSERT INTO t SELECT * FROM t WHERE _kafka_offset = 5 AND _kafka_partition = 0", True),
        ("INSERT INTO t VALUES (9, 0)", True),
    ],
    ids=["intact", "lost-first", "lost-last", "lost-partition", "repeated", "unexpected-partition"],
)
def test_reconcile_query_finds_damage(broker, damage: str, is_wrong: bool) -> None:
    _fill(broker, malformed_rate=0.02)
    expected = expected_offsets(broker.read_all_messages(TOPIC), EventDecoder())
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE t (_kafka_partition INT, _kafka_offset INT)")
    db.executemany("INSERT INTO t VALUES (?, ?)", list(expected))
    db.execute(damage)
    assert bool(db.execute(reconcile_query(expected, "t")).fetchall()) is is_wrong


@pytest.mark.parametrize(
    ("damage", "is_wrong"),
    [
        ("SELECT 1", False),
        ("DELETE FROM v WHERE rowid = 1", True),
        ("INSERT INTO v SELECT * FROM v WHERE rowid = 1", True),
        # The count is right again, but one event is missing and another is there twice
        ("UPDATE v SET event_id = (SELECT event_id FROM v WHERE rowid = 2) WHERE rowid = 1", True),
    ],
    ids=["intact", "lost", "repeated", "swapped"],
)
def test_unique_query_finds_damage(broker, damage: str, is_wrong: bool) -> None:
    _fill(broker, malformed_rate=0.02, duplicate_rate=0.05)
    expected = expected_offsets(broker.read_all_messages(TOPIC), EventDecoder())
    assert len(set(expected.values())) < len(expected)
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE v (event_id TEXT)")
    db.executemany("INSERT INTO v VALUES (?)", [(e,) for e in set(expected.values())])
    db.execute(damage)
    assert bool(db.execute(unique_query(expected, "v")).fetchall()) is is_wrong


@pytest.mark.parametrize("seed", range(5))
def test_killing_an_at_least_once_sink_loses_nothing(broker, seed: int) -> None:
    """These sinks resume from the Kafka offset, so committing it before the write loses events."""
    rng = random.Random(seed)
    _fill(broker)
    landed: list[dict] = []

    class MemorySink:
        name = "fabric"

        def committed_offset(self, partition: int) -> None:
            return None

        def write_batch(self, partition: int, rows: list[dict], first: int, last: int) -> None:
            landed.extend(rows)

        def close(self) -> None: ...

    kills = 0
    for _ in range(5):
        sink = MemorySink()
        _kill_somewhere(sink, "write_batch", rng)
        try:
            _run(broker, sink, batch_size=40)
        except Killed:
            kills += 1
    _run(broker, MemorySink())
    assert kills > 0
    assert _check(broker, landed).nothing_lost

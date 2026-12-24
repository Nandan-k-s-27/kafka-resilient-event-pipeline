"""The real Kafka client code, run against the mock cluster built into librdkafka. Needs no Docker."""

from __future__ import annotations

import json
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException, Producer, TopicPartition

from chaos.standins import read_volume
from pipeline.broker import KafkaKRaftBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.metrics import PipelineMetrics
from pipeline.models import DeadLetterEnvelope
from pipeline.sink import SqliteMergeSink
from pipeline.sinks.databricks_files import DatabricksFilesSink, LocalVolume
from pipeline.sinks.runner import SinkRunner
from pipeline.sinks.source import KafkaSource

TOPIC, DLQ, LATE = "orders.events.v1", "orders.events.dlq", "orders.events.late"


def _event(event_id: str) -> bytes:
    now = datetime.now(UTC).isoformat()
    return json.dumps({
        "event_id": event_id, "event_type": "order.paid", "order_id": "ord_0001", "customer_id": "cus_0001",
        "amount_cents": 100, "currency": "USD", "event_ts": now, "produced_at": now,
    }).encode()


@pytest.fixture
def cluster(monkeypatch):
    producer = Producer({"test.mock.num.brokers": 1, "log_level": 2})
    brokers = producer.list_topics(timeout=10).brokers.values()
    # The mock creates a topic when it is first asked about, and has no admin API
    monkeypatch.setattr(
        KafkaKRaftBroker, "ensure_topic", lambda self, topic, partitions=3: self._producer.list_topics(topic, 10)
    )
    producer.list_topics(TOPIC, timeout=10)

    def send(*values: bytes, partition: int = 0) -> None:
        for value in values:
            producer.produce(TOPIC, value, partition=partition)
        assert producer.flush(20) == 0

    yield SimpleNamespace(servers=",".join(f"{b.host}:{b.port}" for b in brokers), send=send)


def _volume_runner(cluster, folder: Path, sink: DatabricksFilesSink | None = None) -> SinkRunner:
    return SinkRunner(
        lambda start: KafkaSource(cluster.servers, TOPIC, "sink", start),
        sink or DatabricksFilesSink(LocalVolume(), str(folder), TOPIC),
        PipelineMetrics(sink="databricks"), linger_s=0.2, backoff_s=0.1,
    )


def _drain(runner: SinkRunner, timeout_s: float = 25) -> bool:
    """True if the drain ended by itself."""
    stop = threading.Event()
    timer = threading.Timer(timeout_s, stop.set)
    timer.start()
    try:
        runner.run(stop, drain=True)
        return not stop.is_set()
    finally:
        timer.cancel()


def test_a_poison_event_too_big_for_the_dlq_does_not_block_the_partition(cluster, tmp_path) -> None:
    cluster.send(b"{" * 900_000, _event("evt_good"))
    broker, sink = KafkaKRaftBroker(cluster.servers), SqliteMergeSink(tmp_path / "s.db")
    metrics = ResilientOrderConsumer(broker, sink).drain_all()
    letters = [DeadLetterEnvelope.model_validate_json(m.value_bytes) for m in broker.read_all_messages(DLQ)]
    sink.close()
    broker.close()

    assert (metrics.rows_inserted, metrics.dlq_routed) == (1, 1)
    assert [(e.original_partition, e.original_offset) for e in letters] == [(0, 0)]
    assert "900000 bytes" in letters[0].error_message


@pytest.mark.parametrize("fault", ["killed-before-commit", "commit-failed-once"])
def test_drain_ends_when_the_last_offset_commit_was_missed(cluster, tmp_path, fault: str) -> None:
    class Killed(BaseException): ...

    cluster.send(*(_event(f"evt_{i:04d}") for i in range(20)))
    runner = _volume_runner(cluster, tmp_path)
    commit, calls = runner.source.commit, []

    def faulty(partition: int, next_offset: int) -> None:
        calls.append(next_offset)
        if len(calls) == 1:
            raise Killed if fault == "killed-before-commit" else ConnectionError("commit lost")
        commit(partition, next_offset)

    runner.source.commit = faulty
    if fault == "killed-before-commit":
        with pytest.raises(Killed):
            _drain(runner)
        runner.source.close()
        runner = _volume_runner(cluster, tmp_path)

    assert _drain(runner)
    committed = runner.source.offsets()[0].committed
    runner.close()
    assert committed == 20, "the group offset must catch up, or the lag alert fires for ever"
    assert len(list(read_volume(tmp_path))) == 20


def test_a_destination_that_is_down_during_assignment_is_retried(cluster, tmp_path) -> None:
    cluster.send(_event("evt_0001"))
    sink = DatabricksFilesSink(LocalVolume(), str(tmp_path), TOPIC)
    ask, failures = sink.committed_offset, iter([True, True])

    def flaky(partition: int) -> int | None:
        if next(failures, False):
            raise ConnectionError("503 from the destination")
        return ask(partition)

    sink.committed_offset = flaky
    runner = _volume_runner(cluster, tmp_path, sink)
    assert _drain(runner)
    runner.close()
    assert [r["event_id"] for r in read_volume(tmp_path)] == ["evt_0001"]


def test_a_batch_put_off_because_writing_took_too_long_is_read_again(cluster, tmp_path, monkeypatch) -> None:
    monkeypatch.setattr("pipeline.sinks.runner.MAX_WRITING_S", 0.01)
    cluster.send(*(_event(f"evt_a{i:03d}") for i in range(20)))
    cluster.send(*(_event(f"evt_b{i:03d}") for i in range(20)), partition=1)
    sink = DatabricksFilesSink(LocalVolume(), str(tmp_path), TOPIC)
    write = sink.write_batch
    sink.write_batch = lambda *batch: (time.sleep(0.05), write(*batch))
    runner = _volume_runner(cluster, tmp_path, sink)
    runner.linger_s = 1.5
    put_off, seek = [], runner.source.seek
    runner.source.seek = lambda p, offset: (put_off.append(p), seek(p, offset))
    assert _drain(runner)
    runner.close()
    assert put_off, "the poll must have returned both partitions, or this test shows nothing"
    assert len(list(read_volume(tmp_path))) == 40


def test_reading_a_busy_topic_stops_where_it_ended_at_the_start(monkeypatch) -> None:
    class Busy:
        def __init__(self, _config: dict) -> None: ...

        def list_topics(self, topic: str, timeout: float) -> SimpleNamespace:
            return SimpleNamespace(topics={topic: SimpleNamespace(partitions={0: None})})

        def get_watermark_offsets(self, *_: object, **__: object) -> tuple[int, int]:
            return 0, 2

        def assign(self, _partitions: list) -> None: ...

        def consume(self, *_: object, **__: object) -> list[SimpleNamespace]:
            return [
                SimpleNamespace(
                    error=lambda: None, topic=lambda: TOPIC, partition=lambda: 0, offset=lambda o=o: o,
                    key=lambda: b"k", value=lambda: b"{}", timestamp=lambda: (1, 0),
                )
                for o in range(5)
            ]

        def close(self) -> None: ...

    broker = KafkaKRaftBroker("127.0.0.1:1", flush_timeout_s=0.1)
    monkeypatch.setattr("confluent_kafka.Consumer", Busy)
    assert [m.offset for m in broker.read_all_messages(TOPIC)] == [0, 1]


def test_a_partition_that_moved_away_is_not_committed() -> None:
    source = KafkaSource("127.0.0.1:1", TOPIC, "g", lambda _p: None)
    commits: list[int] = []
    source._consumer = SimpleNamespace(
        assignment=lambda: [TopicPartition(TOPIC, 1)], commit=lambda offsets, **_: commits.append(offsets[0].partition)
    )
    source.commit(0, 5)
    source.commit(1, 5)
    assert commits == [1]


class _FakeConsumer:
    """Stands in for confluent_kafka.Consumer where only its errors matter."""

    def __init__(self, code: int) -> None:
        self.error = KafkaError(code)

    def commit(self, **_: object) -> None:
        raise KafkaException(self.error)

    def consume(self, **_: object) -> list[object]:
        return [SimpleNamespace(error=lambda: self.error)]


@pytest.mark.parametrize("name", ["REBALANCE_IN_PROGRESS", "ILLEGAL_GENERATION", "UNKNOWN_MEMBER_ID"])
def test_a_commit_refused_by_a_rebalance_does_not_stop_the_consumer(name: str) -> None:
    broker = KafkaKRaftBroker("127.0.0.1:1", flush_timeout_s=0.1)
    broker._consumers[(TOPIC, "g")] = _FakeConsumer(getattr(KafkaError, name))
    broker.commit_offsets(TOPIC, "g", {0: 5})

    # A fenced member must still stop: another process with the same id has taken over
    broker._consumers[(TOPIC, "g")] = _FakeConsumer(KafkaError.FENCED_INSTANCE_ID)
    with pytest.raises(KafkaException):
        broker.commit_offsets(TOPIC, "g", {0: 5})


def test_a_write_longer_than_the_poll_interval_does_not_stop_the_process() -> None:
    fake = _FakeConsumer(KafkaError._MAX_POLL_EXCEEDED)
    broker = KafkaKRaftBroker("127.0.0.1:1", flush_timeout_s=0.1)
    broker._consumers[(TOPIC, "g")] = fake
    assert broker.poll_batch(TOPIC, "g") == []

    source = KafkaSource("127.0.0.1:1", TOPIC, "g", lambda _p: None)
    source._consumer = fake
    assert source.poll(10, 0) == []


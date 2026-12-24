"""What is left after a crash, a rebalance, an outage or an operator mistake."""

from __future__ import annotations

import base64
import json
import socket
import sqlite3
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import requests
from typer.testing import CliRunner

from chaos.standins import REJECTED_AMOUNT, StandInSnowflake
from cli import dlq_replay, pipeline_cli
from monitoring import freshness_check
from pipeline.broker import BrokerMessage, LocalPartitionedBroker, PartitionOffsets
from pipeline.consumer import ResilientOrderConsumer, _is_transient_sink_error
from pipeline.metrics import PipelineMetrics, start_metrics_server
from pipeline.models import DeadLetterEnvelope
from pipeline.producer import replay_events, replay_events_from_jsonl
from pipeline.reconcile import expected_offsets, reconcile_query
from pipeline.schema_registry import load_schema, serialize_avro_wire
from pipeline.serde import EventDecoder, SchemaRegistryUnavailable, UndecodableEvent
from pipeline.sink import PostgresMergeSink, SqliteMergeSink
from pipeline.sinks.base import RowsRejected, to_row
from pipeline.sinks.databricks_files import DatabricksFilesSink, LocalVolume
from pipeline.sinks.runner import SinkRunner
from pipeline.sinks.snowflake_named import SnowflakeNamedChannelSink
from pipeline.sinks.source import LocalSource

TOPIC, DLQ, LATE = "orders.events.v1", "orders.events.dlq", "orders.events.late"
SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"


def _event(event_id: str = "evt_0001", age: timedelta = timedelta(0), **overrides: object) -> dict:
    now = datetime.now(UTC)
    return {
        "event_id": event_id, "event_type": "order.paid", "order_id": "ord_0001", "customer_id": "cus_0001",
        "amount_cents": 100, "currency": "USD", "event_ts": (now - age).isoformat(),
        "produced_at": now.isoformat(), **overrides,
    }


def _raw(*args, **kwargs) -> bytes:
    return json.dumps(_event(*args, **kwargs)).encode()


@pytest.fixture
def broker(tmp_path: Path):
    b = LocalPartitionedBroker(tmp_path / "broker")
    b.ensure_topic(TOPIC)
    yield b
    b.close()


@pytest.fixture
def sink(tmp_path: Path):
    s = SqliteMergeSink(tmp_path / "sink.db")
    yield s
    s.close()


def _rows(tmp_path: Path, sql: str) -> list[tuple]:
    conn = sqlite3.connect(tmp_path / "sink.db")
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


# ---- core consumer


def test_late_event_reaches_the_late_topic_after_a_crash(broker, sink, monkeypatch) -> None:
    broker.produce(TOPIC, "k", _raw("evt_now1"), 0)
    broker.produce(TOPIC, "k", _raw("evt_late", timedelta(hours=1)), 0)
    produce = broker.produce

    def killed(topic: str, *args, **kwargs):
        if topic == LATE:
            raise RuntimeError("killed between the database commit and the late topic")
        return produce(topic, *args, **kwargs)

    monkeypatch.setattr(broker, "produce", killed)
    with pytest.raises(RuntimeError, match="killed"):
        ResilientOrderConsumer(broker, sink).drain_all()
    monkeypatch.setattr(broker, "produce", produce)

    metrics = ResilientOrderConsumer(broker, sink).drain_all()
    assert [json.loads(m.value_bytes)["event_id"] for m in broker.read_all_messages(LATE)] == ["evt_late"]
    assert metrics.conservation_ok


def test_consumer_that_takes_over_a_partition_uses_the_stored_watermark(broker, sink) -> None:
    standby, active = ResilientOrderConsumer(broker, sink), ResilientOrderConsumer(broker, sink)
    broker.produce(TOPIC, "k", _raw("evt_now1"), 0)
    active.drain_all()
    broker.produce(TOPIC, "k", _raw("evt_late", timedelta(hours=1)), 0)
    assert standby.drain_all().late_quarantined == 1


def test_only_a_well_formed_replay_marker_skips_the_late_check(broker, sink) -> None:
    broker.produce(TOPIC, "k", _raw("evt_now1"), 0)
    broker.produce(TOPIC, "k", _raw("evt_fake", timedelta(hours=1), _dlq_replay_id="anything"), 0)
    broker.produce(TOPIC, "k", _raw("evt_real", timedelta(hours=1), _dlq_replay_id=f"dlq_{TOPIC}_p0_o7"), 0)
    metrics = ResilientOrderConsumer(broker, sink).drain_all()
    assert (metrics.rows_inserted, metrics.late_quarantined) == (2, 1)


@pytest.mark.parametrize("batch_size", [1, 500])
def test_the_winning_version_does_not_depend_on_the_batch_size(broker, sink, tmp_path, batch_size: int) -> None:
    ts = datetime.now(UTC).isoformat()
    late = {"event_ts": (datetime.now(UTC) - timedelta(hours=2)).isoformat()}
    newer = {"event_ts": (datetime.now(UTC) - timedelta(hours=1)).isoformat()}
    for raw in (
        _raw("evt_same", amount_cents=1, event_ts=ts), _raw("evt_same", amount_cents=2, event_ts=ts),
        _raw("evt_late", amount_cents=3, **late), _raw("evt_late", amount_cents=4, **newer),
        _raw("evt_late", amount_cents=5, **late),
    ):
        broker.produce(TOPIC, "k", raw, 0)
    metrics = ResilientOrderConsumer(broker, sink, batch_size=batch_size).drain_all()
    # First one wins a tie, as in the Snowflake and Databricks views; otherwise the newest wins
    assert _rows(tmp_path, "SELECT amount_cents FROM processed_events") == [(1,)]
    assert _rows(tmp_path, "SELECT amount_cents FROM late_events_quarantine") == [(4,)]
    assert metrics.conservation_ok


def test_retries_of_a_failed_write_are_logged(broker, sink, monkeypatch, capsys) -> None:
    broker.produce(TOPIC, "k", _raw())
    commit, failures = sink.commit_batch, iter([True])

    def flaky(**kwargs):
        if next(failures, False):
            raise sqlite3.OperationalError("disk I/O error")
        return commit(**kwargs)

    monkeypatch.setattr(sink, "commit_batch", flaky)
    assert ResilientOrderConsumer(broker, sink).drain_all().rows_inserted == 1
    assert "disk I/O error" in capsys.readouterr().err


def test_a_failed_lag_check_does_not_stop_the_consumer(broker, sink, monkeypatch) -> None:
    broker.produce(TOPIC, "k", _raw())
    ask, failures, stop = broker.get_offsets, iter([True]), threading.Event()

    def flaky(*args, **kwargs):
        if next(failures, False):
            raise ConnectionError("no answer")
        return ask(*args, **kwargs)

    monkeypatch.setattr(broker, "get_offsets", flaky)
    consumer = ResilientOrderConsumer(broker, sink)
    process = consumer.process_batch
    monkeypatch.setattr(consumer, "process_batch", lambda msgs: (process(msgs), stop.set()))
    timer = threading.Timer(10, stop.set)
    timer.start()
    assert consumer.run_until_stopped(stop, drain_after_stop=False).rows_inserted == 1
    timer.cancel()


def test_a_topic_name_longer_than_the_postgres_columns_still_gets_a_dead_letter(broker, sink) -> None:
    topic = "orders." + "x" * 200
    broker.produce(topic, "k", b"{", 0)
    assert ResilientOrderConsumer(broker, sink, topic=topic).drain_all().dlq_routed == 1


def test_two_consumers_inserting_the_same_new_event_is_worth_a_retry() -> None:
    from psycopg import errors

    assert _is_transient_sink_error(errors.UniqueViolation())
    assert not _is_transient_sink_error(errors.NotNullViolation())


# ---- one verdict in every sink


def _message(raw: bytes, timestamp_ms: int) -> BrokerMessage:
    return BrokerMessage(TOPIC, 0, 0, "k", raw, timestamp_ms)


@pytest.mark.parametrize("unit", ["none", "seconds", "microseconds", "huge"])
def test_an_unusable_record_timestamp_does_not_reject_the_event(unit: str) -> None:
    now = time.time()
    stamp = {"none": -1, "seconds": int(now), "microseconds": int(now * 1e6), "huge": 2**62}[unit]
    assert to_row(_message(_raw(), stamp), EventDecoder()) is not None


@pytest.mark.parametrize("event_age_min", [-6, 14], ids=["ahead-of-the-clock-too", "past-by-now"])
def test_core_and_cloud_agree_on_an_event_from_the_future(broker, sink, event_age_min: int) -> None:
    """Sent 20 minutes ago, 6 minutes ahead of its own record: the core must not accept it just because it is slow."""
    record_age = event_age_min + 6
    message = _message(_raw(age=timedelta(minutes=event_age_min)), int((time.time() - record_age * 60) * 1000))
    consumer = ResilientOrderConsumer(broker, sink)
    assert consumer.process_batch([message])["dlq"] == 1
    assert to_row(message, EventDecoder()) is None


def test_a_record_from_the_future_cannot_move_the_watermark(broker, sink) -> None:
    ahead = timedelta(hours=-24)
    message = _message(_raw(age=ahead), int((time.time() + 86_400) * 1000))
    assert ResilientOrderConsumer(broker, sink).process_batch([message])["dlq"] == 1


class _Registry:
    def __init__(self, monkeypatch, body: object) -> None:
        def get(url: str, timeout: float) -> requests.Response:
            resp = requests.Response()
            resp.status_code = 200
            resp._content = body if isinstance(body, bytes) else json.dumps(body).encode()
            return resp

        monkeypatch.setattr(requests, "get", get)


@pytest.mark.parametrize(
    "body", [{"schemaType": "PROTOBUF", "schema": 'syntax = "proto3";'}, {"schema": '{"type": "nonsense"}'}],
)
def test_a_schema_that_is_not_avro_is_a_poison_event(monkeypatch, body) -> None:
    _Registry(monkeypatch, body)
    with pytest.raises(UndecodableEvent):
        EventDecoder("http://registry").decode(b"\x00\x00\x00\x00\x07abc")


def test_a_registry_that_answers_nonsense_is_an_outage_not_a_poison_event(monkeypatch) -> None:
    _Registry(monkeypatch, b"<html>proxy login</html>")
    with pytest.raises(SchemaRegistryUnavailable):
        EventDecoder("http://registry").decode(b"\x00\x00\x00\x00\x07abc")


@pytest.mark.parametrize("how", ["environment", "url"])
def test_registry_credentials_are_sent_but_never_shown(monkeypatch, how: str) -> None:
    seen: list[tuple] = []

    def get(url: str, timeout: float, auth: tuple | None = None) -> requests.Response:
        seen.append((url, auth))
        raise requests.ConnectionError(f"cannot reach {url}")

    monkeypatch.setattr(requests, "get", get)
    url = "https://registry:8081/"
    if how == "environment":
        monkeypatch.setenv("PIPELINE_REGISTRY_USERNAME", "key")
        monkeypatch.setenv("PIPELINE_REGISTRY_PASSWORD", "s@cret")
    else:
        url = "https://key:s%40cret@registry:8081/"
    with pytest.raises(SchemaRegistryUnavailable) as caught:
        EventDecoder(url).check_registry()
    assert seen == [("https://registry:8081/subjects", ("key", "s@cret"))]
    assert "cret" not in str(caught.value)


# ---- cloud sinks


def _runner(broker: LocalPartitionedBroker, sink, **options) -> SinkRunner:
    return SinkRunner(
        lambda start: LocalSource(broker, TOPIC, "sink", start), sink, PipelineMetrics(sink=sink.name),
        **{"linger_s": 0.02, "backoff_s": 0, **options},
    )


def test_drain_ends_while_events_keep_arriving(broker, tmp_path) -> None:
    replay_events(broker, TOPIC, total_events=50)
    stop = threading.Event()
    timer = threading.Timer(10, stop.set)
    timer.start()
    runner = _runner(
        broker, DatabricksFilesSink(LocalVolume(), str(tmp_path / "v"), TOPIC), lag_refresh_s=0.2, batch_size=1
    )
    poll = runner.source.poll

    def never_empty(max_messages: int, timeout_s: float) -> list[BrokerMessage]:
        broker.produce(TOPIC, "k", _raw())
        return poll(max_messages, timeout_s)

    runner.source.poll = never_empty
    runner.run(stop, drain=True)
    timer.cancel()
    assert not stop.is_set()
    assert runner.metrics.rows_in >= 50


def test_every_drain_goes_to_the_new_end_of_the_topic(broker, tmp_path) -> None:
    runner = _runner(broker, DatabricksFilesSink(LocalVolume(), str(tmp_path / "v"), TOPIC), batch_size=10)
    for total in (50, 100):
        replay_events(broker, TOPIC, total_events=50)
        runner.run(threading.Event(), drain=True)
        assert runner.metrics.rows_in == total


class _ScriptedSource:
    """Retention deleted offsets 10-99 before this group, which had committed 10, came back."""

    def __init__(self, committed: int = 10) -> None:
        self.committed: int | None = committed
        self.assigned = False

    def poll(self, _n: int, _t: float) -> list[BrokerMessage]:
        if self.assigned:
            return []
        self.assigned = True
        return [BrokerMessage(TOPIC, 0, 100, "k", _raw(), int(time.time() * 1000))]

    def seek(self, _p: int, _o: int) -> None: ...

    def commit(self, _p: int, next_offset: int) -> None:
        self.committed = next_offset

    def offsets(self) -> dict[int, PartitionOffsets]:
        return {0: PartitionOffsets(100, self.committed, 101)} if self.assigned else {}

    def close(self) -> None: ...


class _NullSink:
    name = "null"

    def committed_offset(self, _partition: int) -> int | None:
        return None

    def write_batch(self, *_: object) -> None: ...

    def close(self) -> None: ...


def test_expired_events_are_reported_even_if_the_first_poll_brings_data() -> None:
    runner = SinkRunner(lambda _start: _ScriptedSource(), _NullSink(), PipelineMetrics(sink="null"), linger_s=0)
    runner.run(threading.Event(), drain=True)
    assert runner.metrics.events_expired == 90


def test_poison_events_at_the_end_are_not_reported_as_lost_when_they_expire() -> None:
    """The destination ends at 89, because 90-99 were poison. The group knows better: it is at 100."""
    source = _ScriptedSource(committed=100)

    class EndsAt89(_NullSink):
        def committed_offset(self, _partition: int) -> int | None:
            return 89

    def open_source(start) -> _ScriptedSource:
        start(0)
        return source

    committed: list[int] = []
    commit = source.commit
    source.commit = lambda p, offset: (committed.append(offset), commit(p, offset))
    runner = SinkRunner(open_source, EndsAt89(), PipelineMetrics(sink="null"), linger_s=0)
    runner.run(threading.Event(), drain=True)
    assert runner.metrics.events_expired == 0
    assert committed == [101], "the group must never move back"


def test_drain_ends_when_a_partition_leaves_right_after_it_was_assigned() -> None:
    class EndsAt4(_NullSink):
        def committed_offset(self, _partition: int) -> int | None:
            return 4

    def open_source(start) -> _ScriptedSource:
        start(1)  # partition 1 comes and goes before its offsets were ever looked up
        return _ScriptedSource(committed=100)

    stop = threading.Event()
    timer = threading.Timer(5, stop.set)
    timer.start()
    SinkRunner(open_source, EndsAt4(), PipelineMetrics(sink="null"), linger_s=0).run(stop, drain=True)
    timer.cancel()
    assert not stop.is_set()


def test_a_partition_that_comes_back_does_not_move_the_group_back(broker, monkeypatch) -> None:
    broker.produce(TOPIC, "k", _raw("evt_0001"), 0)
    first, second = _runner(broker, _NullSink()), _runner(broker, _NullSink())
    commit = first.source.commit

    def lost(*_: object) -> None:
        raise ConnectionError("commit lost")

    first.source.commit = lost
    first.step()
    first.source.commit = commit
    # The partition moves to another process, which gets further, and then comes back
    broker.produce(TOPIC, "k", _raw("evt_0002"), 0)
    second.step()
    # The destination ends at 0 because the other process found poison at 1
    monkeypatch.setattr(first.sink, "committed_offset", lambda _partition: 0)
    first._on_assigned(0)
    first.step()
    assert broker.get_offsets(TOPIC, "sink")[0].committed == 2


def test_a_rejection_another_process_dealt_with_does_not_stop_this_one(tmp_path) -> None:
    rows = [{"amount_cents": amount, "_kafka_offset": 0} for amount in (1, REJECTED_AMOUNT)]
    ours, other = (SnowflakeNamedChannelSink(StandInSnowflake(tmp_path / "sf.db"), TOPIC) for _ in range(2))
    ours.committed_offset(0)
    ours.write_batch(0, rows[:1], 0, 0)
    other.committed_offset(0)
    with pytest.raises(RowsRejected):
        other.write_batch(0, rows[1:], 1, 1)
    assert ours.committed_offset(0) == 1
    ours.write_batch(0, rows[:1], 2, 2)


def test_a_rejected_row_stops_the_sink_even_if_the_confirmation_was_lost(broker, tmp_path) -> None:
    broker.produce(TOPIC, "k", _raw("evt_bad1", amount_cents=REJECTED_AMOUNT))
    client, failures = StandInSnowflake(tmp_path / "sf.db"), iter([True])

    def lost() -> None:
        if next(failures, False):
            raise TimeoutError("commit confirmation lost")

    client.after_commit = lost
    with pytest.raises(RowsRejected):
        _runner(broker, SnowflakeNamedChannelSink(client, TOPIC)).run(threading.Event(), drain=True)


def test_one_dead_partition_neither_starves_the_others_nor_uses_up_the_poll_interval(broker, monkeypatch) -> None:
    for partition in range(3):
        broker.produce(TOPIC, "k", _raw(f"evt_p{partition}"), partition)
    clock = [0.0]
    monkeypatch.setattr("pipeline.sinks.runner.time.monotonic", lambda: clock[0])
    calls: list[int] = []

    class Slow(_NullSink):
        def write_batch(self, partition: int, *_: object) -> None:
            calls.append(partition)
            clock[0] += 100
            if partition == 0:
                raise ConnectionError("down")

    runner = _runner(broker, Slow())
    runner.step()
    assert calls == [0, 1], "two slow writes use up the time allowed between polls"
    runner.step()
    assert calls[2] == 2, "the partition that was left out goes before the one that failed"


# ---- reconcile


@pytest.mark.parametrize(
    ("damage", "is_wrong"),
    [
        ("SELECT 1", False),
        ("DELETE FROM t WHERE _kafka_offset = 60", True),
        ("INSERT INTO t VALUES (0, 50)", True),
        ("INSERT INTO t VALUES (9, 0)", True),
    ],
    ids=["intact", "lost", "unexpected-poison-offset", "unexpected-partition"],
)
def test_reconcile_ignores_rows_the_topic_has_already_deleted(damage: str, is_wrong: bool) -> None:
    # The topic still holds 50-99 (50 is poison) and nothing of partition 1; the table holds everything
    expected = {(0, offset): f"evt_{offset}" for offset in range(51, 100)}
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE t (_kafka_partition INT, _kafka_offset INT)")
    db.executemany("INSERT INTO t VALUES (?, ?)", [(0, o) for o in range(100) if o != 50] + [(1, 3)])
    db.execute(damage)
    query = reconcile_query(expected, "t", oldest={0: 50, 1: 10})
    assert bool(db.execute(query).fetchall()) is is_wrong
    assert "_kafka_offset >= 50" in reconcile_query(expected, "t", "kql", oldest={0: 50, 1: 10})


def test_topic_can_be_read_without_loading_it(broker) -> None:
    replay_events(broker, TOPIC, total_events=20)
    messages = broker.iter_all_messages(TOPIC)
    assert not isinstance(messages, list)
    assert len(expected_offsets(messages, EventDecoder())) == 20


# ---- dead-letter queue


def _letter(raw: bytes, code: str = "SCHEMA_VALIDATION_ERROR", offset: int = 1, **overrides) -> DeadLetterEnvelope:
    return DeadLetterEnvelope(**{
        "dlq_id": f"dlq_{TOPIC}_p0_o{offset}", "original_topic": TOPIC, "original_partition": 0,
        "original_offset": offset, "raw_payload_b64": base64.b64encode(raw).decode(), "error_code": code,
        "error_message": "x", **overrides,
    })


@pytest.mark.parametrize("customer_id", [10012345, "C42", ["cus_0001"]])
def test_repair_never_replaces_a_customer_id_that_is_there(customer_id: object) -> None:
    fixed, reason = dlq_replay.repair_dlq_payload(_letter(_raw(customer_id=customer_id)))
    assert fixed is None and "customer_id" in reason


@pytest.mark.parametrize("customer_id", [None, "", "  "])
def test_repair_fills_in_a_missing_customer_id(customer_id: object) -> None:
    fixed, _ = dlq_replay.repair_dlq_payload(_letter(_raw(customer_id=customer_id)))
    assert fixed is not None and fixed["customer_id"] == "cus_unknown_dlq"


def test_avro_events_read_without_a_registry_can_be_replayed(broker, sink, monkeypatch) -> None:
    schema = load_schema(SCHEMAS / "order_event_v1.avsc")
    _Registry(monkeypatch, {"schema": json.dumps(schema)})
    broker.produce(TOPIC, "k", serialize_avro_wire(_event(), schema, 7))
    assert ResilientOrderConsumer(broker, sink).drain_all().dlq_routed == 1

    assert dlq_replay.replay_dlq_messages(broker, sink)["unrecoverable"] == 1
    decoder = EventDecoder("http://registry")
    assert dlq_replay.replay_dlq_messages(broker, sink, decoder=decoder)["repaired_and_replayed"] == 1
    assert ResilientOrderConsumer(broker, sink, decoder=decoder).drain_all().rows_inserted == 1


def test_limit_gets_past_events_that_cannot_be_repaired(broker, sink) -> None:
    for offset, raw in enumerate((b"{", b"{", _raw(amount_cents=-5))):
        code = "MALFORMED_JSON" if raw == b"{" else "SCHEMA_VALIDATION_ERROR"
        broker.produce(DLQ, "k", _letter(raw, code, offset).model_dump_json().encode(), 0)
    repaired = [dlq_replay.replay_dlq_messages(broker, sink, limit=1)["repaired_and_replayed"] for _ in range(3)]
    assert sum(repaired) == 1


@pytest.mark.parametrize(
    "forgery", [{"original_offset": 2**70}, {"dlq_id": "dlq_\x00"}, {"original_topic": "\x00"}], ids=str
)
def test_a_forged_envelope_does_not_stop_the_replay(broker, sink, forgery: dict) -> None:
    forged = json.loads(_letter(_raw(amount_cents=-5)).model_dump_json())
    broker.produce(DLQ, "k", json.dumps({**forged, **forgery}).encode(), 0)
    broker.produce(DLQ, "k", _letter(_raw(amount_cents=-5), offset=2).model_dump_json().encode(), 0)
    stats = dlq_replay.replay_dlq_messages(broker, sink)
    assert (stats["invalid_envelopes"], stats["repaired_and_replayed"]) == (1, 1)


# ---- command line

cli = CliRunner()


@pytest.mark.parametrize(
    ("app", "command"),
    [
        (pipeline_cli.app, ["produce"]), (pipeline_cli.app, ["consume"]), (pipeline_cli.app, ["seek"]),
        (pipeline_cli.app, ["sink", "databricks-files", "--volume-path", "v", "--drain"]),
        (pipeline_cli.app, ["reconcile"]), (pipeline_cli.app, ["status"]),
        (dlq_replay.app, ["replay"]), (dlq_replay.app, ["inspect"]),
    ],
    ids=lambda v: v[0] if isinstance(v, list) else "",
)
def test_a_mistyped_mode_is_refused(tmp_path, monkeypatch, app, command: list[str]) -> None:
    monkeypatch.chdir(tmp_path)
    assert cli.invoke(app, [*command, "--mode", "Kafka"]).exit_code == 2
    assert list(tmp_path.iterdir()) == []


def test_replay_options(broker, sink, tmp_path) -> None:
    for offset in range(4):
        letter = _letter(_raw(f"evt_{offset:04d}", amount_cents=-5), offset=offset)
        broker.produce(DLQ, "k", letter.model_dump_json().encode(), 0)
    where = ["--broker-dir", str(tmp_path / "broker"), "--db-path", str(tmp_path / "sink.db")]

    def replay(*options: str) -> int:
        result = cli.invoke(dlq_replay.app, ["replay", *where, *options])
        assert result.exit_code == 0, result.output
        return json.loads(result.output)["repaired_and_replayed"]

    def sent() -> int:
        return len(broker.read_all_messages(TOPIC))

    assert (replay("--dry-run"), sent()) == (4, 0)
    assert (replay("--dlq-id", f"dlq_{TOPIC}_p0_o3"), sent()) == (1, 1)
    assert (replay("--limit", "2"), sent()) == (2, 3)
    assert (replay(), sent()) == (1, 4)
    assert (replay(), sent()) == (0, 4)
    assert (replay("--force"), sent()) == (4, 8)


@pytest.mark.parametrize("patch", ['["a"]', '{"dlq_x": "text"}', "not json"])
def test_a_broken_patch_file_is_refused_before_anything_is_sent(broker, sink, tmp_path, patch: str) -> None:
    broker.produce(DLQ, "k", _letter(_raw(amount_cents=-5)).model_dump_json().encode(), 0)
    (tmp_path / "patch.json").write_text(patch, encoding="utf-8")
    result = cli.invoke(dlq_replay.app, [
        "replay", "--broker-dir", str(tmp_path / "broker"), "--db-path", str(tmp_path / "sink.db"),
        "--patch-file", str(tmp_path / "patch.json"),
    ])
    assert result.exit_code == 2
    assert broker.read_all_messages(TOPIC) == []


def test_inspect_as_json_shows_everything_a_patch_needs(broker, sink, tmp_path) -> None:
    letter = _letter(_raw("evt_[/red]", amount_cents=-5))
    broker.produce(DLQ, "k", letter.model_dump_json().encode(), 0)
    where = ["--broker-dir", str(tmp_path / "broker"), "--db-path", str(tmp_path / "sink.db")]
    shown = json.loads(cli.invoke(dlq_replay.app, ["inspect", *where, "--json"]).output)
    assert shown[0]["dlq_id"] == letter.dlq_id
    assert json.loads(shown[0]["payload"])["event_id"] == "evt_[/red]"

    forged = letter.model_copy(
        update={"dlq_id": "dlq_[/red]", "error_message": "[/red]", "raw_payload_b64": "abc"}
    )
    broker.produce(DLQ, "k", forged.model_dump_json().encode(), 0)
    assert cli.invoke(dlq_replay.app, ["inspect", *where]).exit_code == 0
    assert "abc" in cli.invoke(dlq_replay.app, ["inspect", *where, "--json"]).output


def test_seek_moves_the_group_and_consume_uses_it(broker, tmp_path) -> None:
    replay_events(broker, TOPIC, total_events=30)
    where = ["--broker-dir", str(tmp_path / "broker")]
    db = ["--db-path", str(tmp_path / "sink.db")]
    consumed = cli.invoke(pipeline_cli.app, ["consume", *where, *db, "--group-id", "mine"])
    assert json.loads(consumed.output)["rows_inserted"] == 30
    assert sum(broker.get_lag(TOPIC, "mine").values()) == 0
    assert sum(broker.get_lag(TOPIC, "other").values()) == 30

    assert cli.invoke(pipeline_cli.app, ["seek", *where, "--group-id", "mine", "--offset", "0"]).exit_code == 0
    assert sum(broker.get_lag(TOPIC, "mine").values()) == 30
    assert cli.invoke(pipeline_cli.app, ["seek", *where, "--topic", "orders.typo"]).exit_code != 0

    # Past the end means the end, or the events up to there would be skipped when they arrive
    cli.invoke(pipeline_cli.app, ["seek", *where, "--group-id", "mine", "--offset", "999"])
    assert all(o.committed == o.high for o in broker.get_offsets(TOPIC, "mine").values())


def test_a_small_batch_size_still_reads_every_partition(broker) -> None:
    broker.produce(TOPIC, "k", _raw(), 2)
    assert len(broker.poll_batch(TOPIC, "g", max_messages=1, timeout_s=0)) == 1

    for _ in range(9):
        broker.produce(TOPIC, "k", _raw(), 0)
    seen = {m.partition for _ in range(3) for m in broker.poll_batch(TOPIC, "g", max_messages=1, timeout_s=0)}
    assert seen == {0, 2}, "a busy partition must not keep the others waiting"


def test_an_idle_consumer_does_not_read_the_whole_log_again(broker, tmp_path) -> None:
    replay_events(broker, TOPIC, total_events=30)
    broker.commit_offsets(TOPIC, "g", {p: o.high for p, o in broker.get_offsets(TOPIC, "g").items()})
    restarted = LocalPartitionedBroker(tmp_path / "broker")
    assert restarted.poll_batch(TOPIC, "g", timeout_s=0) == []
    assert all(restarted._poll_cursor[("g", TOPIC, p)][1] > 0 for p in range(3))


def test_jsonl_lines_are_forwarded_byte_for_byte(broker, tmp_path) -> None:
    lines = [b"\xef\xbb\xbf" + _raw("evt_bom1"), b'{"order_id": "\xff"}', b'{"n": ' + b"9" * 5000 + b"}", b"[" * 200_000]
    (tmp_path / "in.jsonl").write_bytes(b"\n".join(lines))
    stats = replay_events_from_jsonl(broker, TOPIC, tmp_path / "in.jsonl")
    stored = {m.value_bytes for m in broker.read_all_messages(TOPIC)}
    assert stats["total_messages_produced"] == 4
    assert set(lines[1:]) <= stored
    assert "evt_bom1" in {json.loads(v)["event_id"] for v in stored - set(lines)}


# ---- monitoring


def test_a_silent_client_does_not_hold_the_metrics_server() -> None:
    server = start_metrics_server(PipelineMetrics(), "127.0.0.1", 0)
    try:
        with socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=9) as client:
            assert client.recv(1) == b"", "the server must hang up, not wait for ever"
    finally:
        server.shutdown()


def test_monitoring_a_topic_that_does_not_exist_is_an_alert(broker, sink, tmp_path) -> None:
    broker.produce(TOPIC, "k", _raw())
    ResilientOrderConsumer(broker, sink).drain_all()
    where = {"broker_dir": tmp_path / "broker", "db_path": tmp_path / "sink.db"}
    assert freshness_check.evaluate_freshness(**where)["status"] == "OK"
    result = freshness_check.evaluate_freshness(**where, topic="orders.typo")
    assert result["alert_reasons"] == ["TOPIC_MISSING (orders.typo)"]


@pytest.mark.parametrize(
    ("limits", "reason"),
    [
        ({"max_lag_messages": 0}, "LAG_BREACH"), ({"max_staleness_seconds": -1.0}, "STALENESS_BREACH"),
        ({}, "DLQ_BACKLOG"),
    ],
)
def test_each_breach_is_reported(broker, sink, tmp_path, limits: dict, reason: str) -> None:
    broker.produce(TOPIC, "k", _raw(), 0)
    broker.produce(TOPIC, "k", b"{", 0)
    ResilientOrderConsumer(broker, sink).drain_all()
    if reason != "DLQ_BACKLOG":
        limits = {**limits, "max_dlq_messages": 9}
    broker.produce(TOPIC, "k", _raw("evt_0002"), 0)
    result = freshness_check.evaluate_freshness(tmp_path / "broker", tmp_path / "sink.db", **limits)
    assert [r.split(" ")[0] for r in result["alert_reasons"]] == [reason]


def test_the_check_exits_with_2_and_reports_a_webhook_that_fails(tmp_path, monkeypatch, capsys) -> None:
    def refuse(*_: object, **__: object) -> None:
        raise requests.ConnectionError("https://hooks.example/SECRET refused")

    monkeypatch.setattr(requests, "post", refuse)
    monkeypatch.setattr("sys.argv", ["x", "--broker-dir", str(tmp_path / "no"), "--webhook-url", "https://hooks.example/SECRET"])
    with pytest.raises(SystemExit) as stopped:
        freshness_check.main()
    err = capsys.readouterr().err
    assert stopped.value.code == 2
    assert "webhook" in err and "SECRET" not in err


@pytest.mark.parametrize(
    "dsn", ["postgresql://u:hunter2%@h/db", "postgre://u:hunter2@h/db", "postgresql://u:x@hunter2@h/db"],
)
def test_a_bad_connection_string_never_shows_the_password(dsn: str) -> None:
    with pytest.raises(ValueError, match="connection string") as caught:
        PostgresMergeSink(dsn)
    assert "hunter2" not in str(caught.value)
    assert caught.value.__cause__ is None and caught.value.__suppress_context__


def test_postgres_connections_give_up_on_a_silent_network() -> None:
    options = PostgresMergeSink("postgresql://u:p@h/db?connect_timeout=3").connect_options
    assert "connect_timeout" not in options, "the connection string wins"
    assert PostgresMergeSink("postgresql://u:p@h/db").connect_options["connect_timeout"] == 10
    assert options["keepalives_idle"] > 0 and options["tcp_user_timeout"] > 0

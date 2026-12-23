"""Avro on the wire: registry outages are loud, bad bytes go to the DLQ, cached schemas keep working."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import requests

from pipeline.broker import LocalPartitionedBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.schema_registry import load_schema, serialize_avro_wire
from pipeline.serde import EventDecoder, SchemaRegistryUnavailable
from pipeline.sink import SqliteMergeSink

SCHEMA = load_schema(Path(__file__).resolve().parents[1] / "schemas" / "order_event_v2_compatible.avsc")
TOPIC = "orders.events.v1"


class FakeRegistry:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.up = True
        monkeypatch.setattr(requests, "get", self._get)

    def _get(self, url: str, timeout: float) -> requests.Response:
        if not self.up:
            raise requests.ConnectionError("refused")
        resp = requests.Response()
        resp.status_code = 200 if url.endswith("/schemas/ids/7") else 404
        resp._content = json.dumps({"schema": json.dumps(SCHEMA)}).encode()
        return resp


def _avro(event_id: str, amount: int = 100) -> bytes:
    now = datetime.now(UTC).isoformat()
    return serialize_avro_wire(
        {
            "event_id": event_id, "event_type": "order.paid", "order_id": "ord_0001",
            "customer_id": "cus_0001", "amount_cents": amount, "currency": "USD",
            "event_ts": now, "produced_at": now,
        },
        SCHEMA, 7,
    )


@pytest.fixture
def pipeline(tmp_path: Path):
    broker, sink = LocalPartitionedBroker(tmp_path / "b"), SqliteMergeSink(tmp_path / "s.db")
    yield broker, sink
    sink.close()
    broker.close()


def test_cached_schema_survives_an_outage_and_a_new_consumer_fails_loudly(pipeline, monkeypatch) -> None:
    registry = FakeRegistry(monkeypatch)
    broker, sink = pipeline
    running = ResilientOrderConsumer(broker, sink, decoder=EventDecoder("http://registry"))
    broker.produce(TOPIC, "k", _avro("evt_0001"))
    running.drain_all()

    registry.up = False
    broker.produce(TOPIC, "k", _avro("evt_0002"))
    running.drain_all()
    assert running.metrics.rows_inserted == 2

    broker.produce(TOPIC, "k", _avro("evt_0003"))
    fresh = ResilientOrderConsumer(broker, sink, decoder=EventDecoder("http://registry"))
    with pytest.raises(SchemaRegistryUnavailable):
        fresh.drain_all()
    # The good event must still be waiting, not sitting in the DLQ
    assert broker.read_all_messages("orders.events.dlq") == []
    assert sum(broker.get_lag(TOPIC, fresh.group_id).values()) == 1


@pytest.mark.parametrize("registry_url", [None, "http://registry"])
def test_bytes_that_only_look_like_avro_go_to_the_dlq(pipeline, monkeypatch, registry_url) -> None:
    FakeRegistry(monkeypatch)
    broker, sink = pipeline
    for junk in (b"\x00", b"\x00\x00\x00\x00\x63junk", b"\x00\x00\x00\x00\x07\xff\xff"):
        broker.produce(TOPIC, "k", junk)
    metrics = ResilientOrderConsumer(broker, sink, decoder=EventDecoder(registry_url)).drain_all()
    assert metrics.dlq_routed == 3


def test_avro_dead_letters_can_be_repaired(pipeline, monkeypatch) -> None:
    from cli.dlq_replay import replay_dlq_messages

    FakeRegistry(monkeypatch)
    broker, sink = pipeline
    decoder = EventDecoder("http://registry")
    broker.produce(TOPIC, "k", _avro("evt_neg1", amount=-5))
    ResilientOrderConsumer(broker, sink, decoder=decoder).drain_all()

    assert replay_dlq_messages(broker, sink, decoder=decoder)["repaired_and_replayed"] == 1
    assert ResilientOrderConsumer(broker, sink, decoder=decoder).drain_all().rows_inserted == 1

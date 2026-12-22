"""Unified CLI entrypoint to run producer, consumer, offset seek, and status checks
in either local WAL mode or live Docker Kafka KRaft + PostgreSQL 16 mode.
"""

from __future__ import annotations

import json
import signal
import sys
import threading
from pathlib import Path

import typer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.broker import BrokerClient, KafkaKRaftBroker, LocalPartitionedBroker  # noqa: E402
from pipeline.consumer import ResilientOrderConsumer  # noqa: E402
from pipeline.metrics import PipelineMetrics, start_metrics_server  # noqa: E402
from pipeline.producer import replay_events, replay_events_from_jsonl  # noqa: E402
from pipeline.sink import PostgresMergeSink, SinkBackend, SqliteMergeSink  # noqa: E402

app = typer.Typer(help="Operate the resilient Kafka KRaft event pipeline")


def _broker(mode: str, broker_dir: Path, bootstrap_servers: str) -> BrokerClient:
    if mode == "kafka":
        return KafkaKRaftBroker(bootstrap_servers)
    return LocalPartitionedBroker(broker_dir)


def _sink(pg_dsn: str | None, db_path: Path) -> SinkBackend:
    if pg_dsn:
        return PostgresMergeSink(pg_dsn)
    return SqliteMergeSink(db_path)


@app.command()
def produce(
    topic: str = typer.Option("orders.events.v1"),
    mode: str = typer.Option("local", help="local or kafka"),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("localhost:9092"),
    input_file: Path | None = typer.Option(None, help="Optional JSONL event log to replay"),
    total_events: int = typer.Option(1000),
    rate_eps: float = typer.Option(0.0, help="Target events/sec (0 = unthrottled)"),
    duplicate_rate: float = typer.Option(0.0),
    malformed_rate: float = typer.Option(0.0),
    late_rate: float = typer.Option(0.0),
    exact_faults: bool = typer.Option(False),
    schema_version: int = typer.Option(1),
    seed: int = typer.Option(42),
) -> None:
    """Replay a real JSONL event log or synthetic fault-injected stream."""
    broker = _broker(mode, broker_dir, bootstrap_servers)
    try:
        if input_file is not None:
            stats = replay_events_from_jsonl(broker, topic, input_file, rate_eps=rate_eps)
        else:
            stats = replay_events(
                broker,
                topic,
                total_events=total_events,
                rate_eps=rate_eps,
                duplicate_rate=duplicate_rate,
                malformed_rate=malformed_rate,
                late_rate=late_rate,
                exact_fault_counts=exact_faults,
                schema_version=schema_version,
                seed=seed,
            )
    finally:
        broker.close()
    print(json.dumps(stats, indent=2))


@app.command()
def consume(
    topic: str = typer.Option("orders.events.v1"),
    group_id: str = typer.Option("orders-mergesink-v1"),
    mode: str = typer.Option("local", help="local or kafka"),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("localhost:9092"),
    db_path: Path = typer.Option(Path("data/events_sink.db")),
    pg_dsn: str | None = typer.Option(None),
    batch_size: int = typer.Option(500),
    watermark_minutes: int = typer.Option(10),
    max_future_skew_minutes: int = typer.Option(5),
    metrics_port: int = typer.Option(0, help="Expose Prometheus /metrics on this port (e.g. 9108)"),
    drain: bool = typer.Option(True, help="Drain until lag hits 0 and exit"),
) -> None:
    """Start the manual-offset resilient consumer with optional Prometheus exporter."""
    broker = _broker(mode, broker_dir, bootstrap_servers)
    sink = _sink(pg_dsn, db_path)
    metrics = PipelineMetrics()
    server = start_metrics_server(metrics, port=metrics_port) if metrics_port > 0 else None
    try:
        consumer = ResilientOrderConsumer(
            broker=broker,
            sink=sink,
            topic=topic,
            group_id=group_id,
            watermark_minutes=watermark_minutes,
            max_future_skew_minutes=max_future_skew_minutes,
            batch_size=batch_size,
            metrics=metrics,
        )
        if drain:
            consumer.drain_all()
        else:
            stop = threading.Event()
            # Finish the in-flight batch and exit cleanly on Ctrl+C or `docker stop`
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, lambda *_: stop.set())
            consumer.run_until_stopped(stop, drain_after_stop=False)
        print(json.dumps(metrics.to_summary_dict(), indent=2))
    finally:
        if server is not None:
            server.shutdown()
        sink.close()
        broker.close()


@app.command()
def seek(
    topic: str = typer.Option("orders.events.v1"),
    group_id: str = typer.Option("orders-mergesink-v1"),
    offset: int = typer.Option(0, help="Target offset to apply across all 3 partitions"),
    mode: str = typer.Option("local"),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("localhost:9092"),
) -> None:
    """Reset consumer group offsets across partitions for controlled replay."""
    broker = _broker(mode, broker_dir, bootstrap_servers)
    try:
        targets = {0: offset, 1: offset, 2: offset}
        broker.seek_offsets(topic, group_id, targets)
        lag = broker.get_lag(topic, group_id)
    finally:
        broker.close()
    print(json.dumps({"seeked_offsets": targets, "lag_after_seek": lag}, indent=2))


@app.command()
def status(
    topic: str = typer.Option("orders.events.v1"),
    group_id: str = typer.Option("orders-mergesink-v1"),
    mode: str = typer.Option("local"),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("localhost:9092"),
    db_path: Path = typer.Option(Path("data/events_sink.db")),
    pg_dsn: str | None = typer.Option(None),
) -> None:
    """Inspect consumer lag, persisted watermarks, and sink row counts."""
    broker = (
        KafkaKRaftBroker(bootstrap_servers)
        if mode == "kafka"
        else LocalPartitionedBroker(broker_dir, create_if_missing=False)
    )
    sink = PostgresMergeSink(pg_dsn) if pg_dsn else SqliteMergeSink(db_path, read_only=True)
    try:
        lag = (
            broker.get_lag(topic, group_id, create_missing=False)
            if isinstance(broker, LocalPartitionedBroker)
            else broker.get_lag(topic, group_id)
        )
        wms = {p: ts.isoformat() for p, ts in sink.load_watermarks(group_id, topic).items()}
        summary = sink.get_summary_counts()
    finally:
        sink.close()
        broker.close()
    print(json.dumps({"lag": lag, "watermarks": wms, "sink": summary}, indent=2))


if __name__ == "__main__":
    app()

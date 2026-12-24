"""Unified CLI entrypoint to run producer, consumer, offset seek, and status checks
in either local WAL mode or live Docker Kafka KRaft + PostgreSQL mode.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from pathlib import Path

import typer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.broker import BrokerClient, BrokerMode, KafkaKRaftBroker, LocalPartitionedBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.metrics import PipelineMetrics, start_metrics_server
from pipeline.producer import (
    avro_encoder,
    json_encoder,
    replay_events,
    replay_events_from_jsonl,
)
from pipeline.reconcile import expected_offsets, reconcile_query, unique_query
from pipeline.schema_registry import load_schema
from pipeline.serde import EventDecoder
from pipeline.sink import PostgresMergeSink, SinkBackend, SqliteMergeSink
from pipeline.sinks.base import CloudSink
from pipeline.sinks.runner import SinkRunner
from pipeline.sinks.source import KafkaSource, LocalSource

SCHEMAS = Path(__file__).resolve().parents[2] / "schemas"

# Locals stay out of tracebacks: they hold connection strings and secrets
app = typer.Typer(
    help="Operate the resilient Kafka KRaft event pipeline", pretty_exceptions_show_locals=False
)


def _broker(
    mode: BrokerMode, broker_dir: Path, bootstrap_servers: str, instance_id: str | None = None
) -> BrokerClient:
    if mode == "kafka":
        return KafkaKRaftBroker(bootstrap_servers, instance_id=instance_id)
    return LocalPartitionedBroker(broker_dir)


def _sink(pg_dsn: str | None, db_path: Path) -> SinkBackend:
    if pg_dsn:
        return PostgresMergeSink(pg_dsn)
    return SqliteMergeSink(db_path)


def _stop_on_signal() -> threading.Event:
    """Finish the in-flight batch and exit cleanly on Ctrl+C or `docker stop`."""
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    return stop


def _env(*names: str) -> list[str]:
    """Read required settings from the environment, naming every missing one at once."""
    missing = [name for name in names if not os.environ.get(name)]
    if missing:
        raise typer.BadParameter(f"set these environment variables first: {', '.join(missing)}")
    return [os.environ[name] for name in names]


def _cloud_sink(target: str, topic: str, volume_path: str | None) -> CloudSink:
    if target == "snowflake":
        from pipeline.sinks.snowflake_named import SnowflakeNamedChannelSink

        database, schema, table, profile = _env(
            "SNOWFLAKE_DATABASE", "SNOWFLAKE_SCHEMA", "SNOWFLAKE_TABLE", "SNOWFLAKE_PROFILE_JSON"
        )
        return SnowflakeNamedChannelSink.connect(topic, database, schema, table, profile)
    if target == "databricks-files":
        from pipeline.sinks.databricks_files import DatabricksFilesSink, DatabricksVolume, LocalVolume

        if not volume_path:
            raise typer.BadParameter("--volume-path is required for databricks-files")
        volume = DatabricksVolume() if volume_path.startswith("/Volumes/") else LocalVolume()
        return DatabricksFilesSink(volume, volume_path, topic)
    if target == "databricks-zerobus":
        from pipeline.sinks.databricks_zerobus import DatabricksZerobusSink

        return DatabricksZerobusSink.connect(
            *_env(
                "ZEROBUS_ENDPOINT", "DATABRICKS_HOST", "ZEROBUS_TABLE_NAME",
                "DATABRICKS_CLIENT_ID", "DATABRICKS_CLIENT_SECRET",
            )
        )
    if target == "fabric":
        from pipeline.sinks.fabric_eventstream import FabricEventstreamSink, eventstream_config

        bootstrap, connection_string, entity = _env(
            "FABRIC_BOOTSTRAP_SERVERS", "FABRIC_CONNECTION_STRING", "FABRIC_ENTITY"
        )
        return FabricEventstreamSink(eventstream_config(bootstrap, connection_string), entity)
    raise typer.BadParameter(
        "target must be snowflake, databricks-files, databricks-zerobus or fabric"
    )


@app.command()
def produce(
    topic: str = typer.Option("orders.events.v1"),
    mode: BrokerMode = typer.Option(BrokerMode.local),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
    input_file: Path | None = typer.Option(None, help="Optional JSONL event log to replay"),
    total_events: int = typer.Option(1000),
    rate_eps: float = typer.Option(0.0, help="Target events/sec (0 = unthrottled)"),
    duplicate_rate: float = typer.Option(0.0),
    malformed_rate: float = typer.Option(0.0),
    late_rate: float = typer.Option(0.0),
    exact_faults: bool = typer.Option(False),
    schema_version: int = typer.Option(1),
    seed: int = typer.Option(42),
    first_seq: int = typer.Option(1, help="First event number; separate runs need separate ranges"),
    registry_url: str | None = typer.Option(None, envvar="PIPELINE_REGISTRY_URL", help="Send Avro, using this Schema Registry"),
) -> None:
    """Replay a real JSONL event log or synthetic fault-injected stream."""
    encode = json_encoder
    if registry_url:
        name = "order_event_v2_compatible.avsc" if schema_version >= 2 else "order_event_v1.avsc"
        encode = avro_encoder(registry_url, f"{topic}-value", load_schema(SCHEMAS / name))
    broker = _broker(mode, broker_dir, bootstrap_servers)
    try:
        if input_file is not None:
            stats = replay_events_from_jsonl(broker, topic, input_file, rate_eps=rate_eps, encode=encode)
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
                encode=encode,
                first_seq=first_seq,
            )
    finally:
        broker.close()
    print(json.dumps(stats, indent=2))


@app.command()
def consume(
    topic: str = typer.Option("orders.events.v1"),
    dlq_topic: str = typer.Option("orders.events.dlq"),
    late_topic: str = typer.Option("orders.events.late"),
    group_id: str = typer.Option("orders-mergesink-v1"),
    instance_id: str | None = typer.Option(None, help="Static member id: faster restart after a crash"),
    registry_url: str | None = typer.Option(None, envvar="PIPELINE_REGISTRY_URL", help="Schema Registry, needed to read Avro events"),
    mode: BrokerMode = typer.Option(BrokerMode.local),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
    db_path: Path = typer.Option(Path("data/events_sink.db")),
    pg_dsn: str | None = typer.Option(None, envvar="PIPELINE_PG_DSN"),
    batch_size: int = typer.Option(500, min=1),
    watermark_minutes: int = typer.Option(10),
    max_future_skew_minutes: int = typer.Option(5),
    metrics_port: int = typer.Option(0, help="Expose Prometheus /metrics on this port (e.g. 9108)"),
    drain: bool = typer.Option(True, help="Drain until lag hits 0 and exit"),
) -> None:
    """Start the manual-offset resilient consumer with optional Prometheus exporter."""
    decoder = EventDecoder(registry_url)
    decoder.check_registry()
    broker = _broker(mode, broker_dir, bootstrap_servers, instance_id)
    sink = _sink(pg_dsn, db_path)
    metrics = PipelineMetrics(sink=sink.name)
    server = start_metrics_server(metrics, port=metrics_port) if metrics_port > 0 else None
    try:
        consumer = ResilientOrderConsumer(
            broker=broker,
            sink=sink,
            topic=topic,
            dlq_topic=dlq_topic,
            late_topic=late_topic,
            group_id=group_id,
            watermark_minutes=watermark_minutes,
            max_future_skew_minutes=max_future_skew_minutes,
            batch_size=batch_size,
            metrics=metrics,
            decoder=decoder,
        )
        if drain:
            consumer.drain_all()
        else:
            consumer.run_until_stopped(_stop_on_signal(), drain_after_stop=False)
        print(json.dumps(metrics.to_summary_dict(), indent=2))
    finally:
        if server is not None:
            server.shutdown()
        sink.close()
        broker.close()


@app.command()
def sink(
    target: str = typer.Argument(help="snowflake, databricks-files, databricks-zerobus or fabric"),
    topic: str = typer.Option("orders.events.v1"),
    group_id: str | None = typer.Option(None, help="Default: orders-sink-<target>"),
    instance_id: str | None = typer.Option(None, help="Static member id: faster restart after a crash"),
    registry_url: str | None = typer.Option(None, envvar="PIPELINE_REGISTRY_URL", help="Schema Registry, needed to read Avro events"),
    mode: BrokerMode = typer.Option(BrokerMode.local),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
    volume_path: str | None = typer.Option(
        None, help="databricks-files: /Volumes/<catalog>/<schema>/<volume>/..., or a local folder"
    ),
    batch_size: int = typer.Option(500, min=1),
    linger_s: float = typer.Option(0.5, help="Longest wait to fill a batch"),
    metrics_port: int = typer.Option(0, help="Expose Prometheus /metrics on this port"),
    drain: bool = typer.Option(False, help="Exit once the topic is fully stored"),
) -> None:
    """Run one cloud sink in its own consumer group."""
    # One group per destination: a slow or broken one falls behind alone
    group = group_id or f"orders-sink-{target}"
    decoder = EventDecoder(registry_url)
    decoder.check_registry()
    cloud = _cloud_sink(target, topic, volume_path)
    metrics = PipelineMetrics(sink=cloud.name)
    server = start_metrics_server(metrics, port=metrics_port) if metrics_port > 0 else None
    runner = SinkRunner(
        lambda start: KafkaSource(bootstrap_servers, topic, group, start, instance_id)
        if mode == "kafka"
        else LocalSource(LocalPartitionedBroker(broker_dir), topic, group, start),
        cloud,
        metrics,
        decoder=decoder,
        batch_size=batch_size,
        linger_s=linger_s,
    )
    try:
        runner.run(_stop_on_signal(), drain=drain)
    finally:
        runner.close()
        if server is not None:
            server.shutdown()
    print(json.dumps(metrics.to_summary_dict(), indent=2))


@app.command()
def reconcile(
    table: str = typer.Option("orders_events", help="Destination table to check"),
    unique_view: str | None = typer.Option(None, help="Check this one-row-per-event view instead"),
    dialect: str = typer.Option("sql", help="sql (Snowflake, Databricks) or kql (Fabric)"),
    topic: str = typer.Option("orders.events.v1"),
    registry_url: str | None = typer.Option(None, envvar="PIPELINE_REGISTRY_URL"),
    mode: BrokerMode = typer.Option(BrokerMode.local),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
) -> None:
    """Read the topic and print a query that returns no rows if the destination matches it."""
    broker = _broker(mode, broker_dir, bootstrap_servers)
    try:
        # No group is needed for this; the name only fills the client's required setting
        oldest = {p: o.low for p, o in broker.get_offsets(topic, "orders-reconcile").items()}
        expected = expected_offsets(broker.iter_all_messages(topic), EventDecoder(registry_url))
    finally:
        broker.close()
    if unique_view and any(oldest.values()):
        raise typer.BadParameter(
            "retention has already deleted events from this topic, so it no longer says how many the "
            "view should hold. Check the table with --table instead."
        )
    if unique_view:
        print(unique_query(expected, unique_view, dialect))
    else:
        print(reconcile_query(expected, table, dialect, oldest=oldest))


@app.command()
def seek(
    topic: str = typer.Option("orders.events.v1"),
    group_id: str = typer.Option("orders-mergesink-v1"),
    offset: int = typer.Option(0, min=0, help="Target offset for every partition, or the nearest it still holds"),
    mode: BrokerMode = typer.Option(BrokerMode.local),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
) -> None:
    """Reset consumer group offsets across partitions for controlled replay."""
    broker = _broker(mode, broker_dir, bootstrap_servers)
    try:
        if isinstance(broker, LocalPartitionedBroker) and not broker.has_topic(topic):
            raise typer.BadParameter(f"no topic {topic}")
        current = broker.get_offsets(topic, group_id)
        if not current:
            raise typer.BadParameter(f"no topic {topic}")
        # Clamped: an offset that retention has deleted would be reported as data loss
        targets = {p: min(max(offset, o.low), o.high) for p, o in current.items()}
        broker.seek_offsets(topic, group_id, targets)
        lag = broker.get_lag(topic, group_id)
    finally:
        broker.close()
    print(json.dumps({"seeked_offsets": targets, "lag_after_seek": lag}, indent=2))


@app.command()
def status(
    topic: str = typer.Option("orders.events.v1"),
    group_id: str = typer.Option("orders-mergesink-v1"),
    mode: BrokerMode = typer.Option(BrokerMode.local),
    broker_dir: Path = typer.Option(Path(".local_broker")),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
    db_path: Path = typer.Option(Path("data/events_sink.db")),
    pg_dsn: str | None = typer.Option(None, envvar="PIPELINE_PG_DSN"),
) -> None:
    """Inspect consumer lag, persisted watermarks, and sink row counts."""
    if not pg_dsn and not db_path.exists():
        raise typer.BadParameter(f"no database at {db_path}. Pass --pg-dsn or --db-path.")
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

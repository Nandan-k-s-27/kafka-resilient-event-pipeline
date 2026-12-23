"""Runs a real sink against a local stand-in destination. Used by the drills only."""

from __future__ import annotations

import argparse
import threading
from pathlib import Path

from chaos.common import BOOTSTRAP
from chaos.standins import StandInSnowflake
from pipeline.broker import kafka_client_config
from pipeline.metrics import PipelineMetrics, start_metrics_server
from pipeline.serde import EventDecoder
from pipeline.sinks.fabric_eventstream import FabricEventstreamSink
from pipeline.sinks.runner import SinkRunner
from pipeline.sinks.snowflake_named import SnowflakeNamedChannelSink
from pipeline.sinks.source import KafkaSource


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("sink", choices=["snowflake", "fabric"])
    parser.add_argument("--destination", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--instance-id")
    parser.add_argument("--registry-url")
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP)
    parser.add_argument("--metrics-port", type=int, required=True)
    args = parser.parse_args()

    if args.sink == "snowflake":
        # The delay widens the window in which a kill lands in the middle of a batch
        client = StandInSnowflake(Path(args.destination), commit_delay_s=0.05)
        sink = SnowflakeNamedChannelSink(client, args.topic)
    else:
        # An Eventstream custom endpoint speaks Kafka, so a local topic is a close stand-in
        sink = FabricEventstreamSink(kafka_client_config(args.bootstrap_servers), args.destination)
    metrics = PipelineMetrics(sink=sink.name)
    start_metrics_server(metrics, port=args.metrics_port)
    SinkRunner(
        lambda start: KafkaSource(
            args.bootstrap_servers, args.topic, args.group_id, start, args.instance_id
        ),
        sink, metrics, decoder=EventDecoder(args.registry_url), linger_s=0.2,
    ).run(threading.Event())


if __name__ == "__main__":
    main()

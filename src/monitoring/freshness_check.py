"""Read-only freshness, consumer lag, partition skew, and DLQ SLA monitor."""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.broker import KafkaKRaftBroker, LocalPartitionedBroker
from pipeline.models import DeadLetterEnvelope, normalize_utc_dt
from pipeline.sink import PostgresMergeSink, SqliteMergeSink


def _emit_webhook_alert(webhook_url: str, payload: dict[str, Any]) -> None:
    # Never mask SLA exit code 2 if the webhook fails. The URL itself is a secret, so it is not printed
    try:
        resp = requests.post(webhook_url, json=payload, timeout=5)
        problem = None if resp.ok else f"HTTP {resp.status_code}"
    except Exception as exc:
        problem = type(exc).__name__
    if problem:
        print(f"the alert webhook failed: {problem}", file=sys.stderr)


def evaluate_freshness(
    broker_dir: Path,
    db_path: Path,
    topic: str = "orders.events.v1",
    dlq_topic: str = "orders.events.dlq",
    group_id: str = "orders-mergesink-v1",
    max_lag_messages: int = 500,
    max_partition_lag: int | None = None,
    max_staleness_seconds: float = 120.0,
    max_dlq_messages: int = 0,
    mode: str = "local",
    bootstrap_servers: str = "127.0.0.1:9092",
    pg_dsn: str | None = None,
    webhook_url: str | None = None,
) -> dict[str, Any]:
    """Evaluate SLA health without mutating broker directories or SQLite files."""
    if mode == "local" and (not Path(broker_dir).exists() or (pg_dsn is None and not Path(db_path).exists())):
        result: dict[str, Any] = {
            "status": "ALERT",
            "alert_reasons": ["BROKER_OR_SINK_MISSING"],
            "topic": topic,
            "group_id": group_id,
            "total_lag": None,
            "lag_by_partition": {},
            "dlq_depth": None,
            "staleness_seconds": None,
            "lag_breach": False,
            "partition_skew_breach": False,
            "staleness_breach": True,
            "dlq_breach": False,
        }
        if webhook_url:
            _emit_webhook_alert(webhook_url, result)
        return result

    broker = (
        KafkaKRaftBroker(bootstrap_servers)
        if mode == "kafka"
        else LocalPartitionedBroker(broker_dir, create_if_missing=False)
    )
    sink = PostgresMergeSink(pg_dsn) if pg_dsn else SqliteMergeSink(db_path, read_only=True)
    try:
        if isinstance(broker, LocalPartitionedBroker):
            lag_by_part = broker.get_lag(topic, group_id, create_missing=False) if broker.has_topic(topic) else {}
            dlq_msgs = broker.read_all_messages(dlq_topic, create_missing=False)
        else:
            lag_by_part = broker.get_lag(topic, group_id)
            dlq_msgs = broker.read_all_messages(dlq_topic)
        audit_map = sink.get_dlq_audit_map()
        summary = sink.get_summary_counts()
        watermarks = {p: ts.isoformat() for p, ts in sink.load_watermarks(group_id, topic).items()}
    finally:
        sink.close()
        broker.close()

    total_lag = sum(lag_by_part.values())
    max_single_part_lag = max(lag_by_part.values(), default=0)

    # Deduplicate DLQ records by deterministic dlq_id so at-least-once broker retries don't double-count
    unique_dlq_ids: set[str] = set()
    for m in dlq_msgs:
        try:
            env = DeadLetterEnvelope.model_validate_json(m.value_bytes.decode("utf-8"))
            unique_dlq_ids.add(env.dlq_id)
        except Exception:
            unique_dlq_ids.add(f"raw_p{m.partition}_o{m.offset}")

    pending_dlq = sum(1 for did in unique_dlq_ids if audit_map.get(did) is None)
    unrecoverable_dlq = sum(1 for did in unique_dlq_ids if audit_map.get(did) == "UNRECOVERABLE")
    replayed_dlq = sum(1 for did in unique_dlq_ids if audit_map.get(did) == "REPLAYED")
    dlq_msgs_cnt = len(dlq_msgs)

    latest_commit = summary["latest_committed_at"]
    staleness_seconds: float | None = None
    if latest_commit:
        dt = normalize_utc_dt(latest_commit)
        staleness_seconds = round(max(0.0, (datetime.now(UTC) - dt).total_seconds()), 2)

    lag_breach = total_lag > max_lag_messages
    skew_breach = max_partition_lag is not None and max_single_part_lag > max_partition_lag
    staleness_breach = staleness_seconds is None or staleness_seconds > max_staleness_seconds
    dlq_breach = pending_dlq > max_dlq_messages

    reasons: list[str] = []
    if not lag_by_part:
        reasons.append(f"TOPIC_MISSING ({topic})")
    if lag_breach:
        reasons.append(f"LAG_BREACH ({total_lag} > {max_lag_messages})")
    if skew_breach:
        reasons.append(f"PARTITION_SKEW_BREACH ({max_single_part_lag} > {max_partition_lag})")
    if staleness_breach:
        reasons.append(
            f"STALENESS_BREACH (staleness={staleness_seconds}s > {max_staleness_seconds}s)"
        )
    if dlq_breach:
        reasons.append(f"DLQ_BACKLOG ({pending_dlq} unreplayed > {max_dlq_messages})")

    status = "ALERT" if reasons else "OK"
    result = {
        "status": status,
        "alert_reasons": reasons,
        "topic": topic,
        "group_id": group_id,
        "total_lag": total_lag,
        "lag_by_partition": lag_by_part,
        "max_partition_lag_observed": max_single_part_lag,
        "max_lag_threshold": max_lag_messages,
        "max_partition_lag_threshold": max_partition_lag,
        "dlq_depth_total": dlq_msgs_cnt,
        "dlq_unique_ids": len(unique_dlq_ids),
        "dlq_pending_unreplayed": pending_dlq,
        "dlq_replayed": replayed_dlq,
        "dlq_unrecoverable": unrecoverable_dlq,
        "max_dlq_threshold": max_dlq_messages,
        "staleness_seconds": staleness_seconds,
        "max_staleness_seconds": max_staleness_seconds,
        "lag_breach": lag_breach,
        "partition_skew_breach": skew_breach,
        "staleness_breach": staleness_breach,
        "dlq_breach": dlq_breach,
        "watermarks": watermarks,
        "sink_counts": summary,
    }
    if status == "ALERT" and webhook_url:
        _emit_webhook_alert(webhook_url, result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Check Kafka consumer lag, DLQ depth, and sink freshness SLA")
    parser.add_argument("--mode", choices=["local", "kafka"], default="local")
    parser.add_argument("--broker-dir", type=Path, default=Path(".local_broker"))
    parser.add_argument("--bootstrap-servers", default=os.environ.get("PIPELINE_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    parser.add_argument("--db-path", type=Path, default=Path("data/events_sink.db"))
    parser.add_argument("--pg-dsn", default=os.environ.get("PIPELINE_PG_DSN"))
    parser.add_argument("--topic", default="orders.events.v1")
    parser.add_argument("--dlq-topic", default="orders.events.dlq")
    parser.add_argument("--group-id", default="orders-mergesink-v1")
    parser.add_argument("--max-lag", type=int, default=500)
    parser.add_argument("--max-partition-lag", type=int, default=None)
    parser.add_argument("--max-staleness-seconds", type=float, default=120.0)
    parser.add_argument("--max-dlq", type=int, default=0)
    parser.add_argument(
        "--webhook-url", default=os.environ.get("PIPELINE_WEBHOOK_URL"),
        help="Better set as PIPELINE_WEBHOOK_URL: other users can see command lines",
    )
    args = parser.parse_args()

    try:
        result = evaluate_freshness(
            broker_dir=args.broker_dir,
            db_path=args.db_path,
            topic=args.topic,
            dlq_topic=args.dlq_topic,
            group_id=args.group_id,
            max_lag_messages=args.max_lag,
            max_partition_lag=args.max_partition_lag,
            max_staleness_seconds=args.max_staleness_seconds,
            max_dlq_messages=args.max_dlq,
            mode=args.mode,
            bootstrap_servers=args.bootstrap_servers,
            pg_dsn=args.pg_dsn,
            webhook_url=args.webhook_url,
        )
    except Exception as exc:
        # An unreachable broker or database is an SLA breach (exit 2), not a monitor crash
        result = {"status": "ALERT", "alert_reasons": [f"CHECK_FAILED: {type(exc).__name__}: {exc}"]}
        if args.webhook_url:
            _emit_webhook_alert(args.webhook_url, result)
    print(json.dumps(result, indent=2))
    if result["status"] != "OK":
        raise SystemExit(2)


if __name__ == "__main__":
    main()

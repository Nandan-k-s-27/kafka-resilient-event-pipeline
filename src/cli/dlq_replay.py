"""Dead-letter queue inspection, safe repair, and idempotent replay CLI.

Key production guarantees:
  - Idempotent: skips `dlq_id` entries already marked REPLAYED in `dlq_replay_audit`
    unless `--force` is passed.
  - No silent data fabrication: unrecoverable truncated/non-object JSON payloads are
    audited as UNRECOVERABLE unless an operator supplies `--patch-file`.
  - Safe type guards prevent crashes on malformed fields (e.g., string/bool `amount_cents`).
  - Tags replayed payloads with `_dlq_replay_id` so aged poison pills bypass the
    10-minute event-time watermark quarantine on deliberate backfill.
  - Works in both `--mode local` (WAL + SQLite) and `--mode kafka` (KRaft + Postgres/SQLite).
"""

from __future__ import annotations

import base64
import json
import sys
from pathlib import Path
from typing import Any

import typer
from rich.console import Console
from rich.markup import escape
from rich.table import Table

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.broker import BrokerClient, BrokerMode, KafkaKRaftBroker, LocalPartitionedBroker
from pipeline.models import DeadLetterEnvelope, OrderEvent
from pipeline.serde import EventDecoder, UndecodableEvent
from pipeline.sink import PostgresMergeSink, SinkBackend, SqliteMergeSink

# Locals stay out of tracebacks: they hold the database password
app = typer.Typer(
    help="Inspect and replay poison messages from orders.events.dlq", pretty_exceptions_show_locals=False
)
console = Console()


def _open_broker(
    mode: BrokerMode, broker_dir: Path, bootstrap_servers: str, read_only: bool = False
) -> BrokerClient:
    if mode == "kafka":
        return KafkaKRaftBroker(bootstrap_servers)
    return LocalPartitionedBroker(broker_dir, create_if_missing=not read_only)


def _open_sink(pg_dsn: str | None, db_path: Path, read_only: bool = False) -> SinkBackend:
    if pg_dsn:
        return PostgresMergeSink(pg_dsn)
    return SqliteMergeSink(db_path, read_only=read_only)


def _parse_envelope(value: bytes) -> DeadLetterEnvelope | None:
    """Return None for a foreign or corrupt DLQ record instead of aborting the whole run."""
    try:
        return DeadLetterEnvelope.model_validate_json(value)
    except ValueError:
        return None


def _payload_text(envelope: DeadLetterEnvelope) -> str:
    try:
        return base64.b64decode(envelope.raw_payload_b64).decode("utf-8", "backslashreplace")
    except ValueError:
        return f"(not valid base64) {envelope.raw_payload_b64}"


def _load_patches(path: Path) -> dict[str, dict[str, Any]]:
    try:
        patches = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise typer.BadParameter(f"cannot read {path}: {exc}") from exc
    if not isinstance(patches, dict) or not all(isinstance(event, dict) for event in patches.values()):
        raise typer.BadParameter(f"{path} must map each dlq_id to a whole event: {{dlq_id: {{...}}}}")
    return patches


def repair_dlq_payload(
    envelope: DeadLetterEnvelope,
    patch_map: dict[str, dict[str, Any]] | None = None,
    decoder: EventDecoder | None = None,
) -> tuple[dict[str, Any] | None, str]:
    """Attempt deterministic, non-fabricating repair on known recoverable poison formats.

    Returns `(repaired_dict_or_None, reason)`.
    """
    if patch_map and envelope.dlq_id in patch_map:
        candidate = dict(patch_map[envelope.dlq_id])
        try:
            OrderEvent.model_validate(candidate)
            return candidate, "manual_patch_file"
        except Exception as exc:
            return None, f"manual_patch_invalid: {exc}"

    if envelope.error_code in {"MALFORMED_JSON", "FUTURE_TIMESTAMP_ERROR"}:
        # Never fabricate synthetic orders for truncated JSON, bad UTF-8, or skewed timestamps.
        # Operators must resolve these explicitly via --patch-file.
        return None, f"requires_manual_patch ({envelope.error_code})"

    try:
        obj = (decoder or EventDecoder()).decode(base64.b64decode(envelope.raw_payload_b64))
    except (ValueError, UndecodableEvent) as exc:
        # An Avro event that was read without a registry decodes here once the registry is given
        if envelope.error_code == "DESERIALIZATION_ERROR":
            return None, f"requires_manual_patch ({exc})"
        return None, "unparseable_raw_payload"

    repairs: list[str] = []

    amt = obj.get("amount_cents")
    if isinstance(amt, int) and not isinstance(amt, bool) and amt < 0:
        obj["amount_cents"] = abs(amt)
        if obj.get("event_type") in {"order.paid", "order.created"}:
            obj["event_type"] = "order.refunded"
        repairs.append("normalized_negative_amount")

    cid = obj.get("customer_id")
    # Only when it is missing. One that is there but invalid (a number, "C42") may identify a real customer
    if cid is None or (isinstance(cid, str) and not cid.strip()):
        obj["customer_id"] = "cus_unknown_dlq"
        repairs.append("backfilled_missing_customer_id")

    curr = obj.get("currency")
    if isinstance(curr, str) and len(curr.strip()) == 3 and curr.strip().isascii() and curr.strip().isalpha():
        upper_curr = curr.strip().upper()
        if curr != upper_curr:
            obj["currency"] = upper_curr
            repairs.append("uppercased_currency")

    try:
        OrderEvent.model_validate(obj)
    except Exception as exc:
        return None, f"validation_still_failing: {exc}"

    return obj, ",".join(repairs) if repairs else "already_valid"


def replay_dlq_messages(
    broker: BrokerClient,
    sink: SinkBackend,
    dlq_topic: str = "orders.events.dlq",
    target_topic: str = "orders.events.v1",
    repair: bool = True,
    dry_run: bool = False,
    force: bool = False,
    dlq_id_filter: str | None = None,
    error_code_filter: str | None = None,
    limit: int | None = None,
    patch_map: dict[str, dict[str, Any]] | None = None,
    decoder: EventDecoder | None = None,
) -> dict[str, Any]:
    """Read DLQ envelopes, repair recoverable payloads, re-publish idempotently, and audit."""
    dlq_msgs = broker.read_all_messages(dlq_topic)
    already_replayed = set() if force else sink.get_replayed_dlq_ids(statuses=("REPLAYED",))
    known_unrecoverable = sink.get_replayed_dlq_ids(statuses=("UNRECOVERABLE",))

    repaired_count = 0
    unrecoverable_count = 0
    skipped_already_replayed = 0
    filtered_out = 0
    considered = 0
    invalid_envelopes = 0
    seen: set[str] = set()

    for msg in dlq_msgs:
        if limit is not None and considered >= limit:
            break
        env = _parse_envelope(msg.value_bytes)
        # Postgres could not record the replay, so every run would send the event again
        too_long = env is not None and isinstance(sink, PostgresMergeSink) and (
            len(env.dlq_id) > 192 or len(env.original_topic) > 128
        )
        if env is None or too_long:
            invalid_envelopes += 1
            continue

        if dlq_id_filter and env.dlq_id != dlq_id_filter:
            filtered_out += 1
            continue
        if error_code_filter and env.error_code != error_code_filter:
            filtered_out += 1
            continue
        # The DLQ is at-least-once, so one dlq_id can appear twice in a single run
        if env.dlq_id in already_replayed or env.dlq_id in seen:
            skipped_already_replayed += 1
            continue

        seen.add(env.dlq_id)
        fixed, reason = (
            repair_dlq_payload(env, patch_map=patch_map, decoder=decoder)
            if repair
            else (None, "repair_disabled")
        )
        # One that fails again must not use up the limit, or the events behind it are never reached
        if fixed is not None or env.dlq_id not in known_unrecoverable:
            considered += 1
        if fixed is None:
            unrecoverable_count += 1
            if not dry_run:
                sink.record_dlq_replay(
                    env.dlq_id,
                    env.original_topic,
                    env.original_partition,
                    env.original_offset,
                    env.error_code,
                    f"{env.error_message} [{reason}]",
                    "UNRECOVERABLE",
                )
            continue

        # Tag message so consumer allows deliberate backfill past the 10-minute watermark
        outbound = dict(fixed)
        outbound["_dlq_replay_id"] = env.dlq_id
        repaired_count += 1

        if not dry_run:
            broker.produce(
                target_topic,
                fixed["order_id"],
                json.dumps(outbound, separators=(",", ":")).encode("utf-8"),
            )
            # Confirm delivery BEFORE marking REPLAYED, or a failed send is skipped forever
            broker.flush()
            sink.record_dlq_replay(
                env.dlq_id,
                env.original_topic,
                env.original_partition,
                env.original_offset,
                env.error_code,
                f"{env.error_message} [repaired:{reason}]",
                "REPLAYED",
                target_event_id=fixed["event_id"],
            )

    return {
        "dlq_total": len(dlq_msgs),
        "considered": considered,
        "repaired_and_replayed": repaired_count,
        "unrecoverable": unrecoverable_count,
        "skipped_already_replayed": skipped_already_replayed,
        "filtered_out": filtered_out,
        "invalid_envelopes": invalid_envelopes,
        "unused_patches": sorted((patch_map or {}).keys() - seen),
        "dry_run": dry_run,
    }


@app.command()
def inspect(
    broker_dir: Path = typer.Option(Path(".local_broker"), help="Local broker directory"),
    db_path: Path = typer.Option(Path("data/events_sink.db"), help="SQLite sink DB path for audit status"),
    pg_dsn: str | None = typer.Option(None, envvar="PIPELINE_PG_DSN", help="PostgreSQL DSN (overrides --db-path)"),
    mode: BrokerMode = typer.Option(BrokerMode.local, help="Broker mode"),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
    dlq_topic: str = typer.Option("orders.events.dlq"),
    error_code: str | None = typer.Option(None, help="Optional filter by error_code"),
    limit: int = typer.Option(20),
    as_json: bool = typer.Option(False, "--json", help="Print whole ids, messages and payloads"),
) -> None:
    """List poison messages sitting in the DLQ topic with their replay audit status."""
    broker = _open_broker(mode, broker_dir, bootstrap_servers, read_only=True)
    if isinstance(broker, LocalPartitionedBroker) and not broker.exists():
        console.print(f"[red]Broker directory does not exist:[/red] {broker_dir}")
        raise typer.Exit(code=1)

    sink = _open_sink(pg_dsn, db_path, read_only=True)
    audit_map = sink.get_dlq_audit_map() if (pg_dsn or Path(db_path).exists()) else {}
    msgs = (
        broker.read_all_messages(dlq_topic, create_missing=False)
        if isinstance(broker, LocalPartitionedBroker)
        else broker.read_all_messages(dlq_topic)
    )
    sink.close()
    broker.close()

    table = Table(title=f"Dead-Letter Queue ({dlq_topic}) - {len(msgs)} messages")
    table.add_column("DLQ ID", overflow="fold")
    table.add_column("Partition:Offset")
    table.add_column("Error Code")
    table.add_column("Status")
    table.add_column("Message")

    shown = 0
    found: list[dict[str, Any]] = []
    for m in msgs:
        if shown >= limit:
            break
        env = _parse_envelope(m.value_bytes)
        if env is None:
            continue
        if error_code and env.error_code != error_code:
            continue
        status = audit_map.get(env.dlq_id, "PENDING")
        # Escaped: the text comes from whoever wrote the event
        table.add_row(
            escape(env.dlq_id),
            f"p{env.original_partition}:{env.original_offset}",
            env.error_code,
            status,
            escape(env.error_message[:64]),
        )
        found.append({
            "dlq_id": env.dlq_id, "partition": env.original_partition, "offset": env.original_offset,
            "error_code": env.error_code, "status": status, "error_message": env.error_message,
            "payload": _payload_text(env),
        })
        shown += 1
    if as_json:
        print(json.dumps(found, indent=2))
    else:
        console.print(table)


@app.command()
def replay(
    broker_dir: Path = typer.Option(Path(".local_broker")),
    db_path: Path = typer.Option(Path("data/events_sink.db")),
    pg_dsn: str | None = typer.Option(None, envvar="PIPELINE_PG_DSN", help="PostgreSQL DSN (overrides --db-path)"),
    mode: BrokerMode = typer.Option(BrokerMode.local, help="Broker mode"),
    bootstrap_servers: str = typer.Option("127.0.0.1:9092", envvar="PIPELINE_BOOTSTRAP_SERVERS"),
    dlq_topic: str = typer.Option("orders.events.dlq"),
    target_topic: str = typer.Option("orders.events.v1"),
    patch_file: Path | None = typer.Option(None, help="JSON map of {dlq_id: repaired_event_dict}"),
    dlq_id: str | None = typer.Option(None, help="Replay only a single specific dlq_id"),
    error_code: str | None = typer.Option(None, help="Replay only messages matching error_code"),
    limit: int | None = typer.Option(None, help="Max messages to process in this invocation"),
    force: bool = typer.Option(False, help="Re-replay even if already marked REPLAYED"),
    dry_run: bool = typer.Option(False),
    registry_url: str | None = typer.Option(None, envvar="PIPELINE_REGISTRY_URL", help="Schema Registry, needed to repair Avro events"),
) -> None:
    """Repair and replay recoverable DLQ poison messages back into the primary topic."""
    patch_map = _load_patches(patch_file) if patch_file else None
    broker = _open_broker(mode, broker_dir, bootstrap_servers)
    sink = _open_sink(pg_dsn, db_path)
    try:
        stats = replay_dlq_messages(
            broker=broker,
            sink=sink,
            dlq_topic=dlq_topic,
            target_topic=target_topic,
            repair=True,
            dry_run=dry_run,
            force=force,
            dlq_id_filter=dlq_id,
            error_code_filter=error_code,
            limit=limit,
            patch_map=patch_map,
            decoder=EventDecoder(registry_url),
        )
    finally:
        sink.close()
        broker.close()
    console.print_json(data=stats)


if __name__ == "__main__":
    app()

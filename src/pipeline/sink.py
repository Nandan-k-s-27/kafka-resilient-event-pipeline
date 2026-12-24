"""Idempotent MERGE storage sinks for PostgreSQL and local SQLite WAL.

Key invariants enforced in both backends:
  - Fixed-width UTC timestamps so out-of-order comparisons never break across timezones.
  - Strictly newer `event_ts` updates ALL mutable event columns and increments `update_count`.
  - Equal/older `event_ts` duplicates preserve the winning row and `committed_at`
    (so stale replays cannot mask dead-producer alerts) while incrementing `duplicate_count`.
  - Atomic `commit_batch(...)` persists `processed_events`, `late_events_quarantine`,
    and `consumer_watermarks` inside a SINGLE database transaction.
  - Read-only inspection mode prevents monitoring checks from creating empty DB files.
"""

from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import quote

from pipeline.models import normalize_utc_dt, normalize_utc_iso


@dataclass
class MergeBatchStats:
    attempted: int
    inserted: int
    duplicates_or_updated: int
    updated: int = 0
    duplicates: int = 0


@dataclass
class BatchCommitResult:
    merge_stats: MergeBatchStats
    newly_quarantined_ids: list[str] = field(default_factory=list)
    late_duplicates_deduped: int = 0
    # (partition, offset) of every quarantined row this batch delivered, now or in an earlier attempt
    late_offsets_to_emit: list[tuple[int, int]] = field(default_factory=list)


class SinkBackend(Protocol):
    name: str

    def merge_events(self, records: list[dict[str, Any]]) -> MergeBatchStats: ...
    def load_watermarks(self, group_id: str, topic: str) -> dict[int, datetime]: ...
    def commit_batch(
        self,
        valid_records: list[dict[str, Any]],
        late_records: list[dict[str, Any]],
        group_id: str,
        topic: str,
        watermarks: dict[int, datetime],
    ) -> BatchCommitResult: ...
    def record_dlq_replay(
        self,
        dlq_id: str,
        topic: str,
        partition: int,
        offset: int,
        error_code: str,
        error_msg: str,
        status: str,
        target_event_id: str | None = None,
    ) -> None: ...
    def get_replayed_dlq_ids(self, statuses: tuple[str, ...] = ("REPLAYED",)) -> set[str]: ...
    def get_dlq_audit_map(self) -> dict[str, str]: ...
    def get_summary_counts(self) -> dict[str, Any]: ...
    def close(self) -> None: ...


def _dedupe_batch_by_event_id(
    records: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Deduplicate incoming records on event_id before MERGE/UPSERT.

    Winners are selected by newest UTC `event_ts`, breaking ties by lowest
    `(partition_id, kafka_offset)`: the same result as merging one record at a time, and the same
    rule as the unique views. Returns `(winners, extra_dup_counts_per_id)`.
    """
    winners: dict[str, dict[str, Any]] = {}
    extra_dups: dict[str, int] = {}

    for r in records:
        norm = dict(r)
        norm["event_ts"] = normalize_utc_iso(r["event_ts"])
        norm["produced_at"] = normalize_utc_iso(r["produced_at"])
        norm["schema_version"] = int(r.get("schema_version", 1))
        norm["payment_method"] = r.get("payment_method")
        norm["region"] = r.get("region", "ap-south-1")
        norm["is_late_within_wm"] = bool(r.get("is_late_within_wm", False))
        eid = norm["event_id"]

        existing = winners.get(eid)
        if existing is None:
            winners[eid] = norm
        else:
            extra_dups[eid] = extra_dups.get(eid, 0) + 1
            if _supersedes(norm, existing):
                winners[eid] = norm

    return list(winners.values()), extra_dups


def _supersedes(new: dict[str, Any], old: dict[str, Any]) -> bool:
    if new["event_ts"] != old["event_ts"]:
        return new["event_ts"] > old["event_ts"]
    return (int(new["partition_id"]), int(new["kafka_offset"])) < (
        int(old["partition_id"]), int(old["kafka_offset"])
    )


def _dedupe_late_records(records: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    unique: dict[str, dict[str, Any]] = {}
    for r in records:
        eid = r["event_id"]
        norm = dict(r)
        norm["event_ts"] = normalize_utc_iso(r["event_ts"])
        norm["produced_at"] = normalize_utc_iso(r.get("produced_at", r["event_ts"]))
        norm["watermark_ts"] = normalize_utc_iso(r["watermark_ts"])
        norm["currency"] = r.get("currency", "USD")
        norm["schema_version"] = int(r.get("schema_version", 1))
        norm["payment_method"] = r.get("payment_method")
        norm["region"] = r.get("region", "ap-south-1")
        if eid not in unique or _supersedes(norm, unique[eid]):
            unique[eid] = norm
    return list(unique.values()), len(records) - len(unique)


def _split_late(
    rows: list[dict[str, Any]],
    quarantined: dict[str, tuple[str, int, int]],
    processed_ts: dict[str, str],
) -> tuple[list[dict[str, Any]], list[tuple[int, int]]]:
    """Return the rows to store, and the offsets to publish on the late topic.

    A redelivery of an already-processed event is a duplicate, not a late arrival: after a crash or
    seek the persisted watermark has moved past it. A row that is already in quarantine under its own
    offset is not stored again but is published again, because the first attempt may have died between.
    """
    to_store: list[dict[str, Any]] = []
    to_emit: list[tuple[int, int]] = []
    for r in rows:
        eid, offset = r["event_id"], (int(r["partition_id"]), int(r["kafka_offset"]))
        held = quarantined.get(eid)
        if held is not None and held[1:] == offset:
            to_emit.append(offset)
        elif (held is None or r["event_ts"] > held[0]) and not (
            eid in processed_ts and r["event_ts"] <= processed_ts[eid]
        ):
            to_store.append(r)
            to_emit.append(offset)
    return to_store, to_emit


_LATE_UPDATE = (
    ", ".join(
        f"{column} = excluded.{column}"
        for column in (
            "event_type", "order_id", "customer_id", "amount_cents", "currency", "event_ts", "produced_at",
            "watermark_ts", "lateness_seconds", "partition_id", "kafka_offset", "schema_version",
            "payment_method", "region",
        )
    )
    + " WHERE excluded.event_ts > late_events_quarantine.event_ts"
)


class SqliteMergeSink:
    """Transactional local WAL sink executing idempotent UPSERT/MERGE on event_id."""

    name = "sqlite"

    def __init__(self, db_path: Path, read_only: bool = False) -> None:
        self.db_path = Path(db_path)
        self.read_only = read_only
        self._local = threading.local()
        if not read_only:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._init_schema()

    def exists(self) -> bool:
        return self.db_path.exists()

    def _get_conn(self) -> sqlite3.Connection:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is not None:
            return conn
        if self.read_only:
            uri = f"file:{quote(str(self.db_path.resolve()))}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=30.0, isolation_level=None)
            conn.execute("PRAGMA busy_timeout=30000;")
        else:
            conn = sqlite3.connect(str(self.db_path), timeout=30.0, isolation_level=None)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=30000;")
        self._local.conn = conn
        return conn

    def close(self) -> None:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            delattr(self._local, "conn")

    def _init_schema(self) -> None:
        conn = self._get_conn()
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id          TEXT PRIMARY KEY,
                event_type        TEXT NOT NULL,
                order_id          TEXT NOT NULL,
                customer_id       TEXT NOT NULL,
                amount_cents      INTEGER NOT NULL,
                currency          TEXT NOT NULL,
                event_ts          TEXT NOT NULL,
                produced_at       TEXT NOT NULL,
                committed_at      TEXT NOT NULL,
                partition_id      INTEGER NOT NULL,
                kafka_offset      INTEGER NOT NULL,
                schema_version    INTEGER NOT NULL DEFAULT 1,
                payment_method    TEXT NULL,
                region            TEXT NOT NULL DEFAULT 'ap-south-1',
                is_late_within_wm INTEGER NOT NULL DEFAULT 0,
                update_count      INTEGER NOT NULL DEFAULT 1,
                duplicate_count   INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_processed_events_event_ts ON processed_events (event_ts);
            CREATE INDEX IF NOT EXISTS idx_processed_events_committed_at ON processed_events (committed_at);
            CREATE INDEX IF NOT EXISTS idx_processed_events_order_id ON processed_events (order_id);

            CREATE TABLE IF NOT EXISTS late_events_quarantine (
                event_id          TEXT PRIMARY KEY,
                event_type        TEXT NOT NULL,
                order_id          TEXT NOT NULL,
                customer_id       TEXT NOT NULL,
                amount_cents      INTEGER NOT NULL,
                currency          TEXT NOT NULL DEFAULT 'USD',
                event_ts          TEXT NOT NULL,
                produced_at       TEXT NOT NULL,
                watermark_ts      TEXT NOT NULL,
                lateness_seconds  REAL NOT NULL,
                partition_id      INTEGER NOT NULL,
                kafka_offset      INTEGER NOT NULL,
                schema_version    INTEGER NOT NULL DEFAULT 1,
                payment_method    TEXT NULL,
                region            TEXT NOT NULL DEFAULT 'ap-south-1',
                quarantined_at    TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS consumer_watermarks (
                group_id          TEXT NOT NULL,
                topic             TEXT NOT NULL,
                partition_id      INTEGER NOT NULL,
                max_event_ts      TEXT NOT NULL,
                updated_at        TEXT NOT NULL,
                PRIMARY KEY (group_id, topic, partition_id)
            );

            CREATE TABLE IF NOT EXISTS dlq_replay_audit (
                dlq_id             TEXT PRIMARY KEY,
                original_topic     TEXT NOT NULL,
                original_partition INTEGER NOT NULL,
                original_offset    INTEGER NOT NULL,
                error_code         TEXT NOT NULL,
                error_message      TEXT NOT NULL,
                target_event_id    TEXT NULL,
                replayed_at        TEXT NOT NULL,
                replay_status      TEXT NOT NULL,
                replay_attempts    INTEGER NOT NULL DEFAULT 1
            );
            """
        )

    def _apply_merge_in_tx(
        self,
        conn: sqlite3.Connection,
        records: list[dict[str, Any]],
        now_iso: str,
    ) -> MergeBatchStats:
        if not records:
            return MergeBatchStats(0, 0, 0, 0, 0)

        winners, in_batch_dups = _dedupe_batch_by_event_id(records)
        event_ids = [r["event_id"] for r in winners]

        existing_ts: dict[str, str] = {}
        # Chunk PK lookups to stay well below SQLite's parameter limit (999)
        for i in range(0, len(event_ids), 500):
            chunk = event_ids[i : i + 500]
            placeholders = ",".join("?" for _ in chunk)
            for eid, ets in conn.execute(
                f"SELECT event_id, event_ts FROM processed_events WHERE event_id IN ({placeholders})",
                chunk,
            ):
                existing_ts[eid] = ets

        inserted = 0
        updated = 0
        db_duplicates = 0
        rows = []
        for r in winners:
            eid = r["event_id"]
            prev_ts = existing_ts.get(eid)
            if prev_ts is None:
                inserted += 1
            elif r["event_ts"] > prev_ts:
                updated += 1
            else:
                db_duplicates += 1

            rows.append(
                (
                    eid,
                    r["event_type"],
                    r["order_id"],
                    r["customer_id"],
                    int(r["amount_cents"]),
                    r["currency"],
                    r["event_ts"],
                    r["produced_at"],
                    now_iso,
                    int(r["partition_id"]),
                    int(r["kafka_offset"]),
                    int(r["schema_version"]),
                    r["payment_method"],
                    r["region"],
                    1 if r["is_late_within_wm"] else 0,
                    in_batch_dups.get(eid, 0),
                )
            )

        conn.executemany(
            """
            INSERT INTO processed_events (
                event_id, event_type, order_id, customer_id, amount_cents, currency,
                event_ts, produced_at, committed_at, partition_id, kafka_offset,
                schema_version, payment_method, region, is_late_within_wm,
                update_count, duplicate_count
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                event_type        = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.event_type ELSE processed_events.event_type END,
                order_id          = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.order_id ELSE processed_events.order_id END,
                customer_id       = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.customer_id ELSE processed_events.customer_id END,
                amount_cents      = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.amount_cents ELSE processed_events.amount_cents END,
                currency          = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.currency ELSE processed_events.currency END,
                event_ts          = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.event_ts ELSE processed_events.event_ts END,
                produced_at       = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.produced_at ELSE processed_events.produced_at END,
                committed_at      = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.committed_at ELSE processed_events.committed_at END,
                partition_id      = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.partition_id ELSE processed_events.partition_id END,
                kafka_offset      = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.kafka_offset ELSE processed_events.kafka_offset END,
                schema_version    = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.schema_version ELSE processed_events.schema_version END,
                payment_method    = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.payment_method ELSE processed_events.payment_method END,
                region            = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.region ELSE processed_events.region END,
                is_late_within_wm = CASE WHEN excluded.event_ts > processed_events.event_ts THEN excluded.is_late_within_wm ELSE processed_events.is_late_within_wm END,
                update_count      = CASE WHEN excluded.event_ts > processed_events.event_ts THEN processed_events.update_count + 1 ELSE processed_events.update_count END,
                duplicate_count   = processed_events.duplicate_count + excluded.duplicate_count + (CASE WHEN excluded.event_ts <= processed_events.event_ts THEN 1 ELSE 0 END)
            """,
            rows,
        )

        total_in_batch_dups = sum(in_batch_dups.values())
        total_dups = total_in_batch_dups + db_duplicates
        return MergeBatchStats(
            attempted=len(records),
            inserted=inserted,
            duplicates_or_updated=total_dups + updated,
            updated=updated,
            duplicates=total_dups,
        )

    def _apply_late_in_tx(
        self,
        conn: sqlite3.Connection,
        records: list[dict[str, Any]],
        now_iso: str,
    ) -> tuple[list[str], int, list[tuple[int, int]]]:
        if not records:
            return [], 0, []
        unique_rows, in_batch_dups = _dedupe_late_records(records)
        event_ids = [r["event_id"] for r in unique_rows]

        quarantined: dict[str, tuple[str, int, int]] = {}
        processed_ts: dict[str, str] = {}
        for i in range(0, len(event_ids), 500):
            chunk = event_ids[i : i + 500]
            placeholders = ",".join("?" for _ in chunk)
            for eid, *held in conn.execute(
                "SELECT event_id, event_ts, partition_id, kafka_offset FROM late_events_quarantine "
                f"WHERE event_id IN ({placeholders})",
                chunk,
            ):
                quarantined[eid] = (held[0], held[1], held[2])
            processed_ts.update(
                conn.execute(
                    f"SELECT event_id, event_ts FROM processed_events WHERE event_id IN ({placeholders})",
                    chunk,
                )
            )

        unique_rows, to_emit = _split_late(unique_rows, quarantined, processed_ts)
        new_ids = [r["event_id"] for r in unique_rows]
        db_dups = len(event_ids) - len(new_ids)

        rows = [
            (
                r["event_id"],
                r["event_type"],
                r["order_id"],
                r["customer_id"],
                int(r["amount_cents"]),
                r["currency"],
                r["event_ts"],
                r["produced_at"],
                r["watermark_ts"],
                float(r["lateness_seconds"]),
                int(r["partition_id"]),
                int(r["kafka_offset"]),
                int(r["schema_version"]),
                r["payment_method"],
                r["region"],
                now_iso,
            )
            for r in unique_rows
        ]
        conn.executemany(
            """
            INSERT INTO late_events_quarantine (
                event_id, event_type, order_id, customer_id, amount_cents, currency,
                event_ts, produced_at, watermark_ts, lateness_seconds, partition_id,
                kafka_offset, schema_version, payment_method, region, quarantined_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
            """
            + _LATE_UPDATE,
            rows,
        )
        return new_ids, in_batch_dups + db_dups, to_emit

    def _apply_watermarks_in_tx(
        self,
        conn: sqlite3.Connection,
        group_id: str,
        topic: str,
        watermarks: dict[int, datetime],
        now_iso: str,
    ) -> None:
        if not watermarks:
            return
        rows = [
            (group_id, topic, int(pid), normalize_utc_iso(ts), now_iso)
            for pid, ts in watermarks.items()
        ]
        conn.executemany(
            """
            INSERT INTO consumer_watermarks (group_id, topic, partition_id, max_event_ts, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(group_id, topic, partition_id) DO UPDATE SET
                max_event_ts = CASE
                    WHEN excluded.max_event_ts > consumer_watermarks.max_event_ts
                    THEN excluded.max_event_ts
                    ELSE consumer_watermarks.max_event_ts
                END,
                updated_at = CASE
                    WHEN excluded.max_event_ts > consumer_watermarks.max_event_ts
                    THEN excluded.updated_at
                    ELSE consumer_watermarks.updated_at
                END
            """,
            rows,
        )

    def commit_batch(
        self,
        valid_records: list[dict[str, Any]],
        late_records: list[dict[str, Any]],
        group_id: str,
        topic: str,
        watermarks: dict[int, datetime],
    ) -> BatchCommitResult:
        """Persist valid MERGE rows, late quarantine rows, and watermarks atomically."""
        now_iso = normalize_utc_iso(datetime.now(UTC))
        conn = self._get_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            merge_stats = self._apply_merge_in_tx(conn, valid_records, now_iso)
            new_late_ids, late_dups, to_emit = self._apply_late_in_tx(conn, late_records, now_iso)
            self._apply_watermarks_in_tx(conn, group_id, topic, watermarks, now_iso)
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        return BatchCommitResult(
            merge_stats=merge_stats,
            newly_quarantined_ids=new_late_ids,
            late_duplicates_deduped=late_dups,
            late_offsets_to_emit=to_emit,
        )

    def merge_events(self, records: list[dict[str, Any]]) -> MergeBatchStats:
        now_iso = normalize_utc_iso(datetime.now(UTC))
        conn = self._get_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            stats = self._apply_merge_in_tx(conn, records, now_iso)
            conn.execute("COMMIT")
            return stats
        except Exception:
            conn.execute("ROLLBACK")
            raise

    def load_watermarks(self, group_id: str, topic: str) -> dict[int, datetime]:
        if self.read_only and not self.db_path.exists():
            return {}
        conn = self._get_conn()
        out: dict[int, datetime] = {}
        for pid, ts in conn.execute(
            "SELECT partition_id, max_event_ts FROM consumer_watermarks WHERE group_id = ? AND topic = ?",
            (group_id, topic),
        ):
            out[int(pid)] = normalize_utc_dt(ts)
        return out

    def record_dlq_replay(
        self,
        dlq_id: str,
        topic: str,
        partition: int,
        offset: int,
        error_code: str,
        error_msg: str,
        status: str,
        target_event_id: str | None = None,
    ) -> None:
        now_iso = normalize_utc_iso(datetime.now(UTC))
        conn = self._get_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO dlq_replay_audit (
                    dlq_id, original_topic, original_partition, original_offset,
                    error_code, error_message, target_event_id, replayed_at,
                    replay_status, replay_attempts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                ON CONFLICT(dlq_id) DO UPDATE SET
                    target_event_id = COALESCE(excluded.target_event_id, dlq_replay_audit.target_event_id),
                    replayed_at     = excluded.replayed_at,
                    replay_status   = excluded.replay_status,
                    replay_attempts = dlq_replay_audit.replay_attempts + 1
                """,
                (dlq_id, topic, partition, offset, error_code, error_msg, target_event_id, now_iso, status),
            )
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise

    def get_replayed_dlq_ids(self, statuses: tuple[str, ...] = ("REPLAYED",)) -> set[str]:
        if self.read_only and not self.db_path.exists():
            return set()
        if not statuses:
            return set()
        conn = self._get_conn()
        placeholders = ",".join("?" for _ in statuses)
        rows = conn.execute(
            f"SELECT dlq_id FROM dlq_replay_audit WHERE replay_status IN ({placeholders})",
            statuses,
        ).fetchall()
        return {r[0] for r in rows}

    def get_dlq_audit_map(self) -> dict[str, str]:
        if self.read_only and not self.db_path.exists():
            return {}
        conn = self._get_conn()
        return {
            dlq_id: status
            for dlq_id, status in conn.execute("SELECT dlq_id, replay_status FROM dlq_replay_audit")
        }

    def get_summary_counts(self) -> dict[str, Any]:
        conn = self._get_conn()
        processed_cnt = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
        dup_merges = conn.execute(
            "SELECT COALESCE(SUM(duplicate_count), 0) FROM processed_events"
        ).fetchone()[0]
        state_updates = conn.execute(
            "SELECT COALESCE(SUM(update_count - 1), 0) FROM processed_events"
        ).fetchone()[0]
        latest_commit = conn.execute("SELECT MAX(committed_at) FROM processed_events").fetchone()[0]
        latest_event_ts = conn.execute("SELECT MAX(event_ts) FROM processed_events").fetchone()[0]
        late_cnt = conn.execute("SELECT COUNT(*) FROM late_events_quarantine").fetchone()[0]
        replayed_cnt = conn.execute(
            "SELECT COUNT(*) FROM dlq_replay_audit WHERE replay_status = 'REPLAYED'"
        ).fetchone()[0]
        unrecoverable_cnt = conn.execute(
            "SELECT COUNT(*) FROM dlq_replay_audit WHERE replay_status = 'UNRECOVERABLE'"
        ).fetchone()[0]
        return {
            "processed_unique_events": processed_cnt,
            "idempotent_duplicate_merges": dup_merges,
            "newer_version_updates": state_updates,
            "late_quarantined_events": late_cnt,
            "dlq_replayed_events": replayed_cnt,
            "dlq_unrecoverable_events": unrecoverable_cnt,
            "latest_committed_at": latest_commit,
            "latest_event_ts": latest_event_ts,
        }


# Without these, a network that goes silent blocks the consumer for minutes with no error to retry
_CONNECTION_LIMITS = {
    "connect_timeout": 10,
    "keepalives_idle": 10,
    "keepalives_interval": 5,
    "keepalives_count": 3,
    "tcp_user_timeout": 30_000,  # ms; only Linux applies it
}


def _connect_options(dsn: str) -> dict[str, int]:
    """Our limits, minus those the connection string sets itself. Checks the string first."""
    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    try:
        parsed = conninfo_to_dict(dsn)
    except psycopg.Error:
        parsed = None
    # The driver quotes the string in its errors, password included, so its message is never shown.
    # An unescaped @ in the password ends up in the host name.
    if parsed is None or "@" in str(parsed.get("host") or ""):
        raise ValueError(
            "The Postgres connection string is not valid (not shown: it holds the password). Expected "
            "postgresql://user:password@host:5432/database, with % written as %25 and @ as %40 in the password"
        ) from None
    return {name: value for name, value in _CONNECTION_LIMITS.items() if name not in parsed}


class PostgresMergeSink:
    """Production PostgreSQL sink using temp-staged batched MERGE INTO on event_id."""

    name = "postgres"

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.connect_options = _connect_options(dsn)
        self._conn: Any = None

    def _get_conn(self):
        import psycopg

        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self.dsn, autocommit=True, **self.connect_options)
        return self._conn

    def close(self) -> None:
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
        self._conn = None

    def _apply_merge_in_tx(
        self,
        cur: Any,
        records: list[dict[str, Any]],
        now_iso: str,
    ) -> MergeBatchStats:
        if not records:
            return MergeBatchStats(0, 0, 0, 0, 0)

        winners, in_batch_dups = _dedupe_batch_by_event_id(records)
        cur.execute(
            """
            CREATE TEMP TABLE IF NOT EXISTS tmp_processed_stage (
                event_id          VARCHAR(128) PRIMARY KEY,
                event_type        VARCHAR(64)  NOT NULL,
                order_id          VARCHAR(128) NOT NULL,
                customer_id       VARCHAR(128) NOT NULL,
                amount_cents      BIGINT       NOT NULL,
                currency          VARCHAR(8)   NOT NULL,
                event_ts          TIMESTAMPTZ  NOT NULL,
                produced_at       TIMESTAMPTZ  NOT NULL,
                committed_at      TIMESTAMPTZ  NOT NULL,
                partition_id      INTEGER      NOT NULL,
                kafka_offset      BIGINT       NOT NULL,
                schema_version    INTEGER      NOT NULL,
                payment_method    VARCHAR(64)  NULL,
                region            VARCHAR(32)  NOT NULL,
                is_late_within_wm BOOLEAN      NOT NULL,
                in_batch_dups     INTEGER      NOT NULL
            ) ON COMMIT DELETE ROWS;
            """
        )
        cur.execute("TRUNCATE tmp_processed_stage;")
        cur.executemany(
            """
            INSERT INTO tmp_processed_stage VALUES (
                %(event_id)s, %(event_type)s, %(order_id)s, %(customer_id)s,
                %(amount_cents)s, %(currency)s, %(event_ts)s, %(produced_at)s,
                %(committed_at)s, %(partition_id)s, %(kafka_offset)s,
                %(schema_version)s, %(payment_method)s, %(region)s,
                %(is_late_within_wm)s, %(in_batch_dups)s
            )
            """,
            [
                {
                    **r,
                    "committed_at": now_iso,
                    "in_batch_dups": in_batch_dups.get(r["event_id"], 0),
                }
                for r in winners
            ],
        )

        # Classify new vs strictly-newer vs duplicate via PK index join (O(batch), zero full scan)
        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE tgt.event_id IS NULL) AS inserted_cnt,
                COUNT(*) FILTER (WHERE tgt.event_id IS NOT NULL AND src.event_ts > tgt.event_ts) AS updated_cnt,
                COUNT(*) FILTER (WHERE tgt.event_id IS NOT NULL AND src.event_ts <= tgt.event_ts) AS dup_cnt
            FROM tmp_processed_stage AS src
            LEFT JOIN processed_events AS tgt ON tgt.event_id = src.event_id
            """
        )
        inserted, updated, db_dups = cur.fetchone()

        cur.execute(
            """
            MERGE INTO processed_events AS tgt
            USING tmp_processed_stage AS src
            ON tgt.event_id = src.event_id
            WHEN MATCHED AND src.event_ts > tgt.event_ts THEN
                UPDATE SET
                    event_type        = src.event_type,
                    order_id          = src.order_id,
                    customer_id       = src.customer_id,
                    amount_cents      = src.amount_cents,
                    currency          = src.currency,
                    event_ts          = src.event_ts,
                    produced_at       = src.produced_at,
                    committed_at      = src.committed_at,
                    partition_id      = src.partition_id,
                    kafka_offset      = src.kafka_offset,
                    schema_version    = src.schema_version,
                    payment_method    = src.payment_method,
                    region            = src.region,
                    is_late_within_wm = src.is_late_within_wm,
                    update_count      = tgt.update_count + 1,
                    duplicate_count   = tgt.duplicate_count + src.in_batch_dups
            WHEN MATCHED AND src.event_ts <= tgt.event_ts THEN
                UPDATE SET
                    duplicate_count   = tgt.duplicate_count + src.in_batch_dups + 1
            WHEN NOT MATCHED THEN
                INSERT (
                    event_id, event_type, order_id, customer_id, amount_cents, currency,
                    event_ts, produced_at, committed_at, partition_id, kafka_offset,
                    schema_version, payment_method, region, is_late_within_wm,
                    update_count, duplicate_count
                ) VALUES (
                    src.event_id, src.event_type, src.order_id, src.customer_id, src.amount_cents, src.currency,
                    src.event_ts, src.produced_at, src.committed_at, src.partition_id, src.kafka_offset,
                    src.schema_version, src.payment_method, src.region, src.is_late_within_wm,
                    1, src.in_batch_dups
                );
            """
        )

        total_in_batch_dups = sum(in_batch_dups.values())
        total_dups = total_in_batch_dups + int(db_dups)
        return MergeBatchStats(
            attempted=len(records),
            inserted=int(inserted),
            duplicates_or_updated=total_dups + int(updated),
            updated=int(updated),
            duplicates=total_dups,
        )

    def _apply_late_in_tx(
        self,
        cur: Any,
        records: list[dict[str, Any]],
    ) -> tuple[list[str], int, list[tuple[int, int]]]:
        if not records:
            return [], 0, []
        unique_rows, in_batch_dups = _dedupe_late_records(records)
        event_ids = [r["event_id"] for r in unique_rows]
        cur.execute(
            "SELECT event_id, event_ts, partition_id, kafka_offset FROM late_events_quarantine "
            "WHERE event_id = ANY(%s)",
            (event_ids,),
        )
        quarantined = {row[0]: (normalize_utc_iso(row[1]), row[2], row[3]) for row in cur.fetchall()}
        cur.execute(
            "SELECT event_id, event_ts FROM processed_events WHERE event_id = ANY(%s)",
            (event_ids,),
        )
        processed_ts = {event_id: normalize_utc_iso(ts) for event_id, ts in cur.fetchall()}
        unique_rows, to_emit = _split_late(unique_rows, quarantined, processed_ts)
        new_ids = [r["event_id"] for r in unique_rows]
        db_dups = len(event_ids) - len(new_ids)

        cur.executemany(
            """
            INSERT INTO late_events_quarantine (
                event_id, event_type, order_id, customer_id, amount_cents, currency,
                event_ts, produced_at, watermark_ts, lateness_seconds, partition_id,
                kafka_offset, schema_version, payment_method, region
            ) VALUES (
                %(event_id)s, %(event_type)s, %(order_id)s, %(customer_id)s, %(amount_cents)s, %(currency)s,
                %(event_ts)s, %(produced_at)s, %(watermark_ts)s, %(lateness_seconds)s, %(partition_id)s,
                %(kafka_offset)s, %(schema_version)s, %(payment_method)s, %(region)s
            ) ON CONFLICT (event_id) DO UPDATE SET
            """
            + _LATE_UPDATE,
            unique_rows,
        )
        return new_ids, in_batch_dups + db_dups, to_emit

    def _apply_watermarks_in_tx(
        self,
        cur: Any,
        group_id: str,
        topic: str,
        watermarks: dict[int, datetime],
    ) -> None:
        if not watermarks:
            return
        cur.executemany(
            """
            INSERT INTO consumer_watermarks (group_id, topic, partition_id, max_event_ts, updated_at)
            VALUES (%s, %s, %s, %s, NOW())
            ON CONFLICT (group_id, topic, partition_id) DO UPDATE SET
                max_event_ts = GREATEST(consumer_watermarks.max_event_ts, EXCLUDED.max_event_ts),
                updated_at   = CASE
                    WHEN EXCLUDED.max_event_ts > consumer_watermarks.max_event_ts
                    THEN NOW()
                    ELSE consumer_watermarks.updated_at
                END
            """,
            [(group_id, topic, int(pid), normalize_utc_iso(ts)) for pid, ts in watermarks.items()],
        )

    def commit_batch(
        self,
        valid_records: list[dict[str, Any]],
        late_records: list[dict[str, Any]],
        group_id: str,
        topic: str,
        watermarks: dict[int, datetime],
    ) -> BatchCommitResult:
        now_iso = normalize_utc_iso(datetime.now(UTC))
        conn = self._get_conn()
        with conn.transaction(), conn.cursor() as cur:
            merge_stats = self._apply_merge_in_tx(cur, valid_records, now_iso)
            new_late_ids, late_dups, to_emit = self._apply_late_in_tx(cur, late_records)
            self._apply_watermarks_in_tx(cur, group_id, topic, watermarks)
        return BatchCommitResult(
            merge_stats=merge_stats,
            newly_quarantined_ids=new_late_ids,
            late_duplicates_deduped=late_dups,
            late_offsets_to_emit=to_emit,
        )

    def merge_events(self, records: list[dict[str, Any]]) -> MergeBatchStats:
        now_iso = normalize_utc_iso(datetime.now(UTC))
        conn = self._get_conn()
        with conn.transaction(), conn.cursor() as cur:
            stats = self._apply_merge_in_tx(cur, records, now_iso)
        return stats

    def load_watermarks(self, group_id: str, topic: str) -> dict[int, datetime]:
        conn = self._get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT partition_id, max_event_ts FROM consumer_watermarks WHERE group_id = %s AND topic = %s",
                (group_id, topic),
            )
            return {int(pid): normalize_utc_dt(ts) for pid, ts in cur.fetchall()}

    def record_dlq_replay(
        self,
        dlq_id: str,
        topic: str,
        partition: int,
        offset: int,
        error_code: str,
        error_msg: str,
        status: str,
        target_event_id: str | None = None,
    ) -> None:
        conn = self._get_conn()
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dlq_replay_audit (
                    dlq_id, original_topic, original_partition, original_offset,
                    error_code, error_message, target_event_id, replay_status, replay_attempts
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 1)
                ON CONFLICT (dlq_id) DO UPDATE SET
                    target_event_id = COALESCE(EXCLUDED.target_event_id, dlq_replay_audit.target_event_id),
                    replay_status   = EXCLUDED.replay_status,
                    replayed_at     = NOW(),
                    replay_attempts = dlq_replay_audit.replay_attempts + 1
                """,
                (dlq_id, topic, partition, offset, error_code, error_msg, target_event_id, status),
            )

    def get_replayed_dlq_ids(self, statuses: tuple[str, ...] = ("REPLAYED",)) -> set[str]:
        if not statuses:
            return set()
        conn = self._get_conn()
        with conn.cursor() as cur:
            cur.execute(
                "SELECT dlq_id FROM dlq_replay_audit WHERE replay_status = ANY(%s)",
                (list(statuses),),
            )
            return {row[0] for row in cur.fetchall()}

    def get_dlq_audit_map(self) -> dict[str, str]:
        conn = self._get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT dlq_id, replay_status FROM dlq_replay_audit")
            return {row[0]: row[1] for row in cur.fetchall()}

    def get_summary_counts(self) -> dict[str, Any]:
        conn = self._get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM processed_events")
            processed = cur.fetchone()[0]
            cur.execute("SELECT COALESCE(SUM(duplicate_count), 0) FROM processed_events")
            dups = cur.fetchone()[0]
            cur.execute("SELECT COALESCE(SUM(update_count - 1), 0) FROM processed_events")
            updates = cur.fetchone()[0]
            cur.execute("SELECT MAX(committed_at), MAX(event_ts) FROM processed_events")
            latest_commit, latest_event = cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM late_events_quarantine")
            late = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM dlq_replay_audit WHERE replay_status = 'REPLAYED'")
            replayed = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM dlq_replay_audit WHERE replay_status = 'UNRECOVERABLE'")
            unrecoverable = cur.fetchone()[0]
        return {
            "processed_unique_events": processed,
            "idempotent_duplicate_merges": dups,
            "newer_version_updates": updates,
            "late_quarantined_events": late,
            "dlq_replayed_events": replayed,
            "dlq_unrecoverable_events": unrecoverable,
            "latest_committed_at": latest_commit.isoformat() if latest_commit else None,
            "latest_event_ts": latest_event.isoformat() if latest_event else None,
        }

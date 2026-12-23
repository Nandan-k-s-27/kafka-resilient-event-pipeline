"""Local stand-ins for cloud destinations. They prove our logic, not the vendors' behaviour.

`StandInSnowflake` copies the parts of the Snowpipe Streaming client that the sink relies on:
appends are buffered, each append commits atomically together with its offset token, and
re-opening a channel cuts off the previous handle. State lives in SQLite so it survives a kill.
"""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from pipeline.sinks.databricks_files import FILE_NAME


class StandInSnowflake:
    def __init__(self, db_path: Path, commit_delay_s: float = 0.0) -> None:
        self.commit_delay_s = commit_delay_s
        # Test hook, called after every durable commit
        self.after_commit: Callable[[], None] = lambda: None
        self.db = sqlite3.connect(str(db_path), timeout=30, isolation_level=None)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS orders_events (row_json TEXT NOT NULL)")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS channels (name TEXT PRIMARY KEY, epoch INT, token TEXT, errors INT)"
        )

    def open_channel(self, name: str) -> tuple[_Channel, SimpleNamespace]:
        self.db.execute(
            "INSERT INTO channels VALUES (?, 1, NULL, 0) ON CONFLICT(name) DO UPDATE SET epoch = epoch + 1",
            (name,),
        )
        epoch = self.db.execute("SELECT epoch FROM channels WHERE name = ?", (name,)).fetchone()[0]
        channel = _Channel(self, name, epoch)
        return channel, channel.get_channel_status()

    def close(self) -> None:
        self.db.close()


class _Channel:
    def __init__(self, client: StandInSnowflake, name: str, epoch: int) -> None:
        self._client, self._name, self._epoch = client, name, epoch
        self._buffer: list[tuple[list[dict[str, Any]], str]] = []

    def append_rows(self, rows: list[dict[str, Any]], start: str, end: str) -> None:
        self._buffer.append((rows, end))

    def get_channel_status(self) -> SimpleNamespace:
        token, errors = self._client.db.execute(
            "SELECT token, errors FROM channels WHERE name = ?", (self._name,)
        ).fetchone()
        return SimpleNamespace(
            latest_committed_offset_token=token, rows_error_count=errors, last_error_message="stand-in"
        )

    def wait_for_commit(self, check: Callable[[str | None], bool], timeout_seconds: int) -> None:
        db = self._client.db
        while self._buffer:
            time.sleep(self._client.commit_delay_s)
            rows, token = self._buffer[0]
            db.execute("BEGIN IMMEDIATE")
            try:
                (epoch,) = db.execute("SELECT epoch FROM channels WHERE name = ?", (self._name,)).fetchone()
                if epoch != self._epoch:
                    raise RuntimeError("channel was re-opened elsewhere")
                good = [r for r in rows if r["AMOUNT_CENTS"] != REJECTED_AMOUNT]
                db.executemany("INSERT INTO orders_events VALUES (?)", [(json.dumps(r),) for r in good])
                db.execute(
                    "UPDATE channels SET token = ?, errors = errors + ? WHERE name = ?",
                    (token, len(rows) - len(good), self._name),
                )
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
            self._buffer.pop(0)
            self._client.after_commit()
        if not check(self.get_channel_status().latest_committed_offset_token):
            raise TimeoutError("Wait for commit timed out")


# A value the stand-in table "cannot store", to exercise the rejected-rows path
REJECTED_AMOUNT = 666_666_666


def read_snowflake(db_path: Path) -> list[dict[str, Any]]:
    db = sqlite3.connect(f"file:{Path(db_path).as_posix()}?mode=ro", uri=True, timeout=30)
    try:
        rows = [json.loads(r[0]) for r in db.execute("SELECT row_json FROM orders_events")]
    finally:
        db.close()
    return [{k.lower(): v for k, v in row.items()} for row in rows]


def read_volume(root: Path) -> Iterator[dict[str, Any]]:
    import fastavro

    for path in sorted(Path(root).rglob("*.avro")):
        if FILE_NAME.match(path.name):
            with path.open("rb") as f:
                yield from fastavro.reader(f)

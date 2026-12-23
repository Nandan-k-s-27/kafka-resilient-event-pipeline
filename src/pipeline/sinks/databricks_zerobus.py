"""Databricks sink for paid workspaces: Zerobus Ingest pushes rows straight into a Delta table.

Zerobus is at-least-once and does not store Kafka offsets, so a retry can add the same row
twice. Read the `orders_events_unique` view, never the raw table.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

TIMESTAMP_COLUMNS = ("event_ts", "produced_at", "_ingested_at")


def _to_payload(row: dict[str, Any]) -> str:
    # Zerobus maps a Delta TIMESTAMP to int64 microseconds since the epoch
    out = dict(row)
    for column in TIMESTAMP_COLUMNS:
        out[column] = round(datetime.fromisoformat(row[column]).timestamp() * 1_000_000)
    return json.dumps(out, separators=(",", ":"))


class DatabricksZerobusSink:
    name = "databricks"

    def __init__(self, open_stream: Any, ack_timeout_s: float = 60.0) -> None:
        self._open_stream = open_stream
        self._ack_timeout_s = ack_timeout_s
        self._stream: Any = None

    @classmethod
    def connect(
        cls, endpoint: str, workspace_url: str, table: str, client_id: str, client_secret: str
    ) -> DatabricksZerobusSink:
        from zerobus.sdk.sync import TableProperties, ZerobusSdk

        sdk = ZerobusSdk(endpoint, workspace_url)
        return cls(lambda: sdk.create_stream(client_id, client_secret, TableProperties(table)))

    def committed_offset(self, partition: int) -> int | None:
        return None

    def write_batch(self, partition: int, rows: list[dict[str, Any]], first: int, last: int) -> None:
        if self._stream is None:
            self._stream = self._open_stream()
        try:
            ack = self._stream.ingest_records_offset([_to_payload(row) for row in rows])
            self._stream.wait_for_offset(ack, self._ack_timeout_s)
        except Exception:
            # The stream's state is unknown now; the retry opens a new one
            self._stream = None
            raise

    def close(self) -> None:
        if self._stream is not None:
            self._stream.close()
            self._stream = None

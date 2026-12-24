"""Databricks sink for Free Edition: Avro files in a Unity Catalog volume, read by Auto Loader.

The file name carries the Kafka offset range, and a file appears in the volume all at once or
not at all. Listing the directory therefore says exactly what was stored, which makes the
volume its own offset store: a restarted sink resumes after the highest offset it finds.

Do not delete the newest file of a partition from the landing directory. It is the bookmark.
"""

from __future__ import annotations

import io
import os
import re
from pathlib import Path
from typing import Any, Protocol

ROW_SCHEMA = {
    "type": "record",
    "name": "OrderRow",
    "fields": [
        {"name": "event_id", "type": "string"},
        {"name": "event_type", "type": "string"},
        {"name": "order_id", "type": "string"},
        {"name": "customer_id", "type": "string"},
        {"name": "amount_cents", "type": "long"},
        {"name": "currency", "type": "string"},
        {"name": "event_ts", "type": "string"},
        {"name": "produced_at", "type": "string"},
        {"name": "schema_version", "type": "int"},
        {"name": "payment_method", "type": ["null", "string"]},
        {"name": "region", "type": "string"},
        {"name": "_kafka_partition", "type": "int"},
        {"name": "_kafka_offset", "type": "long"},
        {"name": "_ingested_at", "type": "string"},
    ],
}
FILE_NAME = re.compile(r"^(\d{20})-(\d{20})\.avro$")


class Volume(Protocol):
    def list_names(self, directory: str) -> list[str]: ...
    def upload(self, path: str, data: bytes) -> None: ...


class LocalVolume:
    """A directory on disk. Used by tests and chaos drills, and for a mounted volume."""

    def list_names(self, directory: str) -> list[str]:
        path = Path(directory)
        return [p.name for p in path.iterdir()] if path.is_dir() else []

    def upload(self, path: str, data: bytes) -> None:
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(f".tmp{os.getpid()}")
        with tmp.open("wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)


class DatabricksVolume:
    """A Unity Catalog volume, through the Files API."""

    def __init__(self, client: Any = None) -> None:
        if client is None:
            from databricks.sdk import WorkspaceClient
            from databricks.sdk.config import Config

            # Reads DATABRICKS_HOST and its credentials. The SDK retries for 5 minutes by default, as long
            # as Kafka lets a consumer stay silent; the runner retries for ever, so give up here sooner.
            client = WorkspaceClient(config=Config(retry_timeout_seconds=30))
        self._files = client.files

    def list_names(self, directory: str) -> list[str]:
        from databricks.sdk.errors import NotFound

        try:
            return [entry.name for entry in self._files.list_directory_contents(directory)]
        except NotFound:
            return []

    def upload(self, path: str, data: bytes) -> None:
        # Overwriting is safe: the same name always means the same offsets of the same topic
        self._files.upload(path, io.BytesIO(data), overwrite=True)


class DatabricksFilesSink:
    name = "databricks"

    def __init__(self, volume: Volume, root: str, topic: str) -> None:
        self._volume = volume
        self._root = f"{root.rstrip('/')}/{topic}"

    def _directory(self, partition: int) -> str:
        return f"{self._root}/partition={partition}"

    def committed_offset(self, partition: int) -> int | None:
        names = self._volume.list_names(self._directory(partition))
        return max((int(m[2]) for m in map(FILE_NAME.match, names) if m), default=None)

    def write_batch(self, partition: int, rows: list[dict[str, Any]], first: int, last: int) -> None:
        import fastavro

        buf = io.BytesIO()
        fastavro.writer(buf, ROW_SCHEMA, rows, codec="deflate")
        self._volume.upload(f"{self._directory(partition)}/{first:020d}-{last:020d}.avro", buf.getvalue())

    def close(self) -> None:
        return None

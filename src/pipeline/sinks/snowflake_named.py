"""Snowflake sink: Snowpipe Streaming with one Named Channel per Kafka partition.

Snowflake stores the Kafka offset (the "offset token") in the same commit as the rows, so on
restart it is the only place that is asked where to resume. Re-opening a channel also
invalidates the previous handle, which stops a zombie process from writing after a rebalance.
"""

from __future__ import annotations

from typing import Any

from pipeline.sinks.base import RowsRejected

# Keeps each append well under the service's request size limit
ROWS_PER_APPEND = 1000


class SnowflakeNamedChannelSink:
    name = "snowflake"

    def __init__(self, client: Any, topic: str, commit_timeout_s: int = 60) -> None:
        self._client = client
        self._topic = topic
        self._commit_timeout_s = commit_timeout_s
        self._channels: dict[int, Any] = {}
        self._errors_at_open: dict[int, int] = {}
        # Partitions with a write whose outcome we have not seen
        self._unconfirmed: set[int] = set()

    @classmethod
    def connect(
        cls, topic: str, database: str, schema: str, table: str, profile_json: str
    ) -> SnowflakeNamedChannelSink:
        from snowflake.ingest.streaming import StreamingIngestClient

        client = StreamingIngestClient.from_table(
            client_name=f"orders-sink-{topic}",
            db_name=database,
            schema_name=schema,
            table_name=table,
            profile_json=profile_json,
        )
        return cls(client, topic)

    def committed_offset(self, partition: int) -> int | None:
        channel, status = self._client.open_channel(f"{self._topic}_p{partition}")
        self._channels[partition] = channel
        if partition in self._unconfirmed:
            # A row rejected just before the confirmation was lost is already in the new count, and the
            # offset has moved past it. So compare with the count from before that write
            self._check_rejected(partition, status, "the last batch")
        self._errors_at_open[partition] = status.rows_error_count
        token = status.latest_committed_offset_token
        return int(token) if token is not None else None

    def write_batch(self, partition: int, rows: list[dict[str, Any]], first: int, last: int) -> None:
        channel = self._channels[partition]
        self._unconfirmed.add(partition)
        # Unquoted Snowflake identifiers are upper case
        upper = [{key.upper(): value for key, value in row.items()} for row in rows]
        start = first
        for i in range(0, len(upper), ROWS_PER_APPEND):
            chunk = upper[i : i + ROWS_PER_APPEND]
            is_final = i + ROWS_PER_APPEND >= len(upper)
            end = last if is_final else chunk[-1]["_KAFKA_OFFSET"]
            channel.append_rows(chunk, str(start), str(end))
            start = end + 1
        channel.wait_for_commit(
            lambda token: token is not None and int(token) >= last,
            timeout_seconds=self._commit_timeout_s,
        )
        # A row that does not fit the table is dropped while the token still moves past it
        self._check_rejected(partition, channel.get_channel_status(), f"offsets {first}-{last}")

    def _check_rejected(self, partition: int, status: Any, where: str) -> None:
        rejected = status.rows_error_count - self._errors_at_open[partition]
        if rejected > 0:
            raise RowsRejected(
                f"Snowflake rejected {rejected} row(s) in partition {partition}, {where}: "
                f"{status.last_error_message}"
            )
        self._unconfirmed.discard(partition)

    def close(self) -> None:
        self._client.close()

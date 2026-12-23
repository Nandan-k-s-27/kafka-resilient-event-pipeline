"""Microsoft Fabric sink: an Eventstream custom endpoint, reached over the Kafka protocol.

Eventstream is treated as at-least-once, so the Eventhouse table can hold repeats. Read the
`OrdersUnique` materialized view, never `OrdersRaw`.
"""

from __future__ import annotations

import json
from typing import Any


def eventstream_config(bootstrap_servers: str, connection_string: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": connection_string,
    }


class FabricEventstreamSink:
    name = "fabric"

    def __init__(self, producer_config: dict[str, Any], entity: str, delivery_timeout_s: float = 60.0) -> None:
        from confluent_kafka import Producer

        self._entity = entity
        self._timeout_s = delivery_timeout_s
        self._producer = Producer(
            {
                "acks": "all",
                "linger.ms": 20,
                "delivery.timeout.ms": int(delivery_timeout_s * 1000),
                **producer_config,
            }
        )

    def committed_offset(self, partition: int) -> int | None:
        # Drop anything still queued from a failed batch: it is about to be sent again
        self._producer.purge()
        self._producer.poll(0)
        return None

    def write_batch(self, partition: int, rows: list[dict[str, Any]], first: int, last: int) -> None:
        errors: list[str] = []

        def on_delivery(err: Any, _msg: Any) -> None:
            if err is not None:
                errors.append(str(err))

        for row in rows:
            value = json.dumps(row, separators=(",", ":")).encode("utf-8")
            while True:
                try:
                    self._producer.produce(
                        self._entity, value, key=row["order_id"].encode("utf-8"), on_delivery=on_delivery
                    )
                    break
                except BufferError:
                    self._producer.poll(0.1)
        undelivered = self._producer.flush(self._timeout_s + 5)
        if undelivered or errors:
            raise ConnectionError(
                f"Eventstream did not confirm {undelivered + len(errors)} of {len(rows)} events: {errors[:1]}"
            )

    def close(self) -> None:
        self._producer.flush(10)

"""Decode record values: Confluent-framed Avro (via Schema Registry) or plain JSON.

JSON text can never start with byte 0x00, so the Confluent magic byte tells the two apart
and both formats can share a topic during a migration.
"""

from __future__ import annotations

import io
import json
from typing import Any

import requests

from pipeline.schema_registry import CONFLUENT_MAGIC_BYTE, decode_confluent_wire_bytes, registry_connection


class SchemaRegistryUnavailable(RuntimeError):
    """The registry cannot be reached and the schema is not cached.

    Never treat this as a poison event: the payload is probably fine, so the consumer must
    stop loudly instead of sending good events to the DLQ.
    """


class UndecodableEvent(ValueError):
    """The bytes themselves are bad. `error_code` matches the DLQ envelope's codes."""

    def __init__(self, error_code: str, message: str) -> None:
        super().__init__(message)
        self.error_code = error_code


class EventDecoder:
    """Turns record bytes into a dict. Writer schemas are cached for the process lifetime."""

    def __init__(self, registry_url: str | None = None, timeout_s: float = 5.0) -> None:
        self.registry_url: str | None = None
        self._sign_in: dict[str, Any] = {}
        if registry_url:
            self.registry_url, self._sign_in = registry_connection(registry_url)
        self.timeout_s = timeout_s
        self._schemas: dict[int, Any] = {}

    def check_registry(self) -> None:
        """Fail at start-up, not at the first Avro record, when the registry is down."""
        if self.registry_url:
            self._get("/subjects")

    def _get(self, path: str) -> requests.Response:
        try:
            resp = requests.get(f"{self.registry_url}{path}", timeout=self.timeout_s, **self._sign_in)
        except requests.RequestException as exc:
            raise SchemaRegistryUnavailable(f"Schema Registry unreachable: {exc}") from exc
        if resp.status_code != 404 and not resp.ok:
            raise SchemaRegistryUnavailable(f"Schema Registry returned HTTP {resp.status_code}")
        return resp

    def _writer_schema(self, schema_id: int) -> Any:
        if schema_id in self._schemas:
            return self._schemas[schema_id]
        if not self.registry_url:
            # A stray 0x00 byte must not crash-loop a JSON-only pipeline. The DLQ keeps the bytes,
            # so nothing is lost if the URL was simply forgotten.
            raise UndecodableEvent(
                "DESERIALIZATION_ERROR",
                f"Avro record with schema id {schema_id}, but no Schema Registry URL is configured",
            )
        resp = self._get(f"/schemas/ids/{schema_id}")
        if resp.status_code == 404:
            raise UndecodableEvent("DESERIALIZATION_ERROR", f"Unknown schema id {schema_id}")

        try:
            entry = resp.json()
            text = entry["schema"]
        except (ValueError, KeyError, TypeError) as exc:
            raise SchemaRegistryUnavailable(f"Schema Registry sent no schema for id {schema_id}") from exc

        import fastavro

        try:
            # The registry leaves schemaType out for Avro
            if entry.get("schemaType", "AVRO") != "AVRO":
                raise ValueError(f"it is {entry['schemaType']}")
            self._schemas[schema_id] = fastavro.parse_schema(json.loads(text))
        except Exception as exc:  # fastavro raises several types on a schema it cannot use
            raise UndecodableEvent(
                "DESERIALIZATION_ERROR", f"Schema id {schema_id} is not a usable Avro schema: {exc}"
            ) from exc
        return self._schemas[schema_id]

    def decode(self, value: bytes) -> dict[str, Any]:
        if value[:1] == bytes([CONFLUENT_MAGIC_BYTE]):
            return self._decode_avro(value)
        try:
            obj = json.loads(value.decode("utf-8"))
        except (ValueError, RecursionError) as exc:
            raise UndecodableEvent("MALFORMED_JSON", str(exc)) from exc
        if not isinstance(obj, dict):
            raise UndecodableEvent("MALFORMED_JSON", "Payload root is not a JSON object")
        return obj

    def _decode_avro(self, value: bytes) -> dict[str, Any]:
        try:
            schema_id, payload = decode_confluent_wire_bytes(value)
        except ValueError as exc:
            raise UndecodableEvent("DESERIALIZATION_ERROR", str(exc)) from exc
        schema = self._writer_schema(schema_id)

        import fastavro

        try:
            obj = fastavro.schemaless_reader(io.BytesIO(payload), schema)
        except Exception as exc:  # fastavro raises many types on corrupt input
            raise UndecodableEvent("DESERIALIZATION_ERROR", f"Avro decode failed: {exc!r}") from exc
        if not isinstance(obj, dict):
            raise UndecodableEvent("DESERIALIZATION_ERROR", "Avro root is not a record")
        return obj

"""Avro BACKWARD / BACKWARD_TRANSITIVE compatibility validator and Schema Registry client.

Implements Avro writer->reader resolution rules per Confluent Schema Registry semantics:
  - A new reader schema must decode historical payloads written with prior writer schema(s).
  - Checks fullname (namespace + name), field aliases, primitive promotions, nested records,
    enums (writer symbols must be subset of reader symbols), arrays, maps, fixed sizes,
    and union branch resolution.
  - Validates default value types, including Avro's rule that a union default MUST match
    the FIRST branch of the union.
  - When `fastavro` is installed, additionally parses every schema with `fastavro.parse_schema`.
"""

from __future__ import annotations

import io
import json
import os
import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import requests

AVRO_PRIMITIVES = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}

AVRO_PROMOTIONS: dict[tuple[str, str], bool] = {
    ("int", "long"): True,
    ("int", "float"): True,
    ("int", "double"): True,
    ("long", "float"): True,
    ("long", "double"): True,
    ("float", "double"): True,
    ("string", "bytes"): True,
    ("bytes", "string"): True,
}

CONFLUENT_MAGIC_BYTE = 0x00


@dataclass
class CompatibilityResult:
    compatible: bool
    compatibility_mode: str
    errors: list[str]


def _fullname(schema: dict[str, Any], enclosing_ns: str | None = None) -> str:
    name = schema.get("name", "")
    if "." in name:
        return name
    ns = schema.get("namespace", enclosing_ns)
    return f"{ns}.{name}" if ns else name


def _unwrap_union(schema_type: Any) -> list[Any]:
    return schema_type if isinstance(schema_type, list) else [schema_type]


def _matches_avro_default(value: Any, avro_type: Any, enclosing_ns: str | None = None) -> bool:
    """Validate that a field's default value conforms to its Avro type.

    Per the Avro specification, a union's default value must match the FIRST
    type listed in the union.
    """
    if isinstance(avro_type, list):
        if not avro_type:
            return False
        return _matches_avro_default(value, avro_type[0], enclosing_ns)

    if isinstance(avro_type, str):
        if avro_type == "null":
            return value is None
        if avro_type == "boolean":
            return isinstance(value, bool)
        if avro_type in {"int", "long"}:
            return isinstance(value, int) and not isinstance(value, bool)
        if avro_type in {"float", "double"}:
            return isinstance(value, (int, float)) and not isinstance(value, bool)
        if avro_type == "string":
            return isinstance(value, str)
        if avro_type == "bytes":
            return isinstance(value, (str, bytes))
        return True  # Named type reference

    if isinstance(avro_type, dict):
        t = avro_type.get("type")
        if t == "array":
            return isinstance(value, list) and all(
                _matches_avro_default(el, avro_type["items"], enclosing_ns) for el in value
            )
        if t == "map":
            return isinstance(value, dict) and all(
                isinstance(k, str)
                and _matches_avro_default(v, avro_type["values"], enclosing_ns)
                for k, v in value.items()
            )
        if t == "enum":
            return isinstance(value, str) and value in avro_type.get("symbols", [])
        if t == "fixed":
            return isinstance(value, (str, bytes)) and len(value) == avro_type.get("size")
        if t == "record":
            if not isinstance(value, dict):
                return False
            for field in avro_type.get("fields", []):
                fname = field["name"]
                if fname not in value and "default" not in field:
                    return False
                if fname in value and not _matches_avro_default(
                    value[fname], field["type"], avro_type.get("namespace", enclosing_ns)
                ):
                    return False
            return True
    return False


def _validate_schema_structure(schema: Any, errors: list[str], enclosing_ns: str | None = None) -> None:
    if isinstance(schema, list):
        if not schema:
            errors.append("Invalid schema: empty union.")
        seen: set[str] = set()
        for branch in schema:
            bkey = json.dumps(branch, sort_keys=True) if isinstance(branch, dict) else str(branch)
            if bkey in seen:
                errors.append(f"Invalid schema: duplicate union branch {branch!r}.")
            seen.add(bkey)
            _validate_schema_structure(branch, errors, enclosing_ns)
        return

    if isinstance(schema, str):
        if schema not in AVRO_PRIMITIVES:
            # Could be a named reference in a larger schema; allow silently unless invalid top-level
            return
        return

    if not isinstance(schema, dict) or "type" not in schema:
        errors.append(f"Invalid Avro schema node: {schema!r}")
        return

    stype = schema["type"]
    if stype == "record":
        if not schema.get("name"):
            errors.append("Invalid record schema: missing 'name'.")
        ns = schema.get("namespace", enclosing_ns)
        fields = schema.get("fields")
        if not isinstance(fields, list):
            errors.append(f"Invalid record '{schema.get('name')}': 'fields' must be a list.")
            return
        seen_names: set[str] = set()
        for f in fields:
            fname = f.get("name")
            if not fname or fname in seen_names:
                errors.append(f"Invalid/duplicate field name {fname!r} in record '{schema.get('name')}'.")
                continue
            seen_names.add(fname)
            if "type" not in f:
                errors.append(f"Field '{fname}' missing 'type'.")
                continue
            _validate_schema_structure(f["type"], errors, ns)
            if "default" in f and not _matches_avro_default(f["default"], f["type"], ns):
                errors.append(
                    f"Invalid default {f['default']!r} for field '{fname}' of type {f['type']!r} "
                    "(note: union defaults must match the first union branch)."
                )
    elif stype == "enum":
        symbols = schema.get("symbols")
        if not isinstance(symbols, list) or not symbols or len(set(symbols)) != len(symbols):
            errors.append(f"Invalid enum '{schema.get('name')}': symbols must be non-empty and unique.")
    elif stype == "fixed":
        if not isinstance(schema.get("size"), int) or schema["size"] <= 0:
            errors.append(f"Invalid fixed '{schema.get('name')}': size must be a positive integer.")
    elif stype == "array":
        if "items" not in schema:
            errors.append("Invalid array schema: missing 'items'.")
        else:
            _validate_schema_structure(schema["items"], errors, enclosing_ns)
    elif stype == "map":
        if "values" not in schema:
            errors.append("Invalid map schema: missing 'values'.")
        else:
            _validate_schema_structure(schema["values"], errors, enclosing_ns)


def _check_types_compatible(
    writer_type: Any,
    reader_type: Any,
    path: str,
    errors: list[str],
    writer_ns: str | None = None,
    reader_ns: str | None = None,
) -> bool:
    if writer_type == reader_type:
        return True

    writer_branches = _unwrap_union(writer_type)
    reader_branches = _unwrap_union(reader_type)

    all_ok = True
    for wb in writer_branches:
        branch_matched = False
        sub_errors: list[str] = []
        for rb in reader_branches:
            if wb == rb:
                branch_matched = True
                break
            if isinstance(wb, str) and isinstance(rb, str) and AVRO_PROMOTIONS.get((wb, rb), False):
                branch_matched = True
                break
            if isinstance(wb, dict) and isinstance(rb, dict) and wb.get("type") == rb.get("type"):
                t = wb.get("type")
                if t == "array":
                    local_errs: list[str] = []
                    if _check_types_compatible(
                        wb["items"], rb["items"], f"{path}[]", local_errs, writer_ns, reader_ns
                    ):
                        branch_matched = True
                        break
                    sub_errors.extend(local_errs)
                elif t == "map":
                    local_errs = []
                    if _check_types_compatible(
                        wb["values"], rb["values"], f"{path}{{}}", local_errs, writer_ns, reader_ns
                    ):
                        branch_matched = True
                        break
                    sub_errors.extend(local_errs)
                elif t == "enum":
                    w_fn = _fullname(wb, writer_ns)
                    r_fn = _fullname(rb, reader_ns)
                    r_aliases = {a if "." in a else (f"{rb.get('namespace', reader_ns)}.{a}" if rb.get("namespace", reader_ns) else a) for a in rb.get("aliases", [])}
                    missing = set(wb.get("symbols", [])) - set(rb.get("symbols", []))
                    if (w_fn == r_fn or w_fn in r_aliases) and not missing:
                        branch_matched = True
                        break
                    if missing:
                        sub_errors.append(
                            f"BACKWARD break at '{path}': enum symbols removed {sorted(missing)}."
                        )
                    else:
                        sub_errors.append(
                            f"BACKWARD break at '{path}': enum fullname mismatch {w_fn} vs {r_fn}."
                        )
                elif t == "fixed":
                    w_fn = _fullname(wb, writer_ns)
                    r_fn = _fullname(rb, reader_ns)
                    if w_fn == r_fn and wb.get("size") == rb.get("size"):
                        branch_matched = True
                        break
                    sub_errors.append(
                        f"BACKWARD break at '{path}': fixed mismatch ({w_fn}, size={wb.get('size')}) vs ({r_fn}, size={rb.get('size')})."
                    )
                elif t == "record":
                    local_errs = []
                    _check_record_compatibility(wb, rb, path, local_errs, writer_ns, reader_ns)
                    if not local_errs:
                        branch_matched = True
                        break
                    sub_errors.extend(local_errs)

        if not branch_matched:
            all_ok = False
            if sub_errors:
                errors.extend(sub_errors)
            else:
                errors.append(
                    f"BACKWARD break: field '{path}' changed type incompatibly "
                    f"from {wb!r} to {reader_type!r}."
                )
    return all_ok


def _check_record_compatibility(
    writer_schema: dict[str, Any],
    reader_schema: dict[str, Any],
    path: str,
    errors: list[str],
    writer_enclosing_ns: str | None = None,
    reader_enclosing_ns: str | None = None,
) -> None:
    w_ns = writer_schema.get("namespace", writer_enclosing_ns)
    r_ns = reader_schema.get("namespace", reader_enclosing_ns)
    w_full = _fullname(writer_schema, writer_enclosing_ns)
    r_full = _fullname(reader_schema, reader_enclosing_ns)
    r_aliases = {
        a if "." in a else (f"{r_ns}.{a}" if r_ns else a)
        for a in reader_schema.get("aliases", [])
    }

    if w_full != r_full and w_full not in r_aliases:
        errors.append(f"Record fullname mismatch at '{path}': writer={w_full} vs reader={r_full}")
        return

    writer_fields = {f["name"]: f for f in writer_schema.get("fields", [])}
    reader_fields = reader_schema.get("fields", [])

    for rfield in reader_fields:
        fname = rfield["name"]
        fpath = f"{path}.{fname}" if path else fname
        wfield = writer_fields.get(fname)
        if wfield is None:
            for alias in rfield.get("aliases", []):
                if alias in writer_fields:
                    wfield = writer_fields[alias]
                    break

        if wfield is None:
            if "default" not in rfield:
                errors.append(
                    f"BACKWARD break: new field '{fpath}' has no default value; "
                    "older events cannot be decoded."
                )
            elif not _matches_avro_default(rfield["default"], rfield["type"], r_ns):
                errors.append(
                    f"BACKWARD break: new field '{fpath}' default {rfield['default']!r} "
                    f"does not match Avro type {rfield['type']!r}."
                )
        else:
            _check_types_compatible(wfield["type"], rfield["type"], fpath, errors, w_ns, r_ns)


def _try_fastavro_parse(schema: dict[str, Any], label: str, errors: list[str]) -> None:
    try:
        import fastavro
    except ImportError:
        return
    try:
        fastavro.parse_schema(schema)
    except Exception as exc:
        errors.append(f"fastavro rejected {label} schema: {exc}")


def check_avro_backward_compatibility(
    writer_schema: dict[str, Any],
    reader_schema: dict[str, Any],
) -> CompatibilityResult:
    """Verify whether `reader_schema` is BACKWARD compatible with `writer_schema`."""
    errors: list[str] = []

    _validate_schema_structure(writer_schema, errors)
    _validate_schema_structure(reader_schema, errors)
    _try_fastavro_parse(writer_schema, "baseline", errors)
    _try_fastavro_parse(reader_schema, "candidate", errors)
    if errors:
        return CompatibilityResult(False, "BACKWARD", errors)

    if writer_schema.get("type") != "record" or reader_schema.get("type") != "record":
        _check_types_compatible(
            writer_schema.get("type"), reader_schema.get("type"), "<root>", errors
        )
        return CompatibilityResult(len(errors) == 0, "BACKWARD", errors)

    _check_record_compatibility(writer_schema, reader_schema, "", errors)
    return CompatibilityResult(
        compatible=len(errors) == 0,
        compatibility_mode="BACKWARD",
        errors=errors,
    )


def check_avro_backward_transitive(
    historical_schemas: list[dict[str, Any]],
    candidate_schema: dict[str, Any],
) -> CompatibilityResult:
    """Verify candidate schema can read data written by ALL historical versions."""
    all_errors: list[str] = []
    for idx, writer in enumerate(historical_schemas, start=1):
        res = check_avro_backward_compatibility(writer, candidate_schema)
        for err in res.errors:
            all_errors.append(f"[vs baseline v{idx}] {err}")
    return CompatibilityResult(
        compatible=len(all_errors) == 0,
        compatibility_mode="BACKWARD_TRANSITIVE",
        errors=all_errors,
    )


def validate_record_against_avro_schema(payload: dict[str, Any], schema: dict[str, Any]) -> list[str]:
    """Check a Python dict event payload conforms to an Avro record schema."""
    errors: list[str] = []
    if schema.get("type") != "record":
        return ["Schema root must be a record"]
    expected_fields = {f["name"]: f for f in schema.get("fields", [])}
    for fname, field in expected_fields.items():
        if fname not in payload:
            if "default" not in field:
                errors.append(f"Missing required Avro field '{fname}'")
            continue
        if not _matches_avro_default(payload[fname], field["type"], schema.get("namespace")):
            # Note: union runtime values may match ANY branch, not just the first!
            ftype = field["type"]
            if isinstance(ftype, list) and any(
                _matches_avro_default(payload[fname], branch, schema.get("namespace"))
                for branch in ftype
            ):
                continue
            errors.append(
                f"Field '{fname}' value {payload[fname]!r} does not match Avro type {ftype!r}"
            )
    return errors


def encode_confluent_wire_bytes(schema_id: int, avro_payload: bytes) -> bytes:
    """Frame Avro bytes with Confluent Schema Registry 5-byte magic header."""
    return struct.pack(">BI", CONFLUENT_MAGIC_BYTE, schema_id) + avro_payload


def decode_confluent_wire_bytes(raw_bytes: bytes) -> tuple[int, bytes]:
    """Extract (schema_id, avro_payload) from Confluent wire-framed bytes."""
    if len(raw_bytes) < 5 or raw_bytes[0] != CONFLUENT_MAGIC_BYTE:
        raise ValueError("Payload is not Confluent Schema Registry wire format (missing 0x00 header)")
    _, schema_id = struct.unpack(">BI", raw_bytes[:5])
    return schema_id, raw_bytes[5:]


def serialize_avro_wire(payload: dict[str, Any], schema: dict[str, Any], schema_id: int) -> bytes:
    """Serialize payload with fastavro using Confluent wire framing (optional dependency)."""
    import fastavro

    parsed = fastavro.parse_schema(schema)
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, parsed, payload)
    return encode_confluent_wire_bytes(schema_id, buf.getvalue())


def registry_connection(url: str) -> tuple[str, dict[str, Any]]:
    """The URL without credentials, so that no error message can show them, and the options to sign in.

    PIPELINE_REGISTRY_USERNAME and PIPELINE_REGISTRY_PASSWORD keep them out of the URL altogether.
    """
    parts = urlsplit(url.rstrip("/"))
    username = os.environ.get("PIPELINE_REGISTRY_USERNAME") or unquote(parts.username or "")
    password = os.environ.get("PIPELINE_REGISTRY_PASSWORD") or unquote(parts.password or "")
    base = parts._replace(netloc=parts.netloc.rpartition("@")[2]).geturl()
    return base, {"auth": (username, password)} if username else {}


def check_live_schema_registry(
    registry_url: str,
    subject: str,
    candidate_schema: dict[str, Any],
    mode: str = "BACKWARD",
) -> CompatibilityResult:
    """Validate candidate schema against a live Confluent Schema Registry."""
    # Without a version suffix the registry checks against every version the mode requires
    suffix = "" if mode.upper().endswith("TRANSITIVE") else "/latest"
    base, sign_in = registry_connection(registry_url)
    resp = requests.post(
        f"{base}/compatibility/subjects/{subject}/versions{suffix}",
        **sign_in,
        params={"verbose": "true"},
        json={"schema": json.dumps(candidate_schema)},
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        timeout=10,
    )
    if resp.status_code == 404:
        return CompatibilityResult(True, mode, [])
    resp.raise_for_status()
    data = resp.json()
    is_ok = bool(data.get("is_compatible", False))
    return CompatibilityResult(
        compatible=is_ok,
        compatibility_mode=mode,
        errors=[]
        if is_ok
        else data.get("messages", ["Schema Registry rejected candidate as incompatible"]),
    )


def register_schema_with_registry(
    registry_url: str,
    subject: str,
    schema: dict[str, Any],
    compatibility: str = "BACKWARD",
) -> int:
    """Set subject compatibility level and register an Avro schema; returns schema_id."""
    base, sign_in = registry_connection(registry_url)
    cfg_resp = requests.put(
        f"{base}/config/{subject}",
        **sign_in,
        json={"compatibility": compatibility},
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        timeout=10,
    )
    cfg_resp.raise_for_status()
    reg_resp = requests.post(
        f"{base}/subjects/{subject}/versions",
        **sign_in,
        json={"schema": json.dumps(schema)},
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        timeout=10,
    )
    reg_resp.raise_for_status()
    return int(reg_resp.json()["id"])


def load_schema(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))

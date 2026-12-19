"""CI schema compatibility gate against Avro BACKWARD / BACKWARD_TRANSITIVE rules or live Schema Registry."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.schema_registry import (  # noqa: E402
    check_avro_backward_compatibility,
    check_avro_backward_transitive,
    check_live_schema_registry,
    load_schema,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Avro schema BACKWARD compatibility")
    parser.add_argument(
        "--baseline",
        type=Path,
        action="append",
        required=True,
        help="Baseline .avsc schema path (repeat for BACKWARD_TRANSITIVE checks)",
    )
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument(
        "--compatibility",
        "--mode",
        dest="compatibility",
        default="BACKWARD",
        choices=["BACKWARD", "BACKWARD_TRANSITIVE"],
    )
    parser.add_argument("--registry-url", default=None)
    parser.add_argument("--subject", default="orders.events.v1-value")
    args = parser.parse_args()

    mode = args.compatibility.upper()
    reader = load_schema(args.candidate)

    if args.registry_url:
        res = check_live_schema_registry(args.registry_url, args.subject, reader, mode=mode)
    elif mode == "BACKWARD_TRANSITIVE":
        writers = [load_schema(p) for p in args.baseline]
        res = check_avro_backward_transitive(writers, reader)
    else:
        writer = load_schema(args.baseline[-1])
        res = check_avro_backward_compatibility(writer, reader)

    payload = {
        "compatible": res.compatible,
        "mode": res.compatibility_mode,
        "baselines": [str(p) for p in args.baseline],
        "candidate": str(args.candidate),
        "errors": res.errors,
    }
    print(json.dumps(payload, indent=2))
    if not res.compatible:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

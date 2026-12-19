"""Register Avro baseline schema and enforce BACKWARD compatibility on live Schema Registry."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.schema_registry import (  # noqa: E402
    check_live_schema_registry,
    load_schema,
    register_schema_with_registry,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Register schema with Confluent Schema Registry")
    parser.add_argument("--registry-url", default="http://localhost:8081")
    parser.add_argument("--subject", default="orders.events.v1-value")
    parser.add_argument("--schema", type=Path, default=Path("schemas/order_event_v1.avsc"))
    parser.add_argument("--compatibility", default="BACKWARD", choices=["BACKWARD", "BACKWARD_TRANSITIVE"])
    args = parser.parse_args()

    schema = load_schema(args.schema)
    compat = check_live_schema_registry(args.registry_url, args.subject, schema, mode=args.compatibility)
    if not compat.compatible:
        print(json.dumps({"registered": False, "errors": compat.errors}, indent=2))
        raise SystemExit(1)

    schema_id = register_schema_with_registry(
        args.registry_url,
        args.subject,
        schema,
        compatibility=args.compatibility,
    )
    print(
        json.dumps(
            {
                "registered": True,
                "subject": args.subject,
                "schema_id": schema_id,
                "compatibility": args.compatibility,
                "schema_path": str(args.schema),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()

"""CI schema compatibility gate against Avro BACKWARD / BACKWARD_TRANSITIVE rules or live Schema Registry."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.schema_registry import (
    check_avro_backward_compatibility,
    check_avro_backward_transitive,
    check_live_schema_registry,
    load_schema,
)


def load_published(path: Path, ref: str) -> dict[str, Any] | None:
    """The schema as it was at a git revision, or None if the file did not exist there."""

    def git(*command: str) -> subprocess.CompletedProcess[str]:
        folder = path.resolve().parent
        return subprocess.run(["git", "-C", folder, *command], capture_output=True, text=True, encoding="utf-8")

    if git("rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}").returncode != 0:
        raise SystemExit(f"{ref} is not a commit in this repository")
    listed = git("ls-tree", ref, "--", path.name)
    if listed.returncode != 0:
        raise SystemExit(f"git failed: {listed.stderr.strip()}")
    return json.loads(git("show", f"{ref}:./{path.name}").stdout) if listed.stdout else None


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Avro schema BACKWARD compatibility")
    parser.add_argument(
        "--baseline",
        type=Path,
        action="append",
        required=True,
        help="Baseline .avsc schema path (repeat for BACKWARD_TRANSITIVE checks)",
    )
    parser.add_argument(
        "--baseline-ref", help="Read the baselines from this git revision. Files that did not exist there are skipped"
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
    baselines = {str(p): load_published(p, args.baseline_ref) if args.baseline_ref else load_schema(p)
                 for p in args.baseline}
    writers = [schema for schema in baselines.values() if schema is not None]

    if args.registry_url:
        res = check_live_schema_registry(args.registry_url, args.subject, reader, mode=mode)
    elif mode == "BACKWARD_TRANSITIVE":
        res = check_avro_backward_transitive(writers, reader)
    else:
        # Nothing was published yet: a new schema breaks nobody
        res = check_avro_backward_compatibility(writers[-1] if writers else reader, reader)

    payload = {
        "compatible": res.compatible,
        "mode": res.compatibility_mode,
        "baselines": [path for path, schema in baselines.items() if schema is not None],
        "candidate": str(args.candidate),
        "errors": res.errors,
    }
    print(json.dumps(payload, indent=2))
    if not res.compatible:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

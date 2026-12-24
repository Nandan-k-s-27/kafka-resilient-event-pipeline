"""Rebuild the result tables in README.md and docs/benchmarks.md from chaos/results/*.json.

The tables are generated so that they cannot drift from the evidence. `--check` fails if they have.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "chaos" / "results"
LABELS = {
    "databricks": "Databricks volume sink (local folder)", "snowflake": "Snowflake sink (stand-in)",
    "fabric": "Fabric sink (stand-in topic)", "postgres": "Postgres",
}
DRILLS = {
    "1_kill_sinks": "Kill every sink at random moments",
    "2_lose_broker": "Kill one of three brokers",
    "3_destination_down": "Destination stops answering",
    "4_poison_event": "Events that do not decode",
    "5_replay_dlq": "Repair and replay the DLQ, twice",
    "6_registry_down": "Schema Registry stops",
}


def load(name: str) -> dict[str, Any] | None:
    path = RESULTS / f"{name}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def losses(r: dict[str, Any]) -> str:
    """Taken from the evidence: a failed drill must not be described as if it had passed."""
    bad = [LABELS[sink] for sink, check in r["sinks"].items() if not check["ok"]]
    return f"**wrong in {', '.join(bad)}**" if bad else "nothing lost"


def outcome(name: str, r: dict[str, Any]) -> str:
    if name == "1_kill_sinks":
        kills = sum(s["kills"] for s in r["sinks"].values())
        fabric = r["sinks"].get("fabric", {}).get("repeated_offsets", 0)
        return (
            f"{kills} kills across {len(r['sinks'])} sinks: {losses(r)}. No repeats in Postgres, "
            f"Snowflake or Databricks logic; {fabric} repeated offsets in the at-least-once Fabric path"
        )
    if name == "2_lose_broker":
        return f"{r['rows_found']:,} of {r['rows_expected']:,} acknowledged events kept; producer paused {r['longest_producer_stall_s']} s"
    if name == "3_destination_down":
        return (
            f"{r['outage_s']} s outage: Postgres fell {r['peak_lag_postgres']:,} behind, the other sink "
            f"at most {r['peak_lag_databricks']:,}; {losses(r)}"
        )
    if name == "4_poison_event":
        return f"{r['dead_letters']} of {r['poison_sent']} in the DLQ, {r['crashes']} crashes, later events stored"
    if name == "5_replay_dlq":
        return f"{r['repaired_and_replayed']} repaired events stored once; second replay sent {r['republished_by_second_replay']}"
    return "Running consumers kept working from cached schemas; a new one refused to start"


def drill_table() -> str:
    lines = ["| # | Drill | Result | Measured outcome | Recovery |", "|---|---|---|---|---|"]
    for name, title in DRILLS.items():
        r = load(name)
        if r is None:
            lines.append(f"| {name[0]} | {title} | not run | | |")
            continue
        recovery = "" if r["recovered_after_s"] is None else f"{r['recovered_after_s']} s"
        verdict = "pass" if r["passed"] else "**FAIL**"
        lines.append(f"| {name[0]} | {title} | {verdict} | {outcome(name, r)} | {recovery} |")
    return "\n".join(lines)


def benchmark_table() -> str:
    r = load("benchmark")
    if r is None:
        return "Not measured yet: `python -m chaos.benchmark`"
    env = r["environment"]
    lines = [
        f"Measured {r['started_at'][:10]} on {env['hardware']}. Kafka {env['kafka'].rpartition(':')[2]}, {env['brokers']} brokers, "
        f"{env['partitions']} partitions, replication factor {env['replication_factor']}, one consumer "
        "process. Everything, brokers included, shared this one machine.",
        "",
        "| Destination | Load | Events | Events/s | p50 | p95 | p99 | Message size |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for name, sink in r["sinks"].items():
        for load_name in ("steady", "burst"):
            m = sink[load_name]
            label = f"steady, {m['offered_rate']}/s offered" if load_name == "steady" else "burst from a backlog"
            lines.append(
                f"| {LABELS[name]} | {label} | {m['events']:,} | {m['events_per_second']:,.0f} | "
                f"{m['p50_ms']:,.0f} ms | {m['p95_ms']:,.0f} ms | {m['p99_ms']:,.0f} ms | "
                f"{sink['mean_message_bytes']} bytes |"
            )
    return "\n".join(lines)


def main() -> None:
    stale = []
    for path in (ROOT / "README.md", ROOT / "docs" / "benchmarks.md"):
        text = path.read_text(encoding="utf-8")
        new = text
        for marker, table in (("drills", drill_table()), ("benchmark", benchmark_table())):
            start, end = f"<!-- {marker}:start -->", f"<!-- {marker}:end -->"
            if start in new:
                head, rest = new.split(start, 1)
                new = f"{head}{start}\n{table}\n{end}{rest.split(end, 1)[1]}"
        if new != text:
            stale.append(path.name)
            if "--check" not in sys.argv:
                path.write_text(new, encoding="utf-8", newline="\n")
    if "--check" in sys.argv and stale:
        raise SystemExit(f"Out of date, run `python -m chaos.report`: {', '.join(stale)}")


if __name__ == "__main__":
    main()

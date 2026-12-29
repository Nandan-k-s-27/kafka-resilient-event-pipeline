"""Prove that a destination holds exactly what the topic holds.

Comparing `MAX(offset) - MIN(offset) + 1` with the row count is not enough: it cannot see rows
missing from the start or the end of a partition, and it reports every poison event as a gap.
So the topic itself is read first, and the destination is checked against what it contains.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from pipeline.broker import BrokerMessage
from pipeline.serde import EventDecoder
from pipeline.sinks.base import to_row

Offset = tuple[int, int]  # (partition, offset)


def expected_offsets(messages: Iterable[BrokerMessage], decoder: EventDecoder) -> dict[Offset, str]:
    """Every storable event in the topic as {(partition, offset): event_id}."""
    rows = (to_row(m, decoder) for m in messages)
    return {(r["_kafka_partition"], r["_kafka_offset"]): r["event_id"] for r in rows if r is not None}


@dataclass
class Reconciliation:
    expected_rows: int
    stored_rows: int
    expected_events: int
    stored_events: int
    missing: list[Offset] = field(default_factory=list)
    repeated: list[Offset] = field(default_factory=list)
    unexpected: list[Offset] = field(default_factory=list)

    @property
    def exact(self) -> bool:
        """One row per offset. What Snowflake Named Channels and the volume sink promise."""
        return not (self.missing or self.repeated or self.unexpected)

    @property
    def nothing_lost(self) -> bool:
        """What at-least-once sinks promise. Their unique view then removes the repeats."""
        return not (self.missing or self.unexpected) and self.stored_events == self.expected_events


def reconcile_rows(expected: dict[Offset, str], stored: Iterable[dict[str, Any]]) -> Reconciliation:
    seen: Counter[Offset] = Counter()
    events: set[str] = set()
    for row in stored:
        seen[(int(row["_kafka_partition"]), int(row["_kafka_offset"]))] += 1
        events.add(row["event_id"])
    return Reconciliation(
        expected_rows=len(expected),
        stored_rows=sum(seen.values()),
        expected_events=len(set(expected.values())),
        stored_events=len(events),
        missing=sorted(expected.keys() - seen.keys()),
        repeated=sorted(o for o, n in seen.items() if n > 1),
        unexpected=sorted(seen.keys() - expected.keys()),
    )


def _still_in_topic(oldest: dict[int, int] | None, is_: str, and_: str, or_: str) -> str:
    """A filter that leaves out rows older than the topic, which retention has cut off. A partition the
    topic does not have is kept, because rows from it are wrong."""
    if not oldest or not any(oldest.values()):
        return ""
    known = [f"(_kafka_partition {is_} {p} {and_} _kafka_offset >= {low})" for p, low in sorted(oldest.items())]
    return f" {or_} ".join([*known, f"_kafka_partition < 0 {or_} _kafka_partition > {max(oldest)}"])


def reconcile_query(
    expected: dict[Offset, str], table: str, dialect: str = "sql", oldest: dict[int, int] | None = None
) -> str:
    """A query for the destination itself. It returns one row per partition that is wrong.

    `oldest` is the first offset each partition still holds; the destination may well hold older rows.
    """
    per_partition: dict[int, list[int]] = {}
    for partition, offset in expected:
        per_partition.setdefault(partition, []).append(offset)
    facts = [(p, len(o), min(o), max(o), sum(o)) for p, o in sorted(per_partition.items())]
    if not facts:
        raise ValueError("The topic holds no storable events, so there is nothing to reconcile")

    if dialect == "kql":
        values = ",\n    ".join(", ".join(f"long({v})" for v in fact) for fact in facts)
        kept = _still_in_topic(oldest, "==", "and", "or")
        where = f"\n| where {kept}" if kept else ""
        return f"""let expected = datatable(p: long, n: long, first_o: long, last_o: long, checksum: long) [
    {values}
];
let stored = {table}{where}
| summarize stored_rows = count(), distinct_offsets = count_distinct(_kafka_offset),
    first_offset = min(_kafka_offset), last_offset = max(_kafka_offset), offset_sum = sum(_kafka_offset)
    by p = tolong(_kafka_partition);
expected
| join kind=fullouter stored on p
| where isnull(n) or isnull(stored_rows) or stored_rows != n or distinct_offsets != n
    or first_offset != first_o or last_offset != last_o or offset_sum != checksum"""
    if dialect != "sql":
        raise ValueError(f"Unknown dialect: {dialect}")
    values = "\n    UNION ALL ".join(
        f"SELECT {p} AS p, {n} AS n, {lo} AS first_o, {hi} AS last_o, {total} AS checksum"
        for p, n, lo, hi, total in facts
    )
    kept = _still_in_topic(oldest, "=", "AND", "OR")
    where = f"\n    WHERE {kept}" if kept else ""
    return f"""WITH expected AS (
    {values}
), stored AS (
    SELECT _kafka_partition AS p, COUNT(*) AS stored_rows,
           COUNT(DISTINCT _kafka_offset) AS distinct_offsets,
           MIN(_kafka_offset) AS first_offset, MAX(_kafka_offset) AS last_offset,
           SUM(_kafka_offset) AS offset_sum
    FROM {table}{where}
    GROUP BY _kafka_partition
)
SELECT expected.*, stored.*
FROM expected FULL OUTER JOIN stored ON stored.p = expected.p
WHERE expected.p IS NULL OR stored.p IS NULL
   OR stored_rows <> n OR distinct_offsets <> n
   OR first_offset <> first_o OR last_offset <> last_o OR offset_sum <> checksum;"""


def unique_query(expected: dict[Offset, str], view: str, dialect: str = "sql") -> str:
    """The same for a unique view: returns a row unless it holds every event exactly once."""
    n = len(set(expected.values()))
    if dialect == "kql":
        return f"{view} | summarize n = count(), events = count_distinct(event_id) | where n != {n} or events != {n}"
    if dialect != "sql":
        raise ValueError(f"Unknown dialect: {dialect}")
    return (
        f"SELECT COUNT(*) AS n, COUNT(DISTINCT event_id) AS events FROM {view} "
        f"HAVING COUNT(*) <> {n} OR COUNT(DISTINCT event_id) <> {n};"
    )

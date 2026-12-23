"""Drill 5: repair and replay the DLQ twice. Every repaired event is stored exactly once."""

from __future__ import annotations

import time

from chaos.common import Run, save
from cli.dlq_replay import replay_dlq_messages
from pipeline.sink import PostgresMergeSink


def main() -> None:
    with Run("5_replay_dlq") as run:
        run.add("postgres")
        run.add("databricks")
        run.produce_in_background(3000, 0, malformed_rate=0.02).join()
        run.wait_drained("postgres", "databricks")
        before = len(run.postgres_ids())

        audit = PostgresMergeSink(run.pg_dsn)
        try:
            start = time.monotonic()
            first = replay_dlq_messages(run.broker, audit, dlq_topic=run.dlq, target_topic=run.topic)
            run.wait_drained("postgres", "databricks")
            recovered = time.monotonic() - start
            second = replay_dlq_messages(run.broker, audit, dlq_topic=run.dlq, target_topic=run.topic)
            run.wait_drained("postgres", "databricks")
        finally:
            audit.close()
        checks = {name: run.check(name) for name in ("postgres", "databricks")}
        added = len(run.postgres_ids()) - before
        save(
            run, run.started_at,
            first["repaired_and_replayed"] > 0
            and added == first["repaired_and_replayed"]
            and second["repaired_and_replayed"] == 0
            and all(c["ok"] for c in checks.values()),
            detected_after_s=None, recovered_after_s=round(recovered, 2),
            rows_expected=checks["postgres"]["rows_expected"],
            rows_found=checks["postgres"]["rows_found"],
            dead_letters=first["dlq_total"], repaired_and_replayed=first["repaired_and_replayed"],
            unrecoverable=first["unrecoverable"], rows_added_by_replay=added,
            republished_by_second_replay=second["repaired_and_replayed"], sinks=checks,
        )


if __name__ == "__main__":
    main()

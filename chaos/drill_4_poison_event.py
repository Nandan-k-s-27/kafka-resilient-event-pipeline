"""Drill 4: bytes that do not decode land in the DLQ, and the events behind them still arrive."""

from __future__ import annotations

from chaos.common import Run, save, wait_until

POISON = (b"\x00\xff\xfe\xfd\xfc\xfb", b"\x80 not utf-8", b"{truncated", b"[1, 2]", b"")


def main() -> None:
    with Run("4_poison_event") as run:
        run.add("postgres")
        run.add("databricks")
        run.produce_in_background(600, 0).join()
        run.wait_drained("postgres", "databricks")

        for partition in range(3):
            for payload in POISON:
                run.broker.produce(run.topic, "poison", payload, partition=partition)
        run.broker.flush()
        poison_count = 3 * len(POISON)

        def dead_letters() -> set[str]:
            return {str(m.key) for m in run.broker.read_all_messages(run.dlq)}

        detected = wait_until(lambda: len(dead_letters()) >= poison_count, 60, "poison in the DLQ")
        # These sit behind the poison in every partition
        run.produce_in_background(600, 0, first_seq=1_000_000).join()
        recovered = run.wait_drained("postgres", "databricks")
        checks = {name: run.check(name) for name in ("postgres", "databricks")}
        crashes = sum(w.crashes for w in run.workers)
        save(
            run, run.started_at,
            len(dead_letters()) == poison_count and crashes == 0 and all(c["ok"] for c in checks.values()),
            detected_after_s=round(detected, 2), recovered_after_s=round(recovered, 2),
            rows_expected=checks["postgres"]["rows_expected"],
            rows_found=checks["postgres"]["rows_found"],
            poison_sent=poison_count, dead_letters=len(dead_letters()), crashes=crashes, sinks=checks,
        )


if __name__ == "__main__":
    main()

"""Drill 3: Postgres stops answering. The other sink must not notice; Postgres must catch up."""

from __future__ import annotations

import argparse
import time

from chaos.common import Run, docker, save, wait_until


def main(outage_s: int, rate_eps: int = 200) -> None:
    with Run("3_destination_down") as run:
        postgres, databricks = run.add("postgres"), run.add("databricks")
        for worker in (postgres, databricks):
            run.produce_in_background(50, 0, first_seq=len(worker.name) * 1_000_000).join()
        run.wait_drained("postgres", "databricks")
        producer = run.produce_in_background(rate_eps * (outage_s + 10), rate_eps)
        time.sleep(4)

        # `pause` freezes the container: packets go nowhere, as with a blocked network
        docker("pause", "events-postgres")
        down = time.monotonic()
        try:
            detected = wait_until(lambda: run.lag("postgres") > rate_eps * 3, 60, "backlog visible")
            healthy_lags, postgres_lag = [], 0
            while time.monotonic() - down < outage_s:
                healthy_lags.append(run.lag("databricks"))
                postgres_lag = max(postgres_lag, run.lag("postgres"))
                for worker in run.workers:
                    worker.tend()
                time.sleep(1)
        finally:
            docker("unpause", "events-postgres")
        recovered = run.wait_drained("postgres", timeout_s=180)
        producer.join()
        run.wait_drained("postgres", "databricks")
        checks = {name: run.check(name) for name in ("postgres", "databricks")}
        # "Unaffected" means the healthy sink never fell more than 5 seconds behind
        unaffected = max(healthy_lags) < rate_eps * 5
        save(
            run, run.started_at, unaffected and all(c["ok"] for c in checks.values()),
            detected_after_s=round(detected, 2), recovered_after_s=round(recovered, 2),
            rows_expected=checks["postgres"]["rows_expected"],
            rows_found=checks["postgres"]["rows_found"],
            outage_s=outage_s, events_per_second=rate_eps,
            peak_lag_postgres=postgres_lag, peak_lag_databricks=max(healthy_lags),
            other_sink_unaffected=unaffected, sinks=checks,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--outage-s", type=int, default=300)
    main(parser.parse_args().outage_s)

"""Drill 1: kill every sink at random moments, 10 times each, while events keep arriving."""

from __future__ import annotations

import argparse
import random
import statistics
import threading
import time

from chaos.common import Run, Worker, save, wait_until

SINKS = ("postgres", "snowflake", "databricks", "fabric")


def kill_loop(worker: Worker, kills: int, seed: int, out: dict, errors: list[BaseException]) -> None:
    rng = random.Random(seed)
    recoveries = []

    def writing() -> bool:
        worker.tend()
        return worker.written() > 0

    try:
        for _ in range(kills):
            # Killing a process that has not started writing would prove nothing
            wait_until(writing, 60, f"{worker.name} writing")
            time.sleep(rng.uniform(0, 0.8))
            worker.kill()
            died = time.monotonic()
            worker.start()
            wait_until(writing, 60, f"{worker.name} recovered")
            recoveries.append(time.monotonic() - died)
        out[worker.name] = recoveries
    except BaseException as exc:
        errors.append(exc)


def main(kills: int, rate_eps: int, sinks: tuple[str, ...] = SINKS) -> None:
    with Run("1_kill_sinks") as run:
        stop = threading.Event()
        batches = []

        def produce() -> None:
            # Keeps events flowing until every kill is done, so each kill interrupts real work
            seed = 0
            while not stop.is_set():
                seed += 1
                batches.append(seed)
                run.produce_in_background(
                    rate_eps * 2, rate_eps, seed=seed, first_seq=seed * 1_000_000,
                    duplicate_rate=0.01, malformed_rate=0.005, late_rate=0.005,
                ).join()

        producer = threading.Thread(target=produce)
        producer.start()
        workers = [run.add(name) for name in sinks]
        recoveries: dict[str, list[float]] = {}
        errors: list[BaseException] = []
        killers = [
            threading.Thread(target=kill_loop, args=(w, kills, i, recoveries, errors))
            for i, w in enumerate(workers)
        ]
        for t in killers:
            t.start()
        for t in killers:
            t.join()
        stop.set()
        producer.join()
        if errors:
            raise errors[0]
        run.wait_drained(*sinks)
        checks = {name: run.check(name) for name in sinks}
        for name, result in checks.items():
            result["kills"] = len(recoveries[name])
            result["crashes_besides_kills"] = next(w.crashes for w in workers if w.name == name)
            result["median_recovery_s"] = round(statistics.median(recoveries[name]), 2)
            result["max_recovery_s"] = round(max(recoveries[name]), 2)
        save(
            run, run.started_at, all(c["ok"] for c in checks.values()),
            detected_after_s=None,  # the supervisor sees the exit itself
            recovered_after_s=max(c["max_recovery_s"] for c in checks.values()),
            rows_expected=sum(c["rows_expected"] for c in checks.values()),
            rows_found=sum(c["rows_found"] for c in checks.values()),
            events_per_second=rate_eps, sinks=checks,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kills", type=int, default=10)
    parser.add_argument("--rate-eps", type=int, default=300)
    args = parser.parse_args()
    main(args.kills, args.rate_eps)

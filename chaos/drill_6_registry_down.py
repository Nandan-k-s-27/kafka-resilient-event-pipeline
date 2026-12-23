"""Drill 6: Schema Registry stops. Running consumers keep decoding; new ones fail loudly."""

from __future__ import annotations

import subprocess
import sys
import time

import requests

from chaos.common import BOOTSTRAP, CLI, REGISTRY_URL, ROOT, Run, docker, save, wait_until
from pipeline.producer import avro_encoder
from pipeline.schema_registry import load_schema


def registry_up() -> bool:
    return requests.get(f"{REGISTRY_URL}/subjects", timeout=2).ok


def main() -> None:
    was_running = "schema-registry" in docker("ps", "--format", "{{.Names}}").splitlines()
    docker("compose", "--profile", "registry", "up", "-d", "--wait", "schema-registry")
    try:
        with Run("6_registry_down", registry_url=REGISTRY_URL) as run:
            subject = f"{run.topic}-value"
            encode = avro_encoder(
                REGISTRY_URL, subject, load_schema(ROOT / "schemas" / "order_event_v2_compatible.avsc")
            )
            run.add("postgres")
            run.add("databricks")
            run.produce_in_background(1000, 0, encode=encode, schema_version=2).join()
            run.wait_drained("postgres", "databricks")

            docker("stop", "schema-registry")
            stopped = time.monotonic()
            run.produce_in_background(
                1000, 0, encode=encode, schema_version=2, first_seq=1_000_000
            ).join()
            run.wait_drained("postgres", "databricks")
            crashes = sum(w.crashes for w in run.workers)

            fresh = [
                sys.executable, str(CLI), "sink", "databricks-files", "--mode", "kafka", "--drain",
                "--topic", run.topic, "--group-id", run.group("fresh"), "--bootstrap-servers", BOOTSTRAP,
                "--volume-path", str(run.dir / "fresh"), "--registry-url", REGISTRY_URL,
            ]
            start = time.monotonic()
            refused = subprocess.run(fresh, capture_output=True, text=True, cwd=ROOT, timeout=60)
            failed_after = time.monotonic() - start
            loud = refused.returncode != 0 and "Schema Registry unreachable" in refused.stderr
            outage = time.monotonic() - stopped

            docker("start", "schema-registry")
            recovered = wait_until(registry_up, 90, "registry back")
            accepted = subprocess.run(fresh, capture_output=True, text=True, cwd=ROOT, timeout=60)
            checks = {name: run.check(name) for name in ("postgres", "databricks")}
            requests.delete(f"{REGISTRY_URL}/subjects/{subject}", timeout=5)
            save(
                run, run.started_at,
                loud and crashes == 0 and accepted.returncode == 0 and all(c["ok"] for c in checks.values()),
                detected_after_s=round(failed_after, 2), recovered_after_s=round(recovered, 2),
                rows_expected=checks["postgres"]["rows_expected"],
                rows_found=checks["postgres"]["rows_found"],
                outage_s=round(outage, 1), running_consumers_crashed=crashes,
                new_consumer_failed_loudly=loud, new_consumer_ok_after_recovery=accepted.returncode == 0,
                sinks=checks,
            )
    finally:
        if not was_running:
            docker("stop", "schema-registry")


if __name__ == "__main__":
    main()

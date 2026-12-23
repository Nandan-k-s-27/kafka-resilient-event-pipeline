"""Throughput and latency on the live cluster. The consumer runs here, the producer in its own process.

steady: events arrive at a fixed rate, so latency is what a user would see.
burst:  a backlog is waiting, so throughput is the ceiling and latency is mostly queueing time.
"""

from __future__ import annotations

import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from typing import Any

from chaos.common import BOOTSTRAP, CLI, ROOT, Run, save
from pipeline.broker import KafkaKRaftBroker
from pipeline.consumer import ResilientOrderConsumer
from pipeline.metrics import PipelineMetrics
from pipeline.sink import PostgresMergeSink
from pipeline.sinks.databricks_files import DatabricksFilesSink, LocalVolume
from pipeline.sinks.runner import SinkRunner
from pipeline.sinks.source import KafkaSource


def produce(run: Run, total: int, rate_eps: int, seed: int) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [sys.executable, str(CLI), "produce", "--mode", "kafka", "--bootstrap-servers", BOOTSTRAP,
         "--topic", run.topic, "--total-events", str(total), "--rate-eps", str(rate_eps),
         "--seed", str(seed), "--first-seq", str(seed * 1_000_000), "--schema-version", "2"],
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


def figures(metrics: PipelineMetrics, started: float, expected: int) -> dict[str, Any]:
    return {
        "events": metrics.rows_in, "all_stored": metrics.rows_inserted == expected,
        "events_per_second": round(metrics.rows_in / (time.monotonic() - started), 1),
        "p50_ms": metrics.percentile(50), "p95_ms": metrics.percentile(95),
        "p99_ms": metrics.percentile(99),
    }


def measure(name: str, rate_eps: int, steady_s: int, burst: int) -> dict[str, Any]:
    with Run(f"0_bench_{name}") as run:
        broker = KafkaKRaftBroker(BOOTSTRAP)
        if name == "postgres":
            sink = PostgresMergeSink(run.pg_dsn)
            engine: Any = ResilientOrderConsumer(
                broker, sink, topic=run.topic, dlq_topic=run.dlq, late_topic=run.late,
                group_id=run.group(name),
            )

            def drain() -> None:
                engine.drain_all()

            def follow(stop: threading.Event) -> None:
                engine.run_until_stopped(stop, drain_after_stop=False, poll_timeout_s=0.05)
        else:
            sink = DatabricksFilesSink(LocalVolume(), str(run.volume), run.topic)
            engine = SinkRunner(
                lambda start: KafkaSource(BOOTSTRAP, run.topic, run.group(name), start),
                sink, PipelineMetrics(sink=sink.name), linger_s=0.2,
            )

            def drain() -> None:
                engine.run(threading.Event(), drain=True)

            def follow(stop: threading.Event) -> None:
                engine.run(stop)

        # Join the group and open connections first; neither belongs in the figures
        produce(run, 300, 0, seed=1).wait()
        drain()

        engine.metrics = PipelineMetrics(sink=sink.name)
        total, stop = rate_eps * steady_s, threading.Event()
        thread = threading.Thread(target=follow, args=(stop,))
        thread.start()
        producer = produce(run, total, rate_eps, seed=2)
        while engine.metrics.rows_in == 0 and producer.poll() is None:
            time.sleep(0.005)
        started = time.monotonic()
        while engine.metrics.rows_in < total and time.monotonic() - started < steady_s + 60:
            time.sleep(0.02)
        steady = {"offered_rate": rate_eps, **figures(engine.metrics, started, total)}
        stop.set()
        thread.join()

        engine.metrics = PipelineMetrics(sink=sink.name)
        produce(run, burst, 0, seed=3).wait()
        started = time.monotonic()
        drain()
        result = {"steady": steady, "burst": figures(engine.metrics, started, burst)}

        values = [len(m.value_bytes) for m in run.broker.read_all_messages(run.topic)]
        result["mean_message_bytes"] = round(sum(values) / len(values))
        result["rows"] = run.check(name)
        if name == "databricks":
            engine.source.close()
        else:
            sink.close()
        broker.close()
        return result


def main() -> None:
    started = datetime.now(UTC)
    results = {name: measure(name, 500, 15, 15_000) for name in ("postgres", "databricks")}
    ok = all(r["rows"]["ok"] and r["steady"]["all_stored"] and r["burst"]["all_stored"] for r in results.values())
    save("benchmark", started, ok, sinks=results)


if __name__ == "__main__":
    main()

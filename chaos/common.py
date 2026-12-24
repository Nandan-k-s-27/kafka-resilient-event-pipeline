"""Shared pieces of the live chaos drills: supervised workers, isolated topics, evidence files.

Every run uses its own topics, consumer groups and database, so a drill never touches the
data in `orders.events.v1` or `events_dw`.
"""

from __future__ import annotations

import json
import os
import platform
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT)]

from chaos.standins import read_snowflake, read_volume  # noqa: E402
from pipeline.broker import KafkaKRaftBroker, kafka_client_config  # noqa: E402
from pipeline.reconcile import Reconciliation, expected_offsets, reconcile_rows  # noqa: E402
from pipeline.serde import EventDecoder  # noqa: E402

BOOTSTRAP = os.environ.get("CHAOS_BOOTSTRAP", "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094")
PG_DSN = os.environ.get("CHAOS_PG_DSN", "postgresql://pipeline:pipeline_password@127.0.0.1:5432/events_dw")
REGISTRY_URL = os.environ.get("CHAOS_REGISTRY_URL", "http://127.0.0.1:8081")
RESULTS = ROOT / "chaos" / "results"
CLI = ROOT / "src" / "cli" / "pipeline_cli.py"


def docker(*args: str) -> str:
    done = subprocess.run(["docker", *args], capture_output=True, text=True, cwd=ROOT)
    if done.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed: {done.stderr.strip()}")
    return done.stdout.strip()


def wait_until(check: Callable[[], Any], timeout_s: float, what: str, every_s: float = 0.2) -> float:
    """Wait for `check` to be truthy and return how long it took. Errors count as 'not yet'."""
    start = time.monotonic()
    last_error: Exception | None = None
    while time.monotonic() - start < timeout_s:
        try:
            if check():
                return time.monotonic() - start
        except Exception as exc:
            last_error = exc
        time.sleep(every_s)
    raise TimeoutError(f"{what}: not reached in {timeout_s:.0f}s (last error: {last_error!r})")


class Worker:
    """One pipeline process, restarted when it dies, as a container restart policy would."""

    def __init__(self, name: str, args: list[str], port: int, log_dir: Path) -> None:
        self.name, self.args, self.port = name, args, port
        self.log = log_dir / f"{name}.log"
        self.crashes = 0
        self.proc: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        with self.log.open("ab") as log:
            self.proc = subprocess.Popen(
                [sys.executable, *self.args, "--metrics-port", str(self.port)],
                cwd=ROOT, stdout=log, stderr=log,
            )

    def kill(self) -> None:
        """SIGKILL on Linux, TerminateProcess on Windows. The process gets no chance to clean up."""
        assert self.proc is not None
        self.proc.kill()
        self.proc.wait()

    def tend(self) -> None:
        if self.proc is not None and self.proc.poll() is not None:
            self.crashes += 1
            self.start()

    def written(self) -> int:
        """Events stored by the current process, or 0 while it is not answering."""
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/metrics", timeout=1) as resp:
                text = resp.read().decode()
        except OSError:
            return 0
        found = re.findall(r'^pipeline_events_total\{[^}]*outcome="written"\} (\d+)', text, re.M)
        return sum(map(int, found))


class _Checked(threading.Thread):
    """`join` raises what the thread raised, so a drill cannot pass on half of its traffic."""

    error: BaseException | None = None

    def run(self) -> None:
        try:
            super().run()
        except BaseException as exc:
            self.error = exc

    def join(self, timeout: float | None = None) -> None:
        super().join(timeout)
        if self.error is not None:
            raise self.error


class Run:
    """An isolated run: `with Run("name") as run:` cleans up its topics, group and database."""

    def __init__(self, drill: str, registry_url: str | None = None) -> None:
        self.drill = drill
        self.id = uuid.uuid4().hex[:8]
        self.registry_url = registry_url
        self.topic = f"chaos.{drill}.{self.id}"
        self.dlq, self.late = f"{self.topic}.dlq", f"{self.topic}.late"
        self.fabric_topic = f"{self.topic}.fabric"
        self.dir = ROOT / ".local_broker" / "chaos_live" / f"{drill}-{self.id}"
        self.volume, self.snowflake_db = self.dir / "volume", self.dir / "snowflake.db"
        self.pg_db = f"chaos_{self.id}"
        self.pg_dsn = PG_DSN.rsplit("/", 1)[0] + "/" + self.pg_db
        self.workers: list[Worker] = []
        # Drills may run side by side, so each gets its own block of ports
        self._port = 9200 + int(drill[0]) * 10
        self.started_at = datetime.now(UTC)

    def __enter__(self) -> Run:
        import psycopg

        self.dir.mkdir(parents=True)
        self.broker = KafkaKRaftBroker(BOOTSTRAP)
        for topic in (self.topic, self.dlq, self.late, self.fabric_topic):
            self.broker.ensure_topic(topic)
        with psycopg.connect(PG_DSN, autocommit=True) as conn:
            conn.execute(f"CREATE DATABASE {self.pg_db}")
        with psycopg.connect(self.pg_dsn, autocommit=True) as conn:
            conn.execute((ROOT / "sql" / "postgres_init.sql").read_text(encoding="utf-8"))
        return self

    def __exit__(self, exc_type: object, *_: object) -> None:
        import psycopg
        from confluent_kafka.admin import AdminClient

        for worker in self.workers:
            if worker.proc is not None and worker.proc.poll() is None:
                worker.kill()
        self.broker.close()
        admin = AdminClient(kafka_client_config(BOOTSTRAP))
        for future in admin.delete_topics([self.topic, self.dlq, self.late, self.fabric_topic]).values():
            future.exception()
        with psycopg.connect(PG_DSN, autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {self.pg_db} WITH (FORCE)")
        if exc_type is None:
            shutil.rmtree(self.dir, ignore_errors=True)
        else:
            print(f"Logs kept in {self.dir}", file=sys.stderr)

    # ---- workers

    def group(self, name: str) -> str:
        return f"{self.topic}.{name}"

    def add(self, name: str, *extra: str) -> Worker:
        """name: postgres, databricks, snowflake or fabric (the last two are stand-ins)."""
        common = [
            "--topic", self.topic, "--bootstrap-servers", BOOTSTRAP,
            "--group-id", self.group(name), "--instance-id", name,
        ]
        if self.registry_url:
            common += ["--registry-url", self.registry_url]
        if name == "postgres":
            args = [
                str(CLI), "consume", "--mode", "kafka", "--no-drain", "--pg-dsn", self.pg_dsn,
                "--dlq-topic", self.dlq, "--late-topic", self.late, *common,
            ]
        elif name == "databricks":
            args = [str(CLI), "sink", "databricks-files", "--mode", "kafka",
                    "--volume-path", str(self.volume), *common]
        else:
            destination = str(self.snowflake_db) if name == "snowflake" else self.fabric_topic
            args = ["-m", "chaos.worker", name, "--destination", destination, *common]
        self._port += 1
        worker = Worker(name, [*args, *extra], self._port, self.dir)
        self.workers.append(worker)
        worker.start()
        return worker

    def lag(self, name: str) -> int:
        return sum(self.broker.get_lag(self.topic, self.group(name)).values())

    def wait_drained(self, *names: str, timeout_s: float = 90) -> float:
        def drained() -> bool:
            for worker in self.workers:
                worker.tend()
            return all(self.lag(n) == 0 for n in names)

        return wait_until(drained, timeout_s, f"{', '.join(names)} caught up")

    # ---- traffic and evidence

    def produce_in_background(self, total: int, rate_eps: float, **faults: Any) -> threading.Thread:
        from pipeline.producer import replay_events

        def work() -> None:
            broker = KafkaKRaftBroker(BOOTSTRAP)
            try:
                self.produced = replay_events(
                    broker, self.topic, total, rate_eps=rate_eps, exact_fault_counts=True, **faults
                )
            finally:
                broker.close()

        thread = _Checked(target=work, daemon=True)
        thread.start()
        return thread

    def expected(self) -> dict[tuple[int, int], str]:
        return expected_offsets(self.broker.read_all_messages(self.topic), EventDecoder(self.registry_url))

    def reconcile(self, name: str) -> Reconciliation:
        """Compare a destination with the topic, offset by offset."""
        if name == "snowflake":
            rows: Any = read_snowflake(self.snowflake_db)
        elif name == "databricks":
            rows = read_volume(self.volume)
        else:
            rows = (json.loads(m.value_bytes) for m in self.broker.read_all_messages(self.fabric_topic))
        return reconcile_rows(self.expected(), rows)

    def postgres_ids(self) -> list[str]:
        """Every stored event_id, whether on time or quarantined as late. Repeats would show."""
        import psycopg

        with psycopg.connect(self.pg_dsn) as conn:
            return [
                r[0]
                for r in conn.execute(
                    "SELECT event_id FROM processed_events "
                    "UNION ALL SELECT event_id FROM late_events_quarantine"
                )
            ]

    def check(self, name: str) -> dict[str, Any]:
        """The pass/fail evidence for one destination."""
        if name == "postgres":
            wanted, found = set(self.expected().values()), self.postgres_ids()
            return {
                "rows_expected": len(wanted), "rows_found": len(found),
                "guarantee": "one row per event", "ok": sorted(wanted) == sorted(found),
            }
        r = self.reconcile(name)
        exact = name != "fabric"
        return {
            "rows_expected": r.expected_rows, "rows_found": r.stored_rows,
            "missing": len(r.missing), "repeated_offsets": len(r.repeated),
            "unique_events_expected": r.expected_events, "unique_events_found": r.stored_events,
            "guarantee": "one row per offset" if exact else "nothing lost; unique view removes repeats",
            "ok": r.exact if exact else r.nothing_lost,
        }


def environment() -> dict[str, Any]:
    from confluent_kafka.admin import AdminClient

    brokers = len(AdminClient(kafka_client_config(BOOTSTRAP)).list_topics(timeout=10).brokers)
    cpu = platform.processor()
    if os.name == "nt":
        import winreg

        with winreg.OpenKey(
            winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
        ) as key:
            cpu = winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
    elif Path("/proc/cpuinfo").exists():
        found = re.search(r"model name\s*:\s*(.+)", Path("/proc/cpuinfo").read_text())
        cpu = found[1] if found else cpu
    return {
        "hardware": f"{cpu}, {os.cpu_count()} threads",
        "os": platform.platform(terse=True),
        "kafka": docker("inspect", "kafka-1", "--format", "{{.Config.Image}}"),
        "brokers": brokers, "partitions": 3, "replication_factor": min(3, brokers),
    }


def save(run_or_name: Run | str, started_at: datetime, passed: bool, **evidence: Any) -> None:
    """Write the evidence file, print it, and exit non-zero if the drill failed."""
    name = run_or_name.drill if isinstance(run_or_name, Run) else run_or_name
    result = {
        "drill": name, "passed": passed, "started_at": started_at.isoformat(timespec="seconds"),
        "duration_s": round((datetime.now(UTC) - started_at).total_seconds(), 1),
        **evidence, "environment": environment(),
    }
    RESULTS.mkdir(exist_ok=True)
    text = json.dumps(result, indent=2) + "\n"
    (RESULTS / f"{name}.json").write_text(text, encoding="utf-8")
    print(text)
    if not passed:
        raise SystemExit(1)

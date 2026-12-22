# Kafka Resilient Event Pipeline (KRaft + Schema Registry + Idempotent MERGE + Chaos Suite)

Production-style streaming event ingestion pipeline running Apache Kafka in **KRaft mode** (3 partitions, zero ZooKeeper), **Confluent Schema Registry (`BACKWARD` / `BACKWARD_TRANSITIVE` compatibility + GitHub Actions PR gate)**, a **manual-offset consumer** with **atomic idempotent `MERGE` writes**, **persisted 10-minute event-time watermarks with future clock-skew protection**, **Dead-Letter Queue (DLQ) with safe idempotent repair & replay**, **Prometheus lag/latency/conservation metrics + alert rules**, and **4 automated chaos benchmarks**.

---

## Architecture

```mermaid
flowchart LR
    P["Replay Producer (JSONL Log or Controlled Fault Injection)"] --> SR["Schema Registry (BACKWARD Gate)"]
    SR --> K["Kafka KRaft Topic: orders.events.v1 (3 Partitions)"]
    K --> C["Manual-Offset Consumer (Retries + 10m Watermark + +5m Skew Guard)"]
    C -->|"Valid & Within Watermark"| M["Postgres 16 MERGE INTO / SQLite WAL UPSERT (Atomic TX)"]
    C -->|"Persisted State"| W["consumer_watermarks (Crash-Safe Per Partition)"]
    C -->|"Older Than 10m Watermark"| L["Late Quarantine (orders.events.late + late_events_quarantine)"]
    C -->|"Malformed / Schema / Future Skew"| D["Dead-Letter Topic (orders.events.dlq)"]
    D --> CLI["dlq_replay.py (Inspect, Patch, Safe Repair & Idempotent Replay)"]
    CLI --> K
    C --> MET["Prometheus /metrics (:9108) + alerts.yml + Read-Only freshness_check.py"]
```

---

## Components

| Component | Path | Responsibility |
| :--- | :--- | :--- |
| KRaft Cluster & Stack | [`docker-compose.yml`](docker-compose.yml) | Kafka KRaft (3 partitions), Schema Registry (`BACKWARD`), Postgres 16 (named volume), Prometheus + alert rules |
| Avro Schemas | [`schemas/`](schemas/) | `order_event_v1.avsc`, compatible `v2` (nullable default + region), breaking `v2` (type change + required field) |
| Schema CI Gate | [`.github/workflows/schema_ci.yml`](.github/workflows/schema_ci.yml) | Parses all `.avsc` with `fastavro`, checks `BACKWARD` & `BACKWARD_TRANSITIVE`, gates PR edits against `main`, validates YAML, runs `pytest` against a PostgreSQL 16 service |
| Schema Registrar | [`scripts/register_schemas.py`](scripts/register_schemas.py) | Sets subject compatibility and registers Avro schema on live Confluent Schema Registry |
| Dual-Mode Broker | [`src/pipeline/broker.py`](src/pipeline/broker.py) | Live `KafkaKRaftBroker` (`confluent-kafka`, `acks=all`, idempotent producer, delivery error checks) + thread-safe `LocalPartitionedBroker` (3-partition WAL, fair work-conserving polling, O(1) offset caching) |
| Event Contracts | [`src/pipeline/models.py`](src/pipeline/models.py) | Strict `OrderEvent` validation (rejects `bool`/coerced ints, blank IDs, non-alpha currencies, naive timestamps), deterministic `make_dlq_id`, fixed-width UTC helpers |
| Replay Producer | [`src/pipeline/producer.py`](src/pipeline/producer.py) | Synthetic fault-injected stream (exact or probabilistic rates, 6 poison modes) + real JSONL log replay (`replay_events_from_jsonl`) |
| Resilient Consumer | [`src/pipeline/consumer.py`](src/pipeline/consumer.py) | Manual offset commit AFTER atomic DB commit + DLQ/late flush, persisted watermarks, +5m future clock-skew guard, exponential backoff retries, hard-kill chaos hook (`os._exit(137)`) |
| Idempotent Sinks | [`src/pipeline/sink.py`](src/pipeline/sink.py) | PostgreSQL 16 temp-staged set-based `MERGE INTO` + thread-safe SQLite WAL `ON CONFLICT` (`commit_batch` covers events + late quarantine + watermarks in 1 TX) |
| Postgres Schema | [`sql/postgres_init.sql`](sql/postgres_init.sql) | `processed_events`, `late_events_quarantine`, `consumer_watermarks`, `dlq_replay_audit` aligned with `sink.py` |
| Pipeline CLI | [`src/cli/pipeline_cli.py`](src/cli/pipeline_cli.py) | Unified `produce`, `consume` (with `--metrics-port 9108`), `seek` (offset replay), and `status` commands |
| DLQ Replay CLI | [`src/cli/dlq_replay.py`](src/cli/dlq_replay.py) | `inspect` (with audit status) and idempotent `replay` (`--patch-file`, `--dlq-id`, `--error-code`, `--dry-run`, `--force`) |
| Freshness SLA Monitor | [`src/monitoring/freshness_check.py`](src/monitoring/freshness_check.py) | Read-only lag, partition skew, sink staleness, and pending DLQ SLA checks (exit `2` on breach, optional `--webhook-url`) |
| Prometheus Alerts | [`monitoring/alerts.yml`](monitoring/alerts.yml) | Alert rules for lag, partition skew, staleness, DLQ spikes, p99 latency > 2s, and row conservation breaks |
| Sample Event Log | [`examples/sample_orders.jsonl`](examples/sample_orders.jsonl) | 12-line realistic log with v1+v2 events, duplicates, IST `+05:30` timestamps, late events, and poison pills |
| Chaos Benchmark Suite | [`scripts/run_chaos_suite.py`](scripts/run_chaos_suite.py) | Runs all 4 chaos benchmarks + steady-state concurrency test and generates [`CHAOS_LOG.md`](CHAOS_LOG.md) |

---

## Delivery Guarantees: At-Least-Once vs. Exactly-Once

This pipeline implements **at-least-once consumption + idempotent `MERGE` sinks** (yielding **effectively-once state** in the warehouse) rather than Kafka-only transactional EOS:

| Approach | Strength | Trade-off |
| :--- | :--- | :--- |
| **At-least-once + Idempotent `MERGE` (this repo)** | Works across heterogeneous sinks (Postgres, SQLite, warehouses), survives hard kills mid-batch via manual offsets after DB commit, simple replay | Duplicate reads must be tolerated (suppressed by PK `event_id` + UTC `event_ts` guard) |
| **Kafka Transactions (EOS `read_committed`)** | Atomic read-process-write inside Kafka topics only | Cannot span external DB commits without 2PC / transactional outbox; higher broker coordination latency |

---

## Edge Cases Hardened

- **Hard crash before offset commit**: Subprocess killed via `os._exit(137)` after atomic DB commit and before offset commit; restarted consumer replays from last committed offset with zero duplicate rows.
- **Watermark loss on restart**: `consumer_watermarks` persists per-partition `max_event_ts` inside the same DB transaction as event writes and only updates in-memory state after commit succeeds.
- **Future clock-skew watermark poisoning**: Events > `+5 min` ahead of wall clock are routed to DLQ (`FUTURE_TIMESTAMP_ERROR`) instead of jumping the watermark forward and quarantining valid traffic.
- **Mixed-timezone out-of-order updates**: Timestamps are normalized to fixed-width UTC (`isoformat(timespec="microseconds")`) before comparison; strictly newer `event_ts` updates *all* mutable columns and increments `update_count`, while equal/older replays preserve payload and `committed_at` (so stale replays never mask dead-producer alerts) and increment `duplicate_count`.
- **In-batch duplicates on Postgres `MERGE`**: Incoming batches deduplicate on `event_id` before staging so Postgres 16 `MERGE INTO` never raises `CardinalityViolation`, and new/updated/duplicate counts use PK index joins instead of full `SELECT COUNT(*)` table scans.
- **Late event routing & replay spam**: Late events route to their true `partition_id` (not a leaked loop variable) and duplicate late events already quarantined are never re-emitted to `orders.events.late`.
- **Deterministic DLQ IDs & idempotent replay**: `dlq_id = dlq_{topic}_p{partition}_o{offset}` prevents duplicate audit rows on crash retry; running `dlq_replay.py replay` twice skips already-`REPLAYED` messages.
- **No silent data fabrication**: Recoverable violations (negative amount, missing `customer_id`, lowercase currency) repair deterministically; truncated/non-object JSON and skewed timestamps audit as `UNRECOVERABLE` unless an operator provides `--patch-file`.
- **Aged DLQ backfill past watermark**: Replayed payloads carry `_dlq_replay_id` so the consumer allows deliberate backfill into `processed_events` while still enforcing validation and idempotent `MERGE`.
- **Skewed partitions & read-only monitoring**: `poll_batch` distributes quota remainders fairly and is work-conserving across skewed partitions; `freshness_check.py` opens SQLite in read-only URI mode and never creates missing files.
- **Schema evolution corner cases**: Validator checks fullnames (namespace + name), field aliases, nested records, enum symbol removal, fixed sizes, primitive promotions, union branch defaults (first-branch rule!), `BACKWARD_TRANSITIVE`, and uses `fastavro.parse_schema` when installed.
- **Unstorable poison pills**: Out-of-range integers and timestamps, oversized or NUL/surrogate-containing strings, deeply nested JSON and Kafka tombstones go to the DLQ instead of crash-looping the consumer.
- **Redelivery is not lateness**: An already-processed event redelivered after a crash or `seek` counts as a duplicate, even though the persisted watermark has moved past it.
- **Torn writes & multi-process appends (local WAL)**: Writers take a per-partition file lock and trim a half-written tail; readers ignore it.
- **Confirmed replay**: A DLQ record is marked `REPLAYED` only after the broker confirms delivery.
- **Live gauges**: A long-running consumer refreshes lag every 5s and reports freshness staleness, so the Prometheus alerts can fire. `Ctrl+C`/`SIGTERM` finishes the in-flight batch and exits.
- **Bounded memory metrics**: Latency percentile tracking uses a bounded `deque(maxlen=50_000)` to prevent unbounded RAM growth in long-running consumers.

---

## Verified Chaos Results ([`CHAOS_LOG.md`](CHAOS_LOG.md))

> Measured in **local 3-partition WAL + SQLite WAL mode** (Docker daemon was offline during this benchmark run). Run the live KRaft + Postgres 16 stack via `docker compose up -d` and re-benchmark with `pipeline_cli.py --mode kafka` to substitute live-cluster figures.

| Scenario | Verified Outcome |
| :--- | :--- |
| 1. Hard-Kill Mid-Batch (`os._exit(137)`) | 500 rows + 3 partition watermarks committed pre-crash, lag `1,500` -> replayed -> **500 dupes suppressed, 1,500 unique rows, 0 duplicates, lag = 0** |
| 2. Exact 1% Duplicate Injection (5,000 events) | 50 injected, 50 deduped (consumer + DB audit), **`p50 = 709.0 ms`, `p99 = 1,074.4 ms`**, conservation = `True` |
| 3. Exact 0.1% Poison Pills + Future Skew + Watermark (10,000 events) | 10 routed to DLQ (6 poison modes incl. `+24h` skew), 6 repaired & replayed, 4 audited `UNRECOVERABLE`, 2nd replay skipped 6 (0 republished), 50 late quarantined, `watermark_protected_from_future_skew = True` |
| 4A. Concurrent Steady-State Stream (4,500 events) | **1,266.2 events/sec** end-to-end, **`p50 = 1,562.9 ms`, `p99 = 1,959.3 ms` (< 2 s)**, lag = `0` |
| 4B. 10x Backlog Burst Drain Ceiling (15,000 events) | **3,117.9 events/sec** single-worker catch-up drain, peak lag `15,000` -> `0`, backlog `p99 = 4,944.6 ms`, freshness = `OK` |

### Verified Resume Line (Local WAL Benchmark)
> Built a Kafka (KRaft)-compatible event pipeline with Avro `BACKWARD`/`BACKWARD_TRANSITIVE` schema-registry CI gates, manual-offset atomic idempotent `MERGE` writes, persisted 10-minute watermarks, and an idempotent DLQ replay CLI: drained a 15k-event 10x burst at **3.1k events/sec** (steady-state **1.3k events/sec** at **p99 = 1.96 s** locally) and recovered a mid-batch `os._exit(137)` kill via offset replay with **zero duplicate rows**.

---

## Quickstart

### Local WAL Mode (No Docker Required)
```bash
# 1. Verify Schema Registry BACKWARD + BACKWARD_TRANSITIVE CI gates
.venv/Scripts/python.exe scripts/check_schema_compatibility.py \
  --baseline schemas/order_event_v1.avsc \
  --candidate schemas/order_event_v2_compatible.avsc

# Confirm breaking schema fails with exit code 1
.venv/Scripts/python.exe scripts/check_schema_compatibility.py \
  --baseline schemas/order_event_v1.avsc \
  --candidate schemas/order_event_v2_breaking.avsc

# 2. Replay the bundled real JSONL event log & consume it
.venv/Scripts/python.exe src/cli/pipeline_cli.py produce \
  --input-file examples/sample_orders.jsonl --broker-dir .local_broker/demo
.venv/Scripts/python.exe src/cli/pipeline_cli.py consume \
  --broker-dir .local_broker/demo --db-path .local_broker/demo/events.db

# 3. Inspect & idempotently replay DLQ poison pills
.venv/Scripts/python.exe src/cli/dlq_replay.py inspect \
  --broker-dir .local_broker/demo --db-path .local_broker/demo/events.db
.venv/Scripts/python.exe src/cli/dlq_replay.py replay \
  --broker-dir .local_broker/demo --db-path .local_broker/demo/events.db --dry-run

# 4. Run all 4 chaos benchmarks -> regenerates CHAOS_LOG.md
.venv/Scripts/python.exe scripts/run_chaos_suite.py

# 5. Check freshness SLA & run the test suite (install first: pip install -e ".[dev]")
.venv/Scripts/python.exe src/monitoring/freshness_check.py \
  --broker-dir .local_broker/chaos_runs/chaos4_10x_burst/broker \
  --db-path .local_broker/chaos_runs/chaos4_10x_burst/events_sink.db
.venv/Scripts/python.exe -m pytest
# PostgreSQL sink tests are skipped unless you point them at a DISPOSABLE database (they truncate it):
#   PIPELINE_TEST_PG_DSN="postgresql://user:password@localhost:5432/scratch_db"
```

### Live Docker KRaft Cluster (Kafka + Schema Registry + Postgres 16 + Prometheus)
```bash
# Install the project and its drivers: pip install -e ".[dev]"
docker compose up -d
python scripts/register_schemas.py --registry-url http://localhost:8081 --subject orders.events.v1-value
python src/cli/pipeline_cli.py produce --mode kafka --bootstrap-servers localhost:9092 --total-events 5000 --rate-eps 500
python src/cli/pipeline_cli.py consume --mode kafka --bootstrap-servers localhost:9092 \
  --pg-dsn "postgresql://pipeline:pipeline_password@localhost:5432/events_dw" \
  --metrics-port 9108 --no-drain
```

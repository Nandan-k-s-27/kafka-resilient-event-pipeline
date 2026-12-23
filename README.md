# Kafka Resilient Event Pipeline

Orders arrive on Kafka and must reach several destinations **with nothing lost and nothing counted twice**,
even when a process is killed mid-write, a broker dies, or a destination is down. This repository does
that for Postgres, Snowflake, Databricks and Microsoft Fabric, and has the chaos drills that check it.

**What has been tested against what:** Kafka, Postgres, Schema Registry and the monitoring stack are real.
The Snowflake, Databricks and Fabric sinks are written against the vendors' SDKs but have **only run
against local stand-ins**, not the cloud services.

## Architecture

```mermaid
flowchart LR
  P["Producer<br/>JSON or Avro"] --> T[["orders.events.v1<br/>3 partitions, 3 replicas"]]
  SR["Schema Registry<br/>BACKWARD_TRANSITIVE"] -.-> P
  T --> C["Core consumer<br/>manual offsets, watermarks"]
  C --> PG[("Postgres<br/>MERGE on event_id")]
  C -->|"poison events"| D[["orders.events.dlq"]]
  C -->|"older than 10 min"| L[["orders.events.late"]]
  D --> R["Repair and replay CLI"] --> T
  T --> S1["Snowflake sink<br/>one channel per partition"] --> SF[("Snowflake")]
  T --> S2["Databricks sink<br/>volume files or Zerobus"] --> DL[("Delta table")]
  T --> S3["Fabric sink<br/>Eventstream"] --> EH[("Eventhouse")]
  C & S1 & S2 & S3 -.-> M["Prometheus"] -.-> G["Grafana and Alertmanager"]
```

Each destination has its own consumer group, so a slow or broken one falls behind alone.

Delivery is at-least-once, and the write ignores repeats. Where the destination can store the Kafka
offset with the data (Snowflake, volume files), the sink resumes from there, so the two cannot disagree.
Guarantees and limits per destination: [`docs/delivery-semantics.md`](docs/delivery-semantics.md).

## Chaos drills on a live three-broker cluster

<!-- drills:start -->
| # | Drill | Result | Measured outcome | Recovery |
|---|---|---|---|---|
| 1 | Kill every sink at random moments | pass | 40 kills across 4 sinks: nothing lost. No repeats in Postgres, Snowflake or Databricks logic; 294 repeated offsets in the at-least-once Fabric path | 5.14 s |
| 2 | Kill one of three brokers | pass | 10,500 of 10,500 acknowledged events kept; producer paused 6.77 s | 6.77 s |
| 3 | Destination stops answering | pass | 60 s outage: Postgres fell 11,894 behind, the other sink at most 109; nothing lost | 5.56 s |
| 4 | Events that do not decode | pass | 15 of 15 in the DLQ, 0 crashes, later events stored | 1.56 s |
| 5 | Repair and replay the DLQ, twice | pass | 30 repaired events stored once; second replay sent 0 | 1.95 s |
| 6 | Schema Registry stops | pass | Running consumers kept working from cached schemas; a new one refused to start | 8.69 s |
<!-- drills:end -->

Each drill compares the destination with the topic, offset by offset. The table is generated from
[`chaos/results/`](chaos/results). Two faults these drills exposed are written up in a
[postmortem](docs/postmortems/2026-12-23-lag-check-stole-partitions.md).

## Benchmarks

<!-- benchmark:start -->
Measured 2026-12-23 on 11th Gen Intel(R) Core(TM) i5-1135G7 @ 2.40GHz, 8 threads. Kafka 4.4.0, 3 brokers, 3 partitions, replication factor 3, one consumer process. Everything, brokers included, shared this one machine.

| Destination | Load | Events | Events/s | p50 | p95 | p99 | Message size |
|---|---|---|---|---|---|---|---|
| Postgres | steady, 500/s offered | 7,500 | 499 | 170 ms | 520 ms | 892 ms | 305 bytes |
| Postgres | burst from a backlog | 15,000 | 6,399 | 1,516 ms | 2,339 ms | 2,394 ms | 305 bytes |
| Databricks volume sink (local folder) | steady, 500/s offered | 7,500 | 503 | 196 ms | 461 ms | 844 ms | 305 bytes |
| Databricks volume sink (local folder) | burst from a backlog | 15,000 | 3,871 | 2,478 ms | 2,816 ms | 2,859 ms | 305 bytes |
<!-- benchmark:end -->

How to read these, and the older **local fallback figures that involved no broker**:
[`docs/benchmarks.md`](docs/benchmarks.md).

## Run it

```bash
pip install -e ".[dev]"
docker compose up -d                                  # 3 brokers + Postgres, about 1.5 GB of memory
export PIPELINE_BOOTSTRAP_SERVERS=127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094
export PIPELINE_PG_DSN=postgresql://pipeline:pipeline_password@127.0.0.1:5432/events_dw

python src/cli/pipeline_cli.py produce --mode kafka \
  --total-events 20000 --rate-eps 300 --duplicate-rate 0.01 --malformed-rate 0.002

# In a second terminal (same exports): the core consumer
python src/cli/pipeline_cli.py consume --mode kafka --no-drain --metrics-port 9108

# In a third: the Databricks sink, writing to a local folder
python src/cli/pipeline_cli.py sink databricks-files --mode kafka \
  --volume-path ./.local_broker/volume --metrics-port 9110
```

| To | Do |
|---|---|
| See dashboards and alerts | `docker compose --profile observability up -d`, then <http://localhost:3000/d/pipeline> |
| Run the core consumer as a container | `docker compose --profile app up -d --build` (the same [image](Dockerfile) runs every sink) |
| Send Avro instead of JSON | `docker compose --profile registry up -d`, set `PIPELINE_REGISTRY_URL=http://127.0.0.1:8081` |
| Connect a real cloud destination | [Snowflake](platforms/snowflake/README.md), [Databricks](platforms/databricks/README.md), [Fabric](platforms/fabric/README.md) |
| Deploy to the clouds automatically | [`docs/cicd.md`](docs/cicd.md): one setup command per platform, then every merge deploys |
| Check a destination for missing rows | `python src/cli/pipeline_cli.py reconcile --help` |
| Replay the dead-letter queue, or handle an alert | [`ops/runbook.md`](ops/runbook.md) |
| Run the drills | `make chaos-live` (about 12 minutes; they break and restore the local stack) |
| Run the tests | `pytest` (set `PIPELINE_TEST_PG_DSN` to a **disposable** database to include the Postgres ones) |
| Work without Docker | Leave out `--mode kafka`: a file-based broker and SQLite take over |

For a broker outside your laptop, set `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`,
`KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and, if needed, `KAFKA_SSL_CA_LOCATION`.

## Where things are

| Path | What |
|---|---|
| [`src/pipeline/consumer.py`](src/pipeline/consumer.py), [`sink.py`](src/pipeline/sink.py) | Core consumer; Postgres and SQLite `MERGE` |
| [`src/pipeline/sinks/`](src/pipeline/sinks) | Cloud sinks and the runner they share |
| [`src/pipeline/reconcile.py`](src/pipeline/reconcile.py) | Compares a destination with the topic |
| [`src/cli/`](src/cli) | `pipeline_cli.py` (produce, consume, sink, reconcile, seek, status) and `dlq_replay.py` |
| [`platforms/`](platforms) | Databricks bundle, Snowflake DCM project, Fabric items, with their deployment helpers |
| [`ops/`](ops) | Prometheus rules with tests, Grafana dashboard, Alertmanager, runbook |
| [`chaos/`](chaos) | Live drills, benchmark, evidence |
| [`schemas/`](schemas) | Avro contracts, including a breaking one that CI must reject |

**CI** on every pull request: lint, schema compatibility gate, tests, alert-rule tests, then drills 1, 4 and
5 and the container image on a real cluster. **Nightly:** all drills.

**CD** for each cloud: every change is deployed to a throwaway copy, fed real events, compared with the topic and
deleted; a merge then deploys production, and an hourly job keeps it loaded. Off until you
[set it up](docs/cicd.md).

## Edge Cases Hardened

- **Hard crash before offset commit**: Subprocess killed via `os._exit(137)` after atomic DB commit and before offset commit; restarted consumer replays from last committed offset with zero duplicate rows.
- **Watermark loss on restart**: `consumer_watermarks` persists per-partition `max_event_ts` inside the same DB transaction as event writes and only updates in-memory state after commit succeeds.
- **Future clock-skew watermark poisoning**: Events > `+5 min` ahead of wall clock are routed to DLQ (`FUTURE_TIMESTAMP_ERROR`) instead of jumping the watermark forward and quarantining valid traffic.
- **Mixed-timezone out-of-order updates**: Timestamps are normalized to fixed-width UTC (`isoformat(timespec="microseconds")`) before comparison; strictly newer `event_ts` updates *all* mutable columns and increments `update_count`, while equal/older replays preserve payload and `committed_at` (so stale replays never mask dead-producer alerts) and increment `duplicate_count`.
- **In-batch duplicates on Postgres `MERGE`**: Incoming batches deduplicate on `event_id` before staging so Postgres `MERGE INTO` never raises `CardinalityViolation`, and new/updated/duplicate counts use PK index joins instead of full `SELECT COUNT(*)` table scans.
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
- **Monitoring never joins the group**: Lag is read by a client that does not subscribe, so checking it cannot take partitions away from the running consumer.
- **Broker restarts are not crashes**: Coordinator changes and leader elections are retried; the client library's own `retriable()` flag does not cover them.
- **Live gauges**: A long-running consumer refreshes lag every 5s and reports freshness staleness, so the Prometheus alerts can fire. `Ctrl+C`/`SIGTERM` finishes the in-flight batch and exits.
- **Bounded memory metrics**: Latency percentile tracking uses a bounded `deque(maxlen=50_000)` to prevent unbounded RAM growth in long-running consumers.

## What I would change next

- Run the three cloud sinks against the real services and put those numbers in the table above.
- Fence the volume sink, so that a frozen process waking up late cannot upload an overlapping file.
- Move the brokers off the machine that runs the load. Here they compete for the same 8 threads.

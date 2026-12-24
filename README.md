# Kafka Resilient Event Pipeline

[![CI](https://github.com/Nandan-k-s-27/kafka-resilient-event-pipeline/actions/workflows/schema_ci.yml/badge.svg)](https://github.com/Nandan-k-s-27/kafka-resilient-event-pipeline/actions/workflows/schema_ci.yml)

Orders arrive on Kafka and must reach several destinations **with nothing lost and nothing counted twice**,
even when a process is killed mid-write, a broker dies, or a destination is down. This repository does
that for Postgres, Snowflake, Databricks and Microsoft Fabric, and has the chaos drills that check it.

> **What has been tested against what.** Kafka, Postgres, Schema Registry and the monitoring stack are
> real. The Snowflake, Databricks and Fabric sinks are written against the vendors' SDKs but have **only
> run against local stand-ins**, not the cloud services. Their deployment workflows have not run yet either.

**Contents:** [Architecture](#architecture) · [Quick start](#quick-start) · [How it works](#how-it-works) ·
[Command reference](#command-reference) · [Configuration](#configuration) · [Monitoring](#monitoring) ·
[Chaos drills](#chaos-drills-on-a-live-three-broker-cluster) · [Benchmarks](#benchmarks) ·
[Tests and CI](#tests-and-ci) · [Deployment](#deployment) · [Repository layout](#repository-layout) ·
[Failure cases covered](#failure-cases-covered) · [Known limits](#known-limits) ·
[Troubleshooting](#troubleshooting)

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

| Part | Job |
|---|---|
| **Producer** | Sends orders as JSON, or as Avro through a Schema Registry. Can inject duplicates, late and malformed events for testing |
| **Core consumer** | Validates each event, stores it in Postgres, and owns the dead-letter and late topics |
| **Cloud sinks** | One process per cloud destination. Each copies the topic, skipping the events the core consumer dead-letters |
| **Repair and replay CLI** | Shows dead-lettered events, repairs what can be repaired safely, and sends them back through the main topic |
| **Reconcile** | Reads the topic and prints a query that proves a destination holds exactly what it should |

Each destination has its own consumer group, so a slow or broken one falls behind alone.

## Quick start

You need Python 3.11 or newer. The full stack also needs Docker with about 1.5 GB of free memory.

### Without Docker

A file-based broker and SQLite take the place of Kafka and Postgres. Good for a first look:

```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

python src/cli/pipeline_cli.py produce --total-events 1000 --duplicate-rate 0.01 --malformed-rate 0.01
python src/cli/pipeline_cli.py consume                # stores everything, prints a summary, exits
python src/cli/dlq_replay.py inspect                  # the malformed events, and why each was refused
python src/cli/dlq_replay.py replay                   # repair what can be repaired
python src/cli/pipeline_cli.py consume                # store the repaired events
```

In the summary, `rows_in` equals the sum of inserted, updated, duplicate, late and dead-lettered events,
and `row_conservation_ok` is `true`.

### With a real three-broker cluster

```bash
docker compose up -d                                  # 3 brokers + Postgres
export PIPELINE_BOOTSTRAP_SERVERS=127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094
export PIPELINE_PG_DSN=postgresql://pipeline:pipeline_password@127.0.0.1:5432/events_dw
# PowerShell: $env:PIPELINE_BOOTSTRAP_SERVERS = "..."

python src/cli/pipeline_cli.py produce --mode kafka \
  --total-events 20000 --rate-eps 300 --duplicate-rate 0.01 --malformed-rate 0.002

# In a second terminal (same exports): the core consumer
python src/cli/pipeline_cli.py consume --mode kafka --no-drain --metrics-port 9108

# In a third: the Databricks sink, writing to a local folder
python src/cli/pipeline_cli.py sink databricks-files --mode kafka \
  --volume-path ./.local_broker/volume --metrics-port 9110
```

Then try to break it: kill the consumer, or run `docker stop kafka-2`. Start it again and compare the
row counts. `docker compose --profile app --profile registry --profile observability down` stops
everything; add `-v` to delete the data as well.

### Optional parts

| To | Do |
|---|---|
| See dashboards and alerts | `docker compose --profile observability up -d`, then <http://localhost:3000/d/pipeline> |
| Run the core consumer as a container | `docker compose --profile app up -d --build` (the same [image](Dockerfile) runs every sink) |
| Send Avro instead of JSON | `docker compose --profile registry up -d`, set `PIPELINE_REGISTRY_URL=http://127.0.0.1:8081` |
| Replay your own events | `produce --input-file examples/sample_orders.jsonl` |

## How it works

### An event

| Field | Rule |
|---|---|
| `event_id`, `order_id`, `customer_id` | Text, at least 4 characters. `event_id` is what makes an event unique |
| `event_type` | `order.created`, `order.paid`, `order.fulfilled`, `order.refunded` or `order.cancelled` |
| `amount_cents` | Whole number, 0 or more |
| `currency` | Three capital letters |
| `event_ts`, `produced_at` | ISO 8601 **with** a time zone |
| `schema_version`, `payment_method`, `region` | Optional |

The Avro contracts are in [`schemas/`](schemas). JSON and Avro can share a topic: Avro records start with
a zero byte, which JSON text never does.

### Where each event ends up

| The event is | Core consumer (Postgres) | Cloud tables |
|---|---|---|
| New | Inserted | One row |
| A repeat, or older than the stored version | Counted, not stored | One more row; the unique view hides it |
| A newer version of a stored event | Updates the row | One more row; the unique view shows the newest |
| More than 10 minutes behind the newest in its partition | `late_events_quarantine` and `orders.events.late` | One row, as the table is a copy of the topic |
| Not decodable, invalid, or more than 5 minutes in the future | `orders.events.dlq` | Skipped and counted |

### Why nothing is lost or counted twice

No protocol delivers exactly once. This pipeline delivers **at least once** and makes the write ignore
repeats:

1. The core consumer writes rows, late events and watermarks in **one database transaction**. Only then
   does it publish late and dead-lettered events, and only then does it commit the Kafka offset. A crash
   at any point repeats work; it never skips any.
2. Where the destination can store the Kafka offset together with the data (Snowflake, volume files), the
   sink resumes from there, so the two cannot disagree.
3. After a failed write, a sink first **asks the destination what arrived**. Resending blindly is how
   duplicates are made.

| Destination | Resume point | Raw table | Query this |
|---|---|---|---|
| Postgres | Kafka group offset | One row per event | `processed_events` |
| Snowflake | In Snowflake, with the rows | One row per Kafka offset | `ORDERS_EVENTS_UNIQUE` |
| Databricks, volume files | In the file names | One row per Kafka offset | `orders_events_unique` |
| Databricks, Zerobus | Kafka group offset | Repeats possible | `orders_events_unique` |
| Fabric Eventstream | Kafka group offset | Repeats possible | `OrdersUnique` |

The reasoning and the edge cases are in [`docs/delivery-semantics.md`](docs/delivery-semantics.md).

### When something fails

| Failure | What happens |
|---|---|
| A process is killed | The next one resumes. Work since the last commit is repeated and ignored |
| One broker is down | Producing pauses for a few seconds while leaders move. Writes need two of the three replicas |
| Postgres is down | The core consumer retries with a growing delay, then exits; restart it (Compose does so by itself) |
| A cloud destination is down | Its sink retries for ever, every 30 seconds at most. Other destinations are not affected |
| The Schema Registry is down | Running consumers continue with the schemas they know. A new one, or an unknown schema, stops the process: good events are never dead-lettered for it |
| Snowflake refuses a row | The sink stops at once, because Snowflake has already moved its offset past the row |
| A sink is off for more than 7 days | Kafka has deleted events. The sink logs `DATA LOSS` and `EventsExpired` pages |

### Dead-letter queue

Each refused event is wrapped with the reason, its origin and its original bytes. `replay` repairs only what
it can repair without guessing: a negative amount, a lowercase currency, a **missing** customer id. Everything
else is marked `UNRECOVERABLE` until you supply the corrected event with `--patch-file`. Replaying twice is
safe, because each repair is recorded only after Kafka confirms it. Steps: [runbook](ops/runbook.md#replay-the-dead-letter-queue).

## Command reference

`python src/cli/pipeline_cli.py <command>`. Every command takes `--mode local` (default) or `--mode kafka`,
and `--help` lists all options.

| Command | What it does | Useful options |
|---|---|---|
| `produce` | Sends generated events, or a JSONL file | `--total-events`, `--rate-eps`, `--duplicate-rate`, `--malformed-rate`, `--late-rate`, `--input-file` |
| `consume` | The core consumer. Stops when the topic is stored | `--no-drain` to keep running, `--metrics-port`, `--batch-size`, `--watermark-minutes`, `--instance-id` |
| `sink <target>` | One cloud sink: `snowflake`, `databricks-files`, `databricks-zerobus` or `fabric`. Keeps running | `--drain` to store what is in the topic now and stop, `--linger-s`, `--batch-size`, `--metrics-port` |
| `reconcile` | Prints a query that returns no rows if the destination matches the topic | `--table`, `--unique-view`, `--dialect sql` or `kql` |
| `seek` | Moves a consumer group. Stop its consumer first | `--group-id`, `--offset` |
| `status` | Lag, watermarks and row counts | `--group-id` |

`python src/cli/dlq_replay.py <command>`:

| Command | What it does | Useful options |
|---|---|---|
| `inspect` | Lists dead-lettered events and their status | `--json` for whole payloads, `--error-code`, `--limit` |
| `replay` | Repairs events and sends them back to the topic | `--dry-run`, `--patch-file`, `--dlq-id`, `--limit`, `--force` |

`python src/monitoring/freshness_check.py` is a check for cron: it exits with 2 when lag, staleness or
the dead-letter backlog is over its limit, and can call a webhook.

## Configuration

Set secrets as environment variables, not as options: other users of a machine can see its command lines.

| Variable | For |
|---|---|
| `PIPELINE_BOOTSTRAP_SERVERS` | Kafka brokers, `host:port,...` |
| `PIPELINE_PG_DSN` | Postgres connection string. Without it, the core consumer writes to SQLite |
| `PIPELINE_REGISTRY_URL` | Schema Registry. Required to read or send Avro |
| `PIPELINE_REGISTRY_USERNAME`, `PIPELINE_REGISTRY_PASSWORD` | Sign-in for the registry, if it needs one |
| `PIPELINE_WEBHOOK_URL` | Where `freshness_check.py` posts its alert |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, `KAFKA_SSL_CA_LOCATION` | A broker that needs TLS or a password |
| `KAFKA_IMAGE` | Another Kafka image for `docker compose` |
| `SNOWFLAKE_*`, `DATABRICKS_*`, `ZEROBUS_*`, `FABRIC_*` | One cloud sink each: [Snowflake](platforms/snowflake/README.md), [Databricks](platforms/databricks/README.md), [Fabric](platforms/fabric/README.md) |

In the Postgres password write `%` as `%25` and `@` as `%40`. Connections give up after 10 seconds without
an answer; `connect_timeout` and the `keepalives` settings in the connection string override that.

## Monitoring

Each process started with `--metrics-port` serves `/metrics` and `/healthz`. Prometheus expects the core
consumer on 9108, Snowflake on 9109, Databricks on 9110 and Fabric on 9111. The port listens on all
interfaces, so keep it inside your network.

| Metric | Tells you |
|---|---|
| `pipeline_events_total{outcome}` | What happened to every event read |
| `pipeline_consumer_lag{partition}` | Events waiting |
| `pipeline_end_to_end_seconds` | Time from producer to stored, as a histogram |
| `pipeline_freshness_staleness_seconds` | Seconds since the last write |
| `pipeline_watermark_seconds{partition}` | Newest event time seen |
| `pipeline_commit_failures_total` | Failed writes, each retried |
| `pipeline_events_expired_total` | Events Kafka deleted before they were stored |
| `pipeline_row_conservation_ok` | 0 if events read and events accounted for ever differ |

| Alert | Severity | Fires when |
|---|---|---|
| `SinkStalled` | page | There is a backlog and nothing moves |
| `SinkDown` | page | A process that was up in the last hour is gone |
| `EventsExpired` | page | Kafka deleted events that were not stored yet |
| `RowConservationBroken` | page | An event was read and not accounted for |
| `SinkFallingBehind` | ticket | A partition's backlog does not shrink |
| `DestinationErrors` | ticket | Writes keep failing |
| `DeadLetterSpike` | ticket | More than 1% of events are poison |
| `PipelineFreshnessStale` | ticket | Nothing was stored for two minutes |
| `HighEndToEndP99Latency` | ticket | The slowest 1% take more than two seconds |

Every alert links to its section in the [runbook](ops/runbook.md). Alertmanager comes without a receiver:
add your own to [`alertmanager.yml`](ops/alertmanager/alertmanager.yml) before relying on it.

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

These results are from 23 December 2026. The code has been fixed in several places since, and the drills have to
run again before the first deployment: see the [audit report](docs/audit-report.md#verdict).

Each drill compares the destination with the topic, offset by offset. The table is generated from
[`chaos/results/`](chaos/results). Two faults these drills exposed are written up in a
[postmortem](docs/postmortems/2026-12-23-lag-check-stole-partitions.md).

Run them with `make chaos-live`. They stop and restart containers of this Compose project, and use
topics and databases of their own.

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

## Tests and CI

```bash
pytest                                   # no Docker needed
ruff check src chaos scripts tests platforms
make schema-check                        # the Avro compatibility gate
```

Some tests run the real Kafka client against the mock cluster built into its library, so rebalances and
lost commits are covered without Docker. The Postgres tests run only when `PIPELINE_TEST_PG_DSN` names a
**disposable** database, because they drop its tables.

| Workflow | When | What |
|---|---|---|
| [`schema_ci.yml`](.github/workflows/schema_ci.yml) | Every pull request and merge | Lint, schema gate, tests with Postgres, alert-rule tests, then drills 1, 4 and 5 and the container image on a real cluster |
| [`nightly_chaos.yml`](.github/workflows/nightly_chaos.yml) | Every night | All six drills and the benchmark |
| [`databricks.yml`](.github/workflows/databricks.yml), [`snowflake.yml`](.github/workflows/snowflake.yml), [`fabric.yml`](.github/workflows/fabric.yml) | Pull request, merge, every hour | Deployment, once you switch it on |

**Changing a schema.** Add a new `.avsc` file with a default for each new field. The gate refuses a change
that would make old events unreadable; [`order_event_v2_breaking.avsc`](schemas/order_event_v2_breaking.avsc)
is an example that CI must reject.

## Deployment

Nothing is deployed yet, and nothing deploys until you set it up.

1. **Core consumer.** Build the [image](Dockerfile), give it `PIPELINE_BOOTSTRAP_SERVERS` and
   `PIPELINE_PG_DSN`, and run `consume --mode kafka --no-drain --metrics-port 9108` with automatic restart.
   Create the tables first with [`sql/postgres_init.sql`](sql/postgres_init.sql).
2. **Topics.** Create `orders.events.v1`, `orders.events.dlq` and `orders.events.late` with the **same number
   of partitions**, three replicas and `min.insync.replicas=2`. `kafka-init` in
   [`docker-compose.yml`](docker-compose.yml) shows the command.
3. **Clouds.** [`docs/cicd.md`](docs/cicd.md) has one setup command per platform. After that every change
   is deployed to a throwaway copy, fed real events, compared with the topic and deleted; a merge then deploys
   production, and an hourly job keeps it loaded.
4. **Before real traffic:** change the demo passwords, use TLS and SASL on the brokers, add an Alertmanager
   receiver, and run `reconcile` once against each destination.

The Compose file is for one computer: its brokers are unencrypted and its passwords are public.

## Repository layout

| Path | What |
|---|---|
| [`src/pipeline/consumer.py`](src/pipeline/consumer.py), [`sink.py`](src/pipeline/sink.py) | Core consumer; Postgres and SQLite `MERGE` |
| [`src/pipeline/broker.py`](src/pipeline/broker.py) | Kafka client, and the file-based broker with the same interface |
| [`src/pipeline/serde.py`](src/pipeline/serde.py), [`schema_registry.py`](src/pipeline/schema_registry.py) | JSON and Avro decoding; schema compatibility rules |
| [`src/pipeline/sinks/`](src/pipeline/sinks) | Cloud sinks and the runner they share |
| [`src/pipeline/reconcile.py`](src/pipeline/reconcile.py) | Compares a destination with the topic |
| [`src/cli/`](src/cli), [`src/monitoring/`](src/monitoring) | The commands above |
| [`platforms/`](platforms) | Databricks bundle, Snowflake DCM project, Fabric items, with their deployment helpers |
| [`ops/`](ops) | Prometheus rules with tests, Grafana dashboard, Alertmanager, runbook |
| [`chaos/`](chaos) | Live drills, benchmark, evidence |
| [`schemas/`](schemas), [`sql/`](sql) | Avro contracts; Postgres tables |
| [`tests/`](tests) | Unit, recovery, Kafka client, Postgres and deployment-file tests |
| [`docs/`](docs) | [Delivery semantics](docs/delivery-semantics.md), [CI/CD](docs/cicd.md), [benchmarks](docs/benchmarks.md), [audit report](docs/audit-report.md), postmortem |

## Failure cases covered

Each of these has a test or a drill.

**Crashes and rebalances**
- **Killed between the database commit and the offset commit.** The events come again and count as duplicates.
- **Killed between the database commit and the late topic.** The redelivered event is published again.
- **Redelivery is not lateness.** An event that is already stored counts as a duplicate, even though the
  watermark has moved past it.
- **A partition moves to another consumer.** The new owner reads the stored watermark for every batch.
- **An offset commit refused during a rebalance** is skipped, not fatal: the events are delivered again.
- **Broker restarts are not crashes.** Coordinator changes and leader elections are retried.

**Bad input**
- **Unstorable values.** Out-of-range numbers and dates, oversized text, NUL characters, deeply nested JSON and
  Kafka tombstones go to the DLQ instead of crash-looping the consumer.
- **A poison event too large for the DLQ** leaves its first 1 KB and its offset there.
- **Timestamps from the future** cannot push the watermark forward and make valid events look late.
- **No invented data.** Truncated JSON and wrong timestamps are never "repaired". A customer id that is present
  but invalid is never replaced.

**Consistency**
- **Mixed time zones** are normalized to UTC before they are compared.
- **Same rule everywhere for two versions of an event:** the newest `event_ts` wins. On a tie the lowest
  partition and offset wins, except in Fabric, where either can. The batch size does not change the result.
- **Deterministic DLQ ids** (`dlq_{topic}_p{partition}_o{offset}`) prevent repeated audit rows.
- **Torn writes in the file-based broker** are detected and trimmed.

**Operations**
- **Monitoring never joins the consumer group,** so checking lag cannot take partitions from the consumer.
- **`sink --drain` ends** even while new events keep arriving.
- **Passwords stay out of errors:** a malformed connection string or registry URL is never printed.
- **`Ctrl+C` and `SIGTERM`** finish the batch in progress, then exit.

## Known limits

- The three cloud sinks and their workflows have not run against the real services.
- A process frozen for longer than its session timeout can wake up and upload a volume file that overlaps
  another. The unique view hides the repeats.
- A topic that is deleted and created again under the same name restarts at offset 0, and sinks that keep
  their own offset skip its events. Use a new name.
- Kafka keeps events for 7 days. A destination that is down for longer has a gap.
- The built-in schema checker does not compare Avro logical types. The Schema Registry does.
- The benchmark ran on one laptop that also ran the brokers. It says little about a real cluster.

## Troubleshooting

| You see | Do |
|---|---|
| `Schema Registry unreachable` | Start it (`docker compose --profile registry up -d`), or unset `PIPELINE_REGISTRY_URL` if you send JSON |
| Every event is `DESERIALIZATION_ERROR` | The events are Avro: set `PIPELINE_REGISTRY_URL`, restart, then replay the DLQ |
| `connection string is not valid` | Encode special characters in the Postgres password, as shown under [Configuration](#configuration) |
| `DATA LOSS` in a sink's log | See [Events expired](ops/runbook.md#events-expired) |
| `Snowflake rejected N row(s)` | See [rejected rows](ops/runbook.md#snowflake-rejected-rows) |
| `offset commit skipped, the group is rebalancing` | Nothing. The events are delivered again |
| Brokers keep restarting | Docker needs about 1.5 GB of free memory for three of them |

For anything else, start with the [runbook](ops/runbook.md).

## License

[Apache License 2.0](LICENSE)

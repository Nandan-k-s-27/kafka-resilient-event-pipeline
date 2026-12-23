# Benchmarks

Reproduce with the stack running: `python -m chaos.benchmark && python -m chaos.report`.
Raw evidence: [`chaos/results/benchmark.json`](../chaos/results/benchmark.json).

## Live cluster

<!-- benchmark:start -->
Measured 2026-12-23 on 11th Gen Intel(R) Core(TM) i5-1135G7 @ 2.40GHz, 8 threads. Kafka 4.4.0, 3 brokers, 3 partitions, replication factor 3, one consumer process. Everything, brokers included, shared this one machine.

| Destination | Load | Events | Events/s | p50 | p95 | p99 | Message size |
|---|---|---|---|---|---|---|---|
| Postgres | steady, 500/s offered | 7,500 | 499 | 170 ms | 520 ms | 892 ms | 305 bytes |
| Postgres | burst from a backlog | 15,000 | 6,399 | 1,516 ms | 2,339 ms | 2,394 ms | 305 bytes |
| Databricks volume sink (local folder) | steady, 500/s offered | 7,500 | 503 | 196 ms | 461 ms | 844 ms | 305 bytes |
| Databricks volume sink (local folder) | burst from a backlog | 15,000 | 3,871 | 2,478 ms | 2,816 ms | 2,859 ms | 305 bytes |
<!-- benchmark:end -->

- **Steady** latency is what a user would see. **Burst** latency is mostly time spent waiting in the
  backlog, so read burst rows for throughput only.
- The Databricks row measures our sink writing to a local folder. The real figure will include the
  upload to the volume.
- Snowflake, Databricks and Fabric have not been measured against the real services.

## Local fallback mode, no broker

These older figures come from the write-ahead-log broker and SQLite in one process. **No Kafka broker was
involved**, so do not quote them as Kafka performance, and do not compare them with the table above: the
load was different as well. Details: [`CHAOS_LOG.md`](../CHAOS_LOG.md).

| Measure | Local fallback |
|---|---|
| Throughput, producer and consumer together | 1,266.2 events/s |
| p99 latency in that run | 1,959.3 ms |
| Throughput from a backlog | 3,117.9 events/s |
| Duplicates after one hard kill | 0 |

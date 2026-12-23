# Runbook

Each alert links to one section here. Commands run from the repository root. Set these once:

```bash
export PIPELINE_BOOTSTRAP_SERVERS=127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094
export PIPELINE_PG_DSN="postgresql://pipeline:pipeline_password@127.0.0.1:5432/events_dw"
```

On Windows use `.venv/Scripts/python.exe` where this page says `python`.

**Safe by design:** restarting any sink at any time is safe. It resumes from what the destination
really holds (Snowflake, Databricks files) or repeats a few events that are then deduplicated
(Postgres, Zerobus, Fabric). When in doubt, restart it.

## Replay the dead-letter queue

1. See what is there and why:
   ```bash
   python src/cli/dlq_replay.py inspect --mode kafka
   ```
2. Fix the producer first if the errors are new. Otherwise the queue fills again.
3. Dry run. Nothing is written:
   ```bash
   python src/cli/dlq_replay.py replay --mode kafka --dry-run
   ```
   `repaired_and_replayed` is what would be sent. `unrecoverable` needs step 5.
4. Run it again without `--dry-run`. Running it twice is safe: the second run skips what the first
   one sent. Add `--registry-url http://127.0.0.1:8081` if the events are Avro.
5. For unrecoverable events, write a file `patch.json` that maps the `dlq_id` from step 1 to the full
   corrected event, then add `--patch-file patch.json`. Keep the original `event_id`.
6. Check: `inspect` shows `REPLAYED`, and the backlog on the dashboard returns to 0.

Only the core (Postgres) consumer writes to the DLQ. Cloud sinks skip the same events and receive the
repaired version from the topic like any other event.

## Prove that nothing is missing

```bash
python src/cli/pipeline_cli.py reconcile --mode kafka --table orders_events
```

This reads the topic and prints a query. Run it in Snowflake or Databricks; for Fabric add
`--dialect kql --table OrdersRaw`. **No rows means the destination matches the topic.** Each row
returned is a partition that is wrong. Stop producing first, or new events will show as a difference.
On at-least-once tables (Zerobus, Fabric) `stored_rows` can be higher than `n`; that is expected as
long as `distinct_offsets` equals `n`.

## Alerts

### Sink stalled

The sink is running and has a backlog, but nothing moves.

1. Read its log. It prints every failed write with the reason.
2. Check the destination: is it up, is the warehouse suspended, did a credential expire?
3. If the log shows nothing, restart the sink.

### Sink down

The process exited. Read the end of its log, then:

| Message | Meaning | Action |
|---|---|---|
| `Schema Registry unreachable` | It refuses to start without the registry | Restore the registry, start the sink |
| `Snowflake rejected N row(s)` | Rows do not fit the table and were **not stored** | See [rejected rows](#snowflake-rejected-rows) |
| `Kafka consumer error` | Not a passing broker problem | Check the brokers with `docker compose ps` |
| Database error | Postgres was down longer than the retries last | Restore it, start the consumer |

### Sink falling behind

One partition is not catching up. If all partitions are behind, the sink is too slow: start another
instance with the same `--group-id` (up to one per partition) or raise `--batch-size`. If only one is
behind, look for a key that gets most of the traffic.

### Destination errors

Writes fail but are being retried, so nothing is lost yet. Cloud sinks retry forever with a growing
delay of up to 30 seconds. Fix the destination and the sink recovers on its own.

### Dead letter spike

More than 1% of events are poison. A producer probably shipped a bad change. Use `inspect` to find the
common error, fix the producer, then [replay the queue](#replay-the-dead-letter-queue).
If **every** event is `DESERIALIZATION_ERROR`, the consumer was started without `--registry-url`.

### Pipeline freshness stale

Nothing was stored for two minutes. If the backlog is 0, the producer is silent: check it. If there is
a backlog, treat it as [sink stalled](#sink-stalled).

### High end to end p99 latency

Look at the backlog panel. With a backlog, latency is waiting time: see
[sink falling behind](#sink-falling-behind). Without one, the database itself is slow.

### Events expired

The sink was off, or behind, for longer than the topic keeps events (7 days), so this destination is
missing data. The log names the partitions and offsets. The topic cannot give them back.

1. Copy the missing rows from another destination, using `_kafka_partition` and `_kafka_offset`
   (`partition_id` and `kafka_offset` in Postgres).
2. Restart the sink to clear the alert. Raise the topic's `retention.ms` if this can happen again.

### Row conservation broken

The consumer read events that it did not store, deduplicate, quarantine or dead-letter. This is a bug.
Do not delete the topic. Save the log, then [prove what is missing](#prove-that-nothing-is-missing).
To store it again, stop the consumer, move it back and start it:

```bash
python src/cli/pipeline_cli.py seek --mode kafka --offset 0
```

## Snowflake rejected rows

Snowflake moves its offset past a row it rejects, so a restart will **not** bring the row back.

1. Find the reason: `SHOW CHANNELS IN TABLE orders_events;` or the sink's log.
2. Fix the table (usually a column that is too narrow or missing).
3. [Reload the destination](#reload-a-destination-from-the-topic).

## Reload a destination from the topic

A sink resumes from the offset its destination holds. If there is none, it uses its Kafka group offset.
So emptying a table is not enough: the old group offset would make the sink skip everything before it.

1. Check that the topic still holds everything you need (retention is 7 days).
2. Stop the sink.
3. Empty the destination **and** its stored offset: for Snowflake, truncate the table and call
   `client.drop_channel("orders.events.v1_p0")` in the SDK for each partition (there is no SQL for it).
   For the Databricks volume, delete the topic's folder.
4. Move the group back, then start the sink:
   ```bash
   python src/cli/pipeline_cli.py seek --mode kafka --group-id orders-sink-snowflake --offset 0
   ```

## Lose or replace a broker

Topics have 3 replicas and need 2 to accept a write, so one broker can be down with no loss. Do not stop
a second one until `docker compose ps` shows the first as healthy and its replicas are in sync:

```bash
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --describe --under-replicated-partitions
```

No output means all replicas are in sync.

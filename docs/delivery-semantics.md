# Delivery semantics

No protocol delivers a message exactly once. This pipeline delivers **at least once** and makes the
write ignore repeats, which leaves one row per event.

| Destination | Where the resume point lives | Raw table | Read this |
|---|---|---|---|
| Postgres | Kafka group offset, committed after the database transaction | One row per event (`MERGE` on `event_id`) | `processed_events` |
| Snowflake, Named Channels | In Snowflake, committed together with the rows | One row per Kafka offset | `ORDERS_EVENTS_UNIQUE` |
| Databricks, files in a volume | In the file names | One row per Kafka offset | `orders_events_unique` |
| Databricks, Zerobus | Kafka group offset | Repeats possible | `orders_events_unique` |
| Fabric Eventstream | Kafka group offset | Repeats possible | `OrdersUnique` |

## Why the unique view exists even where offsets are exact

"One row per offset" and "one row per event" are different promises. If a producer sends the same event
twice, Kafka stores two offsets, and an exact copy of the topic has two rows. The `event_id`, set once
by the producer and reused on every retry, is what tells them apart. When versions differ, the newest
`event_ts` wins, the same rule as in Postgres.

## Why the offset is stored in the destination

With two stores, a crash between the two commits leaves them disagreeing. Snowflake commits the rows and
the offset token together, and a file's name is its offset range, so in both cases there is one commit
and nothing to disagree. The Kafka group offset is still committed, but only as a progress marker.

## After a failed write

A timeout does not say whether the write happened. Before sending anything again, the runner asks the
destination for its last offset and continues from there. Resending blindly is how duplicates are made.
`tests/test_sinks.py` covers this, including a batch that landed only in part.

## Poison and late events

- The core consumer owns the DLQ. Cloud sinks apply the same validation, skip the same events and count
  them as `skipped`. A repaired event returns through the topic and reaches every sink.
- A poison event of more than about 700 KB does not fit in the DLQ, because its envelope is larger than
  the event. The envelope then holds the first 1 KB and the offset of the original.
- Late events are quarantined in Postgres. Cloud tables keep them, because they are a copy of the topic.
- The late topic is at-least-once: after a crash an event can appear in it twice. `event_id` is the same.
- A timestamp more than 5 minutes ahead is poison. Every sink compares it with the record's own Kafka
  timestamp, so a replay next week gives the same answer. If that timestamp is unusable (missing, before
  the year 2000 or in the future), the clock is used instead.
- When two versions of an event have the same `event_ts`, the one with the lowest partition and offset
  wins. Fabric is the exception: its `arg_max` may keep either.

## Known limits

- **Volume sink, zombie process.** Files have no fencing. If a process is frozen for longer than its
  session timeout, loses its partition and then wakes up, it can upload a file that overlaps another.
  The unique view hides the repeats. Snowflake is protected: re-opening a channel cuts off the old one.
- **Snowflake deletes idle channels after 30 days**, with their offsets. A sink that was off for longer
  falls back to its Kafka group offset.
- **A topic that is deleted and created again** restarts at offset 0. Sinks that store their own offset
  take the new events for old ones and skip them. Use a new name instead.
- **`sink --drain` stops at the end the topic had when it started.** Later events wait for the next run.
- **Retention is 7 days.** A sink that is down for longer loses what was deleted. Kafka reports no error
  for this, so the pipeline compares offsets itself, logs `DATA LOSS` and raises `EventsExpired`.

## Proof

`python src/cli/pipeline_cli.py reconcile` reads the topic and prints a query for the destination. It is
stricter than comparing `MAX - MIN + 1` with the row count, which cannot see rows missing at the start or
end of a partition and reports every dead-lettered event as a gap.

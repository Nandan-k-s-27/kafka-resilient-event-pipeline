# Checking the lag stopped the consumer

**Found:** 23 December 2026, during the first chaos drills on a real three-broker cluster.
**Impact:** none in production. On a live cluster, `status` and `freshness_check.py` could stall the
consumer they were meant to watch.

## What happened

Drills 4 and 5 timed out. The consumers were running, the brokers were healthy, and nothing moved.

## Cause

`get_lag()` created its Kafka client with `subscribe()`. Subscribing joins the consumer group, so Kafka
gave the monitor some of the partitions. The monitor never read them, and the real consumer could not.

A second fault made this harder to see: transient broker errors were tested with
`KafkaError.retriable()`, which returns `False` for ordinary errors such as `NOT_COORDINATOR`. A routine
coordinator change therefore crashed the consumer.

## Why tests missed it

They all ran against the local file-based broker, which has no groups, coordinators or rebalances.

## What changed

- Lag is read by a client that never subscribes (`KafkaKRaftBroker._get_observer`).
- Transient errors are an explicit list, and reads and commits retry through them.
- Drills 1, 4 and 5 run on a real cluster for every pull request.

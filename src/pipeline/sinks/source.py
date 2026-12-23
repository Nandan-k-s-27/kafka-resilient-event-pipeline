"""Where a sink reads from: a Kafka consumer group, or the local WAL broker."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol

from pipeline.broker import BrokerMessage, KafkaKRaftBroker, LocalPartitionedBroker
from pipeline.broker import is_transient_kafka_error, kafka_client_config

# Given a partition, return the offset to start from, or None to use the group's own offset
StartOffset = Callable[[int], int | None]


class Source(Protocol):
    def poll(self, max_messages: int, timeout_s: float) -> list[BrokerMessage]: ...
    def seek(self, partition: int, offset: int) -> None: ...
    def commit(self, partition: int, next_offset: int) -> None: ...
    def lag(self) -> dict[int, int]: ...
    def close(self) -> None: ...


class KafkaSource:
    """Consumer-group member that starts each assigned partition where the sink says to."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        start_offset: StartOffset,
        instance_id: str | None = None,
    ) -> None:
        from confluent_kafka import Consumer

        self.topic = topic
        self._start_offset = start_offset
        config: dict[str, Any] = {
            **kafka_client_config(bootstrap_servers),
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 15000,
        }
        if instance_id:
            # Static membership: a restarted process gets its partitions back at once instead
            # of waiting for the dead member's session to time out
            config["group.instance.id"] = instance_id
        self._consumer = Consumer(config)
        self._consumer.subscribe([topic], on_assign=self._on_assign)

    def _on_assign(self, consumer: Any, partitions: list[Any]) -> None:
        for tp in partitions:
            start = self._start_offset(tp.partition)
            if start is not None:
                tp.offset = start
        consumer.assign(partitions)

    def poll(self, max_messages: int, timeout_s: float) -> list[BrokerMessage]:
        out: list[BrokerMessage] = []
        for m in self._consumer.consume(num_messages=max_messages, timeout=timeout_s):
            err = m.error()
            if err is None:
                out.append(KafkaKRaftBroker._to_message(m))
            elif not is_transient_kafka_error(err):
                raise RuntimeError(f"Kafka consumer error on {self.topic}: {err}")
        return out

    def seek(self, partition: int, offset: int) -> None:
        from confluent_kafka import TopicPartition

        self._consumer.seek(TopicPartition(self.topic, partition, offset))

    def commit(self, partition: int, next_offset: int) -> None:
        from confluent_kafka import TopicPartition

        self._consumer.commit(
            offsets=[TopicPartition(self.topic, partition, next_offset)], asynchronous=False
        )

    def lag(self) -> dict[int, int]:
        out: dict[int, int] = {}
        assigned = self._consumer.assignment()
        committed = {tp.partition: tp.offset for tp in self._consumer.committed(assigned, timeout=5)}
        for tp in assigned:
            low, high = self._consumer.get_watermark_offsets(tp, timeout=5)
            out[tp.partition] = max(0, high - max(low, committed[tp.partition]))
        return out

    def close(self) -> None:
        self._consumer.close()


class LocalSource:
    """The same contract over the WAL broker, for tests and Docker-free runs."""

    def __init__(
        self, broker: LocalPartitionedBroker, topic: str, group_id: str, start_offset: StartOffset
    ) -> None:
        self._broker = broker
        self._topic = topic
        self._group = group_id
        broker.ensure_topic(topic)
        for partition in range(broker.num_partitions):
            start = start_offset(partition)
            if start is not None:
                self.seek(partition, start)

    def poll(self, max_messages: int, timeout_s: float) -> list[BrokerMessage]:
        return self._broker.poll_batch(self._topic, self._group, max_messages, min(timeout_s, 0.05))

    def seek(self, partition: int, offset: int) -> None:
        self._broker.seek_offsets(self._topic, self._group, {partition: offset})

    def commit(self, partition: int, next_offset: int) -> None:
        self._broker.commit_offsets(self._topic, self._group, {partition: next_offset})

    def lag(self) -> dict[int, int]:
        return self._broker.get_lag(self._topic, self._group)

    def close(self) -> None:
        return None

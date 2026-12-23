"""Drill 2: kill the broker that leads partition 0 while producing. Acknowledged writes survive."""

from __future__ import annotations

import threading
import time

from chaos.common import BOOTSTRAP, Run, docker, save, wait_until
from pipeline.broker import KafkaKRaftBroker, kafka_client_config
from pipeline.producer import replay_events


class AckRecorder(KafkaKRaftBroker):
    """The normal producer, plus a note of when each write was acknowledged."""

    def __init__(self) -> None:
        super().__init__(BOOTSTRAP)
        self.ack_times: list[float] = []

    def _on_delivery(self, err: object, msg: object) -> None:
        super()._on_delivery(err, msg)
        if err is None:
            self.ack_times.append(time.monotonic())


def main(rate_eps: int = 300, seconds: int = 35) -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient(kafka_client_config(BOOTSTRAP))
    with Run("2_lose_broker") as run:
        run.add("postgres")
        run.add("databricks")
        producer = AckRecorder()
        failure: list[BaseException] = []

        def produce() -> None:
            try:
                replay_events(producer, run.topic, rate_eps * seconds, rate_eps=rate_eps)
            except BaseException as exc:
                failure.append(exc)

        def in_sync() -> bool:
            partitions = admin.list_topics(run.topic, timeout=5).topics[run.topic].partitions
            return all(len(p.isrs) == 3 for p in partitions.values())

        thread = threading.Thread(target=produce)
        thread.start()
        time.sleep(8)
        leader = admin.list_topics(run.topic, timeout=5).topics[run.topic].partitions[0].leader
        victim = f"kafka-{leader}"
        docker("kill", "-s", "KILL", victim)
        killed = time.monotonic()
        try:
            detected = wait_until(
                lambda: leader not in admin.list_topics(timeout=5).brokers, 60, "cluster noticed"
            )
            time.sleep(8)
        finally:
            docker("start", victim)
        thread.join()
        rejoined = wait_until(in_sync, 90, "all replicas back in sync")
        run.wait_drained("postgres", "databricks")

        acks = producer.ack_times
        after_kill = [t for t in acks if t >= killed]
        stall = max((b - a for a, b in zip([killed, *after_kill], after_kill, strict=False)), default=None)
        in_topic = len(run.broker.read_all_messages(run.topic))
        checks = {name: run.check(name) for name in ("postgres", "databricks")}
        producer.close()
        save(
            run, run.started_at,
            not failure and len(acks) == in_topic == rate_eps * seconds
            and all(c["ok"] for c in checks.values()),
            detected_after_s=round(detected, 2),
            recovered_after_s=round(stall, 2) if stall is not None else None,
            rows_expected=len(acks), rows_found=in_topic,
            killed_broker=victim, min_insync_replicas=2,
            longest_producer_stall_s=round(stall, 2) if stall is not None else None,
            producer_errors=[repr(e) for e in failure],
            replicas_in_sync_again_after_load_s=round(rejoined, 2), sinks=checks,
        )


if __name__ == "__main__":
    main()

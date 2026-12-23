"""Load order events into Delta: from the landing volume, or straight from Kafka.

Both paths append one row per Kafka offset to `orders_events`. The checkpoint and the Delta
transaction log together make each file or offset range count once, even if the job is killed.
`orders_events_unique` then removes events that the producer itself sent twice.
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

EVENT = """
    event_id STRING, event_type STRING, order_id STRING, customer_id STRING, amount_cents BIGINT,
    currency STRING, event_ts STRING, produced_at STRING, schema_version INT,
    payment_method STRING, region STRING
"""
LINEAGE = "_kafka_partition INT, _kafka_offset BIGINT, _ingested_at STRING"
COLUMNS = [
    "event_id", "event_type", "order_id", "customer_id", "amount_cents", "currency", "event_ts",
    "produced_at", "schema_version", "payment_method", "region", "_kafka_partition",
    "_kafka_offset", "_ingested_at",
]


def from_volume(spark: SparkSession, volume: str, topic: str) -> DataFrame:
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "avro")
        # The folder is named partition=N; the column _kafka_partition already says so
        .option("cloudFiles.partitionColumns", "")
        .schema(f"{EVENT}, {LINEAGE}")
        .load(f"{volume}/{topic}")
    )


def from_kafka(spark: SparkSession, bootstrap: str, topic: str) -> DataFrame:
    """The classic path, for a workspace that can reach the broker. JSON events only."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        # Stop instead of silently skipping offsets that retention already deleted
        .option("failOnDataLoss", "true")
        .load()
    )
    return parse(raw)


def parse(raw: DataFrame) -> DataFrame:
    """Kafka records to event rows, without the ones that belong to the DLQ."""
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), EVENT).alias("e"),
            F.col("partition").alias("_kafka_partition"),
            F.col("offset").alias("_kafka_offset"),
            F.current_timestamp().alias("_ingested_at"),
            F.col("timestamp").alias("_kafka_ts"),
        )
        .select("e.*", "_kafka_partition", "_kafka_offset", "_ingested_at", "_kafka_ts")
        .where(is_valid())
        # Same clock-skew guard as pipeline.sinks.base.to_row
        .where(F.expr("CAST(event_ts AS TIMESTAMP) <= _kafka_ts + INTERVAL 5 MINUTES"))
        .drop("_kafka_ts")
        .withColumn("schema_version", F.coalesce("schema_version", F.lit(1)))
        .withColumn("region", F.coalesce("region", F.lit("ap-south-1")))
    )


def is_valid() -> F.Column:
    """The main rules of pipeline.models.OrderEvent. Other events belong to the DLQ."""
    present = F.lit(True)
    for column in ("event_id", "order_id", "customer_id"):
        present = present & (F.length(F.trim(column)) >= 4)
    return F.coalesce(
        present
        & F.col("event_type").isin(
            "order.created", "order.paid", "order.fulfilled", "order.refunded", "order.cancelled"
        )
        & (F.col("amount_cents") >= 0)
        & F.col("currency").rlike("^[A-Z]{3}$")
        & F.expr("try_cast(event_ts AS TIMESTAMP)").isNotNull()
        & F.expr("try_cast(produced_at AS TIMESTAMP)").isNotNull(),
        F.lit(False),
    )


def with_types(events: DataFrame) -> DataFrame:
    for column in ("event_ts", "produced_at", "_ingested_at"):
        events = events.withColumn(column, F.col(column).cast("timestamp"))
    return events.select(COLUMNS)


def create_objects(spark: SparkSession, schema: str) -> None:
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {schema}.orders_events (
            event_id STRING NOT NULL, event_type STRING NOT NULL, order_id STRING NOT NULL,
            customer_id STRING NOT NULL, amount_cents BIGINT NOT NULL, currency STRING NOT NULL,
            event_ts TIMESTAMP NOT NULL, produced_at TIMESTAMP NOT NULL, schema_version INT NOT NULL,
            payment_method STRING, region STRING NOT NULL,
            _kafka_partition INT NOT NULL, _kafka_offset BIGINT NOT NULL, _ingested_at TIMESTAMP NOT NULL
        ) CLUSTER BY (event_ts)""")
    spark.sql(f"""
        CREATE OR REPLACE VIEW {schema}.orders_events_unique AS
        SELECT * FROM {schema}.orders_events
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY event_id ORDER BY event_ts DESC, _kafka_partition, _kafka_offset
        ) = 1""")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--schema", required=True, help="catalog.schema")
    parser.add_argument("--volume", required=True, help="/Volumes/... (also holds the checkpoint)")
    parser.add_argument("--topic", default="orders.events.v1")
    parser.add_argument("--kafka-bootstrap", help="Read Kafka directly instead of the volume")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    create_objects(spark, args.schema)
    if args.kafka_bootstrap:
        events, source = from_kafka(spark, args.kafka_bootstrap, args.topic), "kafka"
    else:
        # Auto Loader fails on a missing folder, and right after a deployment no sink has run yet
        os.makedirs(f"{args.volume}/{args.topic}", exist_ok=True)
        events, source = from_volume(spark, args.volume, args.topic), "volume"
    query = (
        with_types(events)
        .writeStream.option("checkpointLocation", f"{args.volume}/_checkpoints/{source}/{args.topic}")
        .trigger(availableNow=True)
        .toTable(f"{args.schema}.orders_events")
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()

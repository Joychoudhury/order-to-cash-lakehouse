"""Bronze: land every Kafka record unchanged in an append-only Delta table.

Bronze is the replay point for everything downstream. It never parses or drops data,
so a bug in silver can always be fixed by reprocessing from here.

    python -m pipelines.bronze_ingest              # runs continuously (micro-batches every 30s)
    python -m pipelines.bronze_ingest --once       # processes what's available, then stops

Exactly-once into Delta comes from the checkpoint (Kafka offsets) + Delta's
transactional commits. Delete the checkpoint and you get duplicates: try it once.
"""

from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from pipelines.common import KAFKA_BOOTSTRAP, checkpoint_path, get_spark, lake_path

TOPIC_PATTERN = r"shop\.public\..*|psp\.events"


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--once", action="store_true", help="availableNow trigger: drain and stop")
    args = p.parse_args()

    spark = get_spark("bronze_ingest", with_kafka=True)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", 50_000)
        .load()
    )

    bronze = raw.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("key").cast("string").alias("record_key"),
        F.col("value").cast("string").alias("payload"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingested_at"),
        F.to_date(F.col("timestamp")).alias("kafka_date"),
    )

    writer = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path("bronze_ingest"))
        .partitionBy("topic", "kafka_date")
    )
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime="30 seconds")
    query = writer.start(lake_path("bronze", "raw_events"))
    query.awaitTermination()


if __name__ == "__main__":
    main()

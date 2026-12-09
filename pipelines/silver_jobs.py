"""Silver jobs: read bronze incrementally, apply transforms, MERGE into Delta tables.

    python -m pipelines.silver_jobs --once

Pattern: Delta streaming read of bronze + foreachBatch + MERGE. That gives you
incremental processing, exactly-once (checkpoint) and idempotent upserts (MERGE on key),
which together make reruns and backfills safe.

The current-state MERGE for the order tables is wired up for you as the reference.
The PSP and SCD2 jobs are TODOs: build them the same way.
"""

from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from pipelines.common import checkpoint_path, get_spark, lake_path
from pipelines.silver_transforms import latest_per_key, parse_cdc

TS = T.TimestampType()
MONEY = T.DecimalType(12, 2)

# table -> (primary key, row schema)
CURRENT_STATE_TABLES: dict[str, tuple[list[str], T.StructType]] = {
    "orders": (
        ["order_id"],
        T.StructType(
            [
                T.StructField("order_id", T.LongType()),
                T.StructField("customer_id", T.LongType()),
                T.StructField("status", T.StringType()),
                T.StructField("currency", T.StringType()),
                T.StructField("total_amount", MONEY),
                T.StructField("created_at", TS),
                T.StructField("updated_at", TS),
            ]
        ),
    ),
    "order_items": (
        ["order_id", "line_no"],
        T.StructType(
            [
                T.StructField("order_id", T.LongType()),
                T.StructField("line_no", T.IntegerType()),
                T.StructField("product_id", T.LongType()),
                T.StructField("quantity", T.IntegerType()),
                T.StructField("unit_price", MONEY),
            ]
        ),
    ),
    "payments": (
        ["payment_id"],
        T.StructType(
            [
                T.StructField("payment_id", T.StringType()),
                T.StructField("order_id", T.LongType()),
                T.StructField("psp_reference", T.StringType()),
                T.StructField("amount", MONEY),
                T.StructField("status", T.StringType()),
                T.StructField("created_at", TS),
                T.StructField("updated_at", TS),
            ]
        ),
    ),
    "refunds": (
        ["refund_id"],
        T.StructType(
            [
                T.StructField("refund_id", T.StringType()),
                T.StructField("order_id", T.LongType()),
                T.StructField("payment_id", T.StringType()),
                T.StructField("amount", MONEY),
                T.StructField("reason", T.StringType()),
                T.StructField("created_at", TS),
            ]
        ),
    ),
}


def upsert_current_state(spark: SparkSession, batch: DataFrame, table: str) -> None:
    keys, schema = CURRENT_STATE_TABLES[table]
    latest = latest_per_key(parse_cdc(batch, table, schema), keys)
    path = lake_path("silver", table)

    if not DeltaTable.isDeltaTable(spark, path):
        latest.where("NOT _is_deleted").write.format("delta").save(path)
        return

    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(latest.alias("s"), on)
        .whenMatchedDelete(condition="s._is_deleted")
        # Only apply a change if it's newer than what we have: makes replays harmless.
        .whenMatchedUpdateAll(condition="NOT s._is_deleted AND s._lsn >= t._lsn")
        .whenNotMatchedInsertAll(condition="NOT s._is_deleted")
        .execute()
    )


def run_current_state(spark: SparkSession, once: bool) -> None:
    bronze = spark.readStream.format("delta").load(lake_path("bronze", "raw_events"))

    def process(batch: DataFrame, _batch_id: int) -> None:
        batch.persist()
        for table in CURRENT_STATE_TABLES:
            upsert_current_state(spark, batch, table)
        batch.unpersist()

    writer = (
        bronze.where("topic LIKE 'shop.public.%'")
        .writeStream.foreachBatch(process)
        .option("checkpointLocation", checkpoint_path("silver_current_state"))
    )
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="1 minute")
    writer.start().awaitTermination()


# TODO(week 3): run_psp_events  -> silver/psp_events (+ silver/psp_events_quarantine)
#   bronze.where("topic = 'psp.events'") -> dedupe_psp_events -> split_valid -> MERGE on event_id
#   (MERGE on event_id, not append: a duplicate arriving in a LATER batch must not double revenue).
#
# TODO(week 4): run_dimensions -> silver/dim_customer, silver/dim_product (SCD Type 2)
#   parse_cdc -> latest_per_key -> scd2_changes -> MERGE


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--once", action="store_true")
    args = p.parse_args()
    spark = get_spark("silver_jobs")
    run_current_state(spark, args.once)


if __name__ == "__main__":
    main()

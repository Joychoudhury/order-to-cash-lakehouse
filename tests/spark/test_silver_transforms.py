"""Acceptance tests for pipelines/silver_transforms.py.

Remove a `skip` when you start the matching function. Add more edge cases of your own:
interviewers love "what tests did you write?".
"""

import json

import pytest
from chispa import assert_df_equality
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipelines.silver_transforms import latest_per_key, parse_cdc, scd2_changes, split_valid

ORDER_SCHEMA = T.StructType(
    [
        T.StructField("order_id", T.LongType()),
        T.StructField("status", T.StringType()),
        T.StructField("total_amount", T.DecimalType(12, 2)),
    ]
)


def bronze_row(op, before, after, lsn, offset):
    payload = {
        "before": before,
        "after": after,
        "op": op,
        "ts_ms": lsn,
        "source": {"lsn": lsn, "txId": 1, "ts_ms": lsn, "table": "orders"},
    }
    return ("shop.public.orders", 0, offset, json.dumps(payload))


@pytest.fixture
def bronze(spark):
    rows = [
        bronze_row("c", None, {"order_id": 1, "status": "pending", "total_amount": "10.00"}, 100, 0),
        bronze_row("u", {"order_id": 1}, {"order_id": 1, "status": "paid", "total_amount": "10.00"}, 200, 1),
        bronze_row("c", None, {"order_id": 2, "status": "pending", "total_amount": "5.50"}, 150, 2),
        bronze_row("d", {"order_id": 2, "status": "pending", "total_amount": "5.50"}, None, 300, 3),
    ]
    return spark.createDataFrame(rows, "topic string, partition int, offset long, payload string")


def test_parse_cdc_types_and_deletes(bronze):
    out = parse_cdc(bronze, "orders", ORDER_SCHEMA)
    deleted = out.where("_is_deleted").collect()
    assert len(deleted) == 1 and deleted[0]["order_id"] == 2
    assert dict(out.dtypes)["total_amount"] == "decimal(12,2)"


@pytest.mark.skip(reason="week 2: implement latest_per_key")
def test_latest_per_key_keeps_newest_lsn(bronze):
    out = latest_per_key(parse_cdc(bronze, "orders", ORDER_SCHEMA), ["order_id"])
    got = {r["order_id"]: (r["status"], r["_is_deleted"]) for r in out.collect()}
    assert got == {1: ("paid", False), 2: ("pending", True)}


@pytest.mark.skip(reason="week 2: implement latest_per_key")
def test_latest_per_key_is_order_independent(bronze):
    cdc = parse_cdc(bronze, "orders", ORDER_SCHEMA)
    a = latest_per_key(cdc, ["order_id"]).orderBy("order_id")
    b = latest_per_key(cdc.orderBy(F.rand(seed=1)), ["order_id"]).orderBy("order_id")
    assert_df_equality(a, b)


@pytest.mark.skip(reason="week 3: implement split_valid")
def test_split_valid_collects_all_failed_rules(spark):
    df = spark.createDataFrame([(1, 100), (2, None), (3, -5)], "id int, amount int")
    valid, bad = split_valid(
        df,
        {
            "amount_present": F.col("amount").isNotNull(),
            "amount_non_negative": F.col("amount") >= 0,
        },
    )
    assert [r.id for r in valid.collect()] == [1]
    failed = {r.id: sorted(r._failed_rules) for r in bad.collect()}
    assert failed == {2: ["amount_non_negative", "amount_present"], 3: ["amount_non_negative"]}


@pytest.mark.skip(reason="week 4: implement scd2_changes")
def test_scd2_is_idempotent(spark):
    current = (
        spark.createDataFrame(
            [(1, "Kolkata", "2026-01-01 00:00:00", None, True)],
            "customer_id long, city string, valid_from string, valid_to string, is_current boolean",
        )
        .withColumn("valid_from", F.to_timestamp("valid_from"))
        .withColumn("valid_to", F.to_timestamp("valid_to"))
    )
    incoming = spark.createDataFrame(
        [(1, "Kolkata", "2026-02-01 00:00:00", False)],
        "customer_id long, city string, _source_ts string, _is_deleted boolean",
    ).withColumn("_source_ts", F.to_timestamp("_source_ts"))
    # Same attributes as current version -> nothing to merge.
    assert scd2_changes(current, incoming, "customer_id", ["city"]).count() == 0

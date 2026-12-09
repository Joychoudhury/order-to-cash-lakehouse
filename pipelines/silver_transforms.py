"""Silver transforms: pure DataFrame -> DataFrame functions, unit-tested in tests/spark/.

THIS IS THE CORE OF THE PROJECT AND YOU WRITE IT. Each function has a spec and
acceptance criteria. Remove the matching `pytest.mark.skip` in tests/spark/ when you
start a function, make the test pass, then add your own edge-case tests.

Keep these functions free of I/O (no reading/writing tables). The jobs in
silver_jobs.py do the I/O and call these. That split is what makes them testable.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Debezium envelope (JsonConverter, schemas disabled). `before`/`after` are rows as JSON.
DEBEZIUM_ENVELOPE = T.StructType(
    [
        T.StructField("before", T.StringType()),  # parsed per table later
        T.StructField("after", T.StringType()),
        T.StructField("op", T.StringType()),  # c=create, u=update, d=delete, r=snapshot read
        T.StructField("ts_ms", T.LongType()),
        T.StructField(
            "source",
            T.StructType(
                [
                    T.StructField("lsn", T.LongType()),
                    T.StructField("txId", T.LongType()),
                    T.StructField("ts_ms", T.LongType()),
                    T.StructField("table", T.StringType()),
                ]
            ),
        ),
    ]
)


def parse_cdc(bronze: DataFrame, table: str, row_schema: T.StructType) -> DataFrame:
    """Provided for you: parse Debezium records of one table into typed columns.

    Output: the table's columns (from `after`, or from `before` for deletes) plus
    _op, _lsn, _source_ts (timestamp), _is_deleted, and the bronze lineage columns.
    """
    # Re-parse `before`/`after` as JSON objects -> strings so they can be typed per table.
    envelope = T.StructType(
        [
            T.StructField("before", T.MapType(T.StringType(), T.StringType())),
            T.StructField("after", T.MapType(T.StringType(), T.StringType())),
            T.StructField("op", T.StringType()),
            T.StructField("source", DEBEZIUM_ENVELOPE["source"].dataType),
        ]
    )
    parsed = (
        bronze.where(F.col("topic") == f"shop.public.{table}")
        .withColumn("_env", F.from_json("payload", envelope))
        .withColumn("_row", F.coalesce(F.col("_env.after"), F.col("_env.before")))
    )
    typed_cols = [F.col("_row").getItem(f.name).cast(f.dataType).alias(f.name) for f in row_schema.fields]
    return parsed.select(
        *typed_cols,
        F.col("_env.op").alias("_op"),
        F.col("_env.source.lsn").alias("_lsn"),
        (F.col("_env.source.ts_ms") / 1000).cast("timestamp").alias("_source_ts"),
        (F.col("_env.op") == "d").alias("_is_deleted"),
        F.col("topic").alias("_topic"),
        F.col("partition").alias("_partition"),
        F.col("offset").alias("_offset"),
    )


def latest_per_key(cdc: DataFrame, key_cols: list[str]) -> DataFrame:
    """TODO(week 2): keep only the newest change per primary key.

    Spec:
      - "Newest" = highest _lsn; break ties with highest (_partition, _offset).
      - Output has exactly one row per key, including rows whose latest change is a delete.
    Acceptance: tests/spark/test_silver_transforms.py::test_latest_per_key_*
    Hint: Window.partitionBy(*key_cols).orderBy(... desc) + row_number().
    """
    raise NotImplementedError


def dedupe_psp_events(events: DataFrame) -> DataFrame:
    """TODO(week 3): normalise v1 + v2 PSP payloads and drop duplicate deliveries.

    Input: bronze rows from topic 'psp.events' (payload = JSON string).
    Spec:
      - Parse both schema versions into one shape:
        event_id, event_type, psp_reference, order_id, amount_minor (long), currency,
        fee_minor (nullable), occurred_at (timestamp), schema_version.
      - v2 keeps money in amount.value_minor / amount.currency (see contracts/).
      - Keep one row per event_id (the first delivery by kafka offset).
      - Rows that fail the contract (e.g. no amount) are NOT returned here: see split_valid.
    Streaming version: withWatermark("occurred_at", "2 hours") + dropDuplicatesWithinWatermark(["event_id"]).
    Be ready to explain in an interview what happens to an event that is 3 hours late.
    """
    raise NotImplementedError


def split_valid(df: DataFrame, rules: dict[str, F.Column]) -> tuple[DataFrame, DataFrame]:
    """TODO(week 3): split rows into (valid, quarantine).

    Spec:
      - `rules` maps a rule name to a boolean Column that must be true for valid rows.
      - Quarantine rows keep every original column plus `_failed_rules` (array<string>)
        and `_quarantined_at` (timestamp).
      - A row failing several rules lists all of them.
      - Null results from a rule count as a failure.
    """
    raise NotImplementedError


def scd2_changes(current_dim: DataFrame, incoming: DataFrame, key: str, tracked: list[str]) -> DataFrame:
    """TODO(week 4): compute the rows to MERGE into an SCD Type 2 dimension.

    current_dim columns: key, *tracked, valid_from, valid_to, is_current
    incoming columns:    key, *tracked, _source_ts, _is_deleted (already latest_per_key'd)

    Spec:
      - New key -> insert a current version (valid_from=_source_ts, valid_to=null).
      - Tracked attribute changed -> close the old version (valid_to=_source_ts,
        is_current=false) AND insert a new current version.
      - No tracked change -> nothing.
      - Deleted -> close the current version, insert nothing.
      - Replaying the same batch twice must change nothing (idempotency).
    Hint: the classic "union of updates-to-close and rows-to-insert with a null merge key"
    pattern; the Delta MERGE itself lives in silver_jobs.py.
    """
    raise NotImplementedError

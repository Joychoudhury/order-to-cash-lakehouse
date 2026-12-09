"""Shared Spark/Delta setup and lake paths."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# Spark workers must use the same Python as the driver (the venv), not the system python3.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

SPARK_VERSION = "3.5.3"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"

LAKE_ROOT = Path(os.environ.get("LAKE_ROOT", "data/lake")).resolve()
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")


def lake_path(layer: str, table: str) -> str:
    return str(LAKE_ROOT / layer / table)


def checkpoint_path(job: str) -> str:
    return str(LAKE_ROOT / "_checkpoints" / job)


def get_spark(app_name: str, with_kafka: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")  # local machine, not a cluster
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")  # schema changes are explicit
    )
    extra = [KAFKA_PACKAGE] if with_kafka else []
    return configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()

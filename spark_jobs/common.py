"""Shared SparkSession factory and explicit data quality assertions."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_spark_session(
    app_name: str,
    warehouse_dir: str | None = None,
    enable_iceberg: bool = False,
) -> SparkSession:
    """Create a local or cluster SparkSession configured for idempotent partition overwrites."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if warehouse_dir:
        builder = builder.config("spark.sql.warehouse.dir", warehouse_dir)
    if enable_iceberg:
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lakehouse.type", "hadoop")
        )
    return builder.getOrCreate()


def assert_target_lengths(df: DataFrame, max_lengths: Mapping[str, int]) -> None:
    """Fail loudly if any string column exceeds its target relational column length."""
    violations: list[str] = []
    for col_name, max_len in max_lengths.items():
        overflow_count = df.filter(
            F.col(col_name).isNotNull() & (F.length(F.col(col_name).cast("string")) > max_len)
        ).count()
        if overflow_count > 0:
            violations.append(f"{col_name}: {overflow_count} row(s) exceed length {max_len}")
    if violations:
        raise ValueError("Target column length check failed: " + "; ".join(violations))


def assert_no_duplicate_keys(df: DataFrame, key_cols: Sequence[str]) -> None:
    """Fail loudly if duplicate keys exist in the output DataFrame."""
    dup_count = df.groupBy(*key_cols).count().filter(F.col("count") > 1).count()
    if dup_count > 0:
        keys = ", ".join(key_cols)
        raise ValueError(f"Duplicate key check failed on ({keys}): {dup_count} key(s)")

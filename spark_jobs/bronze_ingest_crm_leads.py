"""Bronze layer ingestion: raw nested JSON CRM lead events partitioned by execution_date."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def run_bronze_ingest(
    spark: SparkSession,
    input_path: str,
    bronze_path: str,
    execution_date: str,
) -> int:
    """Read raw NDJSON events and write an idempotent Bronze partition for execution_date."""
    df_raw = spark.read.json(input_path)
    df_bronze = df_raw.withColumn("execution_date", F.lit(execution_date)).withColumn(
        "ingested_at", F.current_timestamp()
    )
    row_count = df_bronze.count()
    (
        df_bronze.write.mode("overwrite")
        .partitionBy("execution_date")
        .parquet(bronze_path)
    )
    return row_count

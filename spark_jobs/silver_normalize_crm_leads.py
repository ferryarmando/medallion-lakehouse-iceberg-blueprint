"""Silver layer normalization: flatten nested structs, standardize codes, deduplicate, and check DQ."""

from __future__ import annotations

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common import assert_no_duplicate_keys, assert_target_lengths

SILVER_MAX_LENGTHS = {
    "lead_uuid": 40,
    "event_type": 30,
    "customer_segment": 20,
    "province_code": 10,
    "channel_code": 25,
    "branch_code": 15,
    "product_code": 25,
    "lead_status": 20,
    "lost_reason_code": 35,
}


def run_silver_normalize(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    execution_date: str,
) -> int:
    """Flatten, normalize, deduplicate to latest event_ts per lead_uuid, and write Silver."""
    df_bronze = spark.read.parquet(bronze_path).filter(F.col("execution_date") == execution_date)

    df_flat = df_bronze.select(
        F.col("lead_uuid").cast("string").alias("lead_uuid"),
        F.to_timestamp(F.col("event_ts")).alias("event_ts"),
        F.upper(F.trim(F.col("event_type"))).alias("event_type"),
        F.upper(F.trim(F.col("customer.segment"))).alias("customer_segment"),
        F.trim(F.col("customer.province_code")).alias("province_code"),
        F.upper(F.trim(F.col("application.channel_code"))).alias("channel_code"),
        F.upper(F.trim(F.col("application.branch_code"))).alias("branch_code"),
        F.upper(F.trim(F.col("application.product_code"))).alias("product_code"),
        F.col("application.asset_amount").cast("decimal(18,2)").alias("asset_amount"),
        F.upper(F.trim(F.col("outcome.lead_status"))).alias("lead_status"),
        F.upper(F.trim(F.col("outcome.lost_reason_code"))).alias("lost_reason_code"),
        F.col("execution_date").cast("string").alias("execution_date"),
    )

    dedup_window = Window.partitionBy("lead_uuid").orderBy(F.col("event_ts").desc_nulls_last())
    df_out = (
        df_flat.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    assert_target_lengths(df_out, SILVER_MAX_LENGTHS)
    assert_no_duplicate_keys(df_out, ["lead_uuid"])

    row_count = df_out.count()
    (
        df_out.write.mode("overwrite")
        .partitionBy("execution_date")
        .parquet(silver_path)
    )
    return row_count

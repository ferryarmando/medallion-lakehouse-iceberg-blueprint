"""Gold layer Kimball star schema builder: conformed dimensions and CRM lead facts."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _build_dim(df: DataFrame, natural_col: str, key_col: str, label_col: str) -> DataFrame:
    return (
        df.select(F.col(natural_col).alias(label_col))
        .filter(F.col(label_col).isNotNull())
        .distinct()
        .withColumn(key_col, F.sha2(F.col(label_col), 256).substr(1, 16))
        .select(key_col, label_col)
    )


def run_gold_build(
    spark: SparkSession,
    silver_path: str,
    gold_base_path: str,
    execution_date: str,
) -> dict[str, int]:
    """Build conformed dimensions and partitioned fact tables from Silver CRM leads."""
    df_silver = spark.read.parquet(silver_path).filter(F.col("execution_date") == execution_date)
    gold_dir = Path(gold_base_path)

    dims = {
        "dim_channel": _build_dim(df_silver, "channel_code", "channel_sk", "channel_code"),
        "dim_branch": _build_dim(df_silver, "branch_code", "branch_sk", "branch_code"),
        "dim_product": _build_dim(df_silver, "product_code", "product_sk", "product_code"),
        "dim_lead_status": _build_dim(df_silver, "lead_status", "lead_status_sk", "lead_status"),
        "dim_lost_reason": _build_dim(
            df_silver, "lost_reason_code", "lost_reason_sk", "lost_reason_code"
        ),
        "dim_date": (
            df_silver.select(F.col("execution_date").alias("date_id"))
            .distinct()
            .withColumn("year_num", F.year(F.to_date("date_id")))
            .withColumn("month_num", F.month(F.to_date("date_id")))
            .withColumn("day_num", F.dayofmonth(F.to_date("date_id")))
        ),
    }

    counts: dict[str, int] = {}
    for name, dim_df in dims.items():
        dim_df.write.mode("overwrite").parquet(str(gold_dir / name))
        counts[name] = dim_df.count()

    df_fact_leads = df_silver.select(
        F.col("lead_uuid"),
        F.sha2(F.col("channel_code"), 256).substr(1, 16).alias("channel_sk"),
        F.sha2(F.col("branch_code"), 256).substr(1, 16).alias("branch_sk"),
        F.sha2(F.col("product_code"), 256).substr(1, 16).alias("product_sk"),
        F.sha2(F.col("lead_status"), 256).substr(1, 16).alias("lead_status_sk"),
        F.col("customer_segment"),
        F.col("province_code"),
        F.col("asset_amount"),
        F.col("event_ts"),
        F.col("execution_date"),
    )
    (
        df_fact_leads.write.mode("overwrite")
        .partitionBy("execution_date")
        .parquet(str(gold_dir / "fact_crm_leads"))
    )
    counts["fact_crm_leads"] = df_fact_leads.count()

    df_fact_lost = df_silver.filter(F.col("lead_status") == "LOST").select(
        F.col("lead_uuid"),
        F.sha2(F.col("channel_code"), 256).substr(1, 16).alias("channel_sk"),
        F.sha2(F.col("branch_code"), 256).substr(1, 16).alias("branch_sk"),
        F.sha2(F.col("product_code"), 256).substr(1, 16).alias("product_sk"),
        F.sha2(F.col("lost_reason_code"), 256).substr(1, 16).alias("lost_reason_sk"),
        F.col("lost_reason_code"),
        F.col("asset_amount"),
        F.col("event_ts"),
        F.col("execution_date"),
    )
    (
        df_fact_lost.write.mode("overwrite")
        .partitionBy("execution_date")
        .parquet(str(gold_dir / "fact_crm_lost_leads"))
    )
    counts["fact_crm_lost_leads"] = df_fact_lost.count()

    return counts

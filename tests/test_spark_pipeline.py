import json
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from data.generator import generate_crm_events, write_ndjson
from spark_jobs.bronze_ingest_crm_leads import run_bronze_ingest
from spark_jobs.common import build_spark_session
from spark_jobs.gold_build_star_schema import run_gold_build
from spark_jobs.silver_normalize_crm_leads import run_silver_normalize


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    warehouse = str(tmp_path_factory.mktemp("spark_warehouse"))
    session = build_spark_session("test_medallion_lakehouse", warehouse_dir=warehouse)
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_medallion_pipeline_is_idempotent_and_preserves_partitions(spark, tmp_path):
    raw_dir = tmp_path / "raw"
    bronze_dir = str(tmp_path / "bronze")
    silver_dir = str(tmp_path / "silver")
    gold_dir = str(tmp_path / "gold")

    events_day1 = generate_crm_events("2026-10-15", count=25, seed=7)
    input_day1 = str(write_ndjson(events_day1, raw_dir / "2026-10-15.ndjson"))

    bronze_1 = run_bronze_ingest(spark, input_day1, bronze_dir, "2026-10-15")
    silver_1 = run_silver_normalize(spark, bronze_dir, silver_dir, "2026-10-15")
    gold_1 = run_gold_build(spark, silver_dir, gold_dir, "2026-10-15")

    assert bronze_1 == 25
    assert silver_1 == 24
    assert gold_1["fact_crm_leads"] == 24
    assert gold_1["fact_crm_lost_leads"] >= 1

    # Re-run the exact same execution_date to prove idempotency.
    bronze_rerun = run_bronze_ingest(spark, input_day1, bronze_dir, "2026-10-15")
    silver_rerun = run_silver_normalize(spark, bronze_dir, silver_dir, "2026-10-15")
    gold_rerun = run_gold_build(spark, silver_dir, gold_dir, "2026-10-15")

    assert bronze_rerun == bronze_1
    assert silver_rerun == silver_1
    assert gold_rerun["fact_crm_leads"] == gold_1["fact_crm_leads"]

    df_silver_total = spark.read.parquet(silver_dir)
    assert df_silver_total.count() == 24
    assert df_silver_total.select("lead_uuid").distinct().count() == 24

    # Run a second execution_date and verify day 1 partition remains intact.
    events_day2 = generate_crm_events("2026-10-16", count=15, seed=7)
    input_day2 = str(write_ndjson(events_day2, raw_dir / "2026-10-16.ndjson"))
    run_bronze_ingest(spark, input_day2, bronze_dir, "2026-10-16")
    silver_2 = run_silver_normalize(spark, bronze_dir, silver_dir, "2026-10-16")
    assert silver_2 == 14

    df_all_silver = spark.read.parquet(silver_dir)
    assert df_all_silver.filter(F.col("execution_date") == "2026-10-15").count() == 24
    assert df_all_silver.filter(F.col("execution_date") == "2026-10-16").count() == 14


def test_silver_fails_loudly_on_target_length_overflow(spark, tmp_path):
    events = generate_crm_events("2026-10-20", count=5, seed=99)
    events[0]["application"]["branch_code"] = "BRANCH_CODE_EXCEEDING_15_CHARS"

    bad_input = Path(tmp_path) / "bad.ndjson"
    bad_input.write_text("\n".join(json.dumps(e) for e in events) + "\n", encoding="utf-8")

    bronze_dir = str(tmp_path / "bronze_bad")
    silver_dir = str(tmp_path / "silver_bad")
    run_bronze_ingest(spark, str(bad_input), bronze_dir, "2026-10-20")

    with pytest.raises(ValueError, match="branch_code"):
        run_silver_normalize(spark, bronze_dir, silver_dir, "2026-10-20")

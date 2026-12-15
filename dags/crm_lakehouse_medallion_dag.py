"""Airflow DAG for daily idempotent Medallion Lakehouse execution (Bronze -> Silver -> Gold)."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


def notify_failure(context: dict) -> None:
    """Alert channel hook for fail-loudly observability."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "crm_lakehouse_medallion_daily")
    task_id = getattr(ti, "task_id", "unknown_task")
    ds = context.get("ds", "unknown_ds")
    print(f"ALERT: DAG={dag_id} task={task_id} failed for execution_date={ds}")


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="crm_lakehouse_medallion_daily",
    description="Idempotent Bronze/Silver/Gold PySpark and Iceberg pipeline for CRM leads.",
    default_args=default_args,
    schedule="0 2 * * *",
    start_date=datetime(2026, 10, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "pyspark", "iceberg", "crm"],
) as dag:
    bronze_ingest = BashOperator(
        task_id="bronze_ingest",
        bash_command=(
            "spark-submit /opt/lakehouse/spark_jobs/bronze_ingest_crm_leads.py "
            "--execution-date {{ ds }}"
        ),
    )

    silver_normalize = BashOperator(
        task_id="silver_normalize",
        bash_command=(
            "spark-submit /opt/lakehouse/spark_jobs/silver_normalize_crm_leads.py "
            "--execution-date {{ ds }}"
        ),
    )

    gold_star_schema = BashOperator(
        task_id="gold_star_schema",
        bash_command=(
            "spark-submit /opt/lakehouse/spark_jobs/gold_build_star_schema.py "
            "--execution-date {{ ds }}"
        ),
    )

    publish_dq_summary = BashOperator(
        task_id="publish_dq_summary",
        bash_command="echo 'DQ checks and Gold star schema completed for {{ ds }}'",
    )

    bronze_ingest >> silver_normalize >> gold_star_schema >> publish_dq_summary

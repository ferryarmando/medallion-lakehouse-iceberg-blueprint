import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_airflow_dag_syntax_and_idempotency_settings():
    dag_text = (ROOT / "dags" / "crm_lakehouse_medallion_dag.py").read_text(encoding="utf-8")
    tree = ast.parse(dag_text)
    assert tree is not None
    assert "catchup=False" in dag_text
    assert "{{ ds }}" in dag_text
    assert "on_failure_callback" in dag_text


def test_sql_blueprints_contain_expected_lakehouse_constructs():
    iceberg_sql = (ROOT / "sql" / "iceberg_ddl.sql").read_text(encoding="utf-8")
    assert "USING iceberg" in iceberg_sql
    assert "MERGE INTO" in iceberg_sql
    assert "expire_snapshots" in iceberg_sql

    ch_sql = (ROOT / "sql" / "clickhouse_serving.sql").read_text(encoding="utf-8")
    assert "ReplacingMergeTree" in ch_sql

    trino_sql = (ROOT / "sql" / "trino_federated_queries.sql").read_text(encoding="utf-8")
    assert "iceberg.gold.fact_crm_leads" in trino_sql
    assert "clickhouse.analytics.fact_crm_leads" in trino_sql

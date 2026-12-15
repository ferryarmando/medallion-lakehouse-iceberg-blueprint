# medallion-lakehouse-iceberg-blueprint

Reference Medallion Lakehouse implementation (Bronze, Silver, Gold) with PySpark, Apache Iceberg DDL, Apache Airflow DAG orchestration, ClickHouse serving tables, and Trino federated reconciliation on synthetic CRM lead events.

> **Ringkasan singkat (ID):** Repositori blueprint arsitektur Medallion Lakehouse (Bronze/Silver/Gold) menggunakan data sintetis CRM leads. Menunjukkan pola ingestion idempoten berbasis `execution_date`, deduplikasi PySpark, validasi kualitas data, pemodelan Kimball Star Schema, serta integrasi SQL Apache Iceberg, ClickHouse, Trino, dan Airflow DAG.

## Architecture

```text
Synthetic NDJSON CRM Events
   |
   v  [Bronze]  spark_jobs/bronze_ingest_crm_leads.py   (Partitioned by execution_date)
   |
   v  [Silver]  spark_jobs/silver_normalize_crm_leads.py (Flatten, trim, dedup, DQ checks)
   |
   v  [Gold]    spark_jobs/gold_build_star_schema.py     (6 conformed dims + 2 fact tables)
   |
   +--> [Iceberg DDL]      sql/iceberg_ddl.sql           (Iceberg v2, MERGE INTO, snapshots)
   +--> [ClickHouse Mart]  sql/clickhouse_serving.sql    (ReplacingMergeTree BI rollups)
   +--> [Trino Recon]      sql/trino_federated_queries.sql
```

## Portfolio Case Study Alignment

- **Dimensional Lakehouse Pipeline for CRM Leads:** Flattens nested JSON payloads into conformed dimensions (`dim_channel`, `dim_branch`, `dim_product`, `dim_lead_status`, `dim_lost_reason`, `dim_date`) and two fact tables (`fact_crm_leads`, `fact_crm_lost_leads`).
- **Medallion Lakehouse on Apache Iceberg:** Defines Iceberg v2 Bronze/Silver/Gold schemas, `MERGE INTO` upserts, snapshot expiration maintenance, ClickHouse Gold serving, and Trino cross-engine row/amount reconciliation.
- **Pipeline Orchestration Migration (Cron to Airflow):** Parameterizes daily tasks with `{{ ds }}`, `catchup=False`, `max_active_runs=1`, retries, and `on_failure_callback`.

## Repository Structure

```text
├── dags/
│   └── crm_lakehouse_medallion_dag.py
├── data/
│   └── generator.py
├── docker/
│   └── docker-compose.yml
├── scripts/
│   └── security_check.py
├── spark_jobs/
│   ├── common.py
│   ├── bronze_ingest_crm_leads.py
│   ├── silver_normalize_crm_leads.py
│   └── gold_build_star_schema.py
├── sql/
│   ├── iceberg_ddl.sql
│   ├── clickhouse_serving.sql
│   └── trino_federated_queries.sql
└── tests/
    ├── test_generator.py
    ├── test_spark_pipeline.py
    └── test_sql_and_dag.py
```

## Quickstart

### 1. Run PySpark pipeline and idempotency tests

Requires Python 3.10+ and Java 17 (configured automatically in GitHub Actions CI):

```bash
pip install -e ".[spark,dev]"
ruff check .
python scripts/security_check.py
pytest -v
```

### 2. Local Docker reference stack

```bash
docker compose -f docker/docker-compose.yml up -d
```

## Design Notes

- **Idempotency via dynamic partition overwrite:** Re-running `bronze_ingest`, `silver_normalize`, or `gold_build` for the same `execution_date` replaces only that partition without duplicating rows or overwriting earlier dates.
- **Fail-loudly DQ assertions:** `assert_target_lengths` and `assert_no_duplicate_keys` stop the job before bad records reach Gold tables.
- **Synthetic data only:** All events are generated deterministically by `data/generator.py` with zero production data, credentials, or internal hosts.

## License

MIT License. See [LICENSE](LICENSE).

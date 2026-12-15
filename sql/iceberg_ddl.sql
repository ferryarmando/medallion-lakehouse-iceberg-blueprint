-- Apache Iceberg v2 DDL and idempotent maintenance queries

CREATE TABLE IF NOT EXISTS lakehouse.bronze.crm_leads_raw (
    lead_uuid        STRING,
    event_ts         STRING,
    event_type       STRING,
    customer         STRUCT<segment: STRING, province_code: STRING>,
    application      STRUCT<channel_code: STRING, branch_code: STRING, product_code: STRING, asset_amount: DOUBLE>,
    outcome          STRUCT<lead_status: STRING, lost_reason_code: STRING>,
    execution_date   STRING,
    ingested_at      TIMESTAMP
)
USING iceberg
PARTITIONED BY (execution_date)
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd'
);

CREATE TABLE IF NOT EXISTS lakehouse.silver.crm_leads_clean (
    lead_uuid        STRING,
    event_ts         TIMESTAMP,
    event_type       STRING,
    customer_segment STRING,
    province_code    STRING,
    channel_code     STRING,
    branch_code      STRING,
    product_code     STRING,
    asset_amount     DECIMAL(18, 2),
    lead_status      STRING,
    lost_reason_code STRING,
    execution_date   STRING
)
USING iceberg
PARTITIONED BY (execution_date)
TBLPROPERTIES (
    'format-version' = '2',
    'write.merge.mode' = 'merge-on-read'
);

CREATE TABLE IF NOT EXISTS lakehouse.gold.fact_crm_leads (
    lead_uuid        STRING,
    channel_sk       STRING,
    branch_sk        STRING,
    product_sk       STRING,
    lead_status_sk   STRING,
    customer_segment STRING,
    province_code    STRING,
    asset_amount     DECIMAL(18, 2),
    event_ts         TIMESTAMP,
    execution_date   STRING
)
USING iceberg
PARTITIONED BY (execution_date)
TBLPROPERTIES ('format-version' = '2');

CREATE TABLE IF NOT EXISTS lakehouse.gold.fact_crm_lost_leads (
    lead_uuid        STRING,
    channel_sk       STRING,
    branch_sk        STRING,
    product_sk       STRING,
    lost_reason_sk   STRING,
    lost_reason_code STRING,
    asset_amount     DECIMAL(18, 2),
    event_ts         TIMESTAMP,
    execution_date   STRING
)
USING iceberg
PARTITIONED BY (execution_date)
TBLPROPERTIES ('format-version' = '2');

-- Idempotent Silver upsert from staged batch
MERGE INTO lakehouse.silver.crm_leads_clean AS target
USING lakehouse.silver.crm_leads_stage AS src
ON target.lead_uuid = src.lead_uuid AND target.execution_date = src.execution_date
WHEN MATCHED AND src.event_ts >= target.event_ts THEN
    UPDATE SET *
WHEN NOT MATCHED THEN
    INSERT *;

-- Snapshot retention maintenance (keep 7 days)
CALL lakehouse.system.expire_snapshots(
    table => 'lakehouse.silver.crm_leads_clean',
    older_than => TIMESTAMP '2026-10-08 00:00:00',
    retain_last => 5
);

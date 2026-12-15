-- ClickHouse Gold serving layer for low-latency BI dashboards

CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.fact_crm_leads (
    lead_uuid        String,
    channel_code     LowCardinality(String),
    branch_code      LowCardinality(String),
    product_code     LowCardinality(String),
    lead_status      LowCardinality(String),
    lost_reason_code Nullable(String),
    asset_amount     Decimal(18, 2),
    event_ts         DateTime,
    execution_date   Date
)
ENGINE = ReplacingMergeTree(event_ts)
PARTITION BY toYYYYMM(execution_date)
ORDER BY (execution_date, branch_code, channel_code, lead_uuid);

-- BI rollup: conversion and lost-lead rate by channel and branch
SELECT
    execution_date,
    branch_code,
    channel_code,
    count() AS total_leads,
    countIf(lead_status = 'CONVERTED') AS converted_leads,
    countIf(lead_status = 'LOST') AS lost_leads,
    round(converted_leads / nullIf(total_leads, 0), 4) AS conversion_rate,
    sum(asset_amount) AS total_asset_amount
FROM analytics.fact_crm_leads FINAL
GROUP BY execution_date, branch_code, channel_code
ORDER BY execution_date DESC, total_leads DESC;

-- Top lost lead cancellation reasons
SELECT
    lost_reason_code,
    count() AS lost_count,
    sum(asset_amount) AS lost_asset_amount
FROM analytics.fact_crm_leads FINAL
WHERE lead_status = 'LOST' AND lost_reason_code IS NOT NULL
GROUP BY lost_reason_code
ORDER BY lost_count DESC;

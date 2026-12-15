-- Trino federated reconciliation between Iceberg Gold and ClickHouse serving layer

SELECT
    COALESCE(ice.execution_date, ch.execution_date) AS execution_date,
    ice.iceberg_rows,
    ch.clickhouse_rows,
    (ice.iceberg_rows - ch.clickhouse_rows) AS row_diff,
    ice.iceberg_amount,
    ch.clickhouse_amount,
    (ice.iceberg_amount - ch.clickhouse_amount) AS amount_diff
FROM (
    SELECT
        execution_date,
        COUNT(*) AS iceberg_rows,
        COALESCE(SUM(asset_amount), 0) AS iceberg_amount
    FROM iceberg.gold.fact_crm_leads
    GROUP BY execution_date
) AS ice
FULL OUTER JOIN (
    SELECT
        CAST(execution_date AS VARCHAR) AS execution_date,
        COUNT(*) AS clickhouse_rows,
        COALESCE(SUM(asset_amount), 0) AS clickhouse_amount
    FROM clickhouse.analytics.fact_crm_leads
    GROUP BY CAST(execution_date AS VARCHAR)
) AS ch
    ON ice.execution_date = ch.execution_date
ORDER BY execution_date DESC;

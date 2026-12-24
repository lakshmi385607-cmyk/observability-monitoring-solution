-- Metrics model: hourly warehouse health.
CREATE SCHEMA IF NOT EXISTS observability;

CREATE OR REPLACE VIEW observability.fct_pipeline_metrics AS
SELECT
    date_trunc('hour', end_time)                          AS metric_hour,
    warehouse_name,
    count(*)                                              AS runs,
    count_if(execution_status <> 'SUCCESS')               AS failed_runs,
    failed_runs / nullif(runs, 0)                         AS failure_rate,
    approx_percentile(total_elapsed_time, 0.95) / 1000    AS p95_duration_s,
    sum(bytes_scanned)                                    AS bytes_scanned,
    sum(queued_overload_time) / 1000                      AS queued_s
FROM snowflake.account_usage.query_history
WHERE warehouse_name IS NOT NULL
GROUP BY 1, 2;

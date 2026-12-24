-- Logs model: one row per failed query.
CREATE OR REPLACE VIEW observability.fct_pipeline_logs AS
SELECT
    end_time        AS logged_at,
    'ERROR'         AS severity,
    query_id        AS run_id,
    warehouse_name,
    user_name,
    error_code,
    error_message   AS message
FROM snowflake.account_usage.query_history
WHERE error_code IS NOT NULL;

-- Traces model: a session is a trace and each query in it is a span.
CREATE OR REPLACE VIEW observability.fct_pipeline_traces AS
SELECT
    session_id                                                        AS trace_id,
    query_id                                                          AS span_id,
    row_number() OVER (PARTITION BY session_id ORDER BY start_time)   AS span_order,
    query_type                                                        AS span_name,
    warehouse_name,
    start_time,
    end_time,
    compilation_time / 1000                                           AS compile_s,
    execution_time / 1000                                             AS execute_s,
    execution_status                                                  AS status
FROM snowflake.account_usage.query_history;

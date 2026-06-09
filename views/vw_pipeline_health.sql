CREATE OR REPLACE VIEW workspace.ifood_case.vw_pipeline_health
AS

SELECT
    execution_time,
    stage,
    records_read,
    records_written,
    status,
    execution_time_seconds
FROM workspace.ifood_case.pipeline_metrics;

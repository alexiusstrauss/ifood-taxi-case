CREATE OR REPLACE VIEW workspace.ifood_case.vw_data_quality_summary
AS

SELECT

    execution_time,
    rule_name,
    failed_records,
    ROUND(
        success_rate,
        2
    ) AS success_rate
FROM workspace.ifood_case.data_quality_metrics;
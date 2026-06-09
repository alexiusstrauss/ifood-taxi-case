CREATE OR REPLACE VIEW workspace.ifood_case.vw_monthly_revenue
AS

SELECT
    pickup_month,
    COUNT(*) AS total_trips,
    ROUND(
        SUM(total_amount),
        2
    ) AS total_revenue,
    ROUND(
        AVG(total_amount),
        2
    ) AS avg_ticket
FROM workspace.ifood_case.gold_fact_taxi_trip
GROUP BY pickup_month;

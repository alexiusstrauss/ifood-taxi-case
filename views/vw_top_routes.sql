CREATE OR REPLACE VIEW workspace.ifood_case.vw_top_routes
AS

SELECT
    PULocationID,
    DOLocationID,
    COUNT(*) AS total_trips,
    ROUND(
        AVG(total_amount),
        2
    ) AS avg_ticket,
    ROUND(
        SUM(total_amount),
        2
    ) AS total_revenue
FROM workspace.ifood_case.gold_fact_taxi_trip
GROUP BY
    PULocationID,
    DOLocationID;

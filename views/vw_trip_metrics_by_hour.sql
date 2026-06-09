CREATE OR REPLACE VIEW workspace.ifood_case.vw_trip_metrics_by_hour
AS

SELECT
    pickup_hour,
    COUNT(*) AS total_trips,
    ROUND(
        AVG(trip_duration_minutes),
        2
    ) AS avg_trip_duration,
    ROUND(
        AVG(total_amount),
        2
    ) AS avg_ticket
FROM workspace.ifood_case.gold_fact_taxi_trip
GROUP BY pickup_hour;

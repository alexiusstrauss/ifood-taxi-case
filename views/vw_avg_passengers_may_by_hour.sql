CREATE OR REPLACE VIEW workspace.ifood_case.vw_avg_passengers_may_by_hour
AS

SELECT
    pickup_hour,

    ROUND(
        AVG(passenger_count),
        2
    ) AS avg_passengers

FROM workspace.ifood_case.gold_fact_taxi_trip

WHERE pickup_month = 5

GROUP BY pickup_hour

ORDER BY pickup_hour;
# Databricks notebook source
# ============================================================
# Configuration
# ============================================================

CATALOG = "workspace"
SCHEMA = "ifood_case"

GOLD_TABLE = (
    f"{CATALOG}.{SCHEMA}.gold_fact_taxi_trip"
)

PIPELINE_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.pipeline_metrics"
)

DATA_QUALITY_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.data_quality_metrics"
)


# COMMAND ----------

# ============================================================
# Environment Validation
# ============================================================

spark.sql(f"""
SHOW TABLES IN {SCHEMA}
""").show(truncate=False)

# COMMAND ----------

# ============================================================
# Create View: Monthly Revenue
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW
{CATALOG}.{SCHEMA}.vw_monthly_revenue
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
FROM {GOLD_TABLE}
GROUP BY pickup_month
""")


# COMMAND ----------

# ============================================================
# Validate Monthly Revenue
# ============================================================

spark.sql(f"""
SELECT *
FROM {CATALOG}.{SCHEMA}.vw_monthly_revenue
ORDER BY pickup_month
""").show(truncate=False)


# COMMAND ----------

# ============================================================
# Investigate Unexpected Months
# ============================================================

spark.sql(f"""
SELECT

    pickup_month,

    MIN(tpep_pickup_datetime) AS min_pickup,

    MAX(tpep_pickup_datetime) AS max_pickup,

    COUNT(*) AS total_records

FROM {GOLD_TABLE}

GROUP BY pickup_month

ORDER BY pickup_month
""").show(truncate=False)

# COMMAND ----------

# ============================================================
# Create View: Trip Metrics By Hour
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW
{CATALOG}.{SCHEMA}.vw_trip_metrics_by_hour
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
FROM {GOLD_TABLE}
GROUP BY pickup_hour
""")

# COMMAND ----------

# ============================================================
# Validate Trip Metrics By Hour
# ============================================================

spark.sql(f"""
SELECT *
FROM {CATALOG}.{SCHEMA}.vw_trip_metrics_by_hour
ORDER BY pickup_hour
""").show(truncate=False)

# COMMAND ----------

# ============================================================
# Create View: Payment Analysis
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW
{CATALOG}.{SCHEMA}.vw_payment_analysis
AS

SELECT
    payment_type,
    COUNT(*) AS total_trips,
    ROUND(
        AVG(total_amount),
        2
    ) AS avg_ticket,
    ROUND(
        SUM(total_amount),
        2
    ) AS total_revenue
FROM {GOLD_TABLE}
GROUP BY payment_type
""")


# COMMAND ----------

# ============================================================
# Validate Payment Analysis
# ============================================================

spark.sql(f"""
SELECT *
FROM {CATALOG}.{SCHEMA}.vw_payment_analysis
ORDER BY total_revenue DESC
""").show(truncate=False)


# COMMAND ----------

# ============================================================
# Create View: Top Routes
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW
{CATALOG}.{SCHEMA}.vw_top_routes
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
FROM {GOLD_TABLE}
GROUP BY
    PULocationID,
    DOLocationID
""")

# COMMAND ----------

# ============================================================
# Validate Top Routes
# ============================================================

spark.sql(f"""
SELECT *
FROM {CATALOG}.{SCHEMA}.vw_top_routes
ORDER BY total_trips DESC
LIMIT 20
""").show(truncate=False)


# COMMAND ----------

# ============================================================
# Create View: Pipeline Health
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW
{CATALOG}.{SCHEMA}.vw_pipeline_health
AS

SELECT
    execution_time,
    stage,
    records_read,
    records_written,
    status,
    execution_time_seconds

FROM {PIPELINE_METRICS_TABLE}
""")


# COMMAND ----------

# ============================================================
# Validate Pipeline Health
# ============================================================

spark.sql(f"""
SELECT *
FROM {CATALOG}.{SCHEMA}.vw_pipeline_health
ORDER BY execution_time DESC
""").show(truncate=False)


# COMMAND ----------

# ============================================================
# Data Quality Metrics Schema
# ============================================================

spark.table(
    DATA_QUALITY_METRICS_TABLE
).printSchema()

# COMMAND ----------

spark.table(
    DATA_QUALITY_METRICS_TABLE
).show(
    20,
    truncate=False
)

# COMMAND ----------

# ============================================================
# Create View: Data Quality Summary
# ============================================================

spark.sql(f"""
CREATE OR REPLACE VIEW
{CATALOG}.{SCHEMA}.vw_data_quality_summary
AS

SELECT
    execution_time,
    rule_name,
    failed_records,
    ROUND(
        success_rate,
        2
    ) AS success_rate
FROM {DATA_QUALITY_METRICS_TABLE}
""")

# COMMAND ----------

# ============================================================
# Validate Data Quality Summary
# ============================================================

spark.sql(f"""
SELECT *
FROM {CATALOG}.{SCHEMA}.vw_data_quality_summary
ORDER BY execution_time DESC
""").show(truncate=False)

# COMMAND ----------

# ============================================================
# Validate Analytics Layer
# ============================================================

spark.sql(f"""
SHOW TABLES IN {SCHEMA}
""").show(truncate=False)

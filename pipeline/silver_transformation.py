# Databricks notebook source
# ============================================================
# Imports
# ============================================================

from datetime import datetime

from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    col,
    current_timestamp,
    hour,
    month,
    dayofweek,
    to_date,
    round,
    unix_timestamp
)


# COMMAND ----------

# ============================================================
# Project Configuration
# ============================================================

CATALOG = "workspace"
SCHEMA = "ifood_case"

BRONZE_TABLE = (
    f"{CATALOG}.{SCHEMA}.bronze_yellow_taxi"
)

SILVER_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_yellow_taxi"
)

PIPELINE_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.pipeline_metrics"
)

DATA_QUALITY_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.data_quality_metrics"
)

PIPELINE_NAME = "yellow_taxi_silver"

PIPELINE_VERSION = "1.0.0"

EXECUTION_TIMESTAMP = datetime.now()

# COMMAND ----------

# ============================================================
# Data Quality Rules
# ============================================================

DATA_QUALITY_RULES = {
    "passenger_count_not_negative":
        "passenger_count >= 0",

    "total_amount_not_negative":
        "total_amount >= 0",

    "pickup_before_dropoff":
        "tpep_pickup_datetime <= tpep_dropoff_datetime"
}

# COMMAND ----------

# ============================================================
# Read Bronze Layer
# ============================================================

silver_df = spark.table(
    BRONZE_TABLE
)

print(
    f"Bronze records: {silver_df.count():,}"
)

# COMMAND ----------

# ============================================================
# Business Enrichment
# ============================================================

silver_df = (
    silver_df

    .withColumn(
        "trip_duration_minutes",
        round(
            (
                unix_timestamp(
                    col("tpep_dropoff_datetime")
                )
                -
                unix_timestamp(
                    col("tpep_pickup_datetime")
                )
            ) / 60,
            2
        )
    )

    .withColumn(
        "pickup_date",
        to_date(
            col("tpep_pickup_datetime")
        )
    )

    .withColumn(
        "pickup_hour",
        hour(
            col("tpep_pickup_datetime")
        )
    )

    .withColumn(
        "pickup_month",
        month(
            col("tpep_pickup_datetime")
        )
    )

    .withColumn(
        "pickup_weekday",
        dayofweek(
            col("tpep_pickup_datetime")
        )
    )

    .withColumn(
        "silver_load_timestamp",
        current_timestamp()
    )
)

# COMMAND ----------

# ============================================================
# Data Quality Filtering
# ============================================================

silver_df = (
    silver_df
    .filter(
        col("passenger_count") >= 0
    )
    .filter(
        col("total_amount") >= 0
    )
    .filter(
        col("tpep_pickup_datetime")
        <=
        col("tpep_dropoff_datetime")
    )
    .filter(
        col("trip_duration_minutes") > 0
    )
)

# COMMAND ----------

# ============================================================
# Validation
# ============================================================

bronze_records = spark.table(
    BRONZE_TABLE
).count()

silver_records = silver_df.count()

print(
    f"Bronze records: {bronze_records:,}"
)

print(
    f"Silver records: {silver_records:,}"
)

# COMMAND ----------

# ============================================================
# Quality Metrics
# ============================================================

removed_records = (
    bronze_records
    - silver_records
)

removed_percentage = (
    removed_records
    / bronze_records
) * 100

silver_metrics = {
    "bronze_records": bronze_records,
    "silver_records": silver_records,
    "removed_records": removed_records,
    "removed_percentage": removed_percentage
}

print(
    f"Removed Records: "
    f"{silver_metrics['removed_records']:,}"
)

print(
    f"Removal Percentage: "
    f"{silver_metrics['removed_percentage']:.2f}%"
)

# COMMAND ----------

# ============================================================
# Silver Profiling
# ============================================================

silver_df.select(
    "trip_duration_minutes"
).describe().show()

# COMMAND ----------

# ============================================================
# Persist Silver Layer
# ============================================================

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        SILVER_TABLE
    )
)

# COMMAND ----------

# ============================================================
# Validate Silver Layer
# ============================================================

spark.sql(f"""
SELECT COUNT(*)
FROM {SILVER_TABLE}
""").show()

# COMMAND ----------

from pyspark.sql import Row

# ============================================================
# Register Pipeline Metrics
# ============================================================

metrics_df = spark.createDataFrame([
    Row(
        execution_time=EXECUTION_TIMESTAMP,
        stage="silver",
        records_read=bronze_records,
        records_written=silver_records,
        status="SUCCESS",
        execution_time_seconds=0.0
    )
])

(
    metrics_df.write
    .mode("append")
    .saveAsTable(
        PIPELINE_METRICS_TABLE
    )
)

# COMMAND ----------

from pyspark.sql import Row

# ============================================================
# Register Data Quality Metrics
# ============================================================

dq_df = spark.createDataFrame([
    Row(
        execution_time=EXECUTION_TIMESTAMP,
        rule_name="silver_quality_rules",
        failed_records=removed_records,
        success_rate=(
            100 - removed_percentage
        )
    )
])

(
    dq_df.write
    .mode("append")
    .saveAsTable(
        DATA_QUALITY_METRICS_TABLE
    )
)

# COMMAND ----------

# ============================================================
# Validate Silver Layer
# ============================================================

spark.sql(f"""
SELECT COUNT(*) AS total_records
FROM {SILVER_TABLE}
""").show()

# COMMAND ----------

# ============================================================
# Validate Monitoring Tables
# ============================================================

spark.sql(f"""
SELECT *
FROM {PIPELINE_METRICS_TABLE}
ORDER BY execution_time DESC
""").show(truncate=False)

spark.sql(f"""
SELECT *
FROM {DATA_QUALITY_METRICS_TABLE}
ORDER BY execution_time DESC
""").show(truncate=False)

# COMMAND ----------

# ============================================================
# Validate Business Enrichment
# ============================================================

spark.sql(f"""
SELECT
    trip_duration_minutes,
    pickup_hour,
    pickup_month,
    pickup_weekday
FROM {SILVER_TABLE}
LIMIT 10
""").show(truncate=False)

# COMMAND ----------

# ============================================================
# Validate Distribution
# ============================================================

spark.sql(f"""
SELECT
    pickup_month,
    COUNT(*) AS total_trips
FROM {SILVER_TABLE}
GROUP BY pickup_month
ORDER BY pickup_month
""").show()

# COMMAND ----------

# ============================================================
# Data Quality Summary
# ============================================================

print(
    f"Bronze Records: "
    f"{bronze_records:,}"
)

print(
    f"Silver Records: "
    f"{silver_records:,}"
)

print(
    f"Removed Records: "
    f"{removed_records:,}"
)

print(
    f"Removal Percentage: "
    f"{removed_percentage:.2f}%"
)

# COMMAND ----------

# ============================================================
# Validate Tables
# ============================================================

spark.sql(f"""
SHOW TABLES IN {SCHEMA}
""").show(truncate=False)
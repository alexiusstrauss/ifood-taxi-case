# Databricks notebook source
# ============================================================
# Imports
# ============================================================

from datetime import datetime
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    current_timestamp,
    when,
    round
)


# COMMAND ----------

# ============================================================
# Project Configuration
# ============================================================

CATALOG = "workspace"
SCHEMA = "ifood_case"

SILVER_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_yellow_taxi"
)

GOLD_TABLE = (
    f"{CATALOG}.{SCHEMA}.gold_fact_taxi_trip"
)

PIPELINE_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.pipeline_metrics"
)

PIPELINE_NAME = "yellow_taxi_gold"
PIPELINE_VERSION = "1.0.0"
EXECUTION_TIMESTAMP = datetime.now()


# COMMAND ----------

# ============================================================
# Read Silver Layer
# ============================================================

gold_df = spark.table(
    SILVER_TABLE
)

silver_records = gold_df.count()
print(
    f"Silver records: {silver_records:,}"
)


# COMMAND ----------

# ============================================================
# Business KPI Enrichment
# ============================================================

gold_df = (

    gold_df
    .withColumn(
        "trip_revenue_per_mile",
        when(
            col("trip_distance") > 0,
            round(
                col("total_amount")
                /
                col("trip_distance"),
                2
            )
        )
    )

    .withColumn(
        "trip_revenue_per_passenger",
        when(
            col("passenger_count") > 0,
            round(
                col("total_amount")
                /
                col("passenger_count"),
                2
            )
        )
    )

    .withColumn(
        "trip_duration_bucket",
        when(
            col("trip_duration_minutes") < 10,
            "SHORT"
        )
        .when(
            col("trip_duration_minutes") < 30,
            "MEDIUM"
        )
        .otherwise(
            "LONG"
        )
    )

    .withColumn(
        "gold_load_timestamp",
        current_timestamp()
    )

)


# COMMAND ----------

# ============================================================
# KPI Validation
# ============================================================

gold_df.select(
    "trip_revenue_per_mile",
    "trip_revenue_per_passenger",
    "trip_duration_bucket"
).show(
    10,
    False
)


# COMMAND ----------

# ============================================================
# Gold KPI Profiling
# ============================================================

gold_df.select(
    "trip_revenue_per_mile",
    "trip_revenue_per_passenger"
).describe().show()

# COMMAND ----------

# ============================================================
# Trip Duration Distribution
# ============================================================

gold_df.groupBy(
    "trip_duration_bucket"
).count().orderBy(
    "trip_duration_bucket"
).show()

# COMMAND ----------

# ============================================================
# Persist Gold Layer
# ============================================================

(
    gold_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        GOLD_TABLE
    )
)

# COMMAND ----------

# ============================================================
# Validate Gold Layer
# ============================================================

spark.sql(f"""
SELECT COUNT(*)
FROM {GOLD_TABLE}
""").show()

# COMMAND ----------

# ============================================================
# Gold Metrics
# ============================================================

gold_records = spark.table(
    GOLD_TABLE
).count()

print(
    f"Gold Records: {gold_records:,}"
)

# COMMAND ----------

# ============================================================
# Register Pipeline Metrics
# ============================================================

from pyspark.sql import Row

metrics_df = spark.createDataFrame([
    Row(
        execution_time=EXECUTION_TIMESTAMP,
        stage="gold",
        records_read=silver_records,
        records_written=gold_records,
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

# ============================================================
# Validate Tables
# ============================================================

spark.sql(f"""
SHOW TABLES IN {SCHEMA}
""").show(truncate=False)
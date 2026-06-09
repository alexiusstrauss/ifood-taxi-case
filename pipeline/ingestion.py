# Databricks notebook source
from datetime import datetime
from functools import reduce

from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    col,
    current_date,
    current_timestamp,
    lit
)

# COMMAND ----------

# ============================================================
# Project Configuration
# ============================================================

CATALOG = "workspace"
SCHEMA = "ifood_case"
LANDING_VOLUME_PATH = (
    "/Volumes/workspace/ifood_case/landing_volume"
)

# ============================================================
# Medallion Tables
# ============================================================

LANDING_TABLE = (
    f"{CATALOG}.{SCHEMA}.landing_yellow_taxi"
)

BRONZE_TABLE = (
    f"{CATALOG}.{SCHEMA}.bronze_yellow_taxi"
)

SILVER_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_yellow_taxi"
)

GOLD_TABLE = (
    f"{CATALOG}.{SCHEMA}.gold_fact_taxi_trip"
)

# ============================================================
# Consumption Layer
# ============================================================

ANALYTICS_VIEW_NAME = (
    f"{CATALOG}.{SCHEMA}.analytics_vw_taxi_trip"
)

# ============================================================
# Monitoring
# ============================================================

PIPELINE_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.pipeline_metrics"
)

DATA_QUALITY_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.data_quality_metrics"
)

# ============================================================
# Business Requirements
# ============================================================

REQUIRED_COLUMNS = [
    "VendorID",
    "passenger_count",
    "total_amount",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime"
]

# ============================================================
# Data Quality Rules
# ============================================================

DATA_QUALITY_RULES = {
    "passenger_count_not_negative": "passenger_count >= 0",
    "total_amount_not_negative": "total_amount >= 0",
    "pickup_before_dropoff": (
        "tpep_pickup_datetime <= "
        "tpep_dropoff_datetime"
    )

}

# COMMAND ----------

# ============================================================
# Runtime Information
# ============================================================

PIPELINE_NAME = "yellow_taxi_ingestion"
PIPELINE_VERSION = "1.0.0"
EXECUTION_TIMESTAMP = datetime.now()

print(f"Pipeline: {PIPELINE_NAME}")
print(f"Version: {PIPELINE_VERSION}")
print(f"Execution Time: {EXECUTION_TIMESTAMP}")

# COMMAND ----------

# ============================================================
# Source Files
# Files available in the Landing Zone
# ============================================================

SOURCE_FILES = [
    "yellow_tripdata_2023-01.parquet",
    "yellow_tripdata_2023-02.parquet",
    "yellow_tripdata_2023-03.parquet",
    "yellow_tripdata_2023-04.parquet",
    "yellow_tripdata_2023-05.parquet"
]

print(
    f"Files configured for ingestion: {len(SOURCE_FILES)}"
)

for file in SOURCE_FILES:
    print(f" - {file}")

# COMMAND ----------

# ============================================================
# Schema Standardization
#
# Purpose:
# Handle schema drift identified across monthly files.
#
# Examples:
# - VendorID: long -> int
# - passenger_count: long -> double
# - Airport_fee -> airport_fee
# ============================================================

def standardize_schema(df: DataFrame) -> DataFrame:

    # --------------------------------------------------------
    # Column name standardization
    # --------------------------------------------------------

    if "Airport_fee" in df.columns:
        df = df.withColumnRenamed(
            "Airport_fee",
            "airport_fee"
        )

    # --------------------------------------------------------
    # Data type standardization
    # --------------------------------------------------------

    return (
        df
        .withColumn(
            "VendorID",
            col("VendorID").cast("int")
        )
        .withColumn(
            "passenger_count",
            col("passenger_count").cast("double")
        )
        .withColumn(
            "RatecodeID",
            col("RatecodeID").cast("double")
        )
        .withColumn(
            "PULocationID",
            col("PULocationID").cast("int")
        )
        .withColumn(
            "DOLocationID",
            col("DOLocationID").cast("int")
        )
        .withColumn(
            "payment_type",
            col("payment_type").cast("int")
        )
        .withColumn(
            "airport_fee",
            col("airport_fee").cast("double")
        )
    )

# COMMAND ----------

# ============================================================
# Metadata Enrichment
#
# Purpose:
# Add lineage, audit and ingestion information.
# ============================================================

def add_metadata(
    df: DataFrame,
    source_file: str
) -> DataFrame:

    source_month = (
        source_file
        .replace("yellow_tripdata_", "")
        .replace(".parquet", "")
    )

    return (
        df
        .withColumn(
            "source_file",
            lit(source_file)
        )
        .withColumn(
            "source_month",
            lit(source_month)
        )
        .withColumn(
            "ingestion_date",
            current_date()
        )
        .withColumn(
            "ingestion_timestamp",
            current_timestamp()
        )
        .withColumn(
            "pipeline_name",
            lit(PIPELINE_NAME)
        )
        .withColumn(
            "pipeline_version",
            lit(PIPELINE_VERSION)
        )
    )

# COMMAND ----------

# ============================================================
# Read and Standardize Source Files
# ============================================================

dfs = []

for source_file in SOURCE_FILES:
    file_path = (f"{LANDING_VOLUME_PATH}/{source_file}")

    print("=" * 80)
    print(f"Reading file: {source_file}")
    print(f"Path: {file_path}")

    try:
        df = spark.read.parquet(file_path)
        raw_count = df.count()

        print(f"Raw records: {raw_count:,}")
        df = standardize_schema(df)
        df = add_metadata(df, source_file)

        dfs.append(df)
        print(f"Successfully processed: {source_file}")

    except Exception as e:
        print(f"Error processing file: {source_file}")
        print(f"Error details: {str(e)}")
        raise

# COMMAND ----------

# ============================================================
# Consolidate Source Files
#
# Purpose:
# Merge all standardized monthly files into a single
# Landing DataFrame.
# ============================================================

landing_df = reduce(lambda df1, df2: df1.unionByName(df2), dfs)
print(f"Files consolidated: {len(dfs)}")

# COMMAND ----------

# ============================================================
# Validation
# ============================================================

landing_df.select(
    "source_month"
).distinct().orderBy(
    "source_month"
).show()

landing_df.printSchema()

total_records = landing_df.count()
print(f"Total Records: {total_records:,}")

# COMMAND ----------

# ============================================================
# Business Validation
# ============================================================

missing_columns = [
    column
    for column in REQUIRED_COLUMNS
    if column not in landing_df.columns
]

if missing_columns:
    raise Exception(f"Missing required columns: {missing_columns}")
print("All required business columns are available.")

# COMMAND ----------

# ============================================================
# Persist Landing Layer
# ============================================================

(
    landing_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        LANDING_TABLE
    )
)



# COMMAND ----------

spark.sql(f"""
SELECT COUNT(*)
FROM {LANDING_TABLE}
""").show()

# COMMAND ----------

spark.sql(f"""
SHOW TABLES IN {SCHEMA}
""").show(truncate=False)

# COMMAND ----------

spark.sql(f"""
SELECT
    COUNT(DISTINCT source_file) AS total_source_files
FROM {LANDING_TABLE}
""").show()
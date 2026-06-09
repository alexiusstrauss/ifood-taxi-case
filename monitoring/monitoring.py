# Databricks notebook source
# ============================================================
# Configuration
# ============================================================

CATALOG = "workspace"
SCHEMA = "ifood_case"

PIPELINE_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.pipeline_metrics"
)

DATA_QUALITY_METRICS_TABLE = (
    f"{CATALOG}.{SCHEMA}.data_quality_metrics"
)

PIPELINE_HEALTH_VIEW = (
    f"{CATALOG}.{SCHEMA}.vw_pipeline_health"
)

DATA_QUALITY_VIEW = (
    f"{CATALOG}.{SCHEMA}.vw_data_quality_summary"
)


# COMMAND ----------

# ============================================================
# Pipeline Health
# ============================================================

spark.sql(f"""
SELECT *

FROM {PIPELINE_HEALTH_VIEW}

ORDER BY execution_time DESC
""").show(truncate=False)


# COMMAND ----------

# ============================================================
# Latest Execution
# ============================================================

spark.sql(f"""
SELECT

    MAX(execution_time) AS latest_execution

FROM {PIPELINE_HEALTH_VIEW}
""").show(truncate=False)


# COMMAND ----------

# ============================================================
# Layer Volumes
# ============================================================

spark.sql(f"""
SELECT

    stage,

    MAX(records_written) AS records_written

FROM {PIPELINE_HEALTH_VIEW}

GROUP BY stage

ORDER BY records_written DESC
""").show(truncate=False)


# COMMAND ----------

# ============================================================
# Data Quality Summary
# ============================================================

spark.sql(f"""
SELECT *

FROM {DATA_QUALITY_VIEW}

ORDER BY execution_time DESC
""").show(truncate=False)

# COMMAND ----------

# ============================================================
# Platform Summary
# ============================================================

pipeline_executions = spark.table(
    PIPELINE_METRICS_TABLE
).count()

quality_executions = spark.table(
    DATA_QUALITY_METRICS_TABLE
).count()

print(
    f"Pipeline Metrics Records: "
    f"{pipeline_executions:,}"
)

print(
    f"Data Quality Records: "
    f"{quality_executions:,}"
)

# COMMAND ----------

# ============================================================
# Monitoring Validation
# ============================================================

spark.sql(f"""
SHOW TABLES IN {SCHEMA}
""").show(truncate=False)

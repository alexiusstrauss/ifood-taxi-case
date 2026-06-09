# Databricks notebook source
# ============================================================
# Pipeline Configuration
# ============================================================

PIPELINE_STEPS = [

    (
        "INGESTION",
        "/Workspace/Users/alexius.dev@gmail.com/ifood-case/pipeline/ingestion"
    ),

    (
        "BRONZE",
        "/Workspace/Users/alexius.dev@gmail.com/ifood-case/pipeline/bronze_transformation"
    ),

    (
        "SILVER",
        "/Workspace/Users/alexius.dev@gmail.com/ifood-case/pipeline/silver_transformation"
    ),

    (
        "GOLD",
        "/Workspace/Users/alexius.dev@gmail.com/ifood-case/pipeline/gold_transformation"
    ),

    (
        "ANALYTICS",
        "/Workspace/Users/alexius.dev@gmail.com/ifood-case/analytics/analytics"
    )

]

# COMMAND ----------

# ============================================================
# Full Pipeline Execution
# ============================================================

from datetime import datetime

pipeline_start = datetime.now()

for step_name, notebook_path in PIPELINE_STEPS:

    print("=" * 60)
    print(f"STARTING: {step_name}")
    print("=" * 60)

    dbutils.notebook.run(
        notebook_path,
        0
    )

    print(f"COMPLETED: {step_name}")
    print()

# COMMAND ----------

# ============================================================
# Pipeline Summary
# ============================================================

pipeline_end = datetime.now()

total_duration = (
    pipeline_end - pipeline_start
).total_seconds()

print("=" * 60)
print("PIPELINE EXECUTED SUCCESSFULLY")
print("=" * 60)

print()

for step_name, _ in PIPELINE_STEPS:

    print(f"{step_name:<15} ✓")

print()

print(
    f"Total Duration: "
    f"{round(total_duration, 2)} seconds"
)
# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 1: Ingestion (bronze layer)
# MAGIC
# MAGIC This notebook:
# MAGIC 1. Creates the schemas and the volume (file storage) in Unity Catalog
# MAGIC 2. Generates synthetic API-style JSON files into the **landing** volume
# MAGIC 3. Loads them into one **bronze** table per platform with **Auto Loader**
# MAGIC
# MAGIC **Bronze = raw data, kept as-is**, plus metadata columns telling us where each row
# MAGIC came from and when it was loaded. No cleaning happens here; that's the silver layer.
# MAGIC
# MAGIC Auto Loader only picks up **new** files, so re-running this notebook does not
# MAGIC create duplicates (the job is *idempotent*).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

CATALOG = "workspace"  # default catalog in Databricks Free Edition
RAW_SCHEMA = "raw"  # holds the volumes (files)
BRONZE_SCHEMA = "bronze"  # holds the bronze tables

LANDING = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/landing"  # where the JSON files land
STATE = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/pipeline_state"  # Auto Loader bookkeeping

PLATFORMS = ["google_ads", "meta", "linkedin", "marketo"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create schemas and volumes (safe to re-run)

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{BRONZE_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.pipeline_state")
print("Schemas and volumes ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Generate synthetic source data
# MAGIC
# MAGIC Uses `data_generator/generate.py` from this repo. In a real pipeline this step
# MAGIC would be an API call to Google Ads, Meta, etc.
# MAGIC
# MAGIC To simulate a **new day of data** arriving, change `START_DATE` to the next day,
# MAGIC set `DAYS = 1` and run the notebook again: only that new file gets loaded.

# COMMAND ----------

import os
import sys
from datetime import date
from pathlib import Path

# Make the repo root importable (this notebook lives in notebooks/01_bronze/).
repo_root = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from data_generator.generate import generate

START_DATE = date(2026, 11, 1)
DAYS = 44  # Nov 1 - Dec 14. Already loaded files are skipped by Auto Loader.

counts = generate(start=START_DATE, days=DAYS, output_dir=Path(LANDING), seed=42, error_rate=0.08)
print(counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Load into bronze tables with Auto Loader
# MAGIC
# MAGIC - `cloudFiles` = Auto Loader: remembers which files it has already processed
# MAGIC - `availableNow` = process everything new, then stop (a batch run, not an always-on stream)
# MAGIC - `explode(records)` = one row per record instead of one row per file
# MAGIC - `_source_file`, `_ingested_at` = lineage metadata: where and when each row came in

# COMMAND ----------

from pyspark.sql import functions as F


def ingest_platform(platform: str) -> None:
    source = f"{LANDING}/{platform}"
    table = f"{CATALOG}.{BRONZE_SCHEMA}.{platform}_raw"
    state = f"{STATE}/{platform}"

    files = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")  # each file is one pretty-printed JSON document
        .option("cloudFiles.schemaLocation", f"{state}/schema")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(source)
    )

    rows = files.select(
        F.col("platform"),
        F.to_date("report_date").alias("report_date"),
        F.to_timestamp("extracted_at").alias("extracted_at"),
        F.explode("records").alias("record"),  # one row per API record
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )

    (
        rows.writeStream.option("checkpointLocation", f"{state}/checkpoint")
        .trigger(availableNow=True)
        .toTable(table)
        .awaitTermination()
    )
    print(f"{platform:<11} -> {table}")


for platform in PLATFORMS:
    ingest_platform(platform)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Check the result

# COMMAND ----------

for platform in PLATFORMS:
    table = f"{CATALOG}.{BRONZE_SCHEMA}.{platform}_raw"
    n = spark.table(table).count()
    files = spark.table(table).select("_source_file").distinct().count()
    print(f"{table:<35} {n:>5} rows from {files} files")

# COMMAND ----------

display(spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.google_ads_raw").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Anomaly ground truth
# MAGIC
# MAGIC The generator records which rows it made anomalous (from December on).
# MAGIC In real life you wouldn't have this; here it lets us **measure** how well the
# MAGIC anomaly detection in dbt works (precision and recall).

# COMMAND ----------

(
    spark.read.json(f"{LANDING}/_ground_truth/anomalies.jsonl")
    .withColumn("report_date", F.to_date("report_date"))
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.{BRONZE_SCHEMA}.anomaly_ground_truth")
)
print(spark.table(f"{CATALOG}.{BRONZE_SCHEMA}.anomaly_ground_truth").count(), "known anomalies")

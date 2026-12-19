# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 2: Silver layer and data quality (DQX)
# MAGIC
# MAGIC This notebook:
# MAGIC 1. **Harmonizes** the 4 bronze tables (each platform has a different schema) into one table with the same columns
# MAGIC 2. Extracts the **UTM parameters** from the landing page URL
# MAGIC 3. Removes **exact duplicates**
# MAGIC 4. Runs **DQX** quality checks from `quality/checks.yml`
# MAGIC 5. Writes good rows to `silver.campaign_performance` and broken rows to `silver.campaign_performance_quarantine`
# MAGIC
# MAGIC Silver is rebuilt from bronze on every run (overwrite), so re-running is safe.

# COMMAND ----------

# MAGIC %pip install databricks-labs-dqx==0.17.2 pyyaml --quiet

# COMMAND ----------

dbutils.library.restartPython()  # load the newly installed packages

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Configuration

# COMMAND ----------

import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = "workspace"
BRONZE = f"{CATALOG}.bronze"
SILVER = f"{CATALOG}.silver"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")

# Repo root: this notebook lives in notebooks/02_silver/
REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
CHECKS_FILE = os.path.join(REPO_ROOT, "quality", "checks.yml")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Harmonize: one function per platform, same output columns
# MAGIC
# MAGIC | Column | Google Ads | Meta | LinkedIn | Marketo |
# MAGIC |---|---|---|---|---|
# MAGIC | campaign_id | `campaign.id` | `campaign_id` | from URN in `pivotValues` | `programId` |
# MAGIC | impressions | `metrics.impressions` | `impressions` | `impressions` | `emailsSent` |
# MAGIC | cost_eur | `costMicros / 1,000,000` | `spend` | `costInLocalCurrency` | `cost` |
# MAGIC | landing_url | first of `finalUrls` | `website_url` | `landingPageUrl` | `linkUrl` |

# COMMAND ----------

LINEAGE = [F.col("_source_file"), F.col("_ingested_at")]


def google_ads() -> DataFrame:
    r = "record"
    return spark.table(f"{BRONZE}.google_ads_raw").select(
        F.lit("google_ads").alias("platform"),
        F.col(f"{r}.campaign.id").cast("string").alias("campaign_id"),
        F.col(f"{r}.campaign.name").alias("campaign_name"),
        F.to_date(f"{r}.segments.date").alias("report_date"),
        F.col(f"{r}.metrics.impressions").cast("bigint").alias("impressions"),
        F.col(f"{r}.metrics.clicks").cast("bigint").alias("clicks"),
        (F.col(f"{r}.metrics.costMicros").cast("double") / 1_000_000).alias("cost_eur"),
        F.get(F.col(f"{r}.adGroupAd.ad.finalUrls"), 0).alias("landing_url"),  # null if list is empty
        *LINEAGE,
    )


def meta() -> DataFrame:
    r = "record"
    return spark.table(f"{BRONZE}.meta_raw").select(
        F.lit("meta").alias("platform"),
        F.col(f"{r}.campaign_id").cast("string").alias("campaign_id"),
        F.col(f"{r}.campaign_name").alias("campaign_name"),
        F.to_date(f"{r}.date_start").alias("report_date"),
        F.col(f"{r}.impressions").cast("bigint").alias("impressions"),
        F.col(f"{r}.clicks").cast("bigint").alias("clicks"),
        F.col(f"{r}.spend").cast("double").alias("cost_eur"),
        F.col(f"{r}.website_url").cast("string").alias("landing_url"),
        *LINEAGE,
    )


def linkedin() -> DataFrame:
    r = "record"
    start = f"{r}.dateRange.start"
    return spark.table(f"{BRONZE}.linkedin_raw").select(
        F.lit("linkedin").alias("platform"),
        # "urn:li:sponsoredCampaign:12345678" -> "12345678"
        F.regexp_extract(F.get(F.col(f"{r}.pivotValues"), 0), r"(\d+)$", 1).alias("campaign_id"),
        F.col(f"{r}.campaignName").alias("campaign_name"),
        F.make_date(F.col(f"{start}.year"), F.col(f"{start}.month"), F.col(f"{start}.day")).alias(
            "report_date"
        ),
        F.col(f"{r}.impressions").cast("bigint").alias("impressions"),
        F.col(f"{r}.clicks").cast("bigint").alias("clicks"),
        F.col(f"{r}.costInLocalCurrency").cast("double").alias("cost_eur"),
        F.col(f"{r}.landingPageUrl").cast("string").alias("landing_url"),
        *LINEAGE,
    )


def marketo() -> DataFrame:
    r = "record"
    return spark.table(f"{BRONZE}.marketo_raw").select(
        F.lit("marketo").alias("platform"),
        F.col(f"{r}.programId").cast("string").alias("campaign_id"),
        F.col(f"{r}.programName").alias("campaign_name"),
        F.to_date(F.col(f"{r}.activityDate").cast("timestamp")).alias("report_date"),
        F.col(f"{r}.emailsSent").cast("bigint").alias("impressions"),
        F.col(f"{r}.clicks").cast("bigint").alias("clicks"),
        F.col(f"{r}.cost").cast("double").alias("cost_eur"),
        F.col(f"{r}.linkUrl").cast("string").alias("landing_url"),
        *LINEAGE,
    )


combined = google_ads().unionByName(meta()).unionByName(linkedin()).unionByName(marketo())
print(f"Harmonized rows: {combined.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Extract UTM parameters from the URL
# MAGIC
# MAGIC A regex reads the value after `utm_source=` etc. Empty results become `NULL`.
# MAGIC `+` is how a space is encoded in a URL, so `Facebook+` means `"Facebook "`.

# COMMAND ----------


def utm(param: str):
    value = F.regexp_extract(F.col("landing_url"), rf"[?&]{param}=([^&]*)", 1)
    return F.when(value == "", None).otherwise(F.regexp_replace(value, r"\+", " "))


with_utm = combined.select(
    "*",
    utm("utm_source").alias("utm_source"),
    utm("utm_medium").alias("utm_medium"),
    utm("utm_campaign").alias("utm_campaign"),
    utm("utm_content").alias("utm_content"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Remove exact duplicates
# MAGIC
# MAGIC Sometimes an API sends the same record twice. One row per platform, campaign and day is kept.

# COMMAND ----------

KEY = ["platform", "campaign_id", "report_date"]
deduped = with_utm.dropDuplicates(KEY)

before, after = with_utm.count(), deduped.count()
print(f"Removed {before - after} duplicate rows ({before} -> {after})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Data quality checks with DQX
# MAGIC
# MAGIC The rules live in `quality/checks.yml`, not in this code, so they can be changed
# MAGIC without touching the pipeline (*configuration over code*).

# COMMAND ----------

import yaml
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

with open(CHECKS_FILE) as f:
    checks = yaml.safe_load(f)

# Catch typos in the rules before running them.
status = DQEngine.validate_checks(checks)
if status.has_errors:
    raise ValueError(f"Invalid checks in {CHECKS_FILE}: {status.errors}")
print(f"Loaded {len(checks)} checks")

dq_engine = DQEngine(WorkspaceClient())

# DQX marks every row: _errors and _warnings list the rules it broke (NULL = none).
# We split ourselves so that warning-only rows stay in silver *with* their _warnings.
result = dq_engine.apply_checks_by_metadata(deduped, checks)
checked = result[0] if isinstance(result, tuple) else result  # tuple if an observer is configured

valid_df = checked.where(F.col("_errors").isNull())
quarantine_df = checked.where(F.col("_errors").isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Write silver and quarantine tables

# COMMAND ----------

valid_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{SILVER}.campaign_performance"
)
quarantine_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{SILVER}.campaign_performance_quarantine"
)

valid = spark.table(f"{SILVER}.campaign_performance")
quarantine = spark.table(f"{SILVER}.campaign_performance_quarantine")
total = valid.count() + quarantine.count()
print(f"Valid:       {valid.count():>5}")
print(f"Quarantined: {quarantine.count():>5}  ({quarantine.count() / total:.1%} of rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Quality report: which rules failed, and how often?

# COMMAND ----------

errors_by_rule = (
    quarantine.select("platform", F.explode("_errors").alias("e"))
    .groupBy(F.col("e.name").alias("rule"))
    .count()
    .orderBy(F.desc("count"))
)
display(errors_by_rule)

# COMMAND ----------

warnings_by_rule = (
    valid.where(F.col("_warnings").isNotNull())
    .select(F.explode("_warnings").alias("w"))
    .groupBy(F.col("w.name").alias("rule"))
    .count()
)
display(warnings_by_rule)

# COMMAND ----------

# Example broken rows with the reason DQX gives for each
display(
    quarantine.select(
        "platform", "campaign_name", "report_date", "landing_url", "clicks", "impressions", "cost_eur",
        F.col("_errors.message").alias("why"),
    ).limit(20)
)

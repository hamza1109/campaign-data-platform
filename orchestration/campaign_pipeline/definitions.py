"""Dagster definitions: the whole pipeline as connected data assets.

    bronze tables  ->  silver tables  ->  dbt gold models (+ tests)
    (notebook 01)      (notebook 02)      (dbt build)

Dagster thinks in *assets* (tables), not tasks: it knows which table depends on
which, so it runs them in the right order and shows the lineage as a graph.
"""

from pathlib import Path

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from .databricks import DatabricksResource, databricks_resource

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt"
dbt_project = DbtProject(project_dir=DBT_DIR)
dbt_project.prepare_if_dev()  # parses the dbt project when running `dagster dev`

PLATFORMS = ["google_ads", "meta", "linkedin", "marketo"]


# --- Bronze: notebooks/01_bronze/ingest_raw ------------------------------


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            key=["bronze", f"{platform}_raw"],
            description=f"Raw {platform} API records loaded with Auto Loader.",
            group_name="bronze",
            kinds={"databricks", "pyspark"},
        )
        for platform in PLATFORMS
    ]
    + [
        dg.AssetSpec(
            key=["bronze", "anomaly_ground_truth"],
            description="Rows the generator made anomalous on purpose (to evaluate detection).",
            group_name="bronze",
            kinds={"databricks"},
        )
    ],
)
def bronze_tables(context: dg.AssetExecutionContext, databricks: DatabricksResource):
    metadata = databricks.run_notebook(context, "notebooks/01_bronze/ingest_raw")
    # One notebook run produces all four tables: report each one.
    for key in context.selected_asset_keys:
        yield dg.MaterializeResult(asset_key=key, metadata=metadata)


# --- Silver: notebooks/02_silver/clean_and_validate ----------------------
# Keys match the dbt source names, so dbt models link to these automatically.


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            key=["silver", "campaign_performance"],
            description="Harmonized rows that passed all DQX error rules.",
            deps=[["bronze", f"{p}_raw"] for p in PLATFORMS],
            group_name="silver",
            kinds={"databricks", "pyspark"},
        ),
        dg.AssetSpec(
            key=["silver", "campaign_performance_quarantine"],
            description="Rows that failed at least one DQX error rule.",
            deps=[["bronze", f"{p}_raw"] for p in PLATFORMS],
            group_name="silver",
            kinds={"databricks", "pyspark"},
        ),
    ],
)
def silver_tables(context: dg.AssetExecutionContext, databricks: DatabricksResource):
    metadata = databricks.run_notebook(context, "notebooks/02_silver/clean_and_validate")
    for key in context.selected_asset_keys:
        yield dg.MaterializeResult(asset_key=key, metadata=metadata)


# --- Gold: dbt models and tests ------------------------------------------


@dbt_assets(manifest=dbt_project.manifest_path)
def gold_dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


# --- Job and schedule ----------------------------------------------------

full_pipeline = dg.define_asset_job(
    name="full_pipeline",
    selection=dg.AssetSelection.all(),
    description="Bronze -> silver (DQX) -> gold (dbt build).",
)

daily_schedule = dg.ScheduleDefinition(
    job=full_pipeline,
    cron_schedule="0 6 * * *",  # every day at 06:00
    execution_timezone="Europe/Berlin",
)

defs = dg.Definitions(
    assets=[bronze_tables, silver_tables, gold_dbt_models],
    jobs=[full_pipeline],
    schedules=[daily_schedule],
    resources={
        "databricks": databricks_resource(),
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)

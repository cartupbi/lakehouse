"""
definitions.py — Dagster entry point.
Registers all assets, jobs, schedules, and resources.
"""

import os
from pathlib import Path

from dagster import Definitions, load_assets_from_modules
from dagster_dbt import DbtCliResource

from resources import MinIOResource, ClickHouseResource, SourceDB1Resource, SourceDB2Resource
from assets import bronze_assets, silver_assets, gold_assets, dbt_assets
from jobs.pipeline_job import full_pipeline_job, bronze_only_job
from schedules.pipeline_schedule import every_5_minutes_schedule, daily_full_refresh_schedule

DBT_PROJECT_DIR = Path("/opt/dagster/dbt")

defs = Definitions(
    assets=[
        *load_assets_from_modules([bronze_assets], group_name="bronze"),
        *load_assets_from_modules([silver_assets], group_name="silver"),
        *load_assets_from_modules([gold_assets],   group_name="gold"),
        *dbt_assets.dbt_lakehouse_assets,
    ],
    jobs=[full_pipeline_job, bronze_only_job],
    schedules=[every_5_minutes_schedule, daily_full_refresh_schedule],
    resources={
        "minio":      MinIOResource(),
        "clickhouse": ClickHouseResource(),
        "source_db1": SourceDB1Resource(),
        "source_db2": SourceDB2Resource(),
        "dbt":        DbtCliResource(project_dir=str(DBT_PROJECT_DIR)),
    },
)

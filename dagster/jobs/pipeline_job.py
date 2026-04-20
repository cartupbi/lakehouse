"""
jobs/pipeline_job.py
Defines two jobs:
  full_pipeline_job  — bronze → silver → gold → dbt  (runs every 5 min)
  bronze_only_job    — bronze extraction only          (lightweight, used for testing)
"""

from dagster import define_asset_job, AssetSelection

full_pipeline_job = define_asset_job(
    name="full_pipeline_job",
    selection=AssetSelection.groups("bronze", "silver", "gold") | AssetSelection.all(),
    description="Extract → clean → aggregate → dbt models → ClickHouse",
)

bronze_only_job = define_asset_job(
    name="bronze_only_job",
    selection=AssetSelection.groups("bronze"),
    description="Extract raw data from Postgres sources to MinIO bronze only",
)

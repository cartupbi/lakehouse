"""
assets/dbt_assets.py
Loads all dbt models as Dagster assets via dagster-dbt.
Each dbt model becomes a first-class asset visible in the Dagster UI
with lineage, freshness checks, and run history.
"""

from pathlib import Path
from dagster_dbt import DbtProject, dbt_assets

DBT_PROJECT_DIR = Path("/opt/dagster/dbt")

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR)
dbt_project.prepare_if_dev()

@dbt_assets(manifest=dbt_project.manifest_path)
def dbt_lakehouse_assets(context, dbt):
    yield from dbt.cli(["build"], context=context).stream()

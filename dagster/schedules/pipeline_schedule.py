"""
schedules/pipeline_schedule.py
Two schedules:
  every_5_minutes_schedule  — near real-time refresh (your requirement)
  daily_full_refresh_schedule — midnight full reload, useful for reconciliation
"""

from dagster import ScheduleDefinition
from jobs.pipeline_job import full_pipeline_job, bronze_only_job

every_5_minutes_schedule = ScheduleDefinition(
    job=full_pipeline_job,
    cron_schedule="*/5 * * * *",
    name="every_5_minutes_schedule",
)

daily_full_refresh_schedule = ScheduleDefinition(
    job=full_pipeline_job,
    cron_schedule="0 0 * * *",
    name="daily_full_refresh_schedule",
)

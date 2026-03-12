from dagster import ScheduleDefinition

from property_finder_ingestion.jobs import listings_ingestion_job


listings_ingestion_every_5_min = ScheduleDefinition(
    name="listings_ingestion_every_5_min",
    cron_schedule="*/5 * * * *",
    job=listings_ingestion_job,
)

from dagster import Definitions, EnvVar

from property_finder_ingestion.resources.postgres import PostgresResource

defs = Definitions(
    resources={"postgres": PostgresResource(database_url=EnvVar("DATABASE_URL"))}
)

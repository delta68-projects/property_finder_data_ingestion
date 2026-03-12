from dagster import Definitions, EnvVar

from property_finder_ingestion.assets import ensure_storage_schema
from property_finder_ingestion.resources.postgres import PostgresResource

defs = Definitions(
    assets=[ensure_storage_schema],
    resources={"postgres": PostgresResource(database_url=EnvVar("DATABASE_URL"))},
)

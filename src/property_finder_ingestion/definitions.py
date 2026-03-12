from dagster import Definitions, EnvVar

from property_finder_ingestion.assets import (
    ensure_storage_schema,
    realtor_raw_listings,
    redfin_raw_listings,
    zillow_raw_listings,
)
from property_finder_ingestion.resources.postgres import PostgresResource

defs = Definitions(
    assets=[
        ensure_storage_schema,
        zillow_raw_listings,
        redfin_raw_listings,
        realtor_raw_listings,
    ],
    resources={"postgres": PostgresResource(database_url=EnvVar("DATABASE_URL"))},
)

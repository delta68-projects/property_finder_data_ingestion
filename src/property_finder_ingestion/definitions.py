from dagster import Definitions, EnvVar

from property_finder_ingestion.assets.checks import (
    freshness_sla,
    numeric_sanity,
    required_fields_present,
)
from property_finder_ingestion.assets import (
    ensure_storage_schema,
    listing_price_history,
    listings_canonical,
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
        listings_canonical,
        listing_price_history,
    ],
    asset_checks=[required_fields_present, numeric_sanity, freshness_sla],
    resources={"postgres": PostgresResource(database_url=EnvVar("DATABASE_URL"))},
)

from dagster import AssetSelection, define_asset_job


listings_ingestion_job = define_asset_job(
    name="listings_ingestion_job",
    selection=AssetSelection.groups("listings_bronze", "listings_silver"),
)

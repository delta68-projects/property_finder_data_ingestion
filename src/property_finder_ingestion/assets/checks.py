from dagster import AssetCheckResult, asset_check

from property_finder_ingestion.resources.postgres import PostgresResource


def is_valid_price(value: float | int | None) -> bool:
    return value is not None and value > 0


@asset_check(asset="listings_canonical", name="required_fields_present")
def required_fields_present(postgres: PostgresResource) -> AssetCheckResult:
    with postgres.get_connection() as connection:
        missing_count = connection.exec_driver_sql(
            """
            select count(*)
            from silver.listings
            where source_listing_id is null
               or source is null
               or price is null
            """
        ).scalar_one()
    passed = missing_count == 0
    return AssetCheckResult(
        passed=passed,
        metadata={"missing_count": int(missing_count)},
        description="Checks canonical listings required fields",
    )


@asset_check(asset="listings_canonical", name="numeric_sanity")
def numeric_sanity(postgres: PostgresResource) -> AssetCheckResult:
    with postgres.get_connection() as connection:
        invalid_count = connection.exec_driver_sql(
            """
            select count(*)
            from silver.listings
            where (price is not null and price <= 0)
               or (area_sqm is not null and area_sqm <= 0)
               or (days_on_market is not null and days_on_market < 0)
            """
        ).scalar_one()
    passed = invalid_count == 0
    return AssetCheckResult(
        passed=passed,
        metadata={"invalid_count": int(invalid_count)},
        description="Checks numeric bounds for canonical listings",
    )


@asset_check(asset="listings_canonical", name="freshness_sla")
def freshness_sla(postgres: PostgresResource) -> AssetCheckResult:
    with postgres.get_connection() as connection:
        stale = connection.exec_driver_sql(
            """
            select case
                when max(last_seen_at) is null then true
                else max(last_seen_at) < now() - interval '15 minutes'
            end as is_stale
            from silver.listings
            """
        ).scalar_one()
    passed = not bool(stale)
    return AssetCheckResult(
        passed=passed,
        metadata={"stale": bool(stale)},
        description="Checks listings freshness against SLA",
    )


__all__ = [
    "is_valid_price",
    "required_fields_present",
    "numeric_sanity",
    "freshness_sla",
]

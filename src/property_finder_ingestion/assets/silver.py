from dagster import MaterializeResult, asset

from property_finder_ingestion.resources.postgres import PostgresResource
from property_finder_ingestion.transforms.canonical import (
    build_listing_uid,
    to_canonical_listing,
)


@asset(
    deps=["zillow_raw_listings", "redfin_raw_listings", "realtor_raw_listings"],
    group_name="listings_silver",
)
def listings_canonical(postgres: PostgresResource) -> MaterializeResult:
    with postgres.get_connection() as connection:
        rows = (
            connection.exec_driver_sql(
                """
            select source_listing_id, payload_json
            from bronze.listings_raw_zillow
            order by ingested_at desc
            limit 100
            """
            )
            .mappings()
            .all()
        )

        upserted = 0
        for row in rows:
            canonical = to_canonical_listing(
                source="zillow",
                source_listing_id=row["source_listing_id"],
                payload=row["payload_json"],
            )
            connection.exec_driver_sql(
                """
                insert into silver.listings (listing_uid, source, source_listing_id, address, price, currency)
                values (:listing_uid, :source, :source_listing_id, :address, :price, :currency)
                on conflict (listing_uid) do update
                set address = excluded.address,
                    price = excluded.price,
                    currency = excluded.currency
                """,
                canonical,
            )
            upserted += 1

    return MaterializeResult(metadata={"rows_upserted": upserted})


@asset(deps=["listings_canonical"], group_name="listings_silver")
def listing_price_history(postgres: PostgresResource) -> MaterializeResult:
    with postgres.get_connection() as connection:
        inserted = connection.exec_driver_sql(
            """
            insert into silver.listing_price_history (listing_uid, price, currency, source)
            select listing_uid, price, currency, source
            from silver.listings
            where price is not null
            """
        ).rowcount
    return MaterializeResult(metadata={"rows_inserted": inserted})


__all__ = ["build_listing_uid", "listings_canonical", "listing_price_history"]

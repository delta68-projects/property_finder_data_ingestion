import hashlib
import json
from datetime import UTC, datetime

from dagster import MaterializeResult, asset

from property_finder_ingestion.resources.postgres import PostgresResource


def build_bronze_row(source_listing_id: str, payload: dict, run_id: str) -> dict:
    payload_text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    content_hash = hashlib.sha256(payload_text.encode("utf-8")).hexdigest()
    return {
        "source_listing_id": source_listing_id,
        "payload_json": payload,
        "ingested_at": datetime.now(tz=UTC),
        "run_id": run_id,
        "content_hash": content_hash,
    }


def _insert_rows(postgres: PostgresResource, table_name: str, rows: list[dict]) -> int:
    if not rows:
        return 0

    statement = f"""
        insert into {table_name} (source_listing_id, payload_json, ingested_at, run_id, content_hash)
        values (:source_listing_id, cast(:payload_json as jsonb), :ingested_at, :run_id, :content_hash)
    """
    with postgres.get_connection() as connection:
        for row in rows:
            connection.exec_driver_sql(
                statement,
                {
                    **row,
                    "payload_json": json.dumps(row["payload_json"], sort_keys=True),
                },
            )
    return len(rows)


@asset(deps=["ensure_storage_schema"], group_name="listings_bronze")
def zillow_raw_listings(postgres: PostgresResource) -> MaterializeResult:
    rows: list[dict] = []
    inserted = _insert_rows(postgres, "bronze.listings_raw_zillow", rows)
    return MaterializeResult(metadata={"rows_inserted": inserted, "source": "zillow"})


@asset(deps=["ensure_storage_schema"], group_name="listings_bronze")
def redfin_raw_listings(postgres: PostgresResource) -> MaterializeResult:
    rows: list[dict] = []
    inserted = _insert_rows(postgres, "bronze.listings_raw_redfin", rows)
    return MaterializeResult(metadata={"rows_inserted": inserted, "source": "redfin"})


@asset(deps=["ensure_storage_schema"], group_name="listings_bronze")
def realtor_raw_listings(postgres: PostgresResource) -> MaterializeResult:
    rows: list[dict] = []
    inserted = _insert_rows(postgres, "bronze.listings_raw_realtor", rows)
    return MaterializeResult(metadata={"rows_inserted": inserted, "source": "realtor"})

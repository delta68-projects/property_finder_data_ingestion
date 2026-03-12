from property_finder_ingestion.providers.types import RawListingRecord


def map_zillow_payload(payload: dict) -> RawListingRecord:
    return RawListingRecord(
        source="zillow",
        source_listing_id=str(payload["id"]),
        price=payload.get("price"),
        address=payload.get("address"),
        payload=payload,
    )

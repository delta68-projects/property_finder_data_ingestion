from property_finder_ingestion.providers.zillow import map_zillow_payload


def test_map_zillow_payload_extracts_minimum_fields() -> None:
    payload = {"id": "abc", "price": 250000, "address": "1 Main St"}
    record = map_zillow_payload(payload)
    assert record.source_listing_id == "abc"
    assert record.price == 250000

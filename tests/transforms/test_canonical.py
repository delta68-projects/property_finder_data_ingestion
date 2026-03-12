from property_finder_ingestion.transforms.canonical import to_canonical_listing


def test_to_canonical_listing_maps_required_fields() -> None:
    canonical = to_canonical_listing(
        source="zillow",
        source_listing_id="abc",
        payload={"id": "abc", "price": 250000, "address": "1 Main St"},
    )
    assert canonical["listing_uid"].startswith("zillow:")
    assert canonical["price"] == 250000

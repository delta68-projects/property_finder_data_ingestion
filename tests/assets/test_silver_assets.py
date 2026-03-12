from property_finder_ingestion.assets.silver import build_listing_uid


def test_build_listing_uid_stable() -> None:
    assert build_listing_uid("zillow", "abc") == "zillow:abc"

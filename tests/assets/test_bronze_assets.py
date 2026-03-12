from property_finder_ingestion.assets.bronze import build_bronze_row


def test_build_bronze_row_adds_content_hash() -> None:
    row = build_bronze_row(source_listing_id="abc", payload={"id": "abc"}, run_id="r1")
    assert row["content_hash"]
    assert row["source_listing_id"] == "abc"

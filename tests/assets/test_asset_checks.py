from property_finder_ingestion.assets.checks import is_valid_price


def test_is_valid_price_rejects_non_positive_values() -> None:
    assert is_valid_price(0) is False

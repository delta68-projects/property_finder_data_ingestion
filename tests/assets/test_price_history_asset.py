from property_finder_ingestion.assets.silver import should_emit_price_history


def test_should_emit_price_history_when_price_changes() -> None:
    assert (
        should_emit_price_history(previous_price=250000, current_price=245000) is True
    )

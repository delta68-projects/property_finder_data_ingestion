from property_finder_ingestion.definitions import defs


def test_defs_contains_listings_schedule() -> None:
    schedules = {schedule.name for schedule in defs.schedules or []}
    assert "listings_ingestion_every_5_min" in schedules

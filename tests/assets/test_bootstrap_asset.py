from property_finder_ingestion.sql import bootstrap


def test_bootstrap_sql_contains_required_schemas() -> None:
    sql = bootstrap.SQL_TEXT
    assert "create schema if not exists bronze" in sql.lower()
    assert "create schema if not exists silver" in sql.lower()
    assert "create schema if not exists ops" in sql.lower()

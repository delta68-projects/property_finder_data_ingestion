from contextlib import AbstractContextManager

from property_finder_ingestion.resources.postgres import PostgresResource


def test_get_connection_returns_context_manager() -> None:
    resource = PostgresResource(
        database_url="postgresql://postgres:postgres@localhost:5432/property_finder"
    )
    connection_manager = resource.get_connection()
    assert isinstance(connection_manager, AbstractContextManager)


def test_database_url_uses_psycopg_driver() -> None:
    resource = PostgresResource(
        database_url="postgresql://postgres:postgres@localhost:5432/property_finder"
    )
    assert resource.sqlalchemy_database_url.startswith("postgresql+psycopg://")

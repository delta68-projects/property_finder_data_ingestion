from collections.abc import Iterator
from contextlib import contextmanager

from dagster import ConfigurableResource
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine


class PostgresResource(ConfigurableResource):
    database_url: str

    @property
    def sqlalchemy_database_url(self) -> str:
        if self.database_url.startswith("postgresql+psycopg://"):
            return self.database_url
        if self.database_url.startswith("postgresql://"):
            return self.database_url.replace(
                "postgresql://", "postgresql+psycopg://", 1
            )
        return self.database_url

    def get_engine(self) -> Engine:
        return create_engine(self.sqlalchemy_database_url)

    @contextmanager
    def get_connection(self) -> Iterator:
        engine = self.get_engine()
        with engine.begin() as connection:
            yield connection

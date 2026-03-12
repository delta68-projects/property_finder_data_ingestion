from collections.abc import Generator

from dagster import ConfigurableResource
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine


class PostgresResource(ConfigurableResource):
    database_url: str

    def get_engine(self) -> Engine:
        return create_engine(self.database_url)

    def get_connection(self) -> Generator:
        engine = self.get_engine()
        with engine.begin() as connection:
            yield connection

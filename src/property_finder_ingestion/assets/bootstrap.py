from dagster import MaterializeResult, asset

from property_finder_ingestion.resources.postgres import PostgresResource
from property_finder_ingestion.sql.bootstrap import SQL_TEXT


@asset(group_name="listings_bronze")
def ensure_storage_schema(postgres: PostgresResource) -> MaterializeResult:
    statements = [
        statement.strip() for statement in SQL_TEXT.split(";") if statement.strip()
    ]
    with postgres.get_connection() as connection:
        for statement in statements:
            connection.exec_driver_sql(statement)
    return MaterializeResult(metadata={"statement_count": len(statements)})

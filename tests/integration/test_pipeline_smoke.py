from dataclasses import dataclass, field

from dagster import materialize

from property_finder_ingestion.assets.bootstrap import ensure_storage_schema
from property_finder_ingestion.assets.bronze import zillow_raw_listings
from property_finder_ingestion.assets.silver import (
    listing_price_history,
    listings_canonical,
)


class FakeRows:
    def __init__(self, rows):
        self._rows = rows

    def mappings(self):
        return self

    def all(self):
        return self._rows


class FakeScalar:
    def __init__(self, value):
        self._value = value

    def scalar(self):
        return self._value

    def scalar_one(self):
        return self._value


class FakeExecResult(FakeScalar):
    def __init__(self, value=0, rowcount=0):
        super().__init__(value)
        self.rowcount = rowcount


@dataclass
class FakeConnection:
    bronze_rows: list[dict] = field(
        default_factory=lambda: [
            {
                "source_listing_id": "abc",
                "payload_json": {"id": "abc", "price": 250000, "address": "1 Main St"},
            }
        ]
    )
    silver_rows: dict[str, dict] = field(default_factory=dict)
    history_rows: list[dict] = field(default_factory=list)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def exec_driver_sql(self, statement: str, params: dict | None = None):
        sql = " ".join(statement.lower().split())
        params = params or {}

        if sql.startswith("create schema") or sql.startswith("create table"):
            return FakeExecResult()

        if "from bronze.listings_raw_zillow" in sql:
            return FakeRows(self.bronze_rows)

        if sql.startswith("insert into silver.listings"):
            self.silver_rows[params["listing_uid"]] = dict(params)
            return FakeExecResult(rowcount=1)

        if "from silver.listings" in sql and "where price is not null" in sql:
            rows = [
                {
                    "listing_uid": row["listing_uid"],
                    "price": row["price"],
                    "currency": row.get("currency"),
                    "source": row["source"],
                }
                for row in self.silver_rows.values()
                if row.get("price") is not None
            ]
            return FakeRows(rows)

        if "from silver.listing_price_history" in sql and "limit 1" in sql:
            listing_uid = params["listing_uid"]
            for row in reversed(self.history_rows):
                if row["listing_uid"] == listing_uid:
                    return FakeScalar(row["price"])
            return FakeScalar(None)

        if sql.startswith("insert into silver.listing_price_history"):
            self.history_rows.append(dict(params))
            return FakeExecResult(rowcount=1)

        return FakeExecResult()


class FakePostgresResource:
    def __init__(self) -> None:
        self.connection = FakeConnection()

    def get_connection(self):
        return self.connection


def test_pipeline_smoke_materializes_with_fixture_data() -> None:
    fake_postgres = FakePostgresResource()

    result = materialize(
        [
            ensure_storage_schema,
            zillow_raw_listings,
            listings_canonical,
            listing_price_history,
        ],
        resources={"postgres": fake_postgres},
    )

    assert result.success
    assert "zillow:abc" in fake_postgres.connection.silver_rows
    assert len(fake_postgres.connection.history_rows) == 1

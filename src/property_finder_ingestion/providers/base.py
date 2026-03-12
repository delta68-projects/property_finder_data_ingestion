from collections.abc import Iterable
from typing import Protocol

from property_finder_ingestion.providers.types import RawListingRecord


class ListingsProviderClient(Protocol):
    def fetch_listings(self) -> Iterable[dict]: ...


class ListingsProviderMapper(Protocol):
    def map_payload(self, payload: dict) -> RawListingRecord: ...

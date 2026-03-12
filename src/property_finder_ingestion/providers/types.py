from dataclasses import dataclass


@dataclass(frozen=True)
class RawListingRecord:
    source: str
    source_listing_id: str
    price: float | int | None
    address: str | None
    payload: dict

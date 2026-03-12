def build_listing_uid(source: str, source_listing_id: str) -> str:
    return f"{source}:{source_listing_id}"


def to_canonical_listing(source: str, source_listing_id: str, payload: dict) -> dict:
    return {
        "listing_uid": build_listing_uid(source, source_listing_id),
        "source": source,
        "source_listing_id": source_listing_id,
        "address": payload.get("address"),
        "price": payload.get("price"),
        "currency": payload.get("currency", "USD"),
    }

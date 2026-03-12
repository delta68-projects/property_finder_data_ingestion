# Property Finder Dagster Ingestion

Dagster-based listings ingestion pipeline for the Property Finder project.

## Local setup

1. Create and activate a virtual environment.
2. Install project dependencies.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

## Environment variables

Copy `.env.example` and update values:

- `DATABASE_URL`
- `ZILLOW_API_KEY`
- `REDFIN_API_KEY`
- `REALTOR_API_KEY`

## Run Dagster UI

```bash
dagster dev -f src/property_finder_ingestion/definitions.py
```

## Materialize assets

```bash
dagster asset materialize --select "ensure_storage_schema,zillow_raw_listings,listings_canonical,listing_price_history" -f src/property_finder_ingestion/definitions.py
```

## Run tests

```bash
pytest -v
```

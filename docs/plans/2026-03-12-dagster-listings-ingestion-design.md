# Dagster Listings Ingestion MVP Design

Date: 2026-03-12
Status: Approved
Scope: Listings-only ingestion MVP

## 1. Context and Goals

This design defines the first production-ready data ingestion pipeline for the project using Dagster.

Primary goals:
- Ingest property listing data with a maintainable and observable architecture.
- Land source-native raw data for traceability and replay.
- Normalize to a canonical listings model in PostgreSQL for downstream deal analysis.
- Meet near-real-time behavior aligned with the business target of sub-5-minute freshness.

Out of scope for this MVP:
- Rental market ingestion
- Government/cadastral ingestion
- Neighborhood indicators

## 2. Chosen Approach

Chosen option: **Dagster asset-first pipeline with source-isolated bronze and canonical silver layers in PostgreSQL**.

Why this approach:
- Clear asset lineage and debuggability.
- Source-level failure isolation.
- Low friction onboarding of additional providers.
- Smooth evolution path to larger multi-domain ingestion later.

## 3. High-Level Architecture

Pipeline layers:
- `bronze`: source-native raw payloads + ingestion metadata.
- `silver`: canonical, typed, query-ready listings tables.
- `dq`: data quality and freshness checks as Dagster asset checks.

Core Dagster groups:
- `listings_bronze`
- `listings_silver`
- `dq`

Initial source assets:
- `zillow_raw_listings`
- `redfin_raw_listings`
- `realtor_raw_listings`

Optional stubs (feature-flagged until source access is ready):
- `rightmove_raw_listings`
- `immoweb_raw_listings`

Canonical assets:
- `listings_canonical`
- `listing_price_history`

## 4. Data Model

### 4.1 Bronze Tables

Pattern: `bronze.listings_raw_<source>`

Suggested columns:
- `source_listing_id` (text, required)
- `payload_json` (jsonb, required)
- `ingested_at` (timestamptz, required)
- `run_id` (text, required)
- `content_hash` (text, required)

### 4.2 Silver Tables

`silver.listings` (canonical listing record):
- `listing_uid`
- `source`
- `source_listing_id`
- `address`
- `city`
- `country`
- `postal_code`
- `price`
- `currency`
- `property_type`
- `bedrooms`
- `bathrooms`
- `area_sqm`
- `days_on_market`
- `listed_at`
- `first_seen_at`
- `last_seen_at`
- `status`

`silver.listing_price_history`:
- `listing_uid`
- `observed_at`
- `price`
- `currency`
- `source`

## 5. Data Flow

Per run:
1. Extract from each enabled listing source.
2. Write raw records to matching `bronze` table.
3. Normalize/validate source payloads into canonical records.
4. Upsert canonical rows into `silver.listings`.
5. Append price deltas into `silver.listing_price_history`.
6. Emit data quality/freshness checks and run metadata.

## 6. Deduplication and Identity

MVP identity rules:
- Primary identity key: `(source, source_listing_id)`.
- `listing_uid` generated deterministically from source and source ID.

Future enhancement (not in MVP):
- Cross-source soft matching by normalized address + tolerance checks for area/bedrooms.

## 7. Reliability and Operations

Idempotency:
- Bronze dedup guard with `content_hash` + source ID windowing.
- Silver upsert keyed by `listing_uid`.

Failure isolation:
- One source failing does not block other source assets.
- Per-source retry policy (bounded retries with backoff).
- Failed records captured in `ops.ingestion_errors` for replay.

Observability:
- Materialization metadata: extracted count, inserted count, updated count, parse failure count.
- Run tags: source, environment, trigger type.

Scheduling:
- Default cron: every 5 minutes to align with freshness target.

Secrets and config:
- Source credentials from environment/secret manager.
- PostgreSQL connection via Dagster resource configuration.
- No credentials committed to repo.

## 8. Data Quality Checks

Dagster asset checks:
- Required fields present (`source_listing_id`, minimum location fields, `price`).
- Numeric sanity (`price > 0`, `area_sqm > 0` when present, `days_on_market >= 0`).
- Freshness SLA check on successful materialization recency.

## 9. Testing Strategy

Test categories:
- Unit tests for per-source normalization/mapping functions.
- Integration tests for PostgreSQL insert/upsert semantics.
- Asset tests for materialization and dependency behavior.
- Data quality tests for required-field and freshness assertions.

## 10. Rollout Plan

1. Scaffold Dagster project and PostgreSQL resource wiring.
2. Implement one source end-to-end (Zillow first).
3. Add additional sources behind feature flags.
4. Run 5-minute schedule in non-prod for 24h burn-in.
5. Promote schedule and alerting to production.

## 11. MVP Definition of Done

- At least one source ingests continuously into `bronze` and `silver`.
- Canonical fields required by business model are available in `silver.listings`.
- Asset checks pass or fail with clear operational visibility.
- Pipeline retries are safe and idempotent.

## 12. Verification Status

- Verified on branch `feat/dagster-listings-ingestion` with full test suite passing.
- Verified local Dagster materialization for core assets against temporary PostgreSQL.

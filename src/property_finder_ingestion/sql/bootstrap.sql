create schema if not exists bronze;
create schema if not exists silver;
create schema if not exists ops;

create table if not exists bronze.listings_raw_zillow (
  source_listing_id text not null,
  payload_json jsonb not null,
  ingested_at timestamptz not null default now(),
  run_id text not null,
  content_hash text not null
);

create table if not exists bronze.listings_raw_redfin (
  source_listing_id text not null,
  payload_json jsonb not null,
  ingested_at timestamptz not null default now(),
  run_id text not null,
  content_hash text not null
);

create table if not exists bronze.listings_raw_realtor (
  source_listing_id text not null,
  payload_json jsonb not null,
  ingested_at timestamptz not null default now(),
  run_id text not null,
  content_hash text not null
);

create table if not exists silver.listings (
  listing_uid text primary key,
  source text not null,
  source_listing_id text not null,
  address text,
  city text,
  country text,
  postal_code text,
  price numeric,
  currency text,
  property_type text,
  bedrooms integer,
  bathrooms numeric,
  area_sqm numeric,
  days_on_market integer,
  listed_at timestamptz,
  first_seen_at timestamptz,
  last_seen_at timestamptz,
  status text
);

create table if not exists silver.listing_price_history (
  listing_uid text not null,
  observed_at timestamptz not null default now(),
  price numeric not null,
  currency text,
  source text not null
);

create table if not exists ops.ingestion_errors (
  id bigserial primary key,
  source text not null,
  source_listing_id text,
  error_message text not null,
  payload_json jsonb,
  created_at timestamptz not null default now()
);

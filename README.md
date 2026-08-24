# geocoder

Geocode addresses via the Google Maps Geocoding API, with a local JSON cache.

Published for internal reuse across projects rather than as a supported open
source project. It is small and deliberately unclever: read a CSV of addresses,
clean and deduplicate them, fetch each one once, cache the full response, and
extract a Parquet table when you want structured output.

## Why the cache matters

The cache is the point. Geocoding is billed per request (roughly USD 5 per
1,000), and the same addresses recur across runs, across branches and across
projects. Responses are stored as one JSON file per deduplicated address, keyed
by a SHA-256 of the cleaned form, so re-running costs nothing and you keep
Google's full response rather than the three fields you happened to want first.

Treat a populated cache as an asset worth keeping, not a temp directory.

## Install

```bash
cargo install --git https://github.com/second-order-ai/geocoder --locked
```

## Use

```bash
export GOOGLE_MAPS_API_KEY=...          # or a .env file, or `op run`

geocoder geocode \
    --input addresses.csv \
    --cache-dir ./geocode_cache \
    --country SG \
    --concurrency 5

geocoder extract \
    --input addresses.csv \
    --cache-dir ./geocode_cache \
    --output geocoded.parquet
```

The input CSV needs an `address_raw` column. `--dry-run` reports what would be
fetched without calling the API; `--max-requests N` caps a run.

### `--country`

An ISO 3166-1 alpha-2 code. When set it applies both `region=` (a soft bias)
and `components=country:` (a **hard filter**), so an address outside that
country returns `ZERO_RESULTS`.

That hard filter is worth understanding before you set it. The country was
previously hardcoded, which made the tool quietly wrong rather than obviously
broken when pointed at a different country: every lookup came back
`ZERO_RESULTS`, which reads as "these addresses are bad" instead of "you asked
the wrong country". Omit `--country` to search globally.

## Credentials

The key is read from `GOOGLE_MAPS_API_KEY` and never written anywhere. Copy
`.env.example` to `.env` for local use — `.env` is gitignored — or keep the key
in a secret manager and inject it at invocation:

```bash
op run --env-file=.env.op -- geocoder geocode --country SG
```

Prefer injection over a file. A billed key on disk in a long-lived VM is the
kind of thing that outlives the project it was created for.

## Licence

MIT. See LICENSE.

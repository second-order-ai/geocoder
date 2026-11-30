# geocoder

Geocode addresses via the Google Maps Geocoding API, with a local JSON cache.

Published for internal reuse across projects rather than as a supported open
source project. It is small and deliberately unclever: read a CSV or Parquet
file of addresses, clean and deduplicate them, fetch each one once, cache the
full response, and extract a Parquet table when you want structured output.

## Why the cache matters

The cache is the point. Geocoding is billed per request (roughly USD 5 per
1,000), and the same addresses recur across runs, across branches and across
projects. Responses are stored as one JSON file per deduplicated address and
set of request parameters, so re-running costs nothing and you keep Google's
full response rather than the three fields you happened to want first.

Treat a populated cache as an asset worth keeping, not a temp directory.

### The cache key

The file name is a SHA-256 of the cleaned, upper-cased address (the "dedup
key") plus the request parameters that change Google's answer. Today that is
only `--country`, upper-cased. A run with `--country NZ` and a run without a
country therefore never share entries. They would otherwise give different
answers for the same address and the second run would silently reuse the
first.

With no country the key is exactly `sha256(dedup_key)`, as it was before
parameters existed, so a global cache from an earlier version still hits.
Caches made earlier with `--country NZ` used that same key and will not hit
now; they are not migrated.

Each cached file is Google's response with one added field, `_request`, that
records the parameters it was fetched with, for example
`"_request": {"country": "NZ"}` (`{}` for a global search). To add a request
parameter later, add a field to `RequestParams` in `src/address.rs`; the key
and `_request` both follow.

`_manifest.csv` in the cache directory is an append-only index of address to
file name, for people. Nothing reads it back.

### What is cached

Only final answers: `OK` and `ZERO_RESULTS`. Any other status
(`REQUEST_DENIED`, `INVALID_REQUEST`, `OVER_QUERY_LIMIT`, `UNKNOWN_ERROR`, a
network failure) is listed in the run summary and left uncached, so the next
run asks again. Error files written by earlier versions are ignored, and
fetched again, when the cache is read.

## Install

```bash
cargo install --git https://github.com/second-order-ai/geocoder --locked
```

## Use

```bash
export GOOGLE_MAPS_API_KEY=...          # or a .env file, or `op run`

geocoder geocode \
    --input addresses.parquet \
    --cache-dir ./geocode_cache \
    --country NZ \
    --concurrency 10 \
    --qps 40

geocoder extract \
    --input addresses.parquet \
    --cache-dir ./geocode_cache \
    --country NZ \
    --output geocoded.parquet
```

`extract` must be given the same `--country` as `geocode`, because the country
is part of the cache key. Both read it from `GEOCODER_COUNTRY` if the flag is
absent.

### Input

`--input` is a `.parquet` file or, for any other extension, a CSV. The address
is read from the column named by `--address-column` (default `address_raw`),
found by name, ignoring case and padding. If the column is missing the run
stops and lists the columns it found. Null, empty and whitespace-only values
are skipped. Parquet string columns may be `Utf8` or `LargeUtf8`, which is
what Polars writes.

### Before you spend money

`--dry-run` calls nothing and needs no API key. It prints the number of unique
addresses, how many are already cached, how many would be fetched (after
`--max-requests`), and the estimated cost at USD 5 per 1,000. It lists the
first 20 addresses to fetch; add `--verbose` to list them all. A real run
prints the same counts before it starts.

### Rate and memory

`--qps` (default 40) caps requests started per second; Google's default limit
is 50. `--concurrency` (default 5) caps requests in flight. The slower of the
two wins: at 40 per second and 200 ms a request you need about 8 in flight, so
raise `--concurrency` to reach the full rate. Retries count against the rate.
Addresses are started as earlier ones finish and responses go straight to the
cache, so memory does not grow with the number of addresses.

### Errors

`OVER_QUERY_LIMIT` and `UNKNOWN_ERROR` are retried up to three times with
backoff (1, 2 and 4 seconds). `REQUEST_DENIED` is treated as a problem with
the key, not the address: after the first one no further request is sent, the
run prints its summary and exits non-zero with Google's message. Any other
failure is reported and left uncached; the run still exits zero, so check the
"not cached" count in the summary.

The key is never written to a log or to the cache.

### Output

`extract` writes one row per distinct input `address_raw`, in order of first
appearance, so you can join back on your own column exactly. Different
spellings of one address (case, spacing, trailing punctuation) get separate
rows with the same `dedup_key` and the same result. Rows for null or empty
inputs are not written. An address with no cache entry is kept, with
`geocode_status` of `NOT_CACHED` and the result columns null.

| column | type | meaning |
| --- | --- | --- |
| `address_raw` | string | the input value, unchanged |
| `address_clean` | string | whitespace collapsed, trailing punctuation removed |
| `google_formatted_address` | string, null | Google's formatted address |
| `latitude`, `longitude` | double, null | WGS84, first result |
| `location_type` | string, null | `ROOFTOP`, `RANGE_INTERPOLATED`, ... |
| `place_id` | string, null | Google place ID |
| `geocode_status` | string | `OK`, `ZERO_RESULTS` or `NOT_CACHED` (an older error response shows as it was cached) |
| `geocoded_at` | string | time of extraction, not of the API call; empty for `NOT_CACHED` |
| `cache_hash` | string | cache file name, without `.json` |
| `dedup_key` | string | cleaned, upper-cased address; the cache key before parameters |
| `partial_match` | bool, null | Google's `partial_match` flag on the first result (false when absent); null with no result |
| `result_types` | string, null | the first result's types, comma-joined |
| `n_results` | int32, null | number of results returned; null for `NOT_CACHED` |
| `street_number`, `route`, `sublocality`, `locality`, `administrative_area_level_1`, `postal_code`, `country` | string, null | `long_name` of the first result's address component with that type |

Everything except `n_results` comes from the first result only. Google's
`sublocality` type is separate from `sublocality_level_1`; only the former is
read. The columns are in the order shown, existing ones first.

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

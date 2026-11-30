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
key") plus the request parameters that change Google's answer. Today those are
`--country`, upper-cased, and the row's bounds (`--bounds` or
`--bounds-column`), written as `S,W,N,E` with the numbers as Rust prints them
(`-41.40` and `-41.4` are the same). A run with `--country NZ` and a run without
a country, or the same address with and without bounds, or with two different
bounds, therefore never share entries. They would otherwise give different
answers for the same address and the second run would silently reuse the
first.

With no country and no bounds the key is exactly `sha256(dedup_key)`, as it was
before parameters existed, so a global cache from an earlier version still hits.
Adding a bounds to a run changes the key, so addresses cached without one are
fetched again; the same holds for a country.
Caches made earlier with `--country NZ` used that same key and will not hit
now; they are not migrated.

Each cached file is Google's response with one added field, `_request`, that
records the parameters it was fetched with and when, for example
`"_request": {"country": "NZ", "bounds": "-41.4,174.6,-41.1,175.2", "requested_at": "2026-11-30T21:46:49Z"}`
(no `country` for a global search, no `bounds` when none was set). `requested_at` is UTC and is not part of the
key. To add a request
parameter later, add a field to `RequestParams` in `src/address.rs`; the key
and `_request` both follow.

`_manifest.csv` in the cache directory is an append-only index of address to
file name, for people. Nothing reads it back.

### What is cached

Only final answers: `OK` and `ZERO_RESULTS`. Any other status
(`REQUEST_DENIED`, `OVER_DAILY_LIMIT`, `INVALID_REQUEST`, `OVER_QUERY_LIMIT`, `UNKNOWN_ERROR`, a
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

`extract` must be given the same `--country`, `--bounds` and `--bounds-column`
as `geocode`, because they are part of the cache key. The country is also read
from `GEOCODER_COUNTRY` if the flag is absent.

Free text with a business name, such as "The Warehouse Upper Hutt 84 Queen
Street", is better served by the Places API; see [Places](#places).

### Input

`--input` is a `.parquet` file or, for any other extension, a CSV. The address
is read from the column named by `--address-column` (default `address_raw`),
found by name, ignoring case and padding. If the column is missing the run
stops and lists the columns it found. Null, empty and whitespace-only values
are skipped. Parquet string columns may be `Utf8` or `LargeUtf8`, which is
what Polars writes.

The optional bounds column (`--bounds-column`, or `--bias-column` for `places`)
is read the same way: a string `S,W,N,E`. A null or blank value means "use the
`--bounds` flag, if any". Any other value that is not four numbers in range
stops the run before anything is sent, with a message naming the row's address.

Rows are deduplicated on the address **and** its bounds: the same address with
two different bounds is two requests.

### `--bounds` and `--bounds-column`

`--bounds S,W,N,E` (south latitude, west longitude, north latitude, east
longitude, decimal degrees) sends Google's `bounds=S,W|N,E` parameter, a
viewport that **biases** the result toward that area. It is soft: a better
match outside the viewport can still win, unlike the `--country` filter. It
stands in for a city name in the text, which made Google fall back to the city
centre or pick a same-named street in the wrong town. `--bounds-column NAME`
reads the viewport per row from the input, in the same format, and a row's
value overrides the flag. Negative values work on the command line
(`--bounds -41.4,174.6,-41.1,175.2`); in a CSV, quote the value, since it
contains commas.

Bounds are part of the cache key and recorded in `_request`, so a bounded and
an unbounded run never share entries. See
https://developers.google.com/maps/documentation/geocoding/requests-geocoding.

### Before you spend money

`--dry-run` calls nothing and needs no API key. It prints the number of unique
addresses, how many are already cached, how many would be fetched (after
`--max-requests`), and the estimated cost at USD 5 per 1,000. It lists the
first 20 addresses to fetch; add `--verbose` to list them all. A real run
prints the same counts before it starts.

### Rate and memory

`--qps` (default 40) caps requests started per second; Google's default limit
is 50. `--concurrency` (default 10) caps requests in flight. The slower of the
two wins: at 40 per second and 200 ms a request you need about 8 in flight,
so 10 reaches the full rate unless Google is slower than that; raise it if so. Retries count against the rate.
Addresses are started as earlier ones finish and responses go straight to the
cache, so memory does not grow with the number of addresses.

### Errors and exit codes

`OVER_QUERY_LIMIT` and `UNKNOWN_ERROR` are retried up to three times with
backoff (1, 2 and 4 seconds).

`REQUEST_DENIED` and `OVER_DAILY_LIMIT` (which Google uses for a missing or
invalid key, billing not enabled, a usage cap reached or a bad payment method)
are problems with the whole run, not the address. A failure to write the cache
is too, because every further request would be paid for and lost. After the
first of these no further request is sent, the run prints its summary and
exits non-zero with the message.

| exit code | meaning |
| --- | --- |
| 0 | every address is cached |
| 1 | the run stopped early (one of the fatal cases above), or any other error such as a missing key or unreadable input |
| 2 | the run finished, but at least one address is uncached: retries ran out, Google refused the address (`INVALID_REQUEST`), or no response came back. Run it again to retry them |

If both apply, 1 wins. Addresses skipped by `--max-requests` are not
failures. The summary lists the first 20 uncached addresses with their status.

The key is never written to a log or to the cache.

### Output

`extract` writes one row per distinct (`address_raw`, bounds), in order of first
appearance, so you can join back on your own columns exactly. Different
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
| `geocoded_at` | string | when the API call was made (`_request.requested_at`); for entries cached before that was recorded, the cache file's modified time; empty for `NOT_CACHED` |
| `cache_hash` | string | cache file name, without `.json` |
| `dedup_key` | string | cleaned, upper-cased address; the cache key before parameters |
| `partial_match` | bool, null | Google's `partial_match` flag on the first result (false when absent); null with no result |
| `result_types` | string, null | the first result's types, comma-joined |
| `n_results` | int32, null | number of results returned; null for `NOT_CACHED` |
| `street_number`, `route`, `sublocality`, `locality`, `administrative_area_level_1`, `postal_code`, `country` | string, null | `long_name` of the first result's address component with that type |
| `bounds` | string, null | the viewport the row was asked with, `S,W,N,E` (its own, else `--bounds`); null for none |
| `source` | string | `geocoding` (`places` in the `extract-places` output) |

Everything except `n_results` comes from the first result only. Google's
`sublocality` type is separate from `sublocality_level_1`; only the former is
read. The columns are in the order shown, existing ones first. `extract-places` writes
exactly these columns in this order (see [Places](#places)), so the two outputs
stack.

### `--country`

An ISO 3166-1 alpha-2 code. When set it applies both `region=` (a soft bias)
and `components=country:` (a **hard filter**), so an address outside that
country returns `ZERO_RESULTS`.

That hard filter is worth understanding before you set it. The country was
previously hardcoded, which made the tool quietly wrong rather than obviously
broken when pointed at a different country: every lookup came back
`ZERO_RESULTS`, which reads as "these addresses are bad" instead of "you asked
the wrong country". Omit `--country` to search globally.

## Places

`places` finds a business by name, with the Places API (New), which understands
"The Warehouse Upper Hutt 84 Queen Street" in a way the Geocoding API does not.
It is two calls per query, both cached like geocoding:

```bash
geocoder places \
    --input sites.parquet --bias-column bounds \
    --cache-dir ./geocode_cache --country NZ \
    --concurrency 10 --qps 40

geocoder extract-places \
    --input sites.parquet --bias-column bounds \
    --cache-dir ./geocode_cache --country NZ \
    --output places.parquet
```

`--bias S,W,N,E` and `--bias-column NAME` are `--bounds` and `--bounds-column`
for this mode: a rectangle that ranks places inside it higher without excluding
others. `--country NZ` is sent as `regionCode: "nz"`; omit `--country` and no
region is sent, so pass it for New Zealand data. `extract-places` must be given
the same `--country`, `--bias` and `--bias-column`. `--concurrency`, `--qps`,
`--max-requests` (applied to each step), `--dry-run` and `--verbose` work as for
`geocode`.

1. **Text Search (New)**: `POST https://places.googleapis.com/v1/places:searchText`
   with body `{"textQuery", "regionCode", "locationBias": {"rectangle": {"low":
   {"latitude": S, "longitude": W}, "high": {"latitude": N, "longitude": E}}}}`.
2. **Place Details (New)**: `GET https://places.googleapis.com/v1/places/{id}`
   for the first place the search returned.

Docs: https://developers.google.com/maps/documentation/places/web-service/text-search
and https://developers.google.com/maps/documentation/places/web-service/place-details.

### Field masks, and why

Places bills by the fields you ask for, through the `X-Goog-FieldMask` header,
and there is no default mask. The tool asks for as little as it needs:

| call | mask | SKU |
| --- | --- | --- |
| Text Search | `places.id` | Text Search Essentials (IDs Only): no charge, unlimited free cap |
| Place Details | `id,location,formattedAddress,addressComponents,types` | Place Details Essentials: USD 5 per 1,000 after 10,000 free a month |

`id` is Essentials (IDs Only); `location`, `formattedAddress`,
`addressComponents` and `types` are all listed under Place Details Essentials on
the place-details page. `displayName` is Pro and is not requested, nor is any
other Pro or Enterprise field. Adding one to the mask moves every call to a
dearer SKU. Prices: https://developers.google.com/maps/billing-and-pricing/pricing.
The free 10,000 is per month and per account, so `--dry-run` shows the cost
both before the free calls and with none of them used.

`--dry-run` prints the searches to make (free), and the details calls still to
make: the known ones, from searches already cached, and up to one more per
search still to run (several queries can find one place, so it is an upper
bound).

### Cache

Under `--cache-dir`, in two folders, one JSON file per key, with `_request`
recorded as for geocoding:

- `places_search/`: the Text Search response, keyed like an address (the query
  plus country and bias). `{"places": [{"id": ...}]}`, or `{}` when nothing was
  found. An empty answer is a final answer and is cached, as `ZERO_RESULTS` is.
- `places_details/`: the Place Details response, keyed on the place id only. A
  re-run, or another query that finds the same place, does not fetch it again.

Only final answers are cached; errors are not.

### Errors and exit codes

The Places API reports errors as an HTTP status with a JSON `error` object, not
a `status` field. 403 (no permission, API not enabled) and 401, or a 400 for an
invalid key, stop the run at once, as `REQUEST_DENIED` does. 429 (quota
exhausted) and 5xx are retried three times with backoff; a 429 that persists
stops the run, a 5xx leaves that query uncached. Any other error (a bad
request, an unknown place) leaves that query uncached. The exit codes are the
same: 0 all cached, 1 the run stopped early or another error, 2 finished with
queries uncached.

### Output of `extract-places`

The same columns as `extract`, so the two can be stacked, with `source` =
`places`:

- `address_raw` is the text query and `bounds` the bias.
- `latitude`, `longitude` are `location`; `google_formatted_address` is
  `formattedAddress`; `place_id` is the place's `id`; `result_types` is `types`,
  comma-joined; the address components are parsed as for geocoding, from the
  `longText` of `addressComponents`.
- `n_results` is how many places the search returned (Google returns up to 20).
  Everything else comes from the first one.
- `geocode_status` is `OK` (a place was found and its details are cached),
  `ZERO_RESULTS` (the search found nothing) or `NOT_CACHED` (the search, or the
  details of the place it found, are not cached yet).
- `location_type` and `partial_match` are always null: Places does not return them.
- `geocoded_at` is when the details were fetched (the search, for
  `ZERO_RESULTS`); `cache_hash` is the search's cache file name.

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

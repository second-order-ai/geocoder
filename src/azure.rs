//! Azure Maps (TomTom data) as a second, independent provider.
//!
//! Two modes, two endpoints (see the README for why):
//! - `address`: Search **2026-01-01**, `GET {base}/geocode`. Structured
//!   (`addressLine` + `countryRegion`) when a country is given, otherwise free
//!   text (`query`); the bounds go as `bbox=W,S,E,N`, a soft bias.
//!   https://learn.microsoft.com/en-us/rest/api/maps/search/get-geocoding?view=rest-maps-2026-01-01
//! - `poi`: Search **1.0**, `GET {base}/search/poi/json`. The 2026-01-01
//!   version has no POI search, so this is the only endpoint that finds a
//!   business by name. `countrySet` filters; the centre of the bounds goes as
//!   `lat`/`lon`, a soft bias.
//!   https://learn.microsoft.com/en-us/rest/api/maps/search/get-search-poi?view=rest-maps-1.0
//!
//! The key goes in the `subscription-key` header, marked sensitive, never in
//! the URL, so no URL, error or log can carry it.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use futures::stream::{self, StreamExt};
use reqwest::header::{HeaderValue, RETRY_AFTER};
use reqwest::Client;
use serde_json::Value;
use tracing::{debug, error, info, warn};

use crate::address::{cache_hash, Bounds, RequestParams};
use crate::cache;
use crate::extract::{extract_rows, geocoded_at, not_cached};
use crate::geocode::{BatchSummary, Failure, Outcome};
use crate::pacer::Pacer;
use crate::types::{AddressInput, AzureFields, GeocodedAddress, Row};

pub const DEFAULT_BASE_URL: &str = "https://atlas.microsoft.com";
pub const GEOCODE_API_VERSION: &str = "2026-01-01";
pub const POI_API_VERSION: &str = "1.0";
/// Results asked for per request (Azure's default for geocoding). Only the
/// first is extracted; the count goes in `n_results`.
const TOP: &str = "5";

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Mode {
    /// Address geocoding (Search 2026-01-01 `/geocode`)
    Address,
    /// Business name with a location bias (Search 1.0 `/search/poi/json`)
    Poi,
}

impl Mode {
    /// Cache folder under `--cache-dir`.
    pub fn dir_name(self) -> &'static str {
        match self {
            Mode::Address => "azure_address",
            Mode::Poi => "azure_poi",
        }
    }

    /// Provider, mode and API version, prefixed to the dedup key before
    /// hashing, so an Azure entry can never share a file with a Google one,
    /// nor an address answer with a POI one, nor one API version with another.
    fn key_prefix(self) -> String {
        match self {
            Mode::Address => format!("azure/address/geocode-{GEOCODE_API_VERSION}"),
            Mode::Poi => format!("azure/poi/search-{POI_API_VERSION}"),
        }
    }

    fn path(self) -> &'static str {
        match self {
            Mode::Address => "/geocode",
            Mode::Poi => "/search/poi/json",
        }
    }

    /// The value of the `source` column.
    pub fn source(self) -> &'static str {
        match self {
            Mode::Address => "azure_address",
            Mode::Poi => "azure_poi",
        }
    }

    /// Where the results are in the response: GeoJSON `features`, or `results`.
    fn results(self, json: &Value) -> Option<&Vec<Value>> {
        match self {
            Mode::Address => json["features"].as_array(),
            Mode::Poi => json["results"].as_array(),
        }
    }
}

pub fn cache_dir_for(cache_dir: &Path, mode: Mode) -> PathBuf {
    cache_dir.join(mode.dir_name())
}

/// Cache file name (without `.json`) of one query.
pub fn azure_hash(mode: Mode, dedup_key: &str, params: &RequestParams) -> String {
    cache_hash(&format!("{}\n{}", mode.key_prefix(), dedup_key), params)
}

fn hash_of(mode: Mode, a: &AddressInput, run: &RequestParams) -> String {
    azure_hash(mode, &a.dedup_key, &a.params(run))
}

/// The query-string pairs of one request.
pub fn query_pairs(mode: Mode, text: &str, country: Option<&str>, bounds: Option<&Bounds>) -> Vec<(&'static str, String)> {
    let mut q: Vec<(&'static str, String)> = Vec::new();
    match mode {
        Mode::Address => {
            q.push(("api-version", GEOCODE_API_VERSION.into()));
            q.push(("top", TOP.into()));
            // With `query`, Azure accepts only bbox, coordinates, view and top
            // (a country is a 400), so a country needs the structured form.
            match country {
                Some(cc) => {
                    q.push(("addressLine", text.into()));
                    q.push(("countryRegion", cc.to_uppercase()));
                }
                None => q.push(("query", text.into())),
            }
            if let Some(b) = bounds {
                // lon1,lat1,lon2,lat2
                q.push(("bbox", format!("{},{},{},{}", b.west, b.south, b.east, b.north)));
            }
        }
        Mode::Poi => {
            q.push(("api-version", POI_API_VERSION.into()));
            q.push(("query", text.into()));
            q.push(("limit", TOP.into()));
            if let Some(cc) = country {
                q.push(("countrySet", cc.to_uppercase()));
            }
            if let Some(b) = bounds {
                // Centre only, no radius: a radius would exclude, not bias.
                let lat = (b.south + b.north) / 2.0;
                let east = if b.west > b.east { b.east + 360.0 } else { b.east };
                let mut lon = (b.west + east) / 2.0;
                if lon > 180.0 {
                    lon -= 360.0;
                }
                let six = |x: f64| ((x * 1e6).round() / 1e6).to_string();
                q.push(("lat", six(lat)));
                q.push(("lon", six(lon)));
            }
        }
    }
    q
}

/// The cached response in `dir/{hash}.json`, if there is one.
pub fn read_cached(dir: &Path, hash: &str) -> Option<Value> {
    let text = std::fs::read_to_string(dir.join(format!("{hash}.json"))).ok()?;
    serde_json::from_str(&text).ok().filter(Value::is_object)
}

/// Addresses with no cache entry.
pub fn plan(mode: Mode, addresses: &[AddressInput], cache_dir: &Path, params: &RequestParams) -> Vec<AddressInput> {
    let dir = cache_dir_for(cache_dir, mode);
    addresses
        .iter()
        .filter(|a| read_cached(&dir, &hash_of(mode, a, params)).is_none())
        .cloned()
        .collect()
}

struct ApiError {
    status: String,
    message: String,
}

pub struct AzureClient {
    api_key: String,
    mode: Mode,
    params: RequestParams,
    client: Client,
    concurrency: usize,
    pacer: Pacer,
    base_url: String,
    retry_base: Duration,
    fatal: OnceLock<String>,
    /// Requests sent, retries included.
    requests: AtomicUsize,
    /// 429 responses received.
    throttled: AtomicUsize,
}

/// A 429 or 5xx is retried this many times before the query is given up.
const MAX_RETRIES: u32 = 5;

impl AzureClient {
    pub fn new(api_key: String, mode: Mode, concurrency: usize, qps: u32, country: Option<String>) -> Self {
        Self {
            api_key,
            mode,
            params: RequestParams::new(country.as_deref()),
            client: Client::builder().timeout(Duration::from_secs(30)).build().expect("failed to build HTTP client"),
            concurrency,
            pacer: Pacer::new(qps),
            base_url: DEFAULT_BASE_URL.to_string(),
            retry_base: Duration::from_millis(500),
            fatal: OnceLock::new(),
            requests: AtomicUsize::new(0),
            throttled: AtomicUsize::new(0),
        }
    }

    /// Send requests to another server, such as a fake one in tests. The URL
    /// replaces `https://atlas.microsoft.com`.
    pub fn with_base_url(mut self, base_url: String) -> Self {
        self.base_url = base_url.trim_end_matches('/').to_string();
        self
    }

    #[cfg(test)]
    fn with_retry_base(mut self, retry_base: Duration) -> Self {
        self.retry_base = retry_base;
        self
    }

    pub fn requests(&self) -> usize {
        self.requests.load(Ordering::Relaxed)
    }

    pub fn throttled(&self) -> usize {
        self.throttled.load(Ordering::Relaxed)
    }

    fn stop(&self, message: String) {
        if self.fatal.set(message.clone()).is_ok() {
            error!("{} — stopping, no further request will be sent", message);
        }
    }

    /// Keep the key out of anything Azure echoes back.
    fn redact(&self, text: &str) -> String {
        text.replace(&self.api_key, "[redacted]")
    }

    /// One paced request with retries. 401/403 (bad key, no access) stop the
    /// run; 429 and 5xx are retried with backoff (honouring `Retry-After`),
    /// and a 429 that outlasts the retries stops the run; any other error
    /// fails that query only.
    async fn send(&self, query: &[(&'static str, String)]) -> Result<Option<Value>, ApiError> {
        let url = format!("{}{}", self.base_url, self.mode.path());
        let mut key = HeaderValue::from_str(&self.api_key)
            .map_err(|_| ApiError { status: "ERROR".into(), message: "the key is not a valid header value".into() })?;
        key.set_sensitive(true);
        let mut retries = 0u32;
        loop {
            if self.fatal.get().is_some() {
                return Ok(None);
            }
            self.pacer.wait().await;
            if self.fatal.get().is_some() {
                return Ok(None);
            }
            self.requests.fetch_add(1, Ordering::Relaxed);
            let transport = |e: reqwest::Error| ApiError { status: "ERROR".into(), message: self.redact(&e.without_url().to_string()) };
            let response = self
                .client
                .get(&url)
                .query(query)
                .header("subscription-key", key.clone())
                .send()
                .await
                .map_err(transport)?;
            let code = response.status().as_u16();
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(Duration::from_secs);
            let text = response.text().await.map_err(transport)?;
            let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if (200..300).contains(&code) {
                if self.mode.results(&body).is_none() {
                    return Err(ApiError { status: "ERROR".into(), message: "response had no results list".into() });
                }
                return Ok(Some(body));
            }

            let error = &body["error"];
            let status = format!("HTTP {code} {}", error["code"].as_str().unwrap_or("")).trim().to_string();
            let message = self.redact(error["message"].as_str().unwrap_or("(no message)"));
            match code {
                401 | 403 => self.stop(format!("{status}: {message}")),
                429 | 500..=599 => {
                    if code == 429 {
                        self.throttled.fetch_add(1, Ordering::Relaxed);
                    }
                    retries += 1;
                    if retries > MAX_RETRIES {
                        if code == 429 {
                            self.stop(format!("{status}: {message} (after {MAX_RETRIES} retries)"));
                        }
                        return Err(ApiError { status, message });
                    }
                    let backoff = retry_after.unwrap_or(self.retry_base * 2u32.pow(retries));
                    warn!("{}, retrying in {:?} (attempt {}/{})", status, backoff, retries, MAX_RETRIES);
                    tokio::time::sleep(backoff).await;
                    continue;
                }
                _ => {}
            }
            return Err(ApiError { status, message });
        }
    }

    /// Fetch one query and cache the answer. An empty result list is a final
    /// answer (`Zero`) and is cached, like ZERO_RESULTS.
    async fn fetch_one(&self, address: AddressInput, cache_dir: &Path) -> Outcome {
        let query = query_pairs(self.mode, &address.address_clean, self.params.country.as_deref(), address.bounds.as_ref());
        debug!("Azure {:?}: {}", self.mode, address.address_clean);
        let json = match self.send(&query).await {
            Ok(Some(json)) => json,
            Ok(None) => return Outcome::NotSent,
            Err(e) => {
                error!("{}: {} ({})", e.status, address.address_raw, e.message);
                return Outcome::Failed(Failure { address_raw: address.address_raw, status: e.status, message: e.message });
            }
        };
        let params = address.params(&self.params);
        let hash = hash_of(self.mode, &address, &self.params);
        let saved = cache::save_response(&cache_dir_for(cache_dir, self.mode), &address.dedup_key, &hash, &address.address_raw, &json, &params);
        if let Err(e) = saved {
            self.stop(format!("could not write the cache: {e}"));
            return Outcome::Failed(Failure { address_raw: address.address_raw, status: "CACHE_WRITE_FAILED".into(), message: e.to_string() });
        }
        if self.mode.results(&json).is_some_and(|r| r.is_empty()) { Outcome::Zero } else { Outcome::Ok }
    }

    /// Fetch every query with no cache entry, caching each answer as it
    /// arrives. `max_requests` caps how many are tried.
    pub async fn run(&self, addresses: &[AddressInput], cache_dir: &Path, max_requests: Option<usize>) -> BatchSummary {
        let mut todo = plan(self.mode, addresses, cache_dir, &self.params);
        if let Some(m) = max_requests {
            todo.truncate(m);
        }
        let total = todo.len();
        info!("Azure {:?}: {} queries (concurrency {}, at most {:?} between requests)", self.mode, total, self.concurrency, self.pacer.min_gap);
        let mut summary = BatchSummary::default();
        let mut outcomes = stream::iter(todo).map(|a| self.fetch_one(a, cache_dir)).buffer_unordered(self.concurrency);
        let mut done = 0;
        while let Some(outcome) = outcomes.next().await {
            match outcome {
                Outcome::Ok => summary.ok += 1,
                Outcome::Zero => summary.zero += 1,
                Outcome::Failed(f) => summary.failed.push(f),
                Outcome::NotSent => summary.not_sent += 1,
            }
            done += 1;
            if done % 500 == 0 || done == total {
                info!(
                    "Progress: {}/{} (OK: {}, ZERO: {}, ERR: {}, 429s so far: {})",
                    done, total, summary.ok, summary.zero, summary.failed.len(), self.throttled()
                );
            }
        }
        summary.fatal = self.fatal.get().cloned();
        summary
    }
}

// ---------------------------------------------------------------------------
// Extract
// ---------------------------------------------------------------------------

fn text(v: &Value) -> Option<String> {
    v.as_str().filter(|s| !s.is_empty()).map(String::from)
}

fn join(v: &Value) -> Option<String> {
    let parts: Vec<&str> = v.as_array()?.iter().filter_map(Value::as_str).collect();
    (!parts.is_empty()).then(|| parts.join(","))
}

/// Azure's precision, as Google's `location_type` words, so the two can be
/// compared. Search 2026-01-01 says how the point was computed
/// (`calculationMethod`) and what it resolved to (`type`); Search 1.0 only
/// has the type. Google's words are: ROOFTOP (a precise address),
/// RANGE_INTERPOLATED (between two points), GEOMETRIC_CENTER (a street or a
/// region's line or centre), APPROXIMATE (anything coarser). A POI has no
/// Google equivalent and stays null, as in the Places output.
pub fn location_type(azure_type: &str, calculation_method: Option<&str>) -> Option<&'static str> {
    Some(match (azure_type, calculation_method) {
        ("POI", _) => return None,
        // Search 2026-01-01 addresses carry a method.
        ("Address", Some("Rooftop")) | ("Point Address", _) => "ROOFTOP",
        ("Address", Some("Interpolation" | "InterpolationOffset")) | ("Address Range", _) => "RANGE_INTERPOLATED",
        ("Address", Some("Parcel")) => "GEOMETRIC_CENTER",
        ("Address", _) => "ROOFTOP",
        ("RoadBlock" | "RoadIntersection" | "Street" | "Cross Street", _) => "GEOMETRIC_CENTER",
        _ => "APPROXIMATE",
    })
}

/// Parse a cached response into a row. Result fields come from the first
/// result; `n_results` counts them.
pub fn parse_response(mode: Mode, a: &AddressInput, hash: &str, at: &str, json: &Value) -> GeocodedAddress {
    let results = mode.results(json);
    let mut parsed = GeocodedAddress {
        geocode_status: if results.is_some_and(|r| !r.is_empty()) { "OK" } else { "ZERO_RESULTS" }.to_string(),
        geocoded_at: at.to_string(),
        n_results: results.map(|r| r.len() as i32),
        ..not_cached(a, hash.to_string())
    };
    let Some(first) = results.and_then(|r| r.first()) else {
        return parsed;
    };
    let mut az = AzureFields::default();
    match mode {
        Mode::Address => {
            let p = &first["properties"];
            let addr = &p["address"];
            // Display point, which is also the feature's own geometry.
            let point = p["geocodePoints"]
                .as_array()
                .and_then(|pts| pts.iter().find(|pt| pt["usageTypes"].as_array().is_some_and(|u| u.iter().any(|u| u == "Display"))))
                .map(|pt| &pt["geometry"]["coordinates"])
                .unwrap_or(&first["geometry"]["coordinates"]);
            parsed.longitude = point[0].as_f64();
            parsed.latitude = point[1].as_f64();
            parsed.google_formatted_address = text(&addr["formattedAddress"]);
            parsed.street_number = text(&addr["streetNumber"]);
            parsed.route = text(&addr["streetName"]);
            parsed.sublocality = text(&addr["neighborhood"]);
            parsed.locality = text(&addr["locality"]);
            parsed.administrative_area_level_1 = text(&addr["adminDistricts"][0]["name"]).or_else(|| text(&addr["adminDistricts"][0]["shortName"]));
            parsed.postal_code = text(&addr["postalCode"]);
            parsed.country = text(&addr["countryRegion"]["name"]);
            parsed.place_id = text(&first["id"]);
            parsed.partial_match = Some(p["matchCodes"].as_array().is_some_and(|m| m.iter().any(|m| m == "UpHierarchy")));
            parsed.result_types = text(&p["type"]);
            az.azure_type = text(&p["type"]);
            az.azure_confidence = text(&p["confidence"]);
            az.azure_match_codes = join(&p["matchCodes"]);
            az.azure_calculation_method = text(&p["geocodePoints"][0]["calculationMethod"]);
            parsed.location_type = az.azure_type.as_deref().and_then(|t| location_type(t, az.azure_calculation_method.as_deref())).map(String::from);
        }
        Mode::Poi => {
            let addr = &first["address"];
            parsed.latitude = first["position"]["lat"].as_f64();
            parsed.longitude = first["position"]["lon"].as_f64();
            parsed.google_formatted_address = text(&addr["freeformAddress"]);
            parsed.street_number = text(&addr["streetNumber"]);
            parsed.route = text(&addr["streetName"]);
            parsed.sublocality = text(&addr["municipalitySubdivision"]);
            // `municipality` is the city, but for some results a comma-separated
            // list of nearby ones; then take `localName`.
            parsed.locality = text(&addr["municipality"]).filter(|m| !m.contains(',')).or_else(|| text(&addr["localName"]));
            parsed.administrative_area_level_1 = text(&addr["countrySubdivision"]);
            parsed.postal_code = text(&addr["postalCode"]);
            parsed.country = text(&addr["country"]);
            parsed.place_id = text(&first["id"]);
            parsed.result_types = join(&first["poi"]["categories"]);
            az.azure_type = text(&first["type"]);
            az.azure_score = first["score"].as_f64();
            az.poi_name = text(&first["poi"]["name"]);
            az.poi_categories = join(&first["poi"]["categories"]);
            parsed.location_type = az.azure_type.as_deref().and_then(|t| location_type(t, None)).map(String::from);
        }
    }
    parsed.azure = Some(az);
    parsed
}

/// Extract the cached Azure results for the rows of the input file, with the
/// columns of [`crate::extract::extract_geocoded`] plus the Azure ones.
/// `params` must be the run's (`--country`); each row adds its bounds.
pub fn extract_azure(rows: Vec<Row>, mode: Mode, cache_dir: &Path, output_path: &Path, params: &RequestParams) -> anyhow::Result<Vec<GeocodedAddress>> {
    let dir = cache_dir_for(cache_dir, mode);
    extract_rows(rows, mode.source(), output_path, |a| {
        let hash = hash_of(mode, a, params);
        let Some(json) = read_cached(&dir, &hash) else {
            return Ok(not_cached(a, hash));
        };
        let at = geocoded_at(&json, &dir.join(format!("{hash}.json")));
        Ok(parse_response(mode, a, &hash, &at, &json))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use tempfile::TempDir;

    const AKL: &str = "-37.45,174.3,-36.35,175.35";
    const KEY: &str = "SECRET-test-key-123";

    const ADDRESS_HIT: &str = include_str!("../fixtures/azure_address_hit.json");
    const ADDRESS_UPHIERARCHY: &str = include_str!("../fixtures/azure_address_uphierarchy.json");
    const ADDRESS_ZERO: &str = include_str!("../fixtures/azure_address_zero.json");
    const POI_HIT: &str = include_str!("../fixtures/azure_poi_hit.json");
    const POI_ZERO: &str = include_str!("../fixtures/azure_poi_zero.json");

    fn address(raw: &str, bounds: Option<&str>) -> AddressInput {
        AddressInput {
            address_raw: raw.into(),
            address_clean: crate::address::clean_address(raw),
            dedup_key: crate::address::dedup_key(raw),
            bounds: bounds.map(|b| b.parse().unwrap()),
        }
    }

    fn client(addr: &str, mode: Mode) -> AzureClient {
        AzureClient::new(KEY.into(), mode, 3, 1000, Some("NZ".into()))
            .with_base_url(format!("http://{addr}"))
            .with_retry_base(Duration::from_millis(1))
    }

    fn json(s: &str) -> Value {
        serde_json::from_str(s).unwrap()
    }

    fn files(dir: &Path) -> usize {
        std::fs::read_dir(dir).map_or(0, |d| d.filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "json")).count())
    }

    fn error(code: u16, name: &str) -> (u16, String) {
        (code, serde_json::json!({ "error": { "code": name, "message": format!("{name} message") } }).to_string())
    }

    // ── request building ──────────────────────────────────────────────

    #[test]
    fn address_with_a_country_is_structured_with_a_bbox_in_lon_lat_order() {
        let q = query_pairs(Mode::Address, "1 Accent Drive", Some("nz"), Some(&AKL.parse().unwrap()));
        let get = |k: &str| q.iter().find(|(n, _)| *n == k).map(|(_, v)| v.as_str());
        assert_eq!(get("api-version"), Some("2026-01-01"));
        assert_eq!(get("addressLine"), Some("1 Accent Drive"));
        assert_eq!(get("countryRegion"), Some("NZ"));
        assert_eq!(get("bbox"), Some("174.3,-37.45,175.35,-36.35"));
        assert_eq!(get("query"), None, "query and countryRegion cannot be combined");
    }

    #[test]
    fn address_without_a_country_is_free_text() {
        let q = query_pairs(Mode::Address, "1 Accent Drive", None, None);
        assert!(q.contains(&("query", "1 Accent Drive".to_string())));
        assert!(q.iter().all(|(n, _)| *n != "countryRegion" && *n != "bbox"));
    }

    #[test]
    fn poi_biases_on_the_centre_of_the_bounds_and_filters_on_country() {
        let q = query_pairs(Mode::Poi, "Westfield", Some("NZ"), Some(&AKL.parse().unwrap()));
        let get = |k: &str| q.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone());
        assert_eq!(get("api-version").as_deref(), Some("1.0"));
        assert_eq!(get("countrySet").as_deref(), Some("NZ"));
        assert!((get("lat").unwrap().parse::<f64>().unwrap() + 36.9).abs() < 1e-9);
        assert!((get("lon").unwrap().parse::<f64>().unwrap() - 174.825).abs() < 1e-9);
        assert_eq!(get("radius"), None, "a radius would exclude rather than bias");
    }

    #[test]
    fn the_cache_key_differs_by_provider_mode_and_params() {
        let a = address("1 Accent Drive", Some(AKL));
        let p = RequestParams::new(Some("NZ"));
        let google = a.cache_hash(&p);
        let (addr, poi) = (hash_of(Mode::Address, &a, &p), hash_of(Mode::Poi, &a, &p));
        assert_ne!(addr, google);
        assert_ne!(poi, google);
        assert_ne!(addr, poi);
        assert_ne!(addr, hash_of(Mode::Address, &address("1 Accent Drive", None), &p));
        assert_eq!(addr, hash_of(Mode::Address, &address("1  ACCENT drive.", Some(AKL)), &p), "same content, same key");
        assert!(!addr.contains(KEY));
    }

    // ── parsing recorded responses ────────────────────────────────────

    #[test]
    fn parses_a_rooftop_address() {
        let a = address("1 Alfriston Road, Manurewa, Auckland, New Zealand", Some(AKL));
        let r = parse_response(Mode::Address, &a, "h", "t", &json(ADDRESS_HIT));
        assert_eq!(r.geocode_status, "OK");
        assert_eq!(r.google_formatted_address.as_deref(), Some("1 Alfriston Road, Manurewa, Auckland 2102, New Zealand"));
        assert_eq!((r.latitude, r.longitude), (Some(-37.0236046), Some(174.8996331)));
        assert_eq!(r.location_type.as_deref(), Some("ROOFTOP"));
        assert_eq!(r.street_number.as_deref(), Some("1"));
        assert_eq!(r.route.as_deref(), Some("Alfriston Road"));
        assert_eq!(r.sublocality.as_deref(), Some("Manurewa"));
        assert_eq!(r.locality.as_deref(), Some("Auckland"));
        assert_eq!(r.postal_code.as_deref(), Some("2102"));
        assert_eq!(r.country.as_deref(), Some("New Zealand"));
        assert_eq!(r.partial_match, Some(false));
        let az = r.azure.unwrap();
        assert_eq!(az.azure_type.as_deref(), Some("Address"));
        assert_eq!(az.azure_confidence.as_deref(), Some("High"));
        assert_eq!(az.azure_match_codes.as_deref(), Some("Good"));
        assert_eq!(az.azure_calculation_method.as_deref(), Some("Rooftop"));
    }

    #[test]
    fn a_fallback_to_the_country_is_a_partial_approximate_match() {
        let r = parse_response(Mode::Address, &address("zzzz qqqq", None), "h", "t", &json(ADDRESS_UPHIERARCHY));
        assert_eq!(r.geocode_status, "OK");
        assert_eq!(r.location_type.as_deref(), Some("APPROXIMATE"));
        assert_eq!(r.partial_match, Some(true));
        let az = r.azure.unwrap();
        assert_eq!((az.azure_type.as_deref(), az.azure_confidence.as_deref()), (Some("CountryRegion"), Some("Low")));
        assert_eq!(az.azure_match_codes.as_deref(), Some("UpHierarchy"));
    }

    #[test]
    fn no_results_is_zero_results_with_null_fields() {
        for (mode, body) in [(Mode::Address, ADDRESS_ZERO), (Mode::Poi, POI_ZERO)] {
            let r = parse_response(mode, &address("zzzz", None), "h", "t", &json(body));
            assert_eq!(r.geocode_status, "ZERO_RESULTS");
            assert_eq!(r.n_results, Some(0));
            assert!(r.latitude.is_none() && r.location_type.is_none() && r.azure.is_none());
        }
    }

    #[test]
    fn parses_a_poi_with_name_and_categories() {
        let r = parse_response(Mode::Poi, &address("118 Broadway Newmarket", Some(AKL)), "h", "t", &json(POI_HIT));
        assert_eq!(r.geocode_status, "OK");
        assert_eq!(r.n_results, Some(2));
        assert_eq!(r.location_type, None, "a POI has no Google location_type");
        assert_eq!(r.locality.as_deref(), Some("Auckland"));
        assert!(r.latitude.is_some() && r.place_id.is_some());
        let az = r.azure.unwrap();
        assert_eq!(az.azure_type.as_deref(), Some("POI"));
        assert!(az.poi_name.as_deref().is_some_and(|n| n.contains("Westfield")), "{:?}", az.poi_name);
        assert!(az.poi_categories.is_some());
        assert!(az.azure_score.is_some());
    }

    #[test]
    fn precision_words_follow_googles() {
        assert_eq!(location_type("Address", Some("Rooftop")), Some("ROOFTOP"));
        assert_eq!(location_type("Address", Some("InterpolationOffset")), Some("RANGE_INTERPOLATED"));
        assert_eq!(location_type("Address", Some("Parcel")), Some("GEOMETRIC_CENTER"));
        assert_eq!(location_type("Point Address", None), Some("ROOFTOP"));
        assert_eq!(location_type("Address Range", None), Some("RANGE_INTERPOLATED"));
        assert_eq!(location_type("Street", None), Some("GEOMETRIC_CENTER"));
        assert_eq!(location_type("RoadBlock", None), Some("GEOMETRIC_CENTER"));
        assert_eq!(location_type("Geography", None), Some("APPROXIMATE"));
        assert_eq!(location_type("PopulatedPlace", None), Some("APPROXIMATE"));
        assert_eq!(location_type("POI", None), None);
    }

    // ── against a fake server ─────────────────────────────────────────

    #[tokio::test]
    async fn fetches_caches_and_extracts_an_address_end_to_end() {
        let tmp = TempDir::new().unwrap();
        let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let log = Arc::clone(&seen);
        let (addr, hits) = crate::testing::serve(move |_, request| {
            log.lock().unwrap().push(request.to_string());
            let line = request.lines().next().unwrap_or("");
            if line.contains("zzzz") { (200, ADDRESS_ZERO.to_string()) } else { (200, ADDRESS_HIT.to_string()) }
        })
        .await;
        let inputs = vec![address("1 Alfriston Road", Some(AKL)), address("zzzz qqqq", Some(AKL))];
        let c = client(&addr, Mode::Address);

        let summary = c.run(&inputs, tmp.path(), None).await;
        assert_eq!((summary.ok, summary.zero, summary.failed.len()), (1, 1, 0));
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert_eq!(files(&tmp.path().join("azure_address")), 2);
        assert_eq!(files(tmp.path()), 0, "nothing lands among the Google entries");

        // The key is in the header, never the URL; the request is structured.
        for request in seen.lock().unwrap().iter() {
            let line = request.lines().next().unwrap();
            assert!(line.starts_with("GET /geocode?"), "{line}");
            assert!(!line.contains(KEY) && !line.to_lowercase().contains("subscription-key"), "{line}");
            assert!(line.contains("countryRegion=NZ") && line.contains("bbox=174.3%2C-37.45%2C175.35%2C-36.35"), "{line}");
            assert!(request.to_lowercase().contains(&format!("subscription-key: {}", KEY.to_lowercase())));
        }

        // A second run finds everything cached and sends nothing.
        let again = client(&addr, Mode::Address).run(&inputs, tmp.path(), None).await;
        assert_eq!(again.ok + again.zero, 0);
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        // Extract, with the same params, reads the cache.
        let out = tmp.path().join("out.parquet");
        let rows = inputs.iter().map(|a| Row { address_raw: a.address_raw.clone(), bounds: a.bounds }).collect();
        let records = extract_azure(rows, Mode::Address, tmp.path(), &out, &RequestParams::new(Some("NZ"))).unwrap();
        assert_eq!(records.iter().map(|r| r.geocode_status.as_str()).collect::<Vec<_>>(), ["OK", "ZERO_RESULTS"]);
        assert_eq!(records[0].source, "azure_address");
        assert_eq!(records[0].bounds.as_deref(), Some(AKL));
        assert!(!records[0].geocoded_at.is_empty());
        assert!(out.exists());
        // Without the country it is a different key: not cached.
        let rows = vec![Row { address_raw: "1 Alfriston Road".into(), bounds: Some(AKL.parse().unwrap()) }];
        let other = extract_azure(rows, Mode::Address, tmp.path(), &out, &RequestParams::new(None)).unwrap();
        assert_eq!(other[0].geocode_status, "NOT_CACHED");
    }

    #[tokio::test]
    async fn poi_mode_uses_the_search_endpoint() {
        let tmp = TempDir::new().unwrap();
        let (addr, _) = crate::testing::serve(|_, request| {
            let line = request.lines().next().unwrap_or("");
            assert!(line.starts_with("GET /search/poi/json?"), "{line}");
            assert!(line.contains("countrySet=NZ") && line.contains("lat=-36.9"), "{line}");
            (200, POI_HIT.to_string())
        })
        .await;
        let summary = client(&addr, Mode::Poi).run(&[address("Westfield Newmarket", Some(AKL))], tmp.path(), None).await;
        assert_eq!(summary.ok, 1);
        assert_eq!(files(&tmp.path().join("azure_poi")), 1);
    }

    #[tokio::test]
    async fn a_429_is_retried_counted_and_then_cached() {
        let tmp = TempDir::new().unwrap();
        let (addr, hits) = crate::testing::serve(|n, _| if n < 2 { error(429, "TooManyRequests") } else { (200, ADDRESS_HIT.to_string()) }).await;
        let c = client(&addr, Mode::Address);
        let summary = c.run(&[address("1 Alfriston Road", None)], tmp.path(), None).await;
        assert_eq!((summary.ok, summary.failed.len(), summary.fatal), (1, 0, None));
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        assert_eq!((c.requests(), c.throttled()), (3, 2));
    }

    #[tokio::test]
    async fn a_429_that_never_clears_stops_the_run_and_caches_nothing() {
        let tmp = TempDir::new().unwrap();
        let (addr, _) = crate::testing::serve(|_, _| error(429, "TooManyRequests")).await;
        let c = AzureClient::new(KEY.into(), Mode::Address, 1, 1000, None)
            .with_base_url(format!("http://{addr}"))
            .with_retry_base(Duration::from_millis(1));
        let inputs = vec![address("a", None), address("b", None)];
        let summary = c.run(&inputs, tmp.path(), None).await;
        assert!(summary.fatal.as_deref().is_some_and(|f| f.contains("429")));
        assert_eq!(files(&tmp.path().join("azure_address")), 0);
        assert_eq!(c.throttled(), MAX_RETRIES as usize + 1);
    }

    #[tokio::test]
    async fn a_rejected_key_stops_the_run_without_leaking_the_key() {
        let tmp = TempDir::new().unwrap();
        let (addr, hits) = crate::testing::serve(|_, _| {
            (401, serde_json::json!({ "error": { "code": "InvalidKey", "message": format!("bad key {KEY}") } }).to_string())
        })
        .await;
        let c = AzureClient::new(KEY.into(), Mode::Address, 1, 1000, None).with_base_url(format!("http://{addr}"));
        let summary = c.run(&[address("a", None), address("b", None), address("c", None)], tmp.path(), None).await;
        let fatal = summary.fatal.expect("stopped");
        assert!(fatal.contains("401") && !fatal.contains(KEY), "{fatal}");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "nothing is sent after the first rejection");
        assert_eq!((summary.failed.len(), summary.not_sent), (1, 2));
    }

    #[tokio::test]
    async fn a_bad_request_fails_that_query_and_is_not_cached() {
        let tmp = TempDir::new().unwrap();
        let (addr, _) = crate::testing::serve(|_, _| error(400, "Conflicting Parameters")).await;
        let summary = client(&addr, Mode::Address).run(&[address("a", None)], tmp.path(), None).await;
        assert!(summary.fatal.is_none());
        assert_eq!(summary.failed.len(), 1);
        assert!(summary.failed[0].status.contains("400"));
        assert_eq!(files(&tmp.path().join("azure_address")), 0);
    }

    #[tokio::test]
    async fn max_requests_caps_the_queries_tried() {
        let tmp = TempDir::new().unwrap();
        let (addr, hits) = crate::testing::serve(|_, _| (200, ADDRESS_HIT.to_string())).await;
        let inputs: Vec<_> = (0..5).map(|i| address(&format!("{i} Road"), None)).collect();
        let summary = client(&addr, Mode::Address).run(&inputs, tmp.path(), Some(2)).await;
        assert_eq!(summary.ok, 2);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn parquet_has_the_azure_columns_after_source() {
        let tmp = TempDir::new().unwrap();
        let out = tmp.path().join("o.parquet");
        let rows = vec![Row { address_raw: "x".into(), bounds: None }];
        extract_azure(rows, Mode::Poi, tmp.path(), &out, &RequestParams::default()).unwrap();
        let file = std::fs::File::open(&out).unwrap();
        let schema = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap().schema().clone();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let at = names.iter().position(|n| *n == "source").unwrap();
        assert_eq!(&names[at + 1..], ["azure_type", "azure_confidence", "azure_match_codes", "azure_calculation_method", "azure_score", "poi_name", "poi_categories"]);
        assert_eq!(&names[..3], ["address_raw", "address_clean", "google_formatted_address"]);
    }
}

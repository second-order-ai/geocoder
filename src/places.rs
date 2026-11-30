//! Places API (New): find a business by name with Text Search, then fetch the
//! chosen place with Place Details. Both steps are cached.
//!
//! Docs, all under https://developers.google.com/maps/documentation/places/web-service
//! - text-search: `POST https://places.googleapis.com/v1/places:searchText`, body
//!   `textQuery`, `regionCode` and `locationBias.rectangle` (`low` is the
//!   south-west corner, `high` the north-east), with the field mask in the
//!   `X-Goog-FieldMask` header. There is no default mask; omitting it is an error.
//! - place-details: `GET https://places.googleapis.com/v1/places/PLACE_ID`, mask in
//!   the same header.
//!
//! Billing follows the field mask, so both masks are chosen to stay in the
//! cheapest SKU that gives what we need (see [`SEARCH_FIELD_MASK`] and
//! [`DETAILS_FIELD_MASK`]). Prices: https://developers.google.com/maps/billing-and-pricing/pricing

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use futures::stream::{self, StreamExt};
use reqwest::{Client, RequestBuilder};
use serde_json::{json, Value};
use tracing::{debug, error, info, warn};

use crate::address::{cache_hash, Bounds, RequestParams};
use crate::cache;
use crate::geocode::{BatchSummary, Failure, Outcome};
use crate::pacer::Pacer;
use crate::types::AddressInput;

const PLACES_BASE_URL: &str = "https://places.googleapis.com/v1";

/// Text Search mask. `places.id` is on the list of fields that bill as Text
/// Search Essentials (IDs Only), which has no charge and an unlimited free cap.
/// Anything else in the mask moves the request to a paid SKU, so it is the
/// only field we ask for: what we need from a search is which place it found.
pub const SEARCH_FIELD_MASK: &str = "places.id";

/// Place Details mask. `id` is Essentials (IDs Only); `location`,
/// `formattedAddress`, `addressComponents` and `types` are all listed under the
/// Place Details Essentials SKU, so the request bills as Essentials. We do not
/// ask for `displayName`, which is Pro, or any other Pro or Enterprise field.
/// Checked against the field list on the place-details page, 2026-11-30.
pub const DETAILS_FIELD_MASK: &str = "id,location,formattedAddress,addressComponents,types";

/// Price of one Place Details Essentials call, USD per 1,000 (after the free
/// monthly cap below). Text Search IDs Only costs nothing.
pub const DETAILS_USD_PER_1000: f64 = 5.0;
/// Place Details Essentials calls free each month.
pub const DETAILS_FREE_PER_MONTH: usize = 10_000;

/// Text Search results are cached here, under the cache directory.
pub fn search_dir(cache_dir: &Path) -> PathBuf {
    cache_dir.join("places_search")
}

/// Place Details results are cached here, apart from the searches so that a
/// place found by several searches, or on a later run, is fetched once.
pub fn details_dir(cache_dir: &Path) -> PathBuf {
    cache_dir.join("places_details")
}

/// Cache file name of a place's details: keyed on the place id alone, which is
/// case-sensitive, so it is not upper-cased like an address.
pub fn details_hash(place_id: &str) -> String {
    cache_hash(place_id, &RequestParams::default())
}

/// The cached response in `dir/{hash}.json`, if there is one. Only final
/// answers are ever written, so a readable file is an answer.
pub fn read_cached(dir: &Path, hash: &str) -> Option<Value> {
    let text = std::fs::read_to_string(dir.join(format!("{hash}.json"))).ok()?;
    serde_json::from_str(&text).ok().filter(Value::is_object)
}

/// The places a cached search found, as their ids. An empty search has none.
pub fn found_ids(search: &Value) -> Vec<&str> {
    search["places"]
        .as_array()
        .map(|p| p.iter().filter_map(|p| p["id"].as_str()).collect())
        .unwrap_or_default()
}

/// The Text Search request body. `regionCode` is the run's country, lower-case
/// (a two-character CLDR code); `locationBias` is the rectangle, a soft bias.
fn search_body(query: &str, country: Option<&str>, bias: Option<&Bounds>) -> Value {
    let mut body = json!({ "textQuery": query });
    if let Some(cc) = country {
        body["regionCode"] = cc.to_lowercase().into();
    }
    if let Some(b) = bias {
        body["locationBias"] = json!({ "rectangle": {
            "low": { "latitude": b.south, "longitude": b.west },
            "high": { "latitude": b.north, "longitude": b.east },
        }});
    }
    body
}

/// What a search run still has to do, from the caches.
#[derive(Debug, Default, PartialEq)]
pub struct Plan {
    /// Distinct (query, bias) pairs.
    pub unique: usize,
    /// Searches with no cache entry.
    pub searches: Vec<AddressInput>,
    /// Details for places that cached searches found and have no cache entry
    /// yet, as (place id, the first query that found it).
    pub details: Vec<(String, String)>,
}

/// Work out what is cached and what is not. The details still to fetch are
/// only those of searches already cached; searches yet to run may add more.
pub fn plan(addresses: &[AddressInput], cache_dir: &Path, params: &RequestParams) -> Plan {
    let (searches_dir, details_dir) = (search_dir(cache_dir), details_dir(cache_dir));
    let mut plan = Plan { unique: addresses.len(), ..Default::default() };
    let mut seen = std::collections::HashSet::new();
    for a in addresses {
        let Some(search) = read_cached(&searches_dir, &a.cache_hash(params)) else {
            plan.searches.push(a.clone());
            continue;
        };
        // Details are for the first result only, which is what extract reads.
        if let Some(id) = found_ids(&search).first() {
            if read_cached(&details_dir, &details_hash(id)).is_none() && seen.insert(id.to_string()) {
                plan.details.push((id.to_string(), a.address_raw.clone()));
            }
        }
    }
    plan
}

/// Why a request produced no answer.
struct ApiError {
    /// `HTTP 403 PERMISSION_DENIED`, or `ERROR` when no response came back.
    status: String,
    message: String,
}

/// Places API (New) client with concurrency control and rate limiting.
pub struct PlacesClient {
    api_key: String,
    /// The country (as `regionCode`) is the only run-wide parameter, as for
    /// geocoding; the bias is per query. Both go in the search cache key.
    params: RequestParams,
    client: Client,
    concurrency: usize,
    pacer: Pacer,
    base_url: String,
    /// First retry waits twice this, then four times, and so on.
    retry_base: Duration,
    /// Set by the first fatal response; once set no further request is sent.
    fatal: OnceLock<String>,
}

impl PlacesClient {
    /// `concurrency` and `qps` are at least 1, as for the geocoder.
    pub fn new(api_key: String, concurrency: usize, qps: u32, country: Option<String>) -> Self {
        Self {
            api_key,
            params: RequestParams::new(country.as_deref()),
            client: Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("failed to build HTTP client"),
            concurrency,
            pacer: Pacer::new(qps),
            base_url: PLACES_BASE_URL.to_string(),
            retry_base: Duration::from_millis(500),
            fatal: OnceLock::new(),
        }
    }

    /// Send requests to another server, such as a fake one in tests. The URL
    /// replaces `https://places.googleapis.com/v1`.
    pub fn with_base_url(mut self, base_url: String) -> Self {
        self.base_url = base_url;
        self
    }

    #[cfg(test)]
    fn with_retry_base(mut self, retry_base: Duration) -> Self {
        self.retry_base = retry_base;
        self
    }

    fn stop(&self, message: String) {
        if self.fatal.set(message.clone()).is_ok() {
            error!("{} — stopping, no further request will be sent", message);
        }
    }

    /// Send a request, paced, and return the JSON of a successful answer, or
    /// `None` when the run has stopped and nothing was sent.
    ///
    /// Errors come as HTTP statuses with a JSON `error` object, not a `status`
    /// field. 401 and 403 (no permission, API not enabled, key rejected) and a
    /// 429 that outlasts the retries stop the run: every further request would
    /// fail the same way. 429 and 5xx are retried with backoff. Anything else
    /// (a bad request, an unknown place) fails that one query.
    async fn send(&self, request: impl Fn() -> RequestBuilder) -> Result<Option<Value>, ApiError> {
        let max_retries = 3u32;
        let mut retries = 0u32;
        loop {
            if self.fatal.get().is_some() {
                return Ok(None);
            }
            // Retries count against the rate. The wait can be long, so look again.
            self.pacer.wait().await;
            if self.fatal.get().is_some() {
                return Ok(None);
            }
            let transport = |e: reqwest::Error| ApiError { status: "ERROR".into(), message: e.without_url().to_string() };
            let response = request()
                .header("X-Goog-Api-Key", &self.api_key)
                .send()
                .await
                .map_err(transport)?;
            let code = response.status().as_u16();
            let text = response.text().await.map_err(transport)?;
            let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            if (200..300).contains(&code) {
                if body.is_null() {
                    return Err(ApiError { status: "ERROR".into(), message: "response was not JSON".into() });
                }
                return Ok(Some(body));
            }

            let error = &body["error"];
            let status = format!("HTTP {code} {}", error["status"].as_str().unwrap_or("")).trim().to_string();
            let message = error["message"].as_str().unwrap_or("(no message)").to_string();
            let key_invalid = error["details"]
                .as_array()
                .is_some_and(|d| d.iter().any(|d| d["reason"] == "API_KEY_INVALID"));
            match code {
                401 | 403 => self.stop(format!("{status}: {message}")),
                400 if key_invalid => self.stop(format!("{status}: {message}")),
                429 | 500..=599 => {
                    retries += 1;
                    if retries > max_retries {
                        if code == 429 {
                            self.stop(format!("{status}: {message} (after {max_retries} retries)"));
                        }
                        return Err(ApiError { status, message });
                    }
                    let backoff = self.retry_base * 2u32.pow(retries);
                    warn!("{}, retrying in {:?} (attempt {}/{})", status, backoff, retries, max_retries);
                    tokio::time::sleep(backoff).await;
                    continue;
                }
                _ => {}
            }
            return Err(ApiError { status, message });
        }
    }

    /// Text Search for one address and cache the answer. An empty answer is
    /// the Places equivalent of ZERO_RESULTS: Google found nothing, and it is
    /// cached. Returns `Ok` when places came back, `Zero` when none did.
    async fn search_one(&self, address: AddressInput, cache_dir: &Path) -> Outcome {
        let body = search_body(&address.address_clean, self.params.country.as_deref(), address.bounds.as_ref());
        let url = format!("{}/places:searchText", self.base_url);
        debug!("Searching: {}", address.address_clean);
        let json = match self
            .send(|| self.client.post(&url).header("X-Goog-FieldMask", SEARCH_FIELD_MASK).json(&body))
            .await
        {
            Ok(Some(json)) => json,
            Ok(None) => return Outcome::NotSent,
            Err(e) => return failed(address.address_raw, e),
        };
        let params = address.params(&self.params);
        let hash = address.cache_hash(&self.params);
        let saved = cache::save_response(&search_dir(cache_dir), &address.dedup_key, &hash, &address.address_raw, &json, &params);
        if let Err(e) = saved {
            return self.cache_failed(address.address_raw, e);
        }
        if found_ids(&json).is_empty() { Outcome::Zero } else { Outcome::Ok }
    }

    /// Place Details for one place id and cache the answer.
    async fn details_one(&self, (id, raw): (String, String), cache_dir: &Path) -> Outcome {
        let url = format!("{}/places/{}", self.base_url, urlencoding::encode(&id));
        debug!("Details: {}", id);
        let json = match self
            .send(|| self.client.get(&url).header("X-Goog-FieldMask", DETAILS_FIELD_MASK))
            .await
        {
            Ok(Some(json)) => json,
            Ok(None) => return Outcome::NotSent,
            Err(e) => return failed(raw, e),
        };
        let saved = cache::save_response(&details_dir(cache_dir), &id, &details_hash(&id), &id, &json, &RequestParams::default());
        match saved {
            Ok(()) => Outcome::Ok,
            Err(e) => self.cache_failed(raw, e),
        }
    }

    /// We paid for the answer (or will) and cannot keep it, so stop.
    fn cache_failed(&self, address_raw: String, e: anyhow::Error) -> Outcome {
        self.stop(format!("could not write the cache: {e}"));
        Outcome::Failed(Failure {
            address_raw,
            status: "CACHE_WRITE_FAILED".to_string(),
            message: e.to_string(),
        })
    }

    /// Search every address that has no cached search, then fetch the details
    /// of every place those searches (and earlier ones) found that has no
    /// cached details. Each answer is cached as it arrives.
    ///
    /// `max_requests`, if given, caps the searches and, separately, the
    /// details calls. In the summary `zero` counts searches that found
    /// nothing and `ok` counts details fetched.
    pub async fn run(&self, addresses: &[AddressInput], cache_dir: &Path, max_requests: Option<usize>) -> BatchSummary {
        let cap = |n: usize| max_requests.map_or(n, |m| n.min(m));
        let mut summary = BatchSummary::default();

        let mut searches = plan(addresses, cache_dir, &self.params).searches;
        searches.truncate(cap(searches.len()));
        info!("Searching {} addresses (concurrency {}, at most {:?} between requests)", searches.len(), self.concurrency, self.pacer.min_gap);
        let mut found = 0;
        let mut outcomes = stream::iter(searches)
            .map(|a| self.search_one(a, cache_dir))
            .buffer_unordered(self.concurrency);
        while let Some(outcome) = outcomes.next().await {
            match outcome {
                Outcome::Ok => found += 1,
                Outcome::Zero => summary.zero += 1,
                Outcome::Failed(f) => summary.failed.push(f),
                Outcome::NotSent => summary.not_sent += 1,
            }
        }
        drop(outcomes);
        info!("Searches: {} found places, {} found none, {} not cached", found, summary.zero, summary.failed.len());

        // Searches are now cached, so the plan sees every place to fetch.
        let mut details = plan(addresses, cache_dir, &self.params).details;
        details.truncate(cap(details.len()));
        info!("Fetching details of {} places", details.len());
        let mut outcomes = stream::iter(details)
            .map(|d| self.details_one(d, cache_dir))
            .buffer_unordered(self.concurrency);
        while let Some(outcome) = outcomes.next().await {
            match outcome {
                Outcome::Ok => summary.ok += 1,
                Outcome::Zero => {}
                Outcome::Failed(f) => summary.failed.push(f),
                Outcome::NotSent => summary.not_sent += 1,
            }
        }

        summary.fatal = self.fatal.get().cloned();
        summary
    }
}

fn failed(address_raw: String, e: ApiError) -> Outcome {
    error!("{}: {} ({})", e.status, address_raw, e.message);
    Outcome::Failed(Failure { address_raw, status: e.status, message: e.message })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};
    use tempfile::TempDir;

    const WELLINGTON: &str = "-41.4,174.6,-41.1,175.2";

    fn address(raw: &str, bounds: Option<&str>) -> AddressInput {
        AddressInput {
            address_raw: raw.into(),
            address_clean: raw.into(),
            dedup_key: crate::address::dedup_key(raw),
            bounds: bounds.map(|b| b.parse().unwrap()),
        }
    }

    fn client(addr: &str) -> PlacesClient {
        PlacesClient::new("test-key".into(), 3, 1000, Some("NZ".into()))
            .with_base_url(format!("http://{addr}/v1"))
            .with_retry_base(Duration::from_millis(1))
    }

    fn found(id: &str) -> (u16, String) {
        (200, json!({ "places": [{ "id": id }] }).to_string())
    }

    fn details(id: &str) -> (u16, String) {
        (200, json!({ "id": id, "formattedAddress": "84 Queen St", "location": { "latitude": -41.1, "longitude": 175.0 } }).to_string())
    }

    fn error(code: u16, status: &str) -> (u16, String) {
        (code, json!({ "error": { "code": code, "message": format!("{status} message"), "status": status } }).to_string())
    }

    /// A fake Places API: searches answer with `search`, details with the id in the URL.
    async fn fake(search: impl Fn(usize, &str) -> (u16, String) + Send + Sync + 'static) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        crate::testing::serve(move |n, request| {
            let line = request.lines().next().unwrap_or("");
            if line.starts_with("POST /v1/places:searchText") {
                search(n, request)
            } else if let Some(rest) = line.strip_prefix("GET /v1/places/") {
                details(rest.split_whitespace().next().unwrap())
            } else {
                error(404, "NOT_FOUND")
            }
        })
        .await
    }

    fn files(dir: &Path) -> usize {
        std::fs::read_dir(dir).map_or(0, |d| d.filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "json")).count())
    }

    #[test]
    fn the_search_body_has_the_query_region_and_rectangle_bias() {
        let b: Bounds = WELLINGTON.parse().unwrap();
        assert_eq!(
            search_body("The Warehouse Upper Hutt", Some("NZ"), Some(&b)),
            json!({
                "textQuery": "The Warehouse Upper Hutt",
                "regionCode": "nz",
                "locationBias": { "rectangle": {
                    "low": { "latitude": -41.4, "longitude": 174.6 },
                    "high": { "latitude": -41.1, "longitude": 175.2 },
                }},
            })
        );
        assert_eq!(search_body("x", None, None), json!({ "textQuery": "x" }));
    }

    #[test]
    fn the_masks_only_ask_for_essentials_fields() {
        assert_eq!(SEARCH_FIELD_MASK, "places.id");
        assert_eq!(DETAILS_FIELD_MASK, "id,location,formattedAddress,addressComponents,types");
        assert!(!DETAILS_FIELD_MASK.contains("displayName"));
    }

    #[tokio::test]
    async fn a_run_searches_then_fetches_details_and_caches_both_apart() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let (addr, hits) = fake(move |_, request| {
            log.lock().unwrap().push(request.to_lowercase());
            found("ChIJwarehouse")
        })
        .await;
        let tmp = TempDir::new().unwrap();
        let a = address("The Warehouse Upper Hutt 84 Queen Street", Some(WELLINGTON));

        let summary = client(&addr).run(std::slice::from_ref(&a), tmp.path(), None).await;

        assert_eq!((summary.ok, summary.zero, summary.failed.len(), summary.fatal), (1, 0, 0, None));
        assert_eq!(hits.load(Ordering::SeqCst), 2, "one search, one details");
        let request = seen.lock().unwrap()[0].clone();
        assert!(request.contains("x-goog-api-key: test-key"), "{request}");
        assert!(request.contains("x-goog-fieldmask: places.id\r\n"), "{request}");
        assert!(request.contains(r#""regioncode":"nz""#) && request.contains(r#""rectangle""#), "{request}");

        let run = RequestParams::new(Some("NZ"));
        let search = read_cached(&search_dir(tmp.path()), &a.cache_hash(&run)).expect("search cached");
        assert_eq!(found_ids(&search), ["ChIJwarehouse"]);
        assert_eq!(search["_request"]["bounds"], WELLINGTON);
        assert_eq!(search["_request"]["country"], "NZ");
        let place = read_cached(&details_dir(tmp.path()), &details_hash("ChIJwarehouse")).expect("details cached");
        assert_eq!(place["formattedAddress"], "84 Queen St");
        assert!(place["_request"]["requested_at"].is_string());
        assert_eq!((files(&search_dir(tmp.path())), files(&details_dir(tmp.path()))), (1, 1));
    }

    #[tokio::test]
    async fn the_details_request_uses_the_essentials_mask_and_the_place_id() {
        let line = Arc::new(Mutex::new(String::new()));
        let seen = Arc::clone(&line);
        let (addr, _) = crate::testing::serve(move |_, request| {
            let first = request.lines().next().unwrap_or("");
            if first.starts_with("GET") {
                *seen.lock().unwrap() = request.to_lowercase();
                details("ChIJabc")
            } else {
                found("ChIJabc")
            }
        })
        .await;
        let tmp = TempDir::new().unwrap();

        client(&addr).run(&[address("x", None)], tmp.path(), None).await;

        let request = line.lock().unwrap().clone();
        assert!(request.starts_with("get /v1/places/chijabc "), "{request}");
        assert!(request.contains("x-goog-fieldmask: id,location,formattedaddress,addresscomponents,types\r\n"), "{request}");
    }

    #[tokio::test]
    async fn an_empty_search_is_cached_as_no_result_and_has_no_details_call() {
        let (addr, hits) = fake(|_, _| (200, "{}".to_string())).await;
        let tmp = TempDir::new().unwrap();
        let a = address("Nowhere Ltd", None);

        let summary = client(&addr).run(std::slice::from_ref(&a), tmp.path(), None).await;

        assert_eq!((summary.ok, summary.zero, summary.failed.len()), (0, 1, 0));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let cached = read_cached(&search_dir(tmp.path()), &a.cache_hash(&RequestParams::new(Some("NZ")))).unwrap();
        assert!(found_ids(&cached).is_empty());
        assert_eq!(files(&details_dir(tmp.path())), 0);

        // And a second run asks nothing.
        client(&addr).run(&[a], tmp.path(), None).await;
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_rerun_repeats_neither_step_and_a_known_place_skips_details() {
        let (addr, hits) = fake(|_, _| found("ChIJsame")).await;
        let tmp = TempDir::new().unwrap();
        let one = address("The Warehouse Upper Hutt", None);
        let two = address("Warehouse Upper Hutt Queen St", None);

        client(&addr).run(std::slice::from_ref(&one), tmp.path(), None).await;
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        client(&addr).run(std::slice::from_ref(&one), tmp.path(), None).await;
        assert_eq!(hits.load(Ordering::SeqCst), 2, "everything cached");

        // A new query that finds the same place searches, but does not re-fetch it.
        client(&addr).run(&[one, two], tmp.path(), None).await;
        assert_eq!(hits.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn two_queries_that_find_one_place_fetch_it_once() {
        let (addr, hits) = fake(|_, _| found("ChIJsame")).await;
        let tmp = TempDir::new().unwrap();

        let summary = client(&addr).run(&[address("a", None), address("b", None)], tmp.path(), None).await;

        assert_eq!(summary.ok, 1);
        assert_eq!(hits.load(Ordering::SeqCst), 3, "two searches, one details");
    }

    #[tokio::test]
    async fn a_403_stops_the_run_after_one_request() {
        let (addr, hits) = fake(|_, _| error(403, "PERMISSION_DENIED")).await;
        let tmp = TempDir::new().unwrap();
        let batch: Vec<_> = (0..20).map(|i| address(&format!("q{i}"), None)).collect();
        let c = PlacesClient::new("k".into(), 1, 1000, None).with_base_url(format!("http://{addr}/v1"));

        let summary = c.run(&batch, tmp.path(), None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 1, "no retry, no further request");
        let fatal = summary.fatal.expect("fatal");
        assert!(fatal.contains("HTTP 403 PERMISSION_DENIED") && fatal.contains("PERMISSION_DENIED message"), "{fatal}");
        assert_eq!((summary.failed.len(), summary.not_sent), (1, 19));
        assert_eq!(files(&search_dir(tmp.path())), 0);
    }

    #[tokio::test]
    async fn a_429_that_outlasts_the_retries_is_fatal() {
        let (addr, hits) = fake(|_, _| error(429, "RESOURCE_EXHAUSTED")).await;
        let tmp = TempDir::new().unwrap();
        let batch: Vec<_> = (0..5).map(|i| address(&format!("q{i}"), None)).collect();
        let c = PlacesClient::new("k".into(), 1, 1000, None)
            .with_base_url(format!("http://{addr}/v1"))
            .with_retry_base(Duration::from_millis(1));

        let summary = c.run(&batch, tmp.path(), None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 4, "one try and three retries, then stop");
        assert!(summary.fatal.expect("fatal").contains("RESOURCE_EXHAUSTED"));
        assert_eq!((summary.failed.len(), summary.not_sent), (1, 4));
    }

    #[tokio::test]
    async fn a_429_that_clears_is_retried_and_cached() {
        let (addr, hits) = fake(|n, _| if n < 2 { error(429, "RESOURCE_EXHAUSTED") } else { found("ChIJx") }).await;
        let tmp = TempDir::new().unwrap();

        let summary = client(&addr).run(&[address("q", None)], tmp.path(), None).await;

        assert_eq!((summary.ok, summary.failed.len(), summary.fatal), (1, 0, None));
        assert_eq!(hits.load(Ordering::SeqCst), 4, "two throttled, a search, a details");
    }

    #[tokio::test]
    async fn other_errors_fail_that_query_and_are_not_cached() {
        let (addr, _) = fake(|_, request| {
            if request.contains("bad") { error(400, "INVALID_ARGUMENT") } else { error(503, "UNAVAILABLE") }
        })
        .await;
        let tmp = TempDir::new().unwrap();

        let summary = client(&addr).run(&[address("bad", None), address("down", None)], tmp.path(), None).await;

        assert!(summary.fatal.is_none());
        let mut statuses: Vec<_> = summary.failed.iter().map(|f| f.status.as_str()).collect();
        statuses.sort();
        assert_eq!(statuses, ["HTTP 400 INVALID_ARGUMENT", "HTTP 503 UNAVAILABLE"]);
        assert_eq!(files(&search_dir(tmp.path())), 0);
    }

    #[tokio::test]
    async fn an_invalid_api_key_is_fatal() {
        let (addr, hits) = fake(|_, _| {
            (400, json!({ "error": { "code": 400, "status": "INVALID_ARGUMENT", "message": "API key not valid",
                "details": [{ "reason": "API_KEY_INVALID" }] } }).to_string())
        })
        .await;
        let tmp = TempDir::new().unwrap();
        let batch: Vec<_> = (0..5).map(|i| address(&format!("q{i}"), None)).collect();
        let c = PlacesClient::new("k".into(), 1, 1000, None).with_base_url(format!("http://{addr}/v1"));

        let summary = c.run(&batch, tmp.path(), None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(summary.fatal.is_some());
    }

    #[tokio::test]
    async fn qps_spaces_places_requests_too() {
        let (addr, _) = fake(|_, _| (200, "{}".to_string())).await;
        let tmp = TempDir::new().unwrap();
        let batch: Vec<_> = (0..5).map(|i| address(&format!("q{i}"), None)).collect();
        let c = PlacesClient::new("k".into(), 5, 20, None).with_base_url(format!("http://{addr}/v1"));

        let started = std::time::Instant::now();
        c.run(&batch, tmp.path(), None).await;

        assert!(started.elapsed() >= Duration::from_millis(190), "{:?}", started.elapsed());
    }

    #[tokio::test]
    async fn max_requests_caps_searches_and_details_separately() {
        let (addr, hits) = fake(|n, _| found(&format!("ChIJ{n}"))).await;
        let tmp = TempDir::new().unwrap();
        let batch: Vec<_> = (0..5).map(|i| address(&format!("q{i}"), None)).collect();

        let summary = client(&addr).run(&batch, tmp.path(), Some(2)).await;

        assert_eq!(summary.ok, 2);
        assert_eq!(hits.load(Ordering::SeqCst), 4, "two searches, two details");
    }

    #[tokio::test]
    async fn a_transport_error_does_not_leak_the_key() {
        let c = PlacesClient::new("SECRET-KEY".into(), 1, 1000, None).with_base_url("http://127.0.0.1:1/v1".into());
        let tmp = TempDir::new().unwrap();

        let summary = c.run(&[address("q", None)], tmp.path(), None).await;

        assert_eq!(summary.failed.len(), 1);
        assert!(!summary.failed[0].message.contains("SECRET-KEY"));
    }

    #[test]
    fn the_plan_counts_what_is_cached() {
        let tmp = TempDir::new().unwrap();
        let run = RequestParams::new(Some("NZ"));
        let (cached, details_cached, new) = (address("a", None), address("b", None), address("c", None));
        for (a, id) in [(&cached, "P1"), (&details_cached, "P2")] {
            let body = json!({ "places": [{ "id": id }] });
            cache::save_response(&search_dir(tmp.path()), &a.dedup_key, &a.cache_hash(&run), &a.address_raw, &body, &a.params(&run)).unwrap();
        }
        cache::save_response(&details_dir(tmp.path()), "P2", &details_hash("P2"), "P2", &json!({"id": "P2"}), &RequestParams::default()).unwrap();

        let plan = plan(&[cached, details_cached, new.clone()], tmp.path(), &run);

        assert_eq!(plan.unique, 3);
        assert_eq!(plan.searches, [new]);
        assert_eq!(plan.details, [("P1".to_string(), "a".to_string())]);
    }
}

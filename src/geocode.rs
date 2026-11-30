use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use futures::stream::{self, StreamExt};
use reqwest::Client;
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::address::{Bounds, RequestParams};
use crate::cache;
use crate::types::AddressInput;

const GOOGLE_GEOCODE_URL: &str = "https://maps.googleapis.com/maps/api/geocode/json";

/// Statuses that block the whole run rather than one address, so the run
/// stops at the first one.
///
/// Per https://developers.google.com/maps/documentation/geocoding/requests-geocoding
/// (status codes): `REQUEST_DENIED` means the request was denied, and
/// `OVER_DAILY_LIMIT` covers a missing or invalid key, billing not enabled, a
/// self-imposed usage cap reached, or an invalid payment method. Every
/// further request would fail the same way. `OVER_QUERY_LIMIT` is a quota
/// that clears, so it is retried instead; it is the only other quota status.
fn is_fatal_status(status: &str) -> bool {
    matches!(status, "REQUEST_DENIED" | "OVER_DAILY_LIMIT")
}

/// An address that was sent (or tried) and has no cache entry afterwards.
#[derive(Debug)]
pub struct Failure {
    /// Original address as it appears in the source data.
    pub address_raw: String,
    /// Google's status, or `ERROR` when no response came back.
    pub status: String,
    pub message: String,
}

/// What a batch did. Responses are not kept: they are written to the cache as
/// they arrive, so memory stays flat however many addresses are fetched.
#[derive(Debug, Default)]
pub struct BatchSummary {
    /// Cached with status OK.
    pub ok: usize,
    /// Cached with status ZERO_RESULTS.
    pub zero: usize,
    /// Not cached, so the next run retries them.
    pub failed: Vec<Failure>,
    /// Never sent, because the run stopped after REQUEST_DENIED.
    pub not_sent: usize,
    /// Why the run stopped early, if it did: the first fatal status and its
    /// message (see [`is_fatal_status`]).
    pub fatal: Option<String>,
}

/// Google Maps Geocoding API client with concurrency control.
pub struct GeocoderClient {
    api_key: String,
    /// The request parameters that change Google's answer (country: an ISO
    /// 3166-1 alpha-2 code used to bias and filter results, or none to search
    /// globally).
    ///
    /// The country was hardcoded to NZ, which silently made the tool wrong
    /// rather than broken anywhere else: `components=country:NZ` filters
    /// results out, so a Singapore address returns ZERO_RESULTS and reads as
    /// "not found" instead of "you asked the wrong country".
    ///
    /// Kept as [`RequestParams`] because the same normalised value goes into
    /// the request, the cache key and the `_request` record.
    params: RequestParams,
    client: Client,
    concurrency: usize,
    /// Minimum gap between two requests: one second divided by the QPS limit.
    min_gap: Duration,
    /// Earliest time the next request may be sent. Each request claims the
    /// slot and moves it on by `min_gap`, so requests leave evenly spaced
    /// however many are waiting.
    next_slot: Mutex<Instant>,
    base_url: String,
    /// First retry waits twice this, then four times, and so on.
    retry_base: Duration,
    /// Set by the first fatal response. These are problems with the whole run,
    /// not with one address, so once set no further request is sent.
    fatal: OnceLock<String>,
}

/// Build the Geocoding API request URL.
///
/// `country` is an ISO 3166-1 alpha-2 code. When present it sets both `region`
/// (a soft bias) and `components=country:` (a hard filter). When absent neither
/// is sent and the search is global.
///
/// `bounds` is sent as `bounds=S,W|N,E`, a viewport that biases the result
/// toward that area without excluding anything outside it. See
/// https://developers.google.com/maps/documentation/geocoding/requests-geocoding
/// (optional parameters, `bounds`).
pub fn build_url(
    base_url: &str,
    address: &str,
    country: Option<&str>,
    bounds: Option<&Bounds>,
    api_key: &str,
) -> String {
    let mut url = format!("{}?address={}", base_url, urlencoding::encode(address));
    if let Some(cc) = country {
        let cc = cc.trim();
        if !cc.is_empty() {
            url.push_str(&format!(
                "&region={}&components=country:{}",
                cc.to_lowercase(),
                cc.to_uppercase()
            ));
        }
    }
    if let Some(b) = bounds {
        let viewport = format!("{},{}|{},{}", b.south, b.west, b.north, b.east);
        url.push_str(&format!("&bounds={}", urlencoding::encode(&viewport)));
    }
    url.push_str(&format!("&key={}", api_key));
    url
}

impl GeocoderClient {
    /// Create a new geocoder client.
    ///
    /// `concurrency` (at least 1) is the max number of requests in flight.
    /// `qps` (at least 1) is the max number of requests started per second;
    /// Google's default limit is 50.
    pub fn new(api_key: String, concurrency: usize, qps: u32, country: Option<String>) -> Self {
        Self {
            api_key,
            params: RequestParams::new(country.as_deref()),
            client: Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("failed to build HTTP client"),
            concurrency,
            min_gap: Duration::from_secs(1) / qps,
            next_slot: Mutex::new(Instant::now()),
            base_url: GOOGLE_GEOCODE_URL.to_string(),
            retry_base: Duration::from_millis(500),
            fatal: OnceLock::new(),
        }
    }

    /// Send requests to another server, such as a fake one in tests.
    pub fn with_base_url(mut self, base_url: String) -> Self {
        self.base_url = base_url;
        self
    }

    /// Shorten the retry wait.
    #[cfg(test)]
    fn with_retry_base(mut self, retry_base: Duration) -> Self {
        self.retry_base = retry_base;
        self
    }

    /// Wait for this request's turn under the QPS limit.
    async fn wait_for_slot(&self) {
        let slot = {
            let mut next = self.next_slot.lock().await;
            let slot = (*next).max(Instant::now());
            *next = slot + self.min_gap;
            slot
        };
        tokio::time::sleep_until(slot).await;
    }

    /// Geocode a single address via the Google Maps Geocoding API.
    ///
    /// Returns the full raw JSON response from Google, or `None` when the run
    /// has stopped because the key was rejected and nothing was sent.
    /// OVER_QUERY_LIMIT and UNKNOWN_ERROR are retried with backoff; any other
    /// status is returned as it is.
    pub async fn geocode_address(
        &self,
        address: &str,
        bounds: Option<&Bounds>,
    ) -> anyhow::Result<Option<Value>> {
        let url = build_url(
            &self.base_url,
            address,
            self.params.country.as_deref(),
            bounds,
            &self.api_key,
        );

        let mut retries = 0u32;
        let max_retries = 3u32;

        loop {
            if self.fatal.get().is_some() {
                return Ok(None);
            }
            // Every request counts against the limit, retries included. The
            // wait can be long, so look again before sending.
            self.wait_for_slot().await;
            if self.fatal.get().is_some() {
                return Ok(None);
            }
            debug!("Geocoding: {}", address);
            // reqwest errors carry the request URL, and the URL carries the
            // API key. Drop it before the error reaches a log or a summary.
            let resp = self.client.get(&url).send().await.map_err(|e| e.without_url())?;
            let json: Value = resp.json().await.map_err(|e| e.without_url())?;

            let status = json["status"].as_str().unwrap_or("UNKNOWN");

            match status {
                "OK" | "ZERO_RESULTS" => {
                    return Ok(Some(json));
                }
                "OVER_QUERY_LIMIT" | "UNKNOWN_ERROR" => {
                    retries += 1;
                    if retries > max_retries {
                        error!("{} after {} retries for: {}", status, max_retries, address);
                        return Ok(Some(json));
                    }
                    let backoff = self.retry_base * 2u32.pow(retries);
                    warn!(
                        "{}, retrying in {:?} (attempt {}/{}): {}",
                        status, backoff, retries, max_retries, address
                    );
                    tokio::time::sleep(backoff).await;
                }
                status if is_fatal_status(status) => {
                    let message = json["error_message"].as_str().unwrap_or("(no message)");
                    if self.fatal.set(format!("{status}: {message}")).is_ok() {
                        error!("{}: {} — stopping, no further request will be sent", status, message);
                    }
                    return Ok(Some(json));
                }
                _ => {
                    error!("Unexpected status '{}' for: {}", status, address);
                    return Ok(Some(json));
                }
            }
        }
    }

    /// Geocode one address and cache the answer if it is a final one.
    async fn geocode_one(&self, address: AddressInput, cache_dir: &Path) -> Outcome {
        let AddressInput { address_raw: raw, address_clean: clean, dedup_key: key, bounds } = address;
        let json = match self.geocode_address(&clean, bounds.as_ref()).await {
            Ok(Some(json)) => json,
            Ok(None) => return Outcome::NotSent,
            Err(e) => {
                error!("Failed to geocode '{}': {}", clean, e);
                return Outcome::Failed(Failure {
                    address_raw: raw,
                    status: "ERROR".to_string(),
                    message: e.to_string(),
                });
            }
        };

        let status = json["status"].as_str().unwrap_or("UNKNOWN").to_string();
        // Only a final answer is cached. Anything else (a bad key, a quota
        // hit, a transient error) would otherwise be served from the cache
        // forever instead of being retried.
        if !cache::is_cacheable_status(&status) {
            let message = json["error_message"].as_str().unwrap_or("(no message)");
            return Outcome::Failed(Failure {
                address_raw: raw,
                status,
                message: message.to_string(),
            });
        }

        let params = self.params.with_bounds(bounds);
        let hash = crate::address::cache_hash(&key, &params);
        if let Err(e) = cache::save_response(cache_dir, &key, &hash, &raw, &json, &params) {
            // We paid for this answer and cannot keep it. Every further
            // request would do the same, so stop.
            let message = format!("could not write the cache: {e}");
            if self.fatal.set(message.clone()).is_ok() {
                error!("{} — stopping, no further request will be sent", message);
            }
            return Outcome::Failed(Failure {
                address_raw: raw,
                status: "CACHE_WRITE_FAILED".to_string(),
                message: e.to_string(),
            });
        }

        if status == "OK" {
            Outcome::Ok
        } else {
            Outcome::Zero
        }
    }

    /// Geocode a batch of addresses with cache integration.
    ///
    /// Takes the addresses, each asked with its own bounds. At most
    /// `concurrency` requests are in flight, and the next address is only
    /// started when one finishes. Each final response (OK or ZERO_RESULTS) is
    /// saved to the cache directory immediately after receipt; other responses
    /// are reported in the summary and not cached.
    ///
    /// Progress is logged every 50 addresses. If `max_requests` is
    /// `Some(n)`, at most `n` addresses are geocoded. After the first
    /// REQUEST_DENIED no further request is sent.
    pub async fn geocode_batch(
        &self,
        addresses: Vec<AddressInput>,
        cache_dir: &Path,
        max_requests: Option<usize>,
    ) -> BatchSummary {
        let total = match max_requests {
            Some(n) => addresses.len().min(n),
            None => addresses.len(),
        };
        let mut summary = BatchSummary::default();
        if total == 0 {
            return summary;
        }

        info!(
            "Starting batch geocoding: {} addresses (concurrency {}, at most {:?} between requests)",
            total, self.concurrency, self.min_gap
        );

        let mut outcomes = stream::iter(addresses.into_iter().take(total))
            .map(|address| self.geocode_one(address, cache_dir))
            .buffer_unordered(self.concurrency);

        let mut done = 0;
        while let Some(outcome) = outcomes.next().await {
            match outcome {
                Outcome::Ok => summary.ok += 1,
                Outcome::Zero => summary.zero += 1,
                Outcome::Failed(f) => summary.failed.push(f),
                Outcome::NotSent => summary.not_sent += 1,
            }
            done += 1;
            if done % 50 == 0 || done == total {
                info!(
                    "Progress: {}/{} (OK: {}, ZERO: {}, ERR: {})",
                    done,
                    total,
                    summary.ok,
                    summary.zero,
                    summary.failed.len()
                );
            }
        }

        summary.fatal = self.fatal.get().cloned();
        summary
    }
}

enum Outcome {
    Ok,
    Zero,
    Failed(Failure),
    NotSent,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn ok_body(formatted: &str) -> String {
        serde_json::json!({
            "results": [{
                "formatted_address": formatted,
                "geometry": { "location": { "lat": -43.5, "lng": 172.6 }, "location_type": "ROOFTOP" },
                "place_id": "ChIJfake"
            }],
            "status": "OK"
        })
        .to_string()
    }

    fn status_body(status: &str) -> String {
        serde_json::json!({ "results": [], "status": status, "error_message": format!("{status} message") })
            .to_string()
    }

    /// A fake Geocoding API on a local port. `respond` gets the 0-based request
    /// number and the request line, and returns the JSON body to send. Returns
    /// the base URL and a counter of requests received.
    async fn fake_server(
        respond: impl Fn(usize, &str) -> String + Send + Sync + 'static,
    ) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/maps/api/geocode/json", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let respond = Arc::new(respond);
        let counter = Arc::clone(&hits);
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let respond = Arc::clone(&respond);
                let n = counter.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 1024];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        let read = sock.read(&mut chunk).await.unwrap();
                        if read == 0 {
                            return;
                        }
                        buf.extend_from_slice(&chunk[..read]);
                    }
                    let text = String::from_utf8_lossy(&buf);
                    let body = respond(n, text.lines().next().unwrap_or(""));
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(reply.as_bytes()).await;
                });
            }
        });
        (base_url, hits)
    }

    fn client(base_url: String, concurrency: usize) -> GeocoderClient {
        GeocoderClient::new("test-key".to_string(), concurrency, 1000, Some("NZ".to_string()))
            .with_base_url(base_url)
            .with_retry_base(Duration::from_millis(1))
    }

    fn batch(n: usize) -> Vec<AddressInput> {
        (0..n)
            .map(|i| AddressInput {
                address_raw: format!("raw{i}"),
                address_clean: format!("addr{i}"),
                dedup_key: format!("ADDR{i}"),
                bounds: None,
            })
            .collect()
    }

    fn cached_files(cache_dir: &Path) -> usize {
        match std::fs::read_dir(cache_dir) {
            Ok(entries) => entries
                .filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "json"))
                .count(),
            Err(_) => 0,
        }
    }

    #[tokio::test]
    async fn ok_and_zero_results_are_cached_with_the_request_recorded() {
        let (url, _) = fake_server(|_, line| {
            if line.contains("addr0") { ok_body("0 Example Drive") } else { status_body("ZERO_RESULTS") }
        })
        .await;
        let tmp = TempDir::new().unwrap();
        let c = client(url, 2);

        let summary = c.geocode_batch(batch(2), tmp.path(), None).await;

        assert_eq!((summary.ok, summary.zero, summary.failed.len()), (1, 1, 0));
        assert_eq!(cached_files(tmp.path()), 2);
        let hash = crate::address::cache_hash("ADDR0", &RequestParams::new(Some("NZ")));
        let saved: Value =
            serde_json::from_str(&std::fs::read_to_string(tmp.path().join(format!("{hash}.json"))).unwrap()).unwrap();
        assert_eq!(saved["status"], "OK");
        assert_eq!(saved["_request"]["country"], "NZ");
        assert!(saved["_request"]["requested_at"].is_string());
    }

    #[tokio::test]
    async fn error_statuses_are_reported_and_not_cached() {
        let (url, _) = fake_server(|_, line| {
            if line.contains("addr0") {
                status_body("INVALID_REQUEST")
            } else if line.contains("addr1") {
                status_body("UNKNOWN_ERROR")
            } else {
                status_body("OVER_QUERY_LIMIT")
            }
        })
        .await;
        let tmp = TempDir::new().unwrap();

        let summary = client(url, 3).geocode_batch(batch(3), tmp.path(), None).await;

        assert_eq!((summary.ok, summary.zero), (0, 0));
        let mut statuses: Vec<_> = summary.failed.iter().map(|f| f.status.as_str()).collect();
        statuses.sort();
        assert_eq!(statuses, ["INVALID_REQUEST", "OVER_QUERY_LIMIT", "UNKNOWN_ERROR"]);
        assert_eq!(summary.failed.iter().find(|f| f.status == "INVALID_REQUEST").unwrap().address_raw, "raw0");
        assert_eq!(cached_files(tmp.path()), 0, "errors must not be cached");
        assert!(summary.fatal.is_none());
    }

    #[tokio::test]
    async fn request_denied_stops_the_run() {
        let (url, hits) = fake_server(|_, _| status_body("REQUEST_DENIED")).await;
        let tmp = TempDir::new().unwrap();

        let summary = client(url, 1).geocode_batch(batch(20), tmp.path(), None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 1, "no request after the first denial");
        assert_eq!(summary.fatal.as_deref(), Some("REQUEST_DENIED: REQUEST_DENIED message"));
        assert_eq!(summary.failed.len(), 1);
        assert_eq!(summary.not_sent, 19);
        assert_eq!(cached_files(tmp.path()), 0);
    }

    #[tokio::test]
    async fn over_daily_limit_stops_the_run_like_request_denied() {
        let (url, hits) = fake_server(|_, _| status_body("OVER_DAILY_LIMIT")).await;
        let tmp = TempDir::new().unwrap();

        let summary = client(url, 1).geocode_batch(batch(20), tmp.path(), None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 1, "no retries and no further requests");
        assert_eq!(summary.fatal.as_deref(), Some("OVER_DAILY_LIMIT: OVER_DAILY_LIMIT message"));
        assert_eq!((summary.failed.len(), summary.not_sent), (1, 19));
        assert_eq!(cached_files(tmp.path()), 0);
    }

    #[tokio::test]
    async fn a_cache_write_failure_stops_the_run() {
        let (url, hits) = fake_server(|_, _| ok_body("x")).await;
        let tmp = TempDir::new().unwrap();
        // A file where the cache directory should be: create_dir_all fails.
        let not_a_dir = tmp.path().join("cache");
        std::fs::write(&not_a_dir, "").unwrap();

        let summary = client(url, 1).geocode_batch(batch(10), &not_a_dir, None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 1, "no more paid requests once saving fails");
        let fatal = summary.fatal.expect("fatal");
        assert!(fatal.contains("could not write the cache"), "{fatal}");
        assert_eq!(summary.ok, 0, "an answer that was not saved is not counted as done");
        assert_eq!(summary.failed.len(), 1);
        assert_eq!(summary.failed[0].status, "CACHE_WRITE_FAILED");
        assert_eq!(summary.not_sent, 9);
    }

    #[tokio::test]
    async fn over_query_limit_is_not_fatal() {
        let (url, _) = fake_server(|_, _| status_body("OVER_QUERY_LIMIT")).await;
        let tmp = TempDir::new().unwrap();

        let summary = client(url, 1).geocode_batch(batch(2), tmp.path(), None).await;

        assert!(summary.fatal.is_none());
        assert_eq!(summary.failed.len(), 2, "both tried, both gave up after retries");
    }

    #[tokio::test]
    async fn request_denied_with_concurrency_sends_at_most_one_wave() {
        let (url, hits) = fake_server(|_, _| status_body("REQUEST_DENIED")).await;
        let tmp = TempDir::new().unwrap();

        let summary = client(url, 3).geocode_batch(batch(50), tmp.path(), None).await;

        assert!(hits.load(Ordering::SeqCst) <= 3, "hits: {}", hits.load(Ordering::SeqCst));
        assert!(summary.fatal.is_some());
        assert_eq!(summary.failed.len() + summary.not_sent, 50);
    }

    #[tokio::test]
    async fn unknown_error_and_over_query_limit_are_retried_then_succeed() {
        let (url, hits) = fake_server(|n, _| match n {
            0 => status_body("UNKNOWN_ERROR"),
            1 => status_body("OVER_QUERY_LIMIT"),
            _ => ok_body("0 Example Drive"),
        })
        .await;
        let tmp = TempDir::new().unwrap();

        let summary = client(url, 1).geocode_batch(batch(1), tmp.path(), None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 3);
        assert_eq!((summary.ok, summary.failed.len()), (1, 0));
        assert_eq!(cached_files(tmp.path()), 1);
    }

    #[tokio::test]
    async fn retries_give_up_after_three_and_leave_the_address_uncached() {
        let (url, hits) = fake_server(|_, _| status_body("UNKNOWN_ERROR")).await;
        let tmp = TempDir::new().unwrap();

        let summary = client(url, 1).geocode_batch(batch(1), tmp.path(), None).await;

        assert_eq!(hits.load(Ordering::SeqCst), 4, "one try and three retries");
        assert_eq!(summary.failed.len(), 1);
        assert_eq!(cached_files(tmp.path()), 0);
    }

    #[tokio::test]
    async fn a_transport_error_does_not_leak_the_api_key() {
        // Nothing listens on port 1, so the request fails before any response.
        let c = GeocoderClient::new("SECRET-KEY".to_string(), 1, 1000, None)
            .with_base_url("http://127.0.0.1:1/geocode".to_string());
        let tmp = TempDir::new().unwrap();

        let summary = c.geocode_batch(batch(1), tmp.path(), None).await;

        assert_eq!(summary.failed.len(), 1);
        assert_eq!(summary.failed[0].status, "ERROR");
        assert!(!summary.failed[0].message.contains("SECRET-KEY"), "{}", summary.failed[0].message);
    }

    #[tokio::test]
    async fn qps_spaces_requests_even_with_spare_concurrency() {
        let (url, hits) = fake_server(|_, _| ok_body("x")).await;
        let tmp = TempDir::new().unwrap();
        // 20 per second is one every 50 ms, so five requests need 4 gaps.
        let c = GeocoderClient::new("test-key".to_string(), 5, 20, None).with_base_url(url);

        let started = std::time::Instant::now();
        let summary = c.geocode_batch(batch(5), tmp.path(), None).await;

        assert_eq!(summary.ok, 5);
        assert_eq!(hits.load(Ordering::SeqCst), 5);
        assert!(started.elapsed() >= Duration::from_millis(190), "{:?}", started.elapsed());
    }

    #[tokio::test]
    async fn retries_count_against_the_qps_limit() {
        let (url, hits) = fake_server(|n, _| if n < 2 { status_body("UNKNOWN_ERROR") } else { ok_body("x") }).await;
        let tmp = TempDir::new().unwrap();
        let c = GeocoderClient::new("test-key".to_string(), 1, 20, None)
            .with_base_url(url)
            .with_retry_base(Duration::from_millis(1));

        let started = std::time::Instant::now();
        let summary = c.geocode_batch(batch(1), tmp.path(), None).await;

        assert_eq!(summary.ok, 1);
        assert_eq!(hits.load(Ordering::SeqCst), 3);
        assert!(started.elapsed() >= Duration::from_millis(90), "{:?}", started.elapsed());
    }

    #[tokio::test]
    async fn geocode_batch_empty_input() {
        let c = GeocoderClient::new("test-key".to_string(), 5, 1000, Some("NZ".to_string()));
        let summary = c.geocode_batch(vec![], Path::new("/nonexistent"), None).await;
        assert_eq!((summary.ok, summary.zero, summary.failed.len(), summary.not_sent), (0, 0, 0, 0));
    }

    #[tokio::test]
    async fn geocode_batch_max_requests_caps_the_run() {
        let (url, hits) = fake_server(|_, _| ok_body("x")).await;
        let tmp = TempDir::new().unwrap();

        let none = client(url.clone(), 2).geocode_batch(batch(5), tmp.path(), Some(0)).await;
        assert_eq!(none.ok, 0);
        assert_eq!(hits.load(Ordering::SeqCst), 0);

        let two = client(url, 2).geocode_batch(batch(5), tmp.path(), Some(2)).await;
        assert_eq!(two.ok, 2);
        assert_eq!(hits.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn url_applies_country_bias_and_filter() {
        let url = build_url(GOOGLE_GEOCODE_URL, "1 Example Street", Some("SG"), None, "TEST_KEY");
        assert!(url.starts_with("https://maps.googleapis.com/maps/api/geocode/json?address="));
        assert!(url.contains("region=sg"), "region is lowercased: {url}");
        assert!(url.contains("components=country:SG"), "filter is uppercased: {url}");
        assert!(url.contains("key=TEST_KEY"));
        assert!(url.contains("Example%20Street"));
    }

    #[test]
    fn url_without_country_searches_globally() {
        let url = build_url(GOOGLE_GEOCODE_URL, "1 Example Street", None, None, "TEST_KEY");
        assert!(!url.contains("region="));
        assert!(!url.contains("components="));
    }

    #[test]
    fn url_treats_blank_country_as_absent() {
        // An empty --country must not emit `components=country:`, which would
        // filter out every result and read as "address not found".
        let url = build_url(GOOGLE_GEOCODE_URL, "1 Example Street", Some("  "), None, "TEST_KEY");
        assert!(!url.contains("components="));
    }

    #[test]
    fn url_without_bounds_has_no_bounds_parameter() {
        let url = build_url(GOOGLE_GEOCODE_URL, "1 Example Street", Some("NZ"), None, "TEST_KEY");
        assert!(!url.contains("bounds"), "{url}");
    }

    #[test]
    fn url_sends_bounds_as_a_south_west_pipe_north_east_viewport() {
        let b: Bounds = "-41.4,174.6,-41.1,175.2".parse().unwrap();
        let url = build_url(GOOGLE_GEOCODE_URL, "1 Example Street", Some("NZ"), Some(&b), "TEST_KEY");
        assert!(url.contains("&bounds=-41.4%2C174.6%7C-41.1%2C175.2&"), "{url}");
    }

    #[tokio::test]
    async fn bounds_are_sent_cached_under_their_own_key_and_recorded() {
        let (url, hits) = fake_server(|_, line| {
            if line.contains("bounds=-41.4%2C174.6%7C-41.1%2C175.2") { ok_body("Wellington") } else { ok_body("elsewhere") }
        })
        .await;
        let tmp = TempDir::new().unwrap();
        let wellington: Bounds = "-41.4,174.6,-41.1,175.2".parse().unwrap();
        let mut two = batch(1);
        two.push(AddressInput { bounds: Some(wellington), ..batch(1).remove(0) });

        let summary = client(url, 2).geocode_batch(two, tmp.path(), None).await;

        assert_eq!(summary.ok, 2);
        assert_eq!(hits.load(Ordering::SeqCst), 2, "same address, two bounds, two requests");
        let nz = RequestParams::new(Some("NZ"));
        let read = |p: &RequestParams| -> Value {
            let path = tmp.path().join(format!("{}.json", crate::address::cache_hash("ADDR0", p)));
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
        };
        let biased = read(&nz.with_bounds(Some(wellington)));
        assert_eq!(biased["results"][0]["formatted_address"], "Wellington");
        assert_eq!(biased["_request"]["bounds"], "-41.4,174.6,-41.1,175.2");
        assert_eq!(read(&nz)["results"][0]["formatted_address"], "elsewhere");
    }
}

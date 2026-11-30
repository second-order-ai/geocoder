use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use reqwest::Client;
use serde_json::Value;
use tokio::sync::Semaphore;
use tracing::{debug, error, info, warn};

use crate::address::{cache_hash, RequestParams};
use crate::cache;

/// Result of geocoding a single address.
#[derive(Debug)]
pub struct GeocodeResult {
    /// Original address as it appears in the source data.
    pub address_raw: String,
    /// Deduplication key (upper-cased clean address).
    pub dedup_key: String,
    /// Full raw JSON response from Google.
    pub json: Value,
}

/// Google Maps Geocoding API client with concurrency control.
pub struct GeocoderClient {
    api_key: String,
    /// ISO 3166-1 alpha-2 country code used to bias and filter results, e.g.
    /// "NZ", "SG". `None` searches globally.
    ///
    /// This was hardcoded to NZ, which silently made the tool wrong rather than
    /// broken anywhere else: `components=country:NZ` filters results out, so a
    /// Singapore address returns ZERO_RESULTS and reads as "not found" instead
    /// of "you asked the wrong country".
    ///
    /// Kept as [`RequestParams`] because the same normalised value goes into
    /// the request, the cache key and the `_request` record.
    params: RequestParams,
    client: Client,
    semaphore: Arc<Semaphore>,
}

/// Build the Geocoding API request URL.
///
/// `country` is an ISO 3166-1 alpha-2 code. When present it sets both `region`
/// (a soft bias) and `components=country:` (a hard filter). When absent neither
/// is sent and the search is global.
pub fn build_url(address: &str, country: Option<&str>, api_key: &str) -> String {
    let mut url = format!(
        "https://maps.googleapis.com/maps/api/geocode/json?address={}",
        urlencoding::encode(address)
    );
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
    url.push_str(&format!("&key={}", api_key));
    url
}

impl GeocoderClient {
    /// Create a new geocoder client.
    ///
    /// `concurrency` controls the max number of concurrent API requests.
    pub fn new(api_key: String, concurrency: usize, country: Option<String>) -> Self {
        Self {
            api_key,
            params: RequestParams::new(country.as_deref()),
            client: Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("failed to build HTTP client"),
            semaphore: Arc::new(Semaphore::new(concurrency)),
        }
    }

    /// Geocode a single address via the Google Maps Geocoding API.
    ///
    /// Returns the full raw JSON response from Google.
    /// Applies region biasing and component filtering when a country is set.
    pub async fn geocode_address(&self, address: &str) -> anyhow::Result<Value> {
        let _permit = self.semaphore.acquire().await?;

        let url = build_url(address, self.params.country.as_deref(), &self.api_key);

        let mut retries = 0u32;
        let max_retries = 3u32;

        loop {
            debug!("Geocoding: {}", address);
            let resp = self.client.get(&url).send().await?;
            let json: Value = resp.json().await?;

            let status = json["status"].as_str().unwrap_or("UNKNOWN");

            match status {
                "OK" | "ZERO_RESULTS" => {
                    return Ok(json);
                }
                "OVER_QUERY_LIMIT" => {
                    retries += 1;
                    if retries > max_retries {
                        error!(
                            "OVER_QUERY_LIMIT after {} retries for: {}",
                            max_retries, address
                        );
                        return Ok(json);
                    }
                    let backoff = Duration::from_millis(500 * 2u64.pow(retries));
                    warn!(
                        "OVER_QUERY_LIMIT, retrying in {:?} (attempt {}/{}): {}",
                        backoff, retries, max_retries, address
                    );
                    tokio::time::sleep(backoff).await;
                }
                "REQUEST_DENIED" => {
                    error!("REQUEST_DENIED for: {} — check your API key", address);
                    return Ok(json);
                }
                _ => {
                    error!("Unexpected status '{}' for: {}", status, address);
                    return Ok(json);
                }
            }
        }
    }

    /// Geocode a batch of addresses concurrently with cache integration.
    ///
    /// Takes `(address_raw, address_clean, dedup_key)` triples. Spawns
    /// concurrent tasks bounded by the client's semaphore. Each response
    /// is saved to the cache directory immediately after receipt.
    ///
    /// Progress is logged every 50 addresses. If `max_requests` is
    /// `Some(n)`, at most `n` addresses are geocoded.
    ///
    /// Returns a vector of [`GeocodeResult`] for every address that was
    /// geocoded (successful or not).
    pub async fn geocode_batch(
        self: &Arc<Self>,
        addresses: Vec<(String, String, String)>, // (raw, clean, dedup_key)
        cache_dir: &Path,
        max_requests: Option<usize>,
    ) -> Vec<GeocodeResult> {
        let total = match max_requests {
            Some(n) => addresses.len().min(n),
            None => addresses.len(),
        };

        if total == 0 {
            return Vec::new();
        }

        info!(
            "Starting batch geocoding: {} addresses (concurrency {})",
            total,
            self.semaphore.available_permits()
        );

        let ok_count = Arc::new(AtomicUsize::new(0));
        let zero_count = Arc::new(AtomicUsize::new(0));
        let error_count = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));

        // Channel to collect results in order of completion
        let (tx, mut rx) = tokio::sync::mpsc::channel::<GeocodeResult>(total);

        // Spawn concurrent tasks
        let mut handles = Vec::with_capacity(total);
        for (raw, clean, key) in addresses.into_iter().take(total) {
            let client = Arc::clone(self);
            let tx = tx.clone();
            let cache_dir = cache_dir.to_path_buf();
            let ok_c = Arc::clone(&ok_count);
            let zero_c = Arc::clone(&zero_count);
            let err_c = Arc::clone(&error_count);
            let done = Arc::clone(&completed);
            let total_count = total;

            handles.push(tokio::spawn(async move {
                let hash = cache_hash(&key, &client.params);
                match client.geocode_address(&clean).await {
                    Ok(json) => {
                        let status = json["status"].as_str().unwrap_or("UNKNOWN");
                        match status {
                            "OK" => { ok_c.fetch_add(1, Ordering::Relaxed); }
                            "ZERO_RESULTS" => { zero_c.fetch_add(1, Ordering::Relaxed); }
                            _ => { err_c.fetch_add(1, Ordering::Relaxed); }
                        }

                        // Save to cache immediately
                        if let Err(e) = cache::save_response(
                            &cache_dir,
                            &key,
                            &hash,
                            &raw,
                            &json,
                            &client.params,
                        ) {
                            error!("Failed to cache response for '{}': {}", clean, e);
                        }

                        let n = done.fetch_add(1, Ordering::Relaxed) + 1;
                        if n % 50 == 0 || n == total_count {
                            info!(
                                "Progress: {}/{} (OK: {}, ZERO: {}, ERR: {})",
                                n,
                                total_count,
                                ok_c.load(Ordering::Relaxed),
                                zero_c.load(Ordering::Relaxed),
                                err_c.load(Ordering::Relaxed),
                            );
                        }

                        let _ = tx.send(GeocodeResult {
                            address_raw: raw,
                            dedup_key: key,
                            json,
                        }).await;
                    }
                    Err(e) => {
                        err_c.fetch_add(1, Ordering::Relaxed);
                        error!("Failed to geocode '{}': {}", clean, e);

                        let n = done.fetch_add(1, Ordering::Relaxed) + 1;
                        if n % 50 == 0 || n == total_count {
                            info!(
                                "Progress: {}/{} (OK: {}, ZERO: {}, ERR: {})",
                                n,
                                total_count,
                                ok_c.load(Ordering::Relaxed),
                                zero_c.load(Ordering::Relaxed),
                                err_c.load(Ordering::Relaxed),
                            );
                        }

                        // Send an error result so the caller knows
                        let _ = tx.send(GeocodeResult {
                            address_raw: raw,
                            dedup_key: key,
                            json: serde_json::json!({
                                "status": "ERROR",
                                "error_message": e.to_string(),
                                "results": []
                            }),
                        }).await;
                    }
                }
            }));
        }

        // Drop the original sender so rx completes when all tasks finish
        drop(tx);

        // Collect results
        let mut results = Vec::with_capacity(total);
        while let Some(result) = rx.recv().await {
            results.push(result);
        }

        // Wait for all tasks to finish (they should be done already)
        for h in handles {
            let _ = h.await;
        }

        info!(
            "Batch complete — geocoded {} addresses. OK: {}, ZERO_RESULTS: {}, ERRORS: {}",
            total,
            ok_count.load(Ordering::Relaxed),
            zero_count.load(Ordering::Relaxed),
            error_count.load(Ordering::Relaxed),
        );

        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_builds_with_valid_concurrency() {
        let client = GeocoderClient::new("test-key".to_string(), 5, Some("NZ".to_string()));
        assert_eq!(client.semaphore.available_permits(), 5);
    }

    #[test]
    fn client_builds_with_concurrency_one() {
        let client = GeocoderClient::new("test-key".to_string(), 1, Some("NZ".to_string()));
        assert_eq!(client.semaphore.available_permits(), 1);
    }

    #[test]
    fn client_builds_with_high_concurrency() {
        let client = GeocoderClient::new("test-key".to_string(), 50, Some("NZ".to_string()));
        assert_eq!(client.semaphore.available_permits(), 50);
    }

    #[test]
    fn geocode_result_debug() {
        // Verify GeocodeResult derives Debug (compile-time check mostly)
        let result = GeocodeResult {
            address_raw: "17 Example Drive".to_string(),
            dedup_key: "17 EXAMPLE DRIVE".to_string(),
            json: serde_json::json!({"status": "OK"}),
        };
        let debug_str = format!("{:?}", result);
        assert!(debug_str.contains("Example"));
    }

    #[tokio::test]
    async fn geocode_batch_empty_input() {
        let client = Arc::new(GeocoderClient::new("test-key".to_string(), 5, Some("NZ".to_string())));
        let cache_dir = std::path::PathBuf::from("/tmp/test-geocode-empty");
        let results = client.geocode_batch(vec![], &cache_dir, None).await;
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn geocode_batch_max_requests_zero_means_none() {
        let client = Arc::new(GeocoderClient::new("test-key".to_string(), 5, Some("NZ".to_string())));
        let cache_dir = std::path::PathBuf::from("/tmp/test-geocode-max0");
        let addresses = vec![
            ("raw1".to_string(), "clean1".to_string(), "KEY1".to_string()),
            ("raw2".to_string(), "clean2".to_string(), "KEY2".to_string()),
        ];
        // max_requests = Some(0) geocodes nothing
        let results = client.geocode_batch(addresses, &cache_dir, Some(0)).await;
        assert!(results.is_empty());
    }

    #[test]
    fn url_applies_country_bias_and_filter() {
        let url = build_url("1 Example Street", Some("SG"), "TEST_KEY");
        assert!(url.contains("region=sg"), "region is lowercased: {url}");
        assert!(url.contains("components=country:SG"), "filter is uppercased: {url}");
        assert!(url.contains("key=TEST_KEY"));
        assert!(url.contains("Example%20Street"));
    }

    #[test]
    fn url_without_country_searches_globally() {
        let url = build_url("1 Example Street", None, "TEST_KEY");
        assert!(!url.contains("region="));
        assert!(!url.contains("components="));
    }

    #[test]
    fn url_treats_blank_country_as_absent() {
        // An empty --country must not emit `components=country:`, which would
        // filter out every result and read as "address not found".
        let url = build_url("1 Example Street", Some("  "), "TEST_KEY");
        assert!(!url.contains("components="));
    }

}

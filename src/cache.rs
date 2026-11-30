use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use tracing::{debug, info, warn};

use crate::address::RequestParams;
use crate::types::AddressInput;

/// Only a final answer is cached: the address was found, or Google says it
/// cannot be. Every other status (REQUEST_DENIED, INVALID_REQUEST,
/// OVER_QUERY_LIMIT, UNKNOWN_ERROR, ...) describes the request or the moment,
/// not the address, so it must be asked again.
pub fn is_cacheable_status(status: &str) -> bool {
    matches!(status, "OK" | "ZERO_RESULTS")
}

/// Load the cache by checking for `{hash}.json` files matching the given addresses.
///
/// This bypasses the `_manifest.csv` file entirely, making it robust against
/// corruption from concurrent writes. For each address, we compute the
/// `cache_hash` of the dedup key and the request parameters (the run's, plus
/// the address's bounds), and check if the corresponding JSON file exists. The
/// map is keyed by that hash, since one dedup key can have several.
pub fn load_cache_from_addresses(
    addresses: &[AddressInput],
    cache_dir: &Path,
    params: &RequestParams,
) -> HashMap<String, PathBuf> {
    let mut map = HashMap::new();
    let mut stale = 0;

    if !cache_dir.exists() {
        return map;
    }

    for addr in addresses {
        let hash = addr.cache_hash(params);
        let json_path = cache_dir.join(format!("{}.json", hash));
        if let Ok(text) = fs::read_to_string(&json_path) {
            // Earlier versions cached every response. An error response
            // (or an unreadable file) is not an answer: fetch it again.
            let status = serde_json::from_str::<serde_json::Value>(&text)
                .ok()
                .and_then(|v| v["status"].as_str().map(String::from));
            if status.as_deref().is_some_and(is_cacheable_status) {
                map.insert(hash, json_path);
            } else {
                stale += 1;
            }
        }
    }

    if stale > 0 {
        warn!("Ignoring {} cached error responses from an earlier run; they will be fetched again", stale);
    }

    info!(
        "Cache contains {} entries (checked {} addresses)",
        map.len(),
        addresses.len()
    );
    map
}

/// Save a single geocoding response to the cache.
///
/// Writes the full JSON to `{cache_dir}/{hash}.json` and appends to `_manifest.csv`.
/// The request parameters and the time of the request (`requested_at`, UTC,
/// ISO 8601) are recorded in the JSON under `_request`, so a cache file says
/// how and when it was produced.
pub fn save_response(
    cache_dir: &Path,
    dedup_key: &str,
    hash: &str,
    address_raw: &str,
    response_json: &serde_json::Value,
    params: &RequestParams,
) -> anyhow::Result<()> {
    fs::create_dir_all(cache_dir)?;

    // Write JSON file
    let json_path = cache_dir.join(format!("{}.json", hash));
    let mut response_json = response_json.clone();
    if let Some(obj) = response_json.as_object_mut() {
        // The key parameters, plus when the request was made. The time is not
        // part of the key, so it lives only here.
        let mut request = serde_json::to_value(params)?;
        request["requested_at"] = chrono::Utc::now()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            .into();
        obj.insert("_request".to_string(), request);
    }
    let json_str = serde_json::to_string_pretty(&response_json)?;
    fs::write(&json_path, json_str)?;

    // Append to manifest
    let manifest_path = cache_dir.join("_manifest.csv");
    let needs_header = !manifest_path.exists();
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&manifest_path)?;

    if needs_header {
        writeln!(file, "dedup_key,hash,address_raw")?;
    }

    // Simple CSV escaping: quote fields that contain commas or quotes
    let escaped_key = csv_escape(dedup_key);
    let escaped_raw = csv_escape(address_raw);
    writeln!(file, "{},{},{}", escaped_key, hash, escaped_raw)?;

    debug!("Cached response for {} → {}.json", dedup_key, hash);
    Ok(())
}

/// Clear the entire cache directory.
pub fn clear_cache(cache_dir: &Path) -> anyhow::Result<()> {
    if cache_dir.exists() {
        fs::remove_dir_all(cache_dir)?;
        info!("Cleared cache directory: {}", cache_dir.display());
    }
    fs::create_dir_all(cache_dir)?;
    Ok(())
}

/// Simple CSV field escaping.
fn csv_escape(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address::cache_hash;
    use serde_json::json;
    use tempfile::TempDir;

    /// Helper: create a realistic Google geocoding API response.
    fn fake_google_response(status: &str, formatted: &str, lat: f64, lng: f64) -> serde_json::Value {
        json!({
            "results": [{
                "formatted_address": formatted,
                "geometry": {
                    "location": { "lat": lat, "lng": lng },
                    "location_type": "ROOFTOP"
                },
                "place_id": "ChIJtest123",
                "address_components": [
                    { "long_name": "Sampleton", "short_name": "Sampleton", "types": ["locality"] }
                ]
            }],
            "status": status
        })
    }

    /// Read the manifest back with a real CSV reader, as a check that the
    /// hand-rolled escaping round-trips.
    fn manifest_rows(cache_dir: &Path) -> Vec<Vec<String>> {
        let mut rdr = csv::Reader::from_path(cache_dir.join("_manifest.csv")).unwrap();
        rdr.records()
            .map(|r| r.unwrap().iter().map(String::from).collect())
            .collect()
    }

    fn read_json(path: &Path) -> serde_json::Value {
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }

    // ── save_response ─────────────────────────────────────────────────

    #[test]
    fn save_writes_json_and_manifest_row() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let resp = fake_google_response("OK", "12 Example Drive", -43.55, 172.60);

        save_response(&cache_dir, "12 EXAMPLE DRIVE", "abc123", "12 Example Drive", &resp, &RequestParams::default()).unwrap();

        let json = read_json(&cache_dir.join("abc123.json"));
        assert_eq!(json["status"], "OK");
        assert_eq!(json["results"][0]["geometry"]["location"]["lat"], -43.55);
        assert_eq!(
            manifest_rows(&cache_dir),
            vec![vec!["12 EXAMPLE DRIVE", "abc123", "12 Example Drive"]]
        );
    }

    #[test]
    fn save_multiple_entries() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        for (key, hash) in [("KEY_A", "hash_a"), ("KEY_B", "hash_b"), ("KEY_C", "hash_c")] {
            let resp = fake_google_response("OK", key, -43.5, 172.6);
            save_response(&cache_dir, key, hash, key, &resp, &RequestParams::default()).unwrap();
        }

        assert_eq!(manifest_rows(&cache_dir).len(), 3);
        for hash in ["hash_a", "hash_b", "hash_c"] {
            assert!(cache_dir.join(format!("{hash}.json")).exists());
        }
    }

    #[test]
    fn save_address_with_commas_round_trips_through_manifest() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let raw = "Unit 3, 4 Sample Way, Kingsford";
        let key = "UNIT 3, 4 SAMPLE WAY, KINGSFORD";
        let resp = fake_google_response("OK", raw, -43.55, 172.55);

        save_response(&cache_dir, key, "comma_hash", raw, &resp, &RequestParams::default()).unwrap();

        assert_eq!(manifest_rows(&cache_dir), vec![vec![key, "comma_hash", raw]]);
    }

    #[test]
    fn save_address_with_quotes_round_trips_through_manifest() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let raw = r#"The "Warehouse" Store"#;
        let key = r#"THE "WAREHOUSE" STORE"#;
        let resp = fake_google_response("OK", raw, -43.5, 172.6);

        save_response(&cache_dir, key, "quote_hash", raw, &resp, &RequestParams::default()).unwrap();

        assert_eq!(manifest_rows(&cache_dir), vec![vec![key, "quote_hash", raw]]);
    }

    #[test]
    fn duplicate_save_overwrites_json_and_appends_manifest() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let resp1 = fake_google_response("ZERO_RESULTS", "", 0.0, 0.0);
        let resp2 = fake_google_response("OK", "Updated", -43.5, 172.6);

        save_response(&cache_dir, "KEY", "same_hash", "raw", &resp1, &RequestParams::default()).unwrap();
        save_response(&cache_dir, "KEY", "same_hash", "raw", &resp2, &RequestParams::default()).unwrap();

        assert_eq!(read_json(&cache_dir.join("same_hash.json"))["status"], "OK");
        assert_eq!(manifest_rows(&cache_dir).len(), 2, "manifest is append-only");
    }

    #[test]
    fn save_records_request_params_in_the_json() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let resp = fake_google_response("OK", "x", -43.5, 172.6);

        save_response(&cache_dir, "K1", "h1", "k1", &resp, &RequestParams::new(Some("nz"))).unwrap();
        save_response(&cache_dir, "K2", "h2", "k2", &resp, &RequestParams::new(None)).unwrap();

        let (r1, r2) = (read_json(&cache_dir.join("h1.json")), read_json(&cache_dir.join("h2.json")));
        assert_eq!(r1["_request"]["country"], "NZ");
        assert!(r2["_request"].get("country").is_none());
        assert_eq!(r2["_request"].as_object().unwrap().len(), 1, "only requested_at");
        // The rest of Google's response is untouched.
        assert_eq!(read_json(&cache_dir.join("h1.json"))["results"], resp["results"]);
    }

    #[test]
    fn save_records_when_the_request_was_made() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let resp = fake_google_response("OK", "x", -43.5, 172.6);

        let before = chrono::Utc::now().timestamp();
        save_response(&cache_dir, "K", "h", "k", &resp, &RequestParams::default()).unwrap();
        let after = chrono::Utc::now().timestamp();

        let at = read_json(&cache_dir.join("h.json"))["_request"]["requested_at"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(at.ends_with('Z'), "UTC: {at}");
        let t = chrono::DateTime::parse_from_rfc3339(&at).unwrap().timestamp();
        assert!((before..=after).contains(&t), "{at}");
    }

    #[test]
    fn the_request_time_is_not_part_of_the_cache_key() {
        // Same address and params, saved at different moments: same file.
        let a = cache_hash("K", &RequestParams::new(Some("NZ")));
        assert_eq!(a, cache_hash("K", &RequestParams::new(Some("NZ"))));
        assert!(!serde_json::to_string(&RequestParams::new(Some("NZ"))).unwrap().contains("requested_at"));
    }

    // ── load_cache_from_addresses ─────────────────────────────────────

    #[test]
    fn load_from_nonexistent_dir_is_empty() {
        let tmp = TempDir::new().unwrap();
        let addrs = vec![AddressInput {
            address_raw: "x".into(),
            address_clean: "x".into(),
            dedup_key: "X".into(),
            bounds: None,
        }];
        assert!(load_cache_from_addresses(&addrs, &tmp.path().join("nope"), &RequestParams::default()).is_empty());
    }

    fn addr(raw: &str) -> AddressInput {
        AddressInput {
            address_raw: raw.into(),
            address_clean: raw.into(),
            dedup_key: crate::address::dedup_key(raw),
            bounds: None,
        }
    }

    #[test]
    fn load_finds_entries_only_under_the_same_request_params() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let a = addr("17 Example Drive");
        let nz = RequestParams::new(Some("NZ"));
        let resp = fake_google_response("OK", "x", -43.5, 172.6);
        save_response(&cache_dir, &a.dedup_key, &cache_hash(&a.dedup_key, &nz), &a.address_raw, &resp, &nz)
            .unwrap();

        let found = |p: &RequestParams| load_cache_from_addresses(std::slice::from_ref(&a), &cache_dir, p).len();
        assert_eq!(found(&nz), 1);
        assert_eq!(found(&RequestParams::new(None)), 0, "NZ entry must not answer a global run");
        assert_eq!(found(&RequestParams::new(Some("SG"))), 0);
    }

    #[test]
    fn load_keeps_one_entry_per_address_and_bounds() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let run = RequestParams::new(Some("NZ"));
        let (plain, wellington) = (addr("17 Example Drive"), AddressInput {
            bounds: Some("-41.4,174.6,-41.1,175.2".parse().unwrap()),
            ..addr("17 Example Drive")
        });
        let resp = fake_google_response("OK", "x", -43.5, 172.6);
        let p = wellington.params(&run);
        save_response(&cache_dir, &wellington.dedup_key, &cache_hash(&wellington.dedup_key, &p), "r", &resp, &p).unwrap();

        let found = |a: &AddressInput| load_cache_from_addresses(std::slice::from_ref(a), &cache_dir, &run).len();
        assert_eq!(found(&wellington), 1);
        assert_eq!(found(&plain), 0, "an answer for Wellington must not answer an unbiased run");
        let saved = read_json(&cache_dir.join(format!("{}.json", wellington.cache_hash(&run))));
        assert_eq!(saved["_request"]["bounds"], "-41.4,174.6,-41.1,175.2");
    }

    #[test]
    fn load_finds_a_legacy_global_entry_with_no_request_field() {
        use sha2::{Digest, Sha256};
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        fs::create_dir_all(&cache_dir).unwrap();
        let a = addr("17 Example Drive");
        let legacy = hex::encode(Sha256::digest(a.dedup_key.as_bytes()));
        let resp = fake_google_response("OK", "x", -43.5, 172.6);
        fs::write(cache_dir.join(format!("{legacy}.json")), resp.to_string()).unwrap();

        let found = load_cache_from_addresses(&[a], &cache_dir, &RequestParams::new(None));
        assert_eq!(found.len(), 1);
    }

    #[test]
    fn load_ignores_cached_error_responses_and_unreadable_files() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let none = RequestParams::default();
        let cases = [
            ("17 Example Drive", fake_google_response("OK", "x", -43.5, 172.6).to_string(), true),
            ("1 Nowhere St", json!({"results": [], "status": "ZERO_RESULTS"}).to_string(), true),
            ("2 Denied St", json!({"results": [], "status": "REQUEST_DENIED"}).to_string(), false),
            ("3 Limit St", json!({"results": [], "status": "OVER_QUERY_LIMIT"}).to_string(), false),
            ("4 Corrupt St", "{not json".to_string(), false),
        ];
        fs::create_dir_all(&cache_dir).unwrap();
        for (raw, body, _) in &cases {
            let a = addr(raw);
            fs::write(cache_dir.join(format!("{}.json", cache_hash(&a.dedup_key, &none))), body).unwrap();
        }

        for (raw, _, cached) in &cases {
            let found = load_cache_from_addresses(&[addr(raw)], &cache_dir, &none);
            assert_eq!(found.len() == 1, *cached, "{raw}");
        }
    }

    // ── clear_cache ───────────────────────────────────────────────────

    #[test]
    fn clear_cache_removes_all_entries() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let resp = fake_google_response("OK", "Test", -43.5, 172.6);
        save_response(&cache_dir, "KEY", "hash", "raw", &resp, &RequestParams::default()).unwrap();
        assert!(cache_dir.join("hash.json").exists());
        assert!(cache_dir.join("_manifest.csv").exists());

        clear_cache(&cache_dir).unwrap();

        assert!(cache_dir.exists());
        assert!(!cache_dir.join("hash.json").exists());
        assert!(!cache_dir.join("_manifest.csv").exists());
    }

    #[test]
    fn clear_cache_on_nonexistent_dir_creates_it() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("fresh_cache");

        assert!(!cache_dir.exists());
        clear_cache(&cache_dir).unwrap();
        assert!(cache_dir.exists());
    }

    // ── csv_escape unit tests ─────────────────────────────────────────

    #[test]
    fn csv_escape_plain_string() {
        assert_eq!(csv_escape("hello world"), "hello world");
    }

    #[test]
    fn csv_escape_string_with_comma() {
        assert_eq!(csv_escape("Unit 3, Way"), "\"Unit 3, Way\"");
    }

    #[test]
    fn csv_escape_string_with_quotes() {
        assert_eq!(csv_escape(r#"say "hi""#), r#""say ""hi""""#);
    }

    #[test]
    fn csv_escape_string_with_newline() {
        assert_eq!(csv_escape("line1\nline2"), "\"line1\nline2\"");
    }
}

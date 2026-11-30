use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use tracing::{debug, info};

use crate::address::cache_hash;
use crate::types::AddressInput;

/// Load the cache by checking for `{hash}.json` files matching the given addresses.
///
/// This bypasses the `_manifest.csv` file entirely, making it robust against
/// corruption from concurrent writes. For each address, we compute the
/// `cache_hash` of the dedup key and check if the corresponding JSON file exists.
pub fn load_cache_from_addresses(
    addresses: &[AddressInput],
    cache_dir: &Path,
) -> HashMap<String, PathBuf> {
    let mut map = HashMap::new();

    if !cache_dir.exists() {
        return map;
    }

    for addr in addresses {
        let hash = cache_hash(&addr.dedup_key);
        let json_path = cache_dir.join(format!("{}.json", hash));
        if json_path.exists() {
            map.insert(addr.dedup_key.clone(), json_path);
        }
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
pub fn save_response(
    cache_dir: &Path,
    dedup_key: &str,
    hash: &str,
    address_raw: &str,
    response_json: &serde_json::Value,
) -> anyhow::Result<()> {
    fs::create_dir_all(cache_dir)?;

    // Write JSON file
    let json_path = cache_dir.join(format!("{}.json", hash));
    let json_str = serde_json::to_string_pretty(response_json)?;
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

        save_response(&cache_dir, "12 EXAMPLE DRIVE", "abc123", "12 Example Drive", &resp).unwrap();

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
            save_response(&cache_dir, key, hash, key, &resp).unwrap();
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

        save_response(&cache_dir, key, "comma_hash", raw, &resp).unwrap();

        assert_eq!(manifest_rows(&cache_dir), vec![vec![key, "comma_hash", raw]]);
    }

    #[test]
    fn save_address_with_quotes_round_trips_through_manifest() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let raw = r#"The "Warehouse" Store"#;
        let key = r#"THE "WAREHOUSE" STORE"#;
        let resp = fake_google_response("OK", raw, -43.5, 172.6);

        save_response(&cache_dir, key, "quote_hash", raw, &resp).unwrap();

        assert_eq!(manifest_rows(&cache_dir), vec![vec![key, "quote_hash", raw]]);
    }

    #[test]
    fn duplicate_save_overwrites_json_and_appends_manifest() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let resp1 = fake_google_response("ZERO_RESULTS", "", 0.0, 0.0);
        let resp2 = fake_google_response("OK", "Updated", -43.5, 172.6);

        save_response(&cache_dir, "KEY", "same_hash", "raw", &resp1).unwrap();
        save_response(&cache_dir, "KEY", "same_hash", "raw", &resp2).unwrap();

        assert_eq!(read_json(&cache_dir.join("same_hash.json"))["status"], "OK");
        assert_eq!(manifest_rows(&cache_dir).len(), 2, "manifest is append-only");
    }

    // ── load_cache_from_addresses ─────────────────────────────────────

    #[test]
    fn load_from_nonexistent_dir_is_empty() {
        let tmp = TempDir::new().unwrap();
        let addrs = vec![AddressInput {
            address_raw: "x".into(),
            address_clean: "x".into(),
            dedup_key: "X".into(),
        }];
        assert!(load_cache_from_addresses(&addrs, &tmp.path().join("nope")).is_empty());
    }

    // ── clear_cache ───────────────────────────────────────────────────

    #[test]
    fn clear_cache_removes_all_entries() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let resp = fake_google_response("OK", "Test", -43.5, 172.6);
        save_response(&cache_dir, "KEY", "hash", "raw", &resp).unwrap();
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

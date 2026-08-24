use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use tracing::{debug, info};

use crate::address::cache_hash;
use crate::types::AddressInput;

/// Load the cache manifest: a map from dedup_key → JSON file path.
///
/// Scans the cache directory for `.json` files and reads the companion
/// `_manifest.csv` to reconstruct the mapping.
///
/// **Note**: Prefer [`load_cache_from_addresses`] which is robust against
/// corrupt manifests from concurrent writes.
pub fn load_cache(cache_dir: &Path) -> anyhow::Result<HashMap<String, PathBuf>> {
    let manifest_path = cache_dir.join("_manifest.csv");
    let mut map = HashMap::new();

    if !manifest_path.exists() {
        debug!("No cache manifest found at {}", manifest_path.display());
        return Ok(map);
    }

    let mut rdr = csv::Reader::from_path(&manifest_path)?;
    for result in rdr.records() {
        let record = result?;
        if record.len() >= 2 {
            let key = record[0].to_string();
            let hash = record[1].to_string();
            let json_path = cache_dir.join(format!("{}.json", hash));
            if json_path.exists() {
                map.insert(key, json_path);
            }
        }
    }

    info!("Loaded {} entries from cache manifest", map.len());
    Ok(map)
}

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

/// Read a cached JSON response from a file path.
pub fn read_cached_response(path: &Path) -> anyhow::Result<serde_json::Value> {
    let contents = fs::read_to_string(path)?;
    let val: serde_json::Value = serde_json::from_str(&contents)?;
    Ok(val)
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

    // ── Round-trip: save then load ────────────────────────────────────

    #[test]
    fn round_trip_save_then_load() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        let key = "12 EXAMPLE DRIVE NORTHFIELD SAMPLETON 8024";
        let hash = "abc123def456";
        let raw = "12 Example Drive Northfield Sampleton 8024";
        let resp = fake_google_response("OK", "12 Example Drive, Northfield, Sampleton 8024", -43.55, 172.60);

        save_response(&cache_dir, key, hash, raw, &resp).unwrap();

        let loaded = load_cache(&cache_dir).unwrap();
        assert_eq!(loaded.len(), 1);
        assert!(loaded.contains_key(key));

        // JSON file is valid and matches what we saved
        let json_path = loaded.get(key).unwrap();
        let loaded_json = read_cached_response(json_path).unwrap();
        assert_eq!(loaded_json["status"], "OK");
        assert_eq!(loaded_json["results"][0]["geometry"]["location"]["lat"], -43.55);
    }

    #[test]
    fn round_trip_multiple_entries() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        let entries = vec![
            ("KEY_A", "hash_a", "Address A", fake_google_response("OK", "Address A, XX", -43.5, 172.6)),
            ("KEY_B", "hash_b", "Address B", fake_google_response("OK", "Address B, XX", -43.6, 172.7)),
            ("KEY_C", "hash_c", "Address C", fake_google_response("ZERO_RESULTS", "", 0.0, 0.0)),
        ];

        for (key, hash, raw, resp) in &entries {
            save_response(&cache_dir, key, hash, raw, resp).unwrap();
        }

        let loaded = load_cache(&cache_dir).unwrap();
        assert_eq!(loaded.len(), 3);
        assert!(loaded.contains_key("KEY_A"));
        assert!(loaded.contains_key("KEY_B"));
        assert!(loaded.contains_key("KEY_C"));
    }

    // ── Empty / missing cache ─────────────────────────────────────────

    #[test]
    fn load_empty_cache_returns_empty_map() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("nonexistent_cache");

        let loaded = load_cache(&cache_dir).unwrap();
        assert!(loaded.is_empty());
    }

    #[test]
    fn load_cache_with_manifest_but_missing_json_skips_entry() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        fs::create_dir_all(&cache_dir).unwrap();

        // Write a manifest that references a non-existent JSON file
        let manifest = cache_dir.join("_manifest.csv");
        fs::write(&manifest, "dedup_key,hash,address_raw\nSOME KEY,missing_hash,Some Address\n").unwrap();

        let loaded = load_cache(&cache_dir).unwrap();
        assert!(loaded.is_empty(), "Should skip entries whose JSON file is missing");
    }

    // ── clear_cache ───────────────────────────────────────────────────

    #[test]
    fn clear_cache_removes_all_entries() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        // Save something first
        let resp = fake_google_response("OK", "Test", -43.5, 172.6);
        save_response(&cache_dir, "KEY", "hash", "raw", &resp).unwrap();
        assert!(cache_dir.join("hash.json").exists());
        assert!(cache_dir.join("_manifest.csv").exists());

        // Clear
        clear_cache(&cache_dir).unwrap();

        // Directory exists but is empty
        assert!(cache_dir.exists());
        let loaded = load_cache(&cache_dir).unwrap();
        assert!(loaded.is_empty());
        assert!(!cache_dir.join("hash.json").exists());
    }

    #[test]
    fn clear_cache_on_nonexistent_dir_creates_it() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("fresh_cache");

        assert!(!cache_dir.exists());
        clear_cache(&cache_dir).unwrap();
        assert!(cache_dir.exists());
    }

    // ── read_cached_response ──────────────────────────────────────────

    #[test]
    fn read_cached_response_returns_valid_json() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        let resp = fake_google_response("OK", "17 Test St, Sampleton", -43.53, 172.63);
        save_response(&cache_dir, "KEY", "myhash", "raw addr", &resp).unwrap();

        let json_path = cache_dir.join("myhash.json");
        let loaded = read_cached_response(&json_path).unwrap();
        assert_eq!(loaded["status"], "OK");
        assert_eq!(loaded["results"][0]["formatted_address"], "17 Test St, Sampleton");
        assert_eq!(loaded["results"][0]["place_id"], "ChIJtest123");
    }

    // ── CSV escaping for addresses with special characters ────────────

    #[test]
    fn save_and_load_address_with_commas() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        let raw = "Unit 3, 4 Sample Way, Kingsford";
        let key = "UNIT 3, 4 SAMPLE WAY, KINGSFORD";
        let resp = fake_google_response("OK", raw, -43.55, 172.55);

        save_response(&cache_dir, key, "comma_hash", raw, &resp).unwrap();

        let loaded = load_cache(&cache_dir).unwrap();
        assert_eq!(loaded.len(), 1);
        assert!(loaded.contains_key(key), "Key with commas should round-trip through CSV");
    }

    #[test]
    fn save_and_load_address_with_quotes() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        let raw = r#"The "Warehouse" Store"#;
        let key = r#"THE "WAREHOUSE" STORE"#;
        let resp = fake_google_response("OK", raw, -43.5, 172.6);

        save_response(&cache_dir, key, "quote_hash", raw, &resp).unwrap();

        let loaded = load_cache(&cache_dir).unwrap();
        assert_eq!(loaded.len(), 1);
        assert!(loaded.contains_key(key), "Key with quotes should round-trip through CSV");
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

    // ── Idempotent saves ──────────────────────────────────────────────

    #[test]
    fn duplicate_save_overwrites_json_and_appends_manifest() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        let resp1 = fake_google_response("ZERO_RESULTS", "", 0.0, 0.0);
        let resp2 = fake_google_response("OK", "Updated", -43.5, 172.6);

        save_response(&cache_dir, "KEY", "same_hash", "raw", &resp1).unwrap();
        save_response(&cache_dir, "KEY", "same_hash", "raw", &resp2).unwrap();

        // JSON file should contain the latest response
        let json = read_cached_response(&cache_dir.join("same_hash.json")).unwrap();
        assert_eq!(json["status"], "OK");

        // Manifest will have two rows (append-only), but load_cache deduplicates by key
        let loaded = load_cache(&cache_dir).unwrap();
        assert_eq!(loaded.len(), 1);
    }

    // ── JSON file naming ──────────────────────────────────────────────

    #[test]
    fn json_file_uses_hash_as_filename() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");

        let resp = fake_google_response("OK", "Test", -43.5, 172.6);
        save_response(&cache_dir, "KEY", "deadbeef42", "raw", &resp).unwrap();

        assert!(cache_dir.join("deadbeef42.json").exists());
    }
}

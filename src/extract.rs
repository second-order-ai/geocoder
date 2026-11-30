use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, AsArray, Float64Builder, StringBuilder};
use arrow::datatypes::{DataType, Field, Float64Type, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use tracing::info;

use crate::address::{cache_hash, RequestParams};
use crate::input::{dedup_addresses, read_addresses};
use crate::types::{AddressInput, GeocodedAddress};

/// Extract structured fields from cached JSON responses, using the input file
/// (CSV or Parquet) to reconstruct address → cache hash mappings.
///
/// This does not depend on `_manifest.csv`, which concurrent writes can
/// corrupt. It reads each address from the input, computes the dedup key and
/// cache hash, then looks up `{cache_dir}/{hash}.json`. `params` must be the
/// request parameters the addresses were geocoded with.
pub fn extract_from_input(
    input: &Path,
    address_column: &str,
    cache_dir: &Path,
    output_path: &Path,
    params: &RequestParams,
) -> anyhow::Result<Vec<GeocodedAddress>> {
    let mut records = Vec::new();

    for AddressInput { address_raw: raw, address_clean: clean, dedup_key: key } in
        dedup_addresses(read_addresses(input, address_column)?)
    {
        let hash = cache_hash(&key, params);
        let json_path = cache_dir.join(format!("{}.json", hash));

        if json_path.exists() {
            let contents = fs::read_to_string(&json_path)?;
            let json: serde_json::Value = serde_json::from_str(&contents)?;
            let geocoded = parse_google_response(&raw, &clean, &hash, &json);
            records.push(geocoded);
        } else {
            // Address was not geocoded — include with a NOT_CACHED status
            records.push(GeocodedAddress {
                address_raw: raw,
                address_clean: clean,
                google_formatted_address: None,
                latitude: None,
                longitude: None,
                location_type: None,
                place_id: None,
                geocode_status: "NOT_CACHED".to_string(),
                geocoded_at: String::new(),
                cache_hash: hash,
            });
        }
    }

    info!("Extracted {} records from cache", records.len());

    // Write to Parquet
    write_parquet(&records, output_path)?;
    info!("Wrote Parquet to {}", output_path.display());

    Ok(records)
}

/// Parse a Google Geocoding API JSON response into a GeocodedAddress.
fn parse_google_response(
    address_raw: &str,
    address_clean: &str,
    cache_hash: &str,
    json: &serde_json::Value,
) -> GeocodedAddress {
    let status = json["status"].as_str().unwrap_or("UNKNOWN").to_string();

    let result = json["results"].as_array().and_then(|r| r.first());

    let (formatted, lat, lng, loc_type, place_id) = if let Some(r) = result {
        let formatted = r["formatted_address"].as_str().map(String::from);
        let lat = r["geometry"]["location"]["lat"].as_f64();
        let lng = r["geometry"]["location"]["lng"].as_f64();
        let loc_type = r["geometry"]["location_type"].as_str().map(String::from);
        let place_id = r["place_id"].as_str().map(String::from);
        (formatted, lat, lng, loc_type, place_id)
    } else {
        (None, None, None, None, None)
    };

    GeocodedAddress {
        address_raw: address_raw.to_string(),
        address_clean: address_clean.to_string(),
        google_formatted_address: formatted,
        latitude: lat,
        longitude: lng,
        location_type: loc_type,
        place_id,
        geocode_status: status,
        geocoded_at: chrono::Utc::now().to_rfc3339(),
        cache_hash: cache_hash.to_string(),
    }
}

/// Write a slice of GeocodedAddress to a Parquet file.
fn write_parquet(records: &[GeocodedAddress], path: &Path) -> anyhow::Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("address_raw", DataType::Utf8, false),
        Field::new("address_clean", DataType::Utf8, false),
        Field::new("google_formatted_address", DataType::Utf8, true),
        Field::new("latitude", DataType::Float64, true),
        Field::new("longitude", DataType::Float64, true),
        Field::new("location_type", DataType::Utf8, true),
        Field::new("place_id", DataType::Utf8, true),
        Field::new("geocode_status", DataType::Utf8, false),
        Field::new("geocoded_at", DataType::Utf8, false),
        Field::new("cache_hash", DataType::Utf8, false),
    ]));

    let mut col_raw = StringBuilder::new();
    let mut col_clean = StringBuilder::new();
    let mut col_formatted = StringBuilder::new();
    let mut col_lat = Float64Builder::new();
    let mut col_lng = Float64Builder::new();
    let mut col_loc_type = StringBuilder::new();
    let mut col_place_id = StringBuilder::new();
    let mut col_status = StringBuilder::new();
    let mut col_at = StringBuilder::new();
    let mut col_hash = StringBuilder::new();

    for r in records {
        col_raw.append_value(&r.address_raw);
        col_clean.append_value(&r.address_clean);
        match &r.google_formatted_address {
            Some(v) => col_formatted.append_value(v),
            None => col_formatted.append_null(),
        }
        match r.latitude {
            Some(v) => col_lat.append_value(v),
            None => col_lat.append_null(),
        }
        match r.longitude {
            Some(v) => col_lng.append_value(v),
            None => col_lng.append_null(),
        }
        match &r.location_type {
            Some(v) => col_loc_type.append_value(v),
            None => col_loc_type.append_null(),
        }
        match &r.place_id {
            Some(v) => col_place_id.append_value(v),
            None => col_place_id.append_null(),
        }
        col_status.append_value(&r.geocode_status);
        col_at.append_value(&r.geocoded_at);
        col_hash.append_value(&r.cache_hash);
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(col_raw.finish()),
            Arc::new(col_clean.finish()),
            Arc::new(col_formatted.finish()),
            Arc::new(col_lat.finish()),
            Arc::new(col_lng.finish()),
            Arc::new(col_loc_type.finish()),
            Arc::new(col_place_id.finish()),
            Arc::new(col_status.finish()),
            Arc::new(col_at.finish()),
            Arc::new(col_hash.finish()),
        ],
    )?;

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;

    Ok(())
}

/// Read a Parquet file back into GeocodedAddress records (for tests).
#[cfg(test)]
fn read_parquet(path: &Path) -> anyhow::Result<Vec<GeocodedAddress>> {
    let file = fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let reader = builder.build()?;

    let mut results = Vec::new();
    for batch_result in reader {
        let batch = batch_result?;
        let col_raw = batch.column(0).as_string::<i32>();
        let col_clean = batch.column(1).as_string::<i32>();
        let col_formatted = batch.column(2).as_string::<i32>();
        let col_lat = batch.column(3).as_primitive::<Float64Type>();
        let col_lng = batch.column(4).as_primitive::<Float64Type>();
        let col_loc_type = batch.column(5).as_string::<i32>();
        let col_place_id = batch.column(6).as_string::<i32>();
        let col_status = batch.column(7).as_string::<i32>();
        let col_at = batch.column(8).as_string::<i32>();
        let col_hash = batch.column(9).as_string::<i32>();

        for i in 0..batch.num_rows() {
            results.push(GeocodedAddress {
                address_raw: col_raw.value(i).to_string(),
                address_clean: col_clean.value(i).to_string(),
                google_formatted_address: if col_formatted.is_null(i) {
                    None
                } else {
                    Some(col_formatted.value(i).to_string())
                },
                latitude: if col_lat.is_null(i) {
                    None
                } else {
                    Some(col_lat.value(i))
                },
                longitude: if col_lng.is_null(i) {
                    None
                } else {
                    Some(col_lng.value(i))
                },
                location_type: if col_loc_type.is_null(i) {
                    None
                } else {
                    Some(col_loc_type.value(i).to_string())
                },
                place_id: if col_place_id.is_null(i) {
                    None
                } else {
                    Some(col_place_id.value(i).to_string())
                },
                geocode_status: col_status.value(i).to_string(),
                geocoded_at: col_at.value(i).to_string(),
                cache_hash: col_hash.value(i).to_string(),
            });
        }
    }

    Ok(results)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address::dedup_key;
    use crate::cache;
    use serde_json::json;
    use tempfile::TempDir;

    /// Helper: create a realistic Google geocoding API response.
    fn fake_ok_response(formatted: &str, lat: f64, lng: f64) -> serde_json::Value {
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
            "status": "OK"
        })
    }

    fn fake_zero_results_response() -> serde_json::Value {
        json!({
            "results": [],
            "status": "ZERO_RESULTS"
        })
    }

    fn fake_error_response() -> serde_json::Value {
        json!({
            "results": [],
            "status": "REQUEST_DENIED",
            "error_message": "API key is invalid."
        })
    }

    // ── parse_google_response ─────────────────────────────────────────

    #[test]
    fn parse_ok_response_extracts_all_fields() {
        let json = fake_ok_response("12 Example Drive, Northfield, Sampleton 8024", -43.55, 172.60);
        let result = parse_google_response("17 Example Drive", "17 EXAMPLE DRIVE", "abc123", &json);

        assert_eq!(result.address_raw, "17 Example Drive");
        assert_eq!(result.address_clean, "17 EXAMPLE DRIVE");
        assert_eq!(result.geocode_status, "OK");
        assert_eq!(
            result.google_formatted_address.as_deref(),
            Some("12 Example Drive, Northfield, Sampleton 8024")
        );
        assert!((result.latitude.unwrap() - (-43.55)).abs() < 1e-6);
        assert!((result.longitude.unwrap() - 172.60).abs() < 1e-6);
        assert_eq!(result.location_type.as_deref(), Some("ROOFTOP"));
        assert_eq!(result.place_id.as_deref(), Some("ChIJtest123"));
        assert_eq!(result.cache_hash, "abc123");
        assert!(!result.geocoded_at.is_empty());
    }

    #[test]
    fn parse_zero_results_has_nulls_for_location() {
        let json = fake_zero_results_response();
        let result = parse_google_response("Nowhere St", "NOWHERE ST", "hash1", &json);

        assert_eq!(result.geocode_status, "ZERO_RESULTS");
        assert!(result.latitude.is_none());
        assert!(result.longitude.is_none());
        assert!(result.google_formatted_address.is_none());
        assert!(result.location_type.is_none());
        assert!(result.place_id.is_none());
    }

    #[test]
    fn parse_error_response_captures_status() {
        let json = fake_error_response();
        let result = parse_google_response("Test", "TEST", "hash2", &json);

        assert_eq!(result.geocode_status, "REQUEST_DENIED");
        assert!(result.latitude.is_none());
    }

    #[test]
    fn parse_response_without_status_defaults_to_unknown() {
        let json = json!({"results": []});
        let result = parse_google_response("Test", "TEST", "hash3", &json);

        assert_eq!(result.geocode_status, "UNKNOWN");
    }

    #[test]
    fn parse_range_interpolated_location_type() {
        let json = json!({
            "results": [{
                "formatted_address": "123 Test St, Sampleton",
                "geometry": {
                    "location": { "lat": -43.53, "lng": 172.63 },
                    "location_type": "RANGE_INTERPOLATED"
                },
                "place_id": "ChIJrange"
            }],
            "status": "OK"
        });
        let result = parse_google_response("raw", "CLEAN", "hash4", &json);

        assert_eq!(result.location_type.as_deref(), Some("RANGE_INTERPOLATED"));
    }

    // ── write_parquet + read_parquet round-trip ───────────────────────

    #[test]
    fn write_and_read_parquet_round_trip() {
        let tmp = TempDir::new().unwrap();
        let output = tmp.path().join("test_output.parquet");

        let records = vec![
            GeocodedAddress {
                address_raw: "17 Example Drive".to_string(),
                address_clean: "17 EXAMPLE DRIVE".to_string(),
                google_formatted_address: Some("12 Example Drive, Sampleton".to_string()),
                latitude: Some(-43.55),
                longitude: Some(172.60),
                location_type: Some("ROOFTOP".to_string()),
                place_id: Some("ChIJabc".to_string()),
                geocode_status: "OK".to_string(),
                geocoded_at: "2026-03-09T12:00:00Z".to_string(),
                cache_hash: "abc123".to_string(),
            },
            GeocodedAddress {
                address_raw: "Nowhere St".to_string(),
                address_clean: "NOWHERE ST".to_string(),
                google_formatted_address: None,
                latitude: None,
                longitude: None,
                location_type: None,
                place_id: None,
                geocode_status: "ZERO_RESULTS".to_string(),
                geocoded_at: "2026-03-09T12:01:00Z".to_string(),
                cache_hash: "def456".to_string(),
            },
        ];

        write_parquet(&records, &output).unwrap();
        assert!(output.exists());

        let loaded = read_parquet(&output).unwrap();
        assert_eq!(loaded.len(), 2);

        // First record — full OK result
        assert_eq!(loaded[0].address_raw, "17 Example Drive");
        assert_eq!(loaded[0].address_clean, "17 EXAMPLE DRIVE");
        assert_eq!(
            loaded[0].google_formatted_address.as_deref(),
            Some("12 Example Drive, Sampleton")
        );
        assert!((loaded[0].latitude.unwrap() - (-43.55)).abs() < 1e-6);
        assert!((loaded[0].longitude.unwrap() - 172.60).abs() < 1e-6);
        assert_eq!(loaded[0].location_type.as_deref(), Some("ROOFTOP"));
        assert_eq!(loaded[0].place_id.as_deref(), Some("ChIJabc"));
        assert_eq!(loaded[0].geocode_status, "OK");
        assert_eq!(loaded[0].cache_hash, "abc123");

        // Second record — ZERO_RESULTS with nulls
        assert_eq!(loaded[1].address_raw, "Nowhere St");
        assert!(loaded[1].latitude.is_none());
        assert!(loaded[1].longitude.is_none());
        assert!(loaded[1].google_formatted_address.is_none());
        assert_eq!(loaded[1].geocode_status, "ZERO_RESULTS");
    }

    #[test]
    fn write_parquet_creates_parent_directory() {
        let tmp = TempDir::new().unwrap();
        let output = tmp.path().join("nested").join("dir").join("output.parquet");

        let records = vec![GeocodedAddress {
            address_raw: "Test".to_string(),
            address_clean: "TEST".to_string(),
            google_formatted_address: None,
            latitude: None,
            longitude: None,
            location_type: None,
            place_id: None,
            geocode_status: "OK".to_string(),
            geocoded_at: "2026-01-01T00:00:00Z".to_string(),
            cache_hash: "h1".to_string(),
        }];

        write_parquet(&records, &output).unwrap();
        assert!(output.exists());
    }

    #[test]
    fn write_parquet_empty_records_produces_valid_file() {
        let tmp = TempDir::new().unwrap();
        let output = tmp.path().join("empty.parquet");

        write_parquet(&[], &output).unwrap();
        assert!(output.exists());

        let loaded = read_parquet(&output).unwrap();
        assert!(loaded.is_empty());
    }

    // ── extract_from_input ──────────────────────────────────────────────

    fn write_input(dir: &Path, rows: &[&str]) -> std::path::PathBuf {
        let path = dir.join("addresses.csv");
        let mut text = String::from("address_raw\n");
        for r in rows {
            text.push_str(&format!("{r}\n"));
        }
        fs::write(&path, text).unwrap();
        path
    }

    fn cache_under(cache_dir: &Path, raw: &str, params: &RequestParams) {
        let key = dedup_key(raw);
        let resp = fake_ok_response("12 Example Drive, Sampleton", -43.55, 172.60);
        cache::save_response(cache_dir, &key, &cache_hash(&key, params), raw, &resp, params).unwrap();
    }

    #[test]
    fn extract_reads_the_cache_with_the_same_request_params() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let input = write_input(tmp.path(), &["17 Example Drive"]);
        let nz = RequestParams::new(Some("NZ"));
        cache_under(&cache_dir, "17 Example Drive", &nz);

        let out = tmp.path().join("nz.parquet");
        let with_nz = extract_from_input(&input, "address_raw", &cache_dir, &out, &nz).unwrap();
        assert_eq!(with_nz[0].geocode_status, "OK");

        let out = tmp.path().join("global.parquet");
        let global = extract_from_input(&input, "address_raw", &cache_dir, &out, &RequestParams::new(None)).unwrap();
        assert_eq!(global[0].geocode_status, "NOT_CACHED");
    }

    #[test]
    fn extract_finds_the_address_column_by_name() {
        // extract used to read column 0 whatever the header said.
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let input = tmp.path().join("in.csv");
        fs::write(&input, "id,site\n1,17 Example Drive\n").unwrap();
        let none = RequestParams::new(None);
        cache_under(&cache_dir, "17 Example Drive", &none);

        let out = tmp.path().join("out.parquet");
        let got = extract_from_input(&input, "site", &cache_dir, &out, &none).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].address_raw, "17 Example Drive");
        assert_eq!(got[0].geocode_status, "OK");
        assert!(extract_from_input(&input, "address_raw", &cache_dir, &out, &none).is_err());
    }
}

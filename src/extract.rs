use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, Float64Array, Int32Array, StringArray};
#[cfg(test)]
use arrow::array::{Array, AsArray};
#[cfg(test)]
use arrow::datatypes::{Float64Type, Int32Type};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
#[cfg(test)]
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use tracing::info;

use crate::address::{clean_address, dedup_key, RequestParams};
use crate::places;
use crate::types::{AddressInput, AzureFields, GeocodedAddress, Row};

/// Extract structured fields from cached JSON responses, for the rows of the
/// input file (see [`crate::input::read_rows`]).
///
/// Writes one row per distinct (`address_raw`, bounds), in order of first
/// appearance, so the caller can join back on its own columns. Raw addresses
/// that clean to the same dedup key and have the same bounds share one cache
/// entry and get the same result. An address with no cache entry gets a
/// `NOT_CACHED` row.
///
/// This does not depend on `_manifest.csv`, which concurrent writes can
/// corrupt. It computes each cache hash, then looks up `{cache_dir}/{hash}.json`.
/// `params` must be the run-wide request parameters the addresses were
/// geocoded with; each row adds its own bounds.
pub fn extract_geocoded(
    rows: Vec<Row>,
    cache_dir: &Path,
    output_path: &Path,
    params: &RequestParams,
) -> anyhow::Result<Vec<GeocodedAddress>> {
    extract_rows(rows, "geocoding", output_path, |a| {
        let hash = a.cache_hash(params);
        let json_path = cache_dir.join(format!("{}.json", hash));
        if !json_path.exists() {
            return Ok(not_cached(a, hash));
        }
        let json = serde_json::from_str(&fs::read_to_string(&json_path)?)?;
        Ok(parse_google_response(
            &a.address_raw,
            &a.address_clean,
            &a.dedup_key,
            &hash,
            &geocoded_at(&json, &json_path),
            &json,
        ))
    })
}

/// Extract the cached Places results for the rows of the input file, with the
/// same columns as [`extract_geocoded`] (and `source` = `places`). The bounds
/// column holds the search bias. `params` is the run-wide parameters
/// (`places --country`).
///
/// An address is `OK` when its search found a place and that place's details
/// are cached, `ZERO_RESULTS` when its search found none, and `NOT_CACHED`
/// when either step is missing. Fields come from the first place found.
pub fn extract_places(
    rows: Vec<Row>,
    cache_dir: &Path,
    output_path: &Path,
    params: &RequestParams,
) -> anyhow::Result<Vec<GeocodedAddress>> {
    let (search_dir, details_dir) = (places::search_dir(cache_dir), places::details_dir(cache_dir));
    extract_rows(rows, "places", output_path, |a| {
        let hash = a.cache_hash(params);
        let Some(search) = places::read_cached(&search_dir, &hash) else {
            return Ok(not_cached(a, hash));
        };
        let n_results = search["places"].as_array().map(|p| p.len() as i32).unwrap_or(0);
        let mut parsed = GeocodedAddress {
            geocode_status: "ZERO_RESULTS".to_string(),
            geocoded_at: geocoded_at(&search, &search_dir.join(format!("{hash}.json"))),
            n_results: Some(n_results),
            ..not_cached(a, hash)
        };
        let Some(id) = places::found_ids(&search).first().copied() else {
            return Ok(parsed);
        };
        let details_hash = places::details_hash(id);
        let Some(place) = places::read_cached(&details_dir, &details_hash) else {
            // Found, but its details are not fetched yet: not an answer.
            return Ok(not_cached(a, parsed.cache_hash));
        };
        parsed.geocode_status = "OK".to_string();
        parsed.geocoded_at = geocoded_at(&place, &details_dir.join(format!("{details_hash}.json")));
        parsed.google_formatted_address = place["formattedAddress"].as_str().map(String::from);
        parsed.latitude = place["location"]["latitude"].as_f64();
        parsed.longitude = place["location"]["longitude"].as_f64();
        parsed.place_id = place["id"].as_str().map(String::from);
        parsed.result_types = join_types(&place["types"]);
        fill_components(&mut parsed, &place["addressComponents"], "longText");
        Ok(parsed)
    })
}

/// The row for an address with no cache entry: kept, so the caller can see the
/// gap, with the result columns null.
pub fn not_cached(a: &AddressInput, hash: String) -> GeocodedAddress {
    GeocodedAddress {
        address_raw: a.address_raw.clone(),
        address_clean: a.address_clean.clone(),
        dedup_key: a.dedup_key.clone(),
        geocode_status: "NOT_CACHED".to_string(),
        cache_hash: hash,
        ..Default::default()
    }
}

/// The loop both extracts share: one output row per distinct (raw address,
/// bounds), found with `lookup` once per distinct (dedup key, bounds), then
/// written to Parquet. `lookup` gets the first row seen of that pair and
/// returns its result; this fills in each row's own raw and clean address, and
/// the `bounds` and `source` columns.
pub fn extract_rows(
    rows: Vec<Row>,
    source: &str,
    output_path: &Path,
    lookup: impl Fn(&AddressInput) -> anyhow::Result<GeocodedAddress>,
) -> anyhow::Result<Vec<GeocodedAddress>> {
    let mut seen_raw = HashSet::new();
    // One lookup per (dedup key, bounds), however many raw spellings share it.
    let mut by_key: HashMap<(String, Option<String>), GeocodedAddress> = HashMap::new();
    let mut records = Vec::new();

    for Row { address_raw: raw, bounds } in rows {
        let bounds_text = bounds.map(|b| b.to_string());
        if !seen_raw.insert((raw.clone(), bounds_text.clone())) {
            continue;
        }
        let address = AddressInput {
            address_clean: clean_address(&raw),
            dedup_key: dedup_key(&raw),
            address_raw: raw,
            bounds,
        };
        let memo = (address.dedup_key.clone(), bounds_text.clone());
        if !by_key.contains_key(&memo) {
            by_key.insert(memo.clone(), lookup(&address)?);
        }
        records.push(GeocodedAddress {
            address_raw: address.address_raw,
            address_clean: address.address_clean,
            bounds: bounds_text,
            source: source.to_string(),
            ..by_key[&memo].clone()
        });
    }

    info!("Extracted {} records from cache", records.len());

    write_parquet(&records, output_path, source.starts_with("azure"))?;
    info!("Wrote Parquet to {}", output_path.display());

    Ok(records)
}

/// When a cached response was fetched: `_request.requested_at`, or for entries
/// written before that was recorded, the modified time of the file.
pub(crate) fn geocoded_at(json: &serde_json::Value, path: &Path) -> String {
    if let Some(at) = json["_request"]["requested_at"].as_str() {
        return at.to_string();
    }
    fs::metadata(path)
        .and_then(|m| m.modified())
        .map(|t| chrono::DateTime::<chrono::Utc>::from(t).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default()
}

/// The long name of the first address component with the given type.
/// `long_key` is the name's key: `long_name` in Geocoding, `longText` in Places.
fn component(components: &serde_json::Value, long_key: &str, type_: &str) -> Option<String> {
    components
        .as_array()?
        .iter()
        .find(|c| {
            c["types"]
                .as_array()
                .is_some_and(|t| t.iter().any(|t| t == type_))
        })
        .and_then(|c| c[long_key].as_str())
        .map(String::from)
}

/// Fill the seven address component columns, parsed the same way for both sources.
fn fill_components(parsed: &mut GeocodedAddress, components: &serde_json::Value, long_key: &str) {
    let get = |type_| component(components, long_key, type_);
    parsed.street_number = get("street_number");
    parsed.route = get("route");
    parsed.sublocality = get("sublocality");
    parsed.locality = get("locality");
    parsed.administrative_area_level_1 = get("administrative_area_level_1");
    parsed.postal_code = get("postal_code");
    parsed.country = get("country");
}

/// The types of a result, comma-joined.
fn join_types(types: &serde_json::Value) -> Option<String> {
    types
        .as_array()
        .map(|t| t.iter().filter_map(|t| t.as_str()).collect::<Vec<_>>().join(","))
}

/// Parse a Google Geocoding API JSON response into a GeocodedAddress.
/// Result fields come from the first result.
fn parse_google_response(
    address_raw: &str,
    address_clean: &str,
    dedup_key: &str,
    cache_hash: &str,
    geocoded_at: &str,
    json: &serde_json::Value,
) -> GeocodedAddress {
    let status = json["status"].as_str().unwrap_or("UNKNOWN").to_string();

    let results = json["results"].as_array();
    let mut parsed = GeocodedAddress {
        address_raw: address_raw.to_string(),
        address_clean: address_clean.to_string(),
        dedup_key: dedup_key.to_string(),
        geocode_status: status,
        geocoded_at: geocoded_at.to_string(),
        cache_hash: cache_hash.to_string(),
        n_results: results.map(|r| r.len() as i32),
        ..Default::default()
    };

    if let Some(r) = results.and_then(|r| r.first()) {
        parsed.google_formatted_address = r["formatted_address"].as_str().map(String::from);
        parsed.latitude = r["geometry"]["location"]["lat"].as_f64();
        parsed.longitude = r["geometry"]["location"]["lng"].as_f64();
        parsed.location_type = r["geometry"]["location_type"].as_str().map(String::from);
        parsed.place_id = r["place_id"].as_str().map(String::from);
        // Google leaves partial_match out when the match is exact.
        parsed.partial_match = Some(r["partial_match"].as_bool().unwrap_or(false));
        parsed.result_types = join_types(&r["types"]);
        fill_components(&mut parsed, &r["address_components"], "long_name");
    }

    parsed
}

/// The Parquet schema. Existing columns first, in their original order, so
/// readers that go by position still work; new columns after.
fn parquet_schema(with_azure: bool) -> Schema {
    let text = |name: &str, nullable| Field::new(name, DataType::Utf8, nullable);
    let mut fields = vec![
        text("address_raw", false),
        text("address_clean", false),
        text("google_formatted_address", true),
        Field::new("latitude", DataType::Float64, true),
        Field::new("longitude", DataType::Float64, true),
        text("location_type", true),
        text("place_id", true),
        text("geocode_status", false),
        text("geocoded_at", false),
        text("cache_hash", false),
        text("dedup_key", false),
        Field::new("partial_match", DataType::Boolean, true),
        text("result_types", true),
        Field::new("n_results", DataType::Int32, true),
        text("street_number", true),
        text("route", true),
        text("sublocality", true),
        text("locality", true),
        text("administrative_area_level_1", true),
        text("postal_code", true),
        text("country", true),
        text("bounds", true),
        text("source", false),
    ];
    if with_azure {
        fields.extend([
            text("azure_type", true),
            text("azure_confidence", true),
            text("azure_match_codes", true),
            text("azure_calculation_method", true),
            Field::new("azure_score", DataType::Float64, true),
            text("poi_name", true),
            text("poi_categories", true),
        ]);
    }
    Schema::new(fields)
}

/// Write a slice of GeocodedAddress to a Parquet file.
/// `with_azure` adds the Azure columns after `source`.
fn write_parquet(records: &[GeocodedAddress], path: &Path, with_azure: bool) -> anyhow::Result<()> {
    let schema = Arc::new(parquet_schema(with_azure));

    let text = |get: fn(&GeocodedAddress) -> Option<&str>| -> ArrayRef {
        Arc::new(StringArray::from_iter(records.iter().map(get)))
    };
    let mut columns: Vec<ArrayRef> = vec![
        text(|r| Some(&r.address_raw)),
        text(|r| Some(&r.address_clean)),
        text(|r| r.google_formatted_address.as_deref()),
        Arc::new(Float64Array::from_iter(records.iter().map(|r| r.latitude))),
        Arc::new(Float64Array::from_iter(records.iter().map(|r| r.longitude))),
        text(|r| r.location_type.as_deref()),
        text(|r| r.place_id.as_deref()),
        text(|r| Some(&r.geocode_status)),
        text(|r| Some(&r.geocoded_at)),
        text(|r| Some(&r.cache_hash)),
        text(|r| Some(&r.dedup_key)),
        Arc::new(BooleanArray::from_iter(records.iter().map(|r| r.partial_match))),
        text(|r| r.result_types.as_deref()),
        Arc::new(Int32Array::from_iter(records.iter().map(|r| r.n_results))),
        text(|r| r.street_number.as_deref()),
        text(|r| r.route.as_deref()),
        text(|r| r.sublocality.as_deref()),
        text(|r| r.locality.as_deref()),
        text(|r| r.administrative_area_level_1.as_deref()),
        text(|r| r.postal_code.as_deref()),
        text(|r| r.country.as_deref()),
        text(|r| r.bounds.as_deref()),
        text(|r| Some(&r.source)),
    ];
    if with_azure {
        let azure = |get: fn(&AzureFields) -> Option<&str>| -> ArrayRef {
            Arc::new(StringArray::from_iter(records.iter().map(|r| r.azure.as_ref().and_then(get))))
        };
        columns.extend([
            azure(|a| a.azure_type.as_deref()),
            azure(|a| a.azure_confidence.as_deref()),
            azure(|a| a.azure_match_codes.as_deref()),
            azure(|a| a.azure_calculation_method.as_deref()),
            Arc::new(Float64Array::from_iter(records.iter().map(|r| r.azure.as_ref().and_then(|a| a.azure_score)))),
            azure(|a| a.poi_name.as_deref()),
            azure(|a| a.poi_categories.as_deref()),
        ]);
    }
    let batch = RecordBatch::try_new(schema.clone(), columns)?;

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
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;

    let mut results = Vec::new();
    for batch in reader {
        let batch = batch?;
        let text = |name: &str| batch.column_by_name(name).unwrap().as_string::<i32>().clone();
        let opt = |col: &arrow::array::StringArray, i: usize| {
            (!col.is_null(i)).then(|| col.value(i).to_string())
        };
        let (raw, clean, formatted) = (text("address_raw"), text("address_clean"), text("google_formatted_address"));
        let (loc_type, place_id, status) = (text("location_type"), text("place_id"), text("geocode_status"));
        let (at, hash, key) = (text("geocoded_at"), text("cache_hash"), text("dedup_key"));
        let (types, street_number, route) = (text("result_types"), text("street_number"), text("route"));
        let (sublocality, locality) = (text("sublocality"), text("locality"));
        let (admin, postal, country) = (text("administrative_area_level_1"), text("postal_code"), text("country"));
        let (bounds, source) = (text("bounds"), text("source"));
        let lat = batch.column_by_name("latitude").unwrap().as_primitive::<Float64Type>().clone();
        let lng = batch.column_by_name("longitude").unwrap().as_primitive::<Float64Type>().clone();
        let partial = batch.column_by_name("partial_match").unwrap().as_boolean().clone();
        let n = batch.column_by_name("n_results").unwrap().as_primitive::<Int32Type>().clone();

        for i in 0..batch.num_rows() {
            results.push(GeocodedAddress {
                address_raw: raw.value(i).to_string(),
                address_clean: clean.value(i).to_string(),
                dedup_key: key.value(i).to_string(),
                google_formatted_address: opt(&formatted, i),
                latitude: (!lat.is_null(i)).then(|| lat.value(i)),
                longitude: (!lng.is_null(i)).then(|| lng.value(i)),
                location_type: opt(&loc_type, i),
                place_id: opt(&place_id, i),
                geocode_status: status.value(i).to_string(),
                geocoded_at: at.value(i).to_string(),
                cache_hash: hash.value(i).to_string(),
                partial_match: (!partial.is_null(i)).then(|| partial.value(i)),
                result_types: opt(&types, i),
                n_results: (!n.is_null(i)).then(|| n.value(i)),
                street_number: opt(&street_number, i),
                route: opt(&route, i),
                sublocality: opt(&sublocality, i),
                locality: opt(&locality, i),
                administrative_area_level_1: opt(&admin, i),
                postal_code: opt(&postal, i),
                country: opt(&country, i),
                bounds: opt(&bounds, i),
                source: source.value(i).to_string(),
                azure: None,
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
    use crate::address::cache_hash;
    use crate::cache;
    use crate::input::read_rows;
    use serde_json::json;
    use tempfile::TempDir;

    /// Extract a file with no bounds flag and no bounds column.
    fn extract_from_input(
        input: &Path,
        column: &str,
        cache_dir: &Path,
        output: &Path,
        params: &RequestParams,
    ) -> anyhow::Result<Vec<GeocodedAddress>> {
        extract_geocoded(read_rows(input, column, None, None)?, cache_dir, output, params)
    }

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
        let result = parse_google_response("17 Example Drive", "17 EXAMPLE DRIVE", "17 EXAMPLE DRIVE", "abc123", "2026-01-01T00:00:00Z", &json);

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
        let result = parse_google_response("Nowhere St", "NOWHERE ST", "NOWHERE ST", "hash1", "2026-01-01T00:00:00Z", &json);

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
        let result = parse_google_response("Test", "TEST", "TEST", "hash2", "2026-01-01T00:00:00Z", &json);

        assert_eq!(result.geocode_status, "REQUEST_DENIED");
        assert!(result.latitude.is_none());
    }

    #[test]
    fn parse_response_without_status_defaults_to_unknown() {
        let json = json!({"results": []});
        let result = parse_google_response("Test", "TEST", "TEST", "hash3", "2026-01-01T00:00:00Z", &json);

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
        let result = parse_google_response("raw", "CLEAN", "CLEAN", "hash4", "2026-01-01T00:00:00Z", &json);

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
                dedup_key: "17 EXAMPLE DRIVE".to_string(),
                google_formatted_address: Some("12 Example Drive, Sampleton".to_string()),
                latitude: Some(-43.55),
                longitude: Some(172.60),
                location_type: Some("ROOFTOP".to_string()),
                place_id: Some("ChIJabc".to_string()),
                geocode_status: "OK".to_string(),
                geocoded_at: "2026-03-09T12:00:00Z".to_string(),
                cache_hash: "abc123".to_string(),
                partial_match: Some(true),
                result_types: Some("premise,street_address".to_string()),
                n_results: Some(2),
                street_number: Some("12".to_string()),
                route: Some("Example Drive".to_string()),
                sublocality: Some("Northfield".to_string()),
                locality: Some("Sampleton".to_string()),
                administrative_area_level_1: Some("Sampleshire".to_string()),
                postal_code: Some("8024".to_string()),
                country: Some("New Zealand".to_string()),
                bounds: Some("-41.4,174.6,-41.1,175.2".to_string()),
                source: "geocoding".to_string(),
                azure: None,
            },
            GeocodedAddress {
                address_raw: "Nowhere St".to_string(),
                address_clean: "NOWHERE ST".to_string(),
                dedup_key: "NOWHERE ST".to_string(),
                geocode_status: "ZERO_RESULTS".to_string(),
                geocoded_at: "2026-03-09T12:01:00Z".to_string(),
                cache_hash: "def456".to_string(),
                source: "geocoding".to_string(),
                n_results: Some(0),
                ..Default::default()
            },
        ];

        write_parquet(&records, &output, false).unwrap();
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
        assert_eq!(loaded[0], records[0]);

        // Second record — ZERO_RESULTS with nulls
        assert_eq!(loaded[1].address_raw, "Nowhere St");
        assert!(loaded[1].latitude.is_none());
        assert!(loaded[1].longitude.is_none());
        assert!(loaded[1].google_formatted_address.is_none());
        assert_eq!(loaded[1].geocode_status, "ZERO_RESULTS");
        assert_eq!(loaded[1], records[1], "nulls must stay null");
    }

    #[test]
    fn write_parquet_creates_parent_directory() {
        let tmp = TempDir::new().unwrap();
        let output = tmp.path().join("nested").join("dir").join("output.parquet");

        let records = vec![GeocodedAddress {
            address_raw: "Test".to_string(),
            address_clean: "TEST".to_string(),
            geocode_status: "OK".to_string(),
            source: "geocoding".to_string(),
            ..Default::default()
        }];

        write_parquet(&records, &output, false).unwrap();
        assert!(output.exists());
    }

    #[test]
    fn write_parquet_empty_records_produces_valid_file() {
        let tmp = TempDir::new().unwrap();
        let output = tmp.path().join("empty.parquet");

        write_parquet(&[], &output, false).unwrap();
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
    fn geocoded_at_comes_from_the_request_time_in_the_cache() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let input = write_input(tmp.path(), &["17 Example Drive"]);
        let none = RequestParams::new(None);
        cache_under(&cache_dir, "17 Example Drive", &none);
        // Rewrite the entry with a known, old request time.
        let path = cache_dir.join(format!("{}.json", cache_hash(&dedup_key("17 Example Drive"), &none)));
        let mut json: serde_json::Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        json["_request"]["requested_at"] = "2025-06-07T08:09:10Z".into();
        fs::write(&path, json.to_string()).unwrap();

        let out = tmp.path().join("out.parquet");
        let got = extract_from_input(&input, "address_raw", &cache_dir, &out, &none).unwrap();
        assert_eq!(got[0].geocoded_at, "2025-06-07T08:09:10Z");
        assert_eq!(read_parquet(&out).unwrap()[0].geocoded_at, "2025-06-07T08:09:10Z");
    }

    #[test]
    fn geocoded_at_falls_back_to_file_mtime_for_legacy_entries() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let input = write_input(tmp.path(), &["17 Example Drive"]);
        let none = RequestParams::new(None);
        // A legacy file: no `_request` at all, at the old global key.
        fs::create_dir_all(&cache_dir).unwrap();
        let path = cache_dir.join(format!("{}.json", cache_hash(&dedup_key("17 Example Drive"), &none)));
        fs::write(&path, fake_ok_response("x", -43.5, 172.6).to_string()).unwrap();
        // 2020-01-02T03:04:05Z
        let when = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_577_934_245);
        fs::File::options().write(true).open(&path).unwrap().set_modified(when).unwrap();

        let out = tmp.path().join("out.parquet");
        let got = extract_from_input(&input, "address_raw", &cache_dir, &out, &none).unwrap();
        assert_eq!(got[0].geocoded_at, "2020-01-02T03:04:05Z");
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

    // ── richer output ─────────────────────────────────────────────────

    fn full_response() -> serde_json::Value {
        json!({
            "results": [
                {
                    "formatted_address": "12 Example Drive, Northfield, Sampleton 8024, New Zealand",
                    "geometry": { "location": { "lat": -43.55, "lng": 172.6 }, "location_type": "ROOFTOP" },
                    "place_id": "ChIJfirst",
                    "partial_match": true,
                    "types": ["premise", "street_address"],
                    "address_components": [
                        { "long_name": "12", "short_name": "12", "types": ["street_number"] },
                        { "long_name": "Example Drive", "short_name": "Example Dr", "types": ["route"] },
                        { "long_name": "Northfield", "short_name": "Northfield", "types": ["political", "sublocality", "sublocality_level_1"] },
                        { "long_name": "Sampleton", "short_name": "Sampleton", "types": ["locality", "political"] },
                        { "long_name": "Sampleshire", "short_name": "SS", "types": ["administrative_area_level_1", "political"] },
                        { "long_name": "New Zealand", "short_name": "NZ", "types": ["country", "political"] },
                        { "long_name": "8024", "short_name": "8024", "types": ["postal_code"] }
                    ]
                },
                {
                    "formatted_address": "Second",
                    "geometry": { "location": { "lat": 1.0, "lng": 2.0 }, "location_type": "APPROXIMATE" },
                    "place_id": "ChIJsecond",
                    "types": ["route"],
                    "address_components": [{ "long_name": "Other", "short_name": "O", "types": ["locality"] }]
                }
            ],
            "status": "OK"
        })
    }

    #[test]
    fn parse_takes_components_and_flags_from_the_first_result() {
        let r = parse_google_response("raw", "RAW", "KEY", "h", "2026-01-01T00:00:00Z", &full_response());

        assert_eq!(r.dedup_key, "KEY");
        assert_eq!(r.place_id.as_deref(), Some("ChIJfirst"));
        assert_eq!(r.partial_match, Some(true));
        assert_eq!(r.result_types.as_deref(), Some("premise,street_address"));
        assert_eq!(r.n_results, Some(2));
        assert_eq!(r.street_number.as_deref(), Some("12"));
        assert_eq!(r.route.as_deref(), Some("Example Drive"), "long_name, not short_name");
        assert_eq!(r.sublocality.as_deref(), Some("Northfield"));
        assert_eq!(r.locality.as_deref(), Some("Sampleton"), "not the second result's locality");
        assert_eq!(r.administrative_area_level_1.as_deref(), Some("Sampleshire"));
        assert_eq!(r.postal_code.as_deref(), Some("8024"));
        assert_eq!(r.country.as_deref(), Some("New Zealand"));
    }

    #[test]
    fn parse_missing_components_are_null_and_absent_partial_match_is_false() {
        // fake_ok_response has only a locality component and no partial_match.
        let r = parse_google_response("raw", "RAW", "KEY", "h", "2026-01-01T00:00:00Z", &fake_ok_response("x", -43.5, 172.6));

        assert_eq!(r.partial_match, Some(false), "Google omits the field for exact matches");
        assert_eq!(r.locality.as_deref(), Some("Sampleton"));
        assert!(r.street_number.is_none() && r.route.is_none() && r.postal_code.is_none());
        assert!(r.country.is_none() && r.sublocality.is_none());
        assert!(r.result_types.is_none(), "no types in the response");
        assert_eq!(r.n_results, Some(1));
    }

    #[test]
    fn parse_zero_results_has_no_result_fields_but_counts_zero() {
        let r = parse_google_response("raw", "RAW", "KEY", "h", "2026-01-01T00:00:00Z", &fake_zero_results_response());

        assert_eq!(r.n_results, Some(0));
        assert!(r.partial_match.is_none() && r.result_types.is_none() && r.country.is_none());
    }

    #[test]
    fn extract_writes_one_row_per_distinct_raw_address() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        // Three raw spellings of one address, one exact repeat, one other.
        let input = write_input(
            tmp.path(),
            &["17 Example Drive", "17 EXAMPLE DRIVE", "17 Example Drive", "17 Example Drive.", "1 Other St"],
        );
        let none = RequestParams::new(None);
        cache_under(&cache_dir, "17 Example Drive", &none);

        let out = tmp.path().join("out.parquet");
        extract_from_input(&input, "address_raw", &cache_dir, &out, &none).unwrap();
        let rows = read_parquet(&out).unwrap();

        let raws: Vec<_> = rows.iter().map(|r| r.address_raw.as_str()).collect();
        assert_eq!(raws, ["17 Example Drive", "17 EXAMPLE DRIVE", "17 Example Drive.", "1 Other St"]);
        // Same answer for every spelling, joinable on the exact raw string.
        assert!(rows[..3].iter().all(|r| r.dedup_key == "17 EXAMPLE DRIVE" && r.geocode_status == "OK"));
        assert!(rows[..3].iter().all(|r| r.place_id.as_deref() == Some("ChIJtest123")));
        assert_eq!(rows[1].address_clean, "17 EXAMPLE DRIVE", "clean keeps each row's own spelling");
        assert_eq!(rows[2].address_clean, "17 Example Drive");
        assert_eq!(rows[0].cache_hash, rows[1].cache_hash);
    }

    #[test]
    fn extract_keeps_uncached_addresses_as_not_cached_rows() {
        let tmp = TempDir::new().unwrap();
        let input = write_input(tmp.path(), &["1 Other St"]);
        let out = tmp.path().join("out.parquet");

        extract_from_input(&input, "address_raw", &tmp.path().join("no_cache"), &out, &RequestParams::new(Some("NZ")))
            .unwrap();
        let rows = read_parquet(&out).unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].geocode_status, "NOT_CACHED");
        assert_eq!(rows[0].dedup_key, "1 OTHER ST");
        assert_eq!(rows[0].cache_hash, cache_hash("1 OTHER ST", &RequestParams::new(Some("NZ"))));
        assert!(rows[0].n_results.is_none() && rows[0].latitude.is_none() && rows[0].partial_match.is_none());
    }

    #[test]
    fn extract_reads_parquet_input_with_large_utf8() {
        use arrow::array::LargeStringArray;
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let none = RequestParams::new(None);
        cache_under(&cache_dir, "17 Example Drive", &none);

        let schema = Arc::new(Schema::new(vec![Field::new("address_raw", DataType::LargeUtf8, true)]));
        let col: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("17 Example Drive"), None]));
        let batch = RecordBatch::try_new(schema.clone(), vec![col]).unwrap();
        let input = tmp.path().join("in.parquet");
        let mut w = ArrowWriter::try_new(fs::File::create(&input).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let out = tmp.path().join("out.parquet");
        let got = extract_from_input(&input, "address_raw", &cache_dir, &out, &none).unwrap();
        assert_eq!(got.len(), 1, "the null row is skipped");
        assert_eq!(got[0].geocode_status, "OK");
    }

    #[test]
    fn output_schema_has_the_documented_columns_and_types() {
        let tmp = TempDir::new().unwrap();
        let out = tmp.path().join("out.parquet");
        write_parquet(&[], &out, false).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&out).unwrap()).unwrap();
        let described: Vec<String> = reader
            .schema()
            .fields()
            .iter()
            .map(|f| format!("{}:{}", f.name(), f.data_type()))
            .collect();
        assert_eq!(
            described,
            [
                "address_raw:Utf8", "address_clean:Utf8", "google_formatted_address:Utf8",
                "latitude:Float64", "longitude:Float64", "location_type:Utf8", "place_id:Utf8",
                "geocode_status:Utf8", "geocoded_at:Utf8", "cache_hash:Utf8", "dedup_key:Utf8",
                "partial_match:Boolean", "result_types:Utf8", "n_results:Int32",
                "street_number:Utf8", "route:Utf8", "sublocality:Utf8", "locality:Utf8",
                "administrative_area_level_1:Utf8", "postal_code:Utf8", "country:Utf8",
                "bounds:Utf8", "source:Utf8",
            ]
        );
    }

    // ── bounds and source ─────────────────────────────────────────────

    const WELLINGTON: &str = "-41.4,174.6,-41.1,175.2";
    const AUCKLAND: &str = "-37.2,174.4,-36.6,175.1";

    fn cache_with_bounds(cache_dir: &Path, raw: &str, bounds: &str, params: &RequestParams, formatted: &str) {
        let key = dedup_key(raw);
        let p = params.with_bounds(Some(bounds.parse().unwrap()));
        let resp = fake_ok_response(formatted, -41.2, 174.9);
        cache::save_response(cache_dir, &key, &cache_hash(&key, &p), raw, &resp, &p).unwrap();
    }

    #[test]
    fn extract_writes_one_row_per_distinct_address_and_bounds() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let input = tmp.path().join("in.csv");
        let (w, a) = (format!("\"{WELLINGTON}\""), format!("\"{AUCKLAND}\""));
        fs::write(&input, format!("address_raw,bounds\nQueen St,{w}\nQueen St,{a}\nQueen St,{w}\nQueen St,\n")).unwrap();
        let nz = RequestParams::new(Some("NZ"));
        cache_with_bounds(&cache_dir, "Queen St", WELLINGTON, &nz, "Queen St, Wellington");
        cache_with_bounds(&cache_dir, "Queen St", AUCKLAND, &nz, "Queen St, Auckland");

        let out = tmp.path().join("out.parquet");
        let rows = extract_geocoded(read_rows(&input, "address_raw", Some("bounds"), None).unwrap(), &cache_dir, &out, &nz)
            .unwrap();

        let got: Vec<_> = rows
            .iter()
            .map(|r| (r.bounds.as_deref(), r.google_formatted_address.as_deref(), r.geocode_status.as_str()))
            .collect();
        assert_eq!(
            got,
            [
                (Some(WELLINGTON), Some("Queen St, Wellington"), "OK"),
                (Some(AUCKLAND), Some("Queen St, Auckland"), "OK"),
                (None, None, "NOT_CACHED"),
            ]
        );
        assert!(rows.iter().all(|r| r.source == "geocoding"));
        assert_eq!(read_parquet(&out).unwrap(), rows, "what is written is what is returned");
    }

    #[test]
    fn extract_applies_the_default_bounds_to_rows_without_their_own() {
        let tmp = TempDir::new().unwrap();
        let cache_dir = tmp.path().join("cache");
        let input = write_input(tmp.path(), &["Queen St"]);
        let nz = RequestParams::new(Some("NZ"));
        cache_with_bounds(&cache_dir, "Queen St", WELLINGTON, &nz, "Queen St, Wellington");

        let rows = read_rows(&input, "address_raw", None, Some(WELLINGTON.parse().unwrap())).unwrap();
        let got = extract_geocoded(rows, &cache_dir, &tmp.path().join("o.parquet"), &nz).unwrap();

        assert_eq!(got[0].bounds.as_deref(), Some(WELLINGTON));
        assert_eq!(got[0].geocode_status, "OK");
    }

    // ── extract_places ────────────────────────────────────────────────

    fn place_details() -> serde_json::Value {
        json!({
            "id": "ChIJplace",
            "formattedAddress": "84 Queen St, Upper Hutt 5018, New Zealand",
            "location": { "latitude": -41.12, "longitude": 175.07 },
            "types": ["department_store", "store", "point_of_interest"],
            "addressComponents": [
                { "longText": "84", "shortText": "84", "types": ["street_number"] },
                { "longText": "Queen Street", "shortText": "Queen St", "types": ["route"] },
                { "longText": "Upper Hutt", "shortText": "Upper Hutt", "types": ["locality", "political"] },
                { "longText": "Wellington", "shortText": "Wellington", "types": ["administrative_area_level_1", "political"] },
                { "longText": "New Zealand", "shortText": "NZ", "types": ["country", "political"] },
                { "longText": "5018", "shortText": "5018", "types": ["postal_code"] }
            ]
        })
    }

    /// Cache a search for `raw` (found `ids`) and, if given, the details of the first.
    fn cache_places(cache_dir: &Path, raw: &str, bias: Option<&str>, ids: &[&str], details: Option<serde_json::Value>) {
        let run = RequestParams::new(Some("NZ"));
        let a = AddressInput {
            address_raw: raw.into(),
            address_clean: raw.into(),
            dedup_key: dedup_key(raw),
            bounds: bias.map(|b| b.parse().unwrap()),
        };
        let places: Vec<_> = ids.iter().map(|id| json!({ "id": id })).collect();
        let body = if places.is_empty() { json!({}) } else { json!({ "places": places }) };
        cache::save_response(&places::search_dir(cache_dir), &a.dedup_key, &a.cache_hash(&run), raw, &body, &a.params(&run)).unwrap();
        if let Some(d) = details {
            let id = ids[0];
            cache::save_response(&places::details_dir(cache_dir), id, &places::details_hash(id), id, &d, &RequestParams::default()).unwrap();
        }
    }

    fn places_rows(tmp: &Path, bias: Option<&str>, raws: &[&str]) -> Vec<GeocodedAddress> {
        let rows = raws.iter().map(|r| Row { address_raw: r.to_string(), bounds: bias.map(|b| b.parse().unwrap()) }).collect();
        extract_places(rows, &tmp.join("cache"), &tmp.join("out.parquet"), &RequestParams::new(Some("NZ"))).unwrap()
    }

    #[test]
    fn extract_places_fills_the_geocoding_columns_from_the_details() {
        let tmp = TempDir::new().unwrap();
        cache_places(&tmp.path().join("cache"), "The Warehouse Upper Hutt", Some(WELLINGTON), &["ChIJplace", "ChIJother"], Some(place_details()));

        let rows = places_rows(tmp.path(), Some(WELLINGTON), &["The Warehouse Upper Hutt"]);

        let r = &rows[0];
        assert_eq!((r.geocode_status.as_str(), r.source.as_str()), ("OK", "places"));
        assert_eq!(r.bounds.as_deref(), Some(WELLINGTON));
        assert_eq!((r.latitude, r.longitude), (Some(-41.12), Some(175.07)));
        assert_eq!(r.google_formatted_address.as_deref(), Some("84 Queen St, Upper Hutt 5018, New Zealand"));
        assert_eq!(r.place_id.as_deref(), Some("ChIJplace"), "the first place, not the second");
        assert_eq!(r.result_types.as_deref(), Some("department_store,store,point_of_interest"));
        assert_eq!(r.n_results, Some(2), "how many places the search returned");
        assert_eq!((r.location_type.as_deref(), r.partial_match), (None, None));
        assert_eq!(r.street_number.as_deref(), Some("84"));
        assert_eq!(r.route.as_deref(), Some("Queen Street"), "long text, not short");
        assert_eq!(r.locality.as_deref(), Some("Upper Hutt"));
        assert_eq!(r.administrative_area_level_1.as_deref(), Some("Wellington"));
        assert_eq!((r.postal_code.as_deref(), r.country.as_deref()), (Some("5018"), Some("New Zealand")));
        assert!(r.sublocality.is_none());
        assert!(!r.geocoded_at.is_empty());
        assert_eq!(read_parquet(&tmp.path().join("out.parquet")).unwrap(), rows);
    }

    #[test]
    fn extract_places_marks_empty_searches_zero_results_and_gaps_not_cached() {
        let tmp = TempDir::new().unwrap();
        let cache = tmp.path().join("cache");
        cache_places(&cache, "Nowhere Ltd", None, &[], None);
        cache_places(&cache, "Found No Details", None, &["ChIJnodetails"], None);

        let rows = places_rows(tmp.path(), None, &["Nowhere Ltd", "Found No Details", "Never Searched"]);

        let got: Vec<_> = rows.iter().map(|r| (r.geocode_status.as_str(), r.n_results, r.place_id.as_deref())).collect();
        assert_eq!(got, [("ZERO_RESULTS", Some(0), None), ("NOT_CACHED", None, None), ("NOT_CACHED", None, None)]);
        assert!(rows.iter().all(|r| r.source == "places" && r.latitude.is_none()));
    }
}

use serde::{Deserialize, Serialize};

use crate::address::{cache_hash, Bounds, RequestParams};

/// One input row that has an address: the address exactly as given, and the
/// bounds that apply to it (the row's own, else the flag's).
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub address_raw: String,
    pub bounds: Option<Bounds>,
}

/// A raw address record read from the input CSV.
#[derive(Debug, Clone, PartialEq)]
pub struct AddressInput {
    /// Original address exactly as it appears in the source data.
    pub address_raw: String,
    /// Normalised/cleaned address for dedup and geocoding.
    pub address_clean: String,
    /// Deduplication key (upper-cased clean address).
    pub dedup_key: String,
    /// Viewport bias for this address.
    pub bounds: Option<Bounds>,
}

impl AddressInput {
    /// The request parameters for this address: the run's, plus its bounds.
    pub fn params(&self, run: &RequestParams) -> RequestParams {
        run.with_bounds(self.bounds)
    }

    /// Cache file name (without `.json`) of this address under the run's parameters.
    pub fn cache_hash(&self, run: &RequestParams) -> String {
        cache_hash(&self.dedup_key, &self.params(run))
    }
}

/// One output row: an input address and what the cache says about it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GeocodedAddress {
    /// Original address as it appears in the source data.
    pub address_raw: String,
    /// Normalised/cleaned address used for deduplication.
    pub address_clean: String,
    /// Deduplication key: the cleaned address, upper-cased.
    pub dedup_key: String,
    /// Full formatted address returned by Google.
    pub google_formatted_address: Option<String>,
    /// WGS84 latitude.
    pub latitude: Option<f64>,
    /// WGS84 longitude.
    pub longitude: Option<f64>,
    /// Google's location type (ROOFTOP, RANGE_INTERPOLATED, etc.).
    pub location_type: Option<String>,
    /// Google Place ID.
    pub place_id: Option<String>,
    /// Geocode status: OK, ZERO_RESULTS, ERROR, etc.
    pub geocode_status: String,
    /// When the geocoding was performed (ISO 8601).
    pub geocoded_at: String,
    /// SHA256 hash used as the cache filename.
    pub cache_hash: String,
    /// Google flagged the first result as a partial match of the request.
    /// Null when there is no result.
    pub partial_match: Option<bool>,
    /// The first result's types, comma-joined.
    pub result_types: Option<String>,
    /// How many results Google returned. Null when the address is not cached.
    pub n_results: Option<i32>,
    /// Long names of the first result's address components, by type.
    pub street_number: Option<String>,
    pub route: Option<String>,
    pub sublocality: Option<String>,
    pub locality: Option<String>,
    pub administrative_area_level_1: Option<String>,
    pub postal_code: Option<String>,
    pub country: Option<String>,
    /// The bounds the address was asked with, in `S,W,N,E` form. Null for none.
    pub bounds: Option<String>,
    /// Where the row came from: `geocoding`, `places`, `azure_address` or
    /// `azure_poi`.
    pub source: String,
    /// Azure Maps' own fields, set only on rows from the `azure` sources.
    #[serde(skip)]
    pub azure: Option<AzureFields>,
}

/// What Azure Maps returns that has no Google column: its raw match type and
/// confidence, and for a POI its name and categories. Written as extra
/// columns after `source` in the Azure extracts only.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AzureFields {
    /// Raw result type: `Address`, `RoadBlock`, `PopulatedPlace`, ... (Search
    /// 2026-01-01) or `Point Address`, `Street`, `POI`, ... (Search 1.0).
    pub azure_type: Option<String>,
    /// `High`, `Medium` or `Low` (2026-01-01 only).
    pub azure_confidence: Option<String>,
    /// `Good`, `Ambiguous`, `UpHierarchy`, comma-joined (2026-01-01 only).
    pub azure_match_codes: Option<String>,
    /// `Rooftop`, `Interpolation`, `Parcel`, ... of the first geocode point
    /// (2026-01-01 only).
    pub azure_calculation_method: Option<String>,
    /// Relative match score (Search 1.0, deprecated by Azure but still sent).
    pub azure_score: Option<f64>,
    /// POI name (POI mode).
    pub poi_name: Option<String>,
    /// POI categories, comma-joined (POI mode).
    pub poi_categories: Option<String>,
}

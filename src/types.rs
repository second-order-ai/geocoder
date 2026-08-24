use serde::{Deserialize, Serialize};

/// A raw address record read from the input CSV.
#[derive(Debug, Clone)]
pub struct AddressInput {
    /// Original address exactly as it appears in the source data.
    pub address_raw: String,
    /// Normalised/cleaned address for dedup and geocoding.
    pub address_clean: String,
    /// Deduplication key (upper-cased clean address).
    pub dedup_key: String,
}

/// A geocoded address result extracted from a cached Google API response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeocodedAddress {
    /// Original address as it appears in the source data.
    pub address_raw: String,
    /// Normalised/cleaned address used for deduplication.
    pub address_clean: String,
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
}

use serde::Serialize;
use sha2::{Digest, Sha256};

/// Clean a raw address string for display and geocoding.
///
/// Processing steps (in order):
/// 1. Replace newlines, carriage returns, and tabs with spaces
/// 2. Collapse runs of whitespace to a single space
/// 3. Trim leading/trailing whitespace
/// 4. Strip trailing commas, dots, dashes, semicolons (repeatedly)
/// 5. Final trim in case stripping exposed more whitespace
///
/// The original casing is preserved — use [`dedup_key`] for
/// case-insensitive comparison.
pub fn clean_address(raw: &str) -> String {
    // Replace control whitespace characters with spaces
    let s = raw.replace('\n', " ").replace('\r', " ").replace('\t', " ");
    // Collapse multiple whitespace into single spaces and trim
    let s = s.split_whitespace().collect::<Vec<_>>().join(" ");
    // Repeatedly strip trailing punctuation (handles ",." or ",-" etc.)
    let s = s
        .trim_end_matches(|c: char| matches!(c, ',' | '.' | '-' | ';'))
        .trim()
        .to_string();
    s
}

/// Produce a deduplication key from a raw address.
///
/// Upper-cases the cleaned address so that case differences don't cause
/// duplicate geocoding requests.  Two addresses that differ only by
/// case, whitespace, or trailing punctuation get the same key.
pub fn dedup_key(raw: &str) -> String {
    clean_address(raw).to_uppercase()
}

/// The request parameters that change Google's answer, and so must be part of
/// the cache key. This struct is the one place to add a parameter: a field
/// here flows into [`cache_hash`] and into the `_request` record in every
/// cached response. Leave `None` fields out of the serialised form
/// (`skip_serializing_if`) so that a request with no parameters hashes exactly
/// as it did before parameters existed.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct RequestParams {
    /// ISO 3166-1 alpha-2 country code, upper-cased. Sets both the `region`
    /// bias and the `components=country:` filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
}

impl RequestParams {
    /// Normalise as the request does: a blank country is no country.
    pub fn new(country: Option<&str>) -> Self {
        let country = country
            .map(|c| c.trim().to_uppercase())
            .filter(|c| !c.is_empty());
        Self { country }
    }
}

/// Compute the SHA256 cache key, as a hex string, for a dedup key asked with
/// the given request parameters. Used as the cache filename.
///
/// With no parameters set this is `sha256(dedup_key)`, the key used before
/// parameters existed, so earlier global caches still hit. Otherwise the
/// parameters (as JSON) are appended after a newline, which a dedup key cannot
/// contain.
pub fn cache_hash(dedup_key: &str, params: &RequestParams) -> String {
    let params = serde_json::to_string(params).expect("request params serialise");
    let mut hasher = Sha256::new();
    hasher.update(dedup_key.as_bytes());
    if params != "{}" {
        hasher.update(b"\n");
        hasher.update(params.as_bytes());
    }
    hex::encode(hasher.finalize())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // ── clean_address: whitespace handling ─────────────────────────────

    #[test]
    fn clean_trims_leading_and_trailing_spaces() {
        assert_eq!(
            clean_address("  17 Example Drive  "),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_collapses_multiple_spaces() {
        assert_eq!(
            clean_address("17  Example   Drive"),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_handles_tabs() {
        assert_eq!(
            clean_address("17\tExample\tDrive"),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_replaces_newlines() {
        assert_eq!(
            clean_address("Unit 2\n4 Spencerville Road"),
            "Unit 2 4 Spencerville Road"
        );
    }

    #[test]
    fn clean_replaces_carriage_return_newline() {
        assert_eq!(
            clean_address("Unit 2\r\n4 Spencerville Road"),
            "Unit 2 4 Spencerville Road"
        );
    }

    #[test]
    fn clean_handles_mixed_whitespace() {
        assert_eq!(
            clean_address("  Unit 2\t\n 4  Spencerville  Road  "),
            "Unit 2 4 Spencerville Road"
        );
    }

    // ── clean_address: trailing punctuation ────────────────────────────

    #[test]
    fn clean_strips_trailing_comma() {
        assert_eq!(
            clean_address("17 Example Drive,"),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_strips_trailing_dot() {
        assert_eq!(
            clean_address("17 Example Drive."),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_strips_trailing_dash() {
        assert_eq!(
            clean_address("17 Example Drive-"),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_strips_trailing_semicolon() {
        assert_eq!(
            clean_address("17 Example Drive;"),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_strips_multiple_trailing_punctuation() {
        assert_eq!(
            clean_address("17 Example Drive,.-"),
            "17 Example Drive"
        );
    }

    #[test]
    fn clean_preserves_internal_punctuation() {
        // Commas inside the address (e.g. unit separators) must be kept
        assert_eq!(
            clean_address("Unit 3, 4 Sample Way"),
            "Unit 3, 4 Sample Way"
        );
    }

    #[test]
    fn clean_preserves_slash_in_unit_numbers() {
        assert_eq!(
            clean_address("1/10 Sample Place Northfield Sampleton 8024"),
            "1/10 Sample Place Northfield Sampleton 8024"
        );
    }

    // ── clean_address: edge cases ──────────────────────────────────────

    #[test]
    fn clean_empty_string() {
        assert_eq!(clean_address(""), "");
    }

    #[test]
    fn clean_all_whitespace() {
        assert_eq!(clean_address("   \t \n \r\n  "), "");
    }

    #[test]
    fn clean_only_punctuation() {
        assert_eq!(clean_address(",.-;"), "");
    }

    #[test]
    fn clean_single_word() {
        assert_eq!(clean_address("Sampleton"), "Sampleton");
    }

    #[test]
    fn clean_preserves_original_case() {
        assert_eq!(
            clean_address("elm drive Westpark Sampleton 8041"),
            "elm drive Westpark Sampleton 8041"
        );
    }

    // ── clean_address: real-world address shapes ──────────────────────

    #[test]
    fn clean_real_address_double_spaces() {
        // Shape seen in real client data: "1 Sample Road Southgate  Sampleton 8025"
        assert_eq!(
            clean_address("1 Sample Road Southgate  Sampleton 8025"),
            "1 Sample Road Southgate Sampleton 8025"
        );
    }

    #[test]
    fn clean_real_address_comma_in_middle() {
        // Shape seen in real client data: "Sample Drive, behind the depot Eastvale Sampleton 8011"
        assert_eq!(
            clean_address("Sample Drive, behind the depot Eastvale Sampleton 8011"),
            "Sample Drive, behind the depot Eastvale Sampleton 8011"
        );
    }

    #[test]
    fn clean_real_address_complex_unit() {
        assert_eq!(
            clean_address("Unit 2a & 2b 351 Sample Road Upper Westpark Sampleton 8041"),
            "Unit 2a & 2b 351 Sample Road Upper Westpark Sampleton 8041"
        );
    }

    #[test]
    fn clean_real_address_site_prefix() {
        assert_eq!(
            clean_address("Site B 50 Ellesmere Junction Road  Lincoln 7608"),
            "Site B 50 Ellesmere Junction Road Lincoln 7608"
        );
    }

    // ── dedup_key ──────────────────────────────────────────────────────

    #[test]
    fn dedup_key_uppercases() {
        assert_eq!(
            dedup_key("17 Example Drive"),
            "17 EXAMPLE DRIVE"
        );
    }

    #[test]
    fn dedup_key_normalises_whitespace_and_case() {
        // Two representations of the same address should produce the same key
        assert_eq!(
            dedup_key("  17  Example  drive, "),
            dedup_key("17 Example Drive")
        );
    }

    #[test]
    fn dedup_key_empty_string() {
        assert_eq!(dedup_key(""), "");
    }

    // ── RequestParams + cache_hash ─────────────────────────────────────

    /// sha256("17 EXAMPLE DRIVE"), as produced before request parameters existed.
    const LEGACY_HASH: &str = "6c5bbef8b7fd9024c5d0c841ed0e50d427f5f04fec27b53fd971327153566406";

    #[test]
    fn cache_hash_without_params_matches_legacy_hash() {
        // Existing global caches must keep hitting.
        let legacy = hex::encode(Sha256::digest("17 EXAMPLE DRIVE".as_bytes()));
        assert_eq!(cache_hash("17 EXAMPLE DRIVE", &RequestParams::new(None)), legacy);
        assert_eq!(cache_hash("17 EXAMPLE DRIVE", &RequestParams::default()), legacy);
        assert_eq!(legacy, LEGACY_HASH, "the legacy value is pinned, not recomputed");
    }

    #[test]
    fn cache_hash_differs_between_nz_and_no_country() {
        let nz = cache_hash("17 EXAMPLE DRIVE", &RequestParams::new(Some("NZ")));
        let global = cache_hash("17 EXAMPLE DRIVE", &RequestParams::new(None));
        assert_ne!(nz, global);
        assert_eq!(nz.len(), 64);
    }

    #[test]
    fn cache_hash_differs_between_countries() {
        let nz = cache_hash("17 EXAMPLE DRIVE", &RequestParams::new(Some("NZ")));
        let sg = cache_hash("17 EXAMPLE DRIVE", &RequestParams::new(Some("SG")));
        assert_ne!(nz, sg);
    }

    #[test]
    fn country_is_normalised_before_hashing() {
        let upper = RequestParams::new(Some("NZ"));
        assert_eq!(RequestParams::new(Some(" nz ")), upper);
        assert_eq!(
            cache_hash("17 EXAMPLE DRIVE", &RequestParams::new(Some("nz"))),
            cache_hash("17 EXAMPLE DRIVE", &upper)
        );
    }

    #[test]
    fn blank_country_is_the_same_as_none() {
        // build_url sends nothing for a blank country, so the answer is the
        // global one and must share the global cache entry.
        assert_eq!(RequestParams::new(Some("  ")), RequestParams::new(None));
    }

    #[test]
    fn cache_hash_deterministic() {
        let p = RequestParams::new(Some("NZ"));
        assert_eq!(cache_hash("17 EXAMPLE DRIVE", &p), cache_hash("17 EXAMPLE DRIVE", &p));
    }

    #[test]
    fn cache_hash_differs_for_different_inputs() {
        let p = RequestParams::default();
        assert_ne!(cache_hash("17 EXAMPLE DRIVE", &p), cache_hash("18 EXAMPLE DRIVE", &p));
    }

    #[test]
    fn cache_hash_empty_string() {
        assert_eq!(cache_hash("", &RequestParams::default()).len(), 64);
    }

    #[test]
    fn request_params_serialise_as_recorded_in_the_cache() {
        let json = |p: &RequestParams| serde_json::to_value(p).unwrap();
        assert_eq!(json(&RequestParams::new(Some("nz"))), serde_json::json!({"country": "NZ"}));
        assert_eq!(json(&RequestParams::new(None)), serde_json::json!({}));
    }
}

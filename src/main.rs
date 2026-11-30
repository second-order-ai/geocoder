mod address;
mod cache;
mod extract;
mod geocode;
mod types;

use std::collections::HashMap;
use std::path::PathBuf;

use clap::{Parser, Subcommand};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::address::{clean_address, dedup_key, RequestParams};
use crate::types::AddressInput;

/// How many failed addresses to list individually in the summary.
const MAX_FAILURES_LISTED: usize = 20;

#[derive(Parser)]
#[command(name = "geocoder", about = "Geocode addresses via Google Maps API")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Geocode addresses: fetch from Google API, save full JSON to cache
    Geocode {
        /// Input CSV of addresses (must have 'address_raw' column)
        #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
        input: PathBuf,

        /// Cache directory for JSON responses
        #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
        cache_dir: PathBuf,

        /// Max concurrent API requests
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(1..))]
        concurrency: u32,

        /// Max requests started per second. Google's default limit is 50.
        #[arg(long, default_value_t = 40, value_parser = clap::value_parser!(u32).range(1..))]
        qps: u32,

        /// Max API requests to make (for testing; 0 = unlimited)
        #[arg(long, default_value_t = 0)]
        max_requests: usize,

        /// ISO 3166-1 alpha-2 country code to bias and filter results, e.g.
        /// NZ, SG. Omit to search globally. Also settable as GEOCODER_COUNTRY.
        #[arg(long, env = "GEOCODER_COUNTRY")]
        country: Option<String>,

        /// Show what would be geocoded without making API calls
        #[arg(long)]
        dry_run: bool,
    },

    /// Extract fields from cached JSON responses into a Parquet file
    Extract {
        /// Input CSV of addresses (used to reconstruct cache mappings)
        #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
        input: PathBuf,

        /// Cache directory containing JSON responses
        #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
        cache_dir: PathBuf,

        /// Output Parquet file
        #[arg(short, long, default_value = "data/04_feature/geocoded_addresses.parquet")]
        output: PathBuf,

        /// Country the addresses were geocoded with (`geocode --country`).
        /// It is part of the cache key, so it must match. Also settable as
        /// GEOCODER_COUNTRY.
        #[arg(long, env = "GEOCODER_COUNTRY")]
        country: Option<String>,
    },

    /// Delete all cached responses (for testing)
    ClearCache {
        /// Cache directory to clear
        #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
        cache_dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialise logging
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Geocode {
            input,
            cache_dir,
            concurrency,
            qps,
            max_requests,
            country,
            dry_run,
        } => {
            cmd_geocode(input, cache_dir, concurrency, qps, max_requests, country, dry_run).await?;
        }
        Commands::Extract { input, cache_dir, output, country } => {
            cmd_extract(input, cache_dir, output, country)?;
        }
        Commands::ClearCache { cache_dir } => {
            cache::clear_cache(&cache_dir)?;
            info!("Cache cleared.");
        }
    }

    Ok(())
}

/// Read the input CSV and produce cleaned/deduped AddressInput records.
/// Locate the `address_raw` column by NAME.
///
/// This used to be `record.get(0)` while the CLI help and README both promised
/// an `address_raw` column. Any input with that column somewhere other than
/// first was silently geocoded on the wrong field — wrong answers, and billed
/// for them. Failing loudly with the headers listed is the only honest option:
/// there is no way to detect "these strings are not addresses" downstream.
fn address_column_index(headers: &csv::StringRecord) -> anyhow::Result<usize> {
    headers
        .iter()
        .position(|h| h.trim().eq_ignore_ascii_case("address_raw"))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "input CSV has no 'address_raw' column. Found: [{}]",
                headers.iter().collect::<Vec<_>>().join(", ")
            )
        })
}

fn read_and_dedup_addresses(input: &PathBuf) -> anyhow::Result<Vec<AddressInput>> {
    let mut rdr = csv::Reader::from_path(input).map_err(|e| {
        anyhow::anyhow!("could not read input CSV {}: {}", input.display(), e)
    })?;
    let col = address_column_index(rdr.headers()?)?;
    let mut seen: HashMap<String, AddressInput> = HashMap::new();

    for result in rdr.records() {
        let record = result?;
        let raw = record.get(col).unwrap_or("").to_string();
        if raw.is_empty() {
            continue;
        }
        let clean = clean_address(&raw);
        let key = dedup_key(&raw);
        if !seen.contains_key(&key) {
            seen.insert(
                key.clone(),
                AddressInput {
                    address_raw: raw,
                    address_clean: clean,
                    dedup_key: key,
                },
            );
        }
    }

    let addresses: Vec<AddressInput> = seen.into_values().collect();
    Ok(addresses)
}

async fn cmd_geocode(
    input: PathBuf,
    cache_dir: PathBuf,
    concurrency: u32,
    qps: u32,
    max_requests: usize,
    country: Option<String>,
    dry_run: bool,
) -> anyhow::Result<()> {
    // Load API key
    dotenvy::dotenv().ok();
    let api_key = std::env::var("GOOGLE_MAPS_API_KEY")
        .map_err(|_| anyhow::anyhow!("GOOGLE_MAPS_API_KEY not set. Check .env file."))?;

    // Read and dedup addresses
    let addresses = read_and_dedup_addresses(&input)?;
    info!("Read {} unique addresses from {}", addresses.len(), input.display());

    // Load cache — use address-based lookup (robust against corrupt manifests)
    let params = RequestParams::new(country.as_deref());
    let cached = cache::load_cache_from_addresses(&addresses, &cache_dir, &params);

    // Filter to uncached
    let to_geocode: Vec<&AddressInput> = addresses
        .iter()
        .filter(|a| !cached.contains_key(&a.dedup_key))
        .collect();

    let total_to_geocode = if max_requests > 0 {
        to_geocode.len().min(max_requests)
    } else {
        to_geocode.len()
    };

    info!(
        "{} addresses to geocode ({} already cached){}",
        total_to_geocode,
        cached.len(),
        if max_requests > 0 {
            format!(" [limited to {} requests]", max_requests)
        } else {
            String::new()
        }
    );

    if dry_run {
        info!("DRY RUN — addresses that would be geocoded:");
        for (i, a) in to_geocode.iter().enumerate().take(total_to_geocode) {
            info!("  {:>4}. {}", i + 1, a.address_clean);
        }
        return Ok(());
    }

    if total_to_geocode == 0 {
        info!("Nothing to geocode — all addresses are cached.");
        return Ok(());
    }

    // Build (raw, clean, dedup_key) triples for the batch
    let batch_input: Vec<(String, String, String)> = to_geocode
        .iter()
        .take(total_to_geocode)
        .map(|a| (a.address_raw.clone(), a.address_clean.clone(), a.dedup_key.clone()))
        .collect();

    // Geocode via the batch method
    let client = geocode::GeocoderClient::new(api_key, concurrency as usize, qps, country);
    let max_req = if max_requests > 0 { Some(max_requests) } else { None };
    let summary = client.geocode_batch(batch_input, &cache_dir, max_req).await;

    info!(
        "Geocode summary: {} OK, {} ZERO_RESULTS (both cached), {} not cached, {} not sent",
        summary.ok,
        summary.zero,
        summary.failed.len(),
        summary.not_sent
    );

    if !summary.failed.is_empty() {
        warn!(
            "Not cached ({}); the next run will retry them:",
            summary.failed.len()
        );
        for f in summary.failed.iter().take(MAX_FAILURES_LISTED) {
            warn!("  [{}] {} — {}", f.status, f.address_raw, f.message);
        }
        if summary.failed.len() > MAX_FAILURES_LISTED {
            warn!("  ... and {} more", summary.failed.len() - MAX_FAILURES_LISTED);
        }
    }

    if let Some(message) = summary.denied {
        anyhow::bail!(
            "REQUEST_DENIED: {} (stopped; {} addresses not sent)",
            message,
            summary.not_sent
        );
    }

    Ok(())
}

fn cmd_extract(
    input: PathBuf,
    cache_dir: PathBuf,
    output: PathBuf,
    country: Option<String>,
) -> anyhow::Result<()> {
    let params = RequestParams::new(country.as_deref());
    let records = extract::extract_from_csv(&input, &cache_dir, &output, &params)?;

    let ok = records.iter().filter(|r| r.geocode_status == "OK").count();
    let zero = records
        .iter()
        .filter(|r| r.geocode_status == "ZERO_RESULTS")
        .count();
    let other = records.len() - ok - zero;

    info!(
        "Extracted {} records. OK: {}, ZERO_RESULTS: {}, OTHER: {}",
        records.len(),
        ok,
        zero,
        other
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(cols: &[&str]) -> csv::StringRecord {
        csv::StringRecord::from(cols.to_vec())
    }

    #[test]
    fn finds_address_column_first() {
        assert_eq!(address_column_index(&rec(&["address_raw", "id"])).unwrap(), 0);
    }

    #[test]
    fn finds_address_column_anywhere() {
        // The regression that motivated this: the column exists but is not
        // first, and the old code geocoded column 0 regardless.
        assert_eq!(address_column_index(&rec(&["id", "site", "address_raw"])).unwrap(), 2);
    }

    #[test]
    fn header_match_ignores_case_and_padding() {
        assert_eq!(address_column_index(&rec(&["id", " Address_Raw "])).unwrap(), 1);
    }

    #[test]
    fn missing_address_column_errors_and_lists_headers() {
        let err = address_column_index(&rec(&["id", "street"])).unwrap_err().to_string();
        assert!(err.contains("no 'address_raw' column"), "{err}");
        assert!(err.contains("id"), "must name what it did find: {err}");
        assert!(err.contains("street"), "{err}");
    }
}

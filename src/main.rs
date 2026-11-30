mod address;
mod azure;
mod cache;
mod extract;
mod geocode;
mod input;
mod pacer;
mod places;
#[cfg(test)]
mod testing;
mod types;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::address::{Bounds, RequestParams};
use crate::types::AddressInput;

/// How many failed addresses to list individually in the summary.
const MAX_FAILURES_LISTED: usize = 20;

#[derive(Parser)]
#[command(name = "geocoder", about = "Geocode addresses via Google Maps API")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

/// Options of the `geocode` command.
#[derive(clap::Args)]
struct GeocodeArgs {
    /// Input addresses: a .csv or .parquet file, chosen by extension
    #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
    input: PathBuf,

    /// Name of the column holding the address
    #[arg(long, default_value = "address_raw")]
    address_column: String,

    /// Cache directory for JSON responses
    #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
    cache_dir: PathBuf,

    /// Max concurrent API requests
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..))]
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

    /// Viewport bias as S,W,N,E in decimal degrees (south latitude, west
    /// longitude, north latitude, east longitude). Soft: results outside it
    /// are still returned. A value in --bounds-column overrides it per row.
    #[arg(long, allow_hyphen_values = true)]
    bounds: Option<Bounds>,

    /// Column holding a per-row viewport bias in the same S,W,N,E format
    #[arg(long)]
    bounds_column: Option<String>,

    /// Show the counts and the estimated cost without making API calls
    #[arg(long)]
    dry_run: bool,

    /// With --dry-run, list every address that would be geocoded
    /// (otherwise the first 20)
    #[arg(long)]
    verbose: bool,

    /// Send requests here instead of Google (for tests against a fake server)
    #[arg(long, env = "GEOCODER_API_BASE_URL", hide = true)]
    api_base_url: Option<String>,
}

/// Options of the `places` command.
#[derive(clap::Args)]
struct PlacesArgs {
    /// Input queries: a .csv or .parquet file, chosen by extension
    #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
    input: PathBuf,

    /// Name of the column holding the text query (a business name and street)
    #[arg(long, default_value = "address_raw")]
    address_column: String,

    /// Cache directory; Places results go in places_search/ and
    /// places_details/ inside it
    #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
    cache_dir: PathBuf,

    /// Max concurrent API requests
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..))]
    concurrency: u32,

    /// Max requests started per second
    #[arg(long, default_value_t = 40, value_parser = clap::value_parser!(u32).range(1..))]
    qps: u32,

    /// Max API requests to make in each step, searches and details (for
    /// testing; 0 = unlimited)
    #[arg(long, default_value_t = 0)]
    max_requests: usize,

    /// Country code sent as regionCode, lower-cased (NZ is sent as "nz").
    /// Omit to send none. Also settable as GEOCODER_COUNTRY.
    #[arg(long, env = "GEOCODER_COUNTRY")]
    country: Option<String>,

    /// Search-area bias as S,W,N,E in decimal degrees (a rectangle, soft: it
    /// ranks places inside it higher but does not exclude others). A value in
    /// --bias-column overrides it per row.
    #[arg(long, allow_hyphen_values = true)]
    bias: Option<Bounds>,

    /// Column holding a per-row bias in the same S,W,N,E format
    #[arg(long)]
    bias_column: Option<String>,

    /// Show the counts and the estimated cost without making API calls
    #[arg(long)]
    dry_run: bool,

    /// With --dry-run, list every query that would be searched (otherwise the first 20)
    #[arg(long)]
    verbose: bool,

    /// Send requests here instead of places.googleapis.com/v1 (for tests
    /// against a fake server)
    #[arg(long, env = "GEOCODER_API_BASE_URL", hide = true)]
    api_base_url: Option<String>,
}

/// Options of the `azure` command.
#[derive(clap::Args)]
struct AzureArgs {
    /// address: geocode an address (Search 2026-01-01); poi: find a business
    /// by name (Search 1.0)
    #[arg(long, value_enum)]
    mode: azure::Mode,

    /// Input queries: a .csv or .parquet file, chosen by extension
    #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
    input: PathBuf,

    /// Name of the column holding the address or business name
    #[arg(long, default_value = "address_raw")]
    address_column: String,

    /// Cache directory; results go in azure_address/ or azure_poi/ inside it
    #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
    cache_dir: PathBuf,

    /// Max concurrent API requests
    #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(1..))]
    concurrency: u32,

    /// Max requests started per second
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..))]
    qps: u32,

    /// Max API requests to make (for testing; 0 = unlimited)
    #[arg(long, default_value_t = 0)]
    max_requests: usize,

    /// Country code: `countryRegion` (address) or `countrySet` (poi).
    /// Also settable as GEOCODER_COUNTRY.
    #[arg(long, env = "GEOCODER_COUNTRY")]
    country: Option<String>,

    /// Area bias as S,W,N,E: `bbox` (address) or its centre as lat/lon (poi).
    /// Soft. A value in --bounds-column overrides it per row.
    #[arg(long, alias = "bias", allow_hyphen_values = true)]
    bounds: Option<Bounds>,

    /// Column holding a per-row bias in the same S,W,N,E format
    #[arg(long, alias = "bias-column")]
    bounds_column: Option<String>,

    /// Show the counts without making API calls (needs no key)
    #[arg(long)]
    dry_run: bool,

    /// With --dry-run, list every query that would be sent (otherwise the first 20)
    #[arg(long)]
    verbose: bool,

    /// Send requests here instead of https://atlas.microsoft.com (for tests
    /// against a fake server)
    #[arg(long, env = "GEOCODER_API_BASE_URL", hide = true)]
    api_base_url: Option<String>,
}

#[derive(Subcommand)]
enum Commands {
    /// Geocode addresses or find businesses with Azure Maps (TomTom data),
    /// cached in azure_address/ or azure_poi/
    Azure(AzureArgs),

    /// Extract cached Azure Maps results into a Parquet file: the columns of
    /// `extract`, then the Azure ones
    ExtractAzure {
        /// address or poi, as given to `azure`
        #[arg(long, value_enum)]
        mode: azure::Mode,

        /// Input queries: a .csv or .parquet file, as given to `azure`
        #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
        input: PathBuf,

        /// Name of the column holding the address or business name
        #[arg(long, default_value = "address_raw")]
        address_column: String,

        /// Cache directory, as given to `azure`
        #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
        cache_dir: PathBuf,

        /// Output Parquet file
        #[arg(short, long, default_value = "data/04_feature/azure_addresses.parquet")]
        output: PathBuf,

        /// The `azure --country` it was run with (part of the cache key)
        #[arg(long, env = "GEOCODER_COUNTRY")]
        country: Option<String>,

        /// The `azure --bounds` it was run with
        #[arg(long, alias = "bias", allow_hyphen_values = true)]
        bounds: Option<Bounds>,

        /// The `azure --bounds-column` it was run with
        #[arg(long, alias = "bias-column")]
        bounds_column: Option<String>,
    },

    /// Geocode addresses: fetch from Google API, save full JSON to cache
    Geocode(GeocodeArgs),

    /// Find businesses by name with the Places API: Text Search for the place,
    /// then Place Details for it, both cached
    Places(PlacesArgs),

    /// Extract fields from cached Places results into a Parquet file with the
    /// same columns as `extract`
    ExtractPlaces {
        /// Input queries: a .csv or .parquet file, as given to `places`
        #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
        input: PathBuf,

        /// Name of the column holding the text query
        #[arg(long, default_value = "address_raw")]
        address_column: String,

        /// Cache directory, as given to `places`
        #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
        cache_dir: PathBuf,

        /// Output Parquet file
        #[arg(short, long, default_value = "data/04_feature/places_addresses.parquet")]
        output: PathBuf,

        /// The `places --country` the queries were searched with. It is part
        /// of the cache key, so it must match. Also settable as GEOCODER_COUNTRY.
        #[arg(long, env = "GEOCODER_COUNTRY")]
        country: Option<String>,

        /// The `places --bias` the queries were searched with
        #[arg(long, allow_hyphen_values = true)]
        bias: Option<Bounds>,

        /// The `places --bias-column` the queries were searched with
        #[arg(long)]
        bias_column: Option<String>,
    },

    /// Extract fields from cached JSON responses into a Parquet file
    Extract {
        /// Input addresses: a .csv or .parquet file, as given to `geocode`
        #[arg(short, long, default_value = "data/04_feature/addresses_to_geocode.csv")]
        input: PathBuf,

        /// Name of the column holding the address
        #[arg(long, default_value = "address_raw")]
        address_column: String,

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

        /// The `geocode --bounds` the addresses were geocoded with. It is part
        /// of the cache key, so it must match.
        #[arg(long, allow_hyphen_values = true)]
        bounds: Option<Bounds>,

        /// The `geocode --bounds-column` the addresses were geocoded with
        #[arg(long)]
        bounds_column: Option<String>,
    },

    /// Delete all cached responses (for testing)
    ClearCache {
        /// Cache directory to clear
        #[arg(short, long, default_value = "data/04_feature/geocode_cache")]
        cache_dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<ExitCode> {
    // Initialise logging
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Geocode(args) => {
            return Ok(ExitCode::from(cmd_geocode(args).await?));
        }
        Commands::Places(args) => {
            return Ok(ExitCode::from(cmd_places(args).await?));
        }
        Commands::Azure(args) => {
            return Ok(ExitCode::from(cmd_azure(args).await?));
        }
        Commands::ExtractAzure { mode, input, address_column, cache_dir, output, country, bounds, bounds_column } => {
            let rows = input::read_rows(&input, &address_column, bounds_column.as_deref(), bounds)?;
            let params = RequestParams::new(country.as_deref());
            let records = azure::extract_azure(rows, mode, &cache_dir, &output, &params)?;
            report_extract(&records);
        }
        Commands::ExtractPlaces { input, address_column, cache_dir, output, country, bias, bias_column } => {
            let rows = input::read_rows(&input, &address_column, bias_column.as_deref(), bias)?;
            let params = RequestParams::new(country.as_deref());
            let records = extract::extract_places(rows, &cache_dir, &output, &params)?;
            report_extract(&records);
        }
        Commands::Extract { input, address_column, cache_dir, output, country, bounds, bounds_column } => {
            let rows = input::read_rows(&input, &address_column, bounds_column.as_deref(), bounds)?;
            cmd_extract(rows, cache_dir, output, country)?;
        }
        Commands::ClearCache { cache_dir } => {
            cache::clear_cache(&cache_dir)?;
            info!("Cache cleared.");
        }
    }

    Ok(ExitCode::SUCCESS)
}

/// Price of one geocoding request, in USD per 1,000.
const USD_PER_1000_REQUESTS: f64 = 5.0;

/// How many addresses a dry run lists unless `--verbose` is given.
const DRY_RUN_LISTED: usize = 20;

/// The pre-flight counts: what the input holds, what the cache covers, what a
/// run would fetch, and what that costs.
fn preflight_summary(unique: usize, cached: usize, to_fetch: usize) -> String {
    format!(
        "Unique addresses: {}\nAlready cached:   {}\nTo fetch:         {}\nEstimated cost:   USD {:.2} (at USD {} per 1,000)",
        unique,
        cached,
        to_fetch,
        to_fetch as f64 * USD_PER_1000_REQUESTS / 1000.0,
        USD_PER_1000_REQUESTS
    )
}

/// The numbered lines a dry run prints for the addresses to fetch: all of
/// them with `verbose`, otherwise the first few and a count of the rest.
fn address_listing(addresses: &[&str], verbose: bool) -> Vec<String> {
    let shown = if verbose { addresses.len() } else { addresses.len().min(DRY_RUN_LISTED) };
    let mut lines: Vec<String> = addresses
        .iter()
        .take(shown)
        .enumerate()
        .map(|(i, a)| format!("  {:>4}. {}", i + 1, a))
        .collect();
    if shown < addresses.len() {
        lines.push(format!(
            "  ... and {} more (--verbose lists all)",
            addresses.len() - shown
        ));
    }
    lines
}

/// What a dry run of `places` prints: the searches (free) and the details
/// calls (billed) still to make. Details are only known for searches already
/// cached; each search still to run may find one more.
fn places_preflight(unique: usize, searches: usize, details: usize) -> String {
    let cost = |n: usize| n as f64 * places::DETAILS_USD_PER_1000 / 1000.0;
    let free = places::DETAILS_FREE_PER_MONTH;
    format!(
        "Unique queries:     {}\nSearches cached:    {}\nSearches to fetch:  {} (Text Search, IDs only: free)\nDetails to fetch:   {} known, up to {} more once the searches have run\nEstimated cost:     USD {:.2} to USD {:.2} (Place Details Essentials, USD {} per 1,000, before the {} free calls a month; USD {:.2} to USD {:.2} if none of them are used up)",
        unique,
        unique - searches,
        searches,
        details,
        searches,
        cost(details),
        cost(details + searches),
        places::DETAILS_USD_PER_1000,
        free,
        cost(details.saturating_sub(free)),
        cost((details + searches).saturating_sub(free)),
    )
}

/// Exit code of a clean run.
const EXIT_OK: u8 = 0;
/// Exit code of a run that finished but left addresses uncached, whether
/// retries ran out or Google refused the address. Run it again to retry them.
const EXIT_UNCACHED: u8 = 2;

/// Turn a finished batch into the process exit code. A fatal stop is an error
/// (a rejected key, a quota or billing block, a cache that cannot be written),
/// and `main` exits 1 for any error; uncached failures are [`EXIT_UNCACHED`].
fn exit_code(summary: &geocode::BatchSummary) -> anyhow::Result<u8> {
    if let Some(message) = &summary.fatal {
        anyhow::bail!(
            "{} (run stopped; {} addresses not sent)",
            message,
            summary.not_sent
        );
    }
    if summary.failed.is_empty() {
        Ok(EXIT_OK)
    } else {
        Ok(EXIT_UNCACHED)
    }
}

async fn cmd_geocode(args: GeocodeArgs) -> anyhow::Result<u8> {
    let GeocodeArgs {
        input,
        address_column,
        cache_dir,
        concurrency,
        qps,
        max_requests,
        country,
        bounds,
        bounds_column,
        dry_run,
        verbose,
        api_base_url,
    } = args;
    // Read and dedup addresses
    let rows = input::read_rows(&input, &address_column, bounds_column.as_deref(), bounds)?;
    let addresses = input::dedup_addresses(rows);
    info!("Read {} unique addresses from {}", addresses.len(), input.display());

    // Load cache — use address-based lookup (robust against corrupt manifests)
    let params = RequestParams::new(country.as_deref());
    let cached = cache::load_cache_from_addresses(&addresses, &cache_dir, &params);

    // Filter to uncached
    let to_geocode: Vec<&AddressInput> = addresses
        .iter()
        .filter(|a| !cached.contains_key(&a.cache_hash(&params)))
        .collect();

    let total_to_geocode = if max_requests > 0 {
        to_geocode.len().min(max_requests)
    } else {
        to_geocode.len()
    };

    println!(
        "{}",
        preflight_summary(addresses.len(), cached.len(), total_to_geocode)
    );
    if max_requests > 0 && to_geocode.len() > total_to_geocode {
        println!("(limited to {} requests by --max-requests)", max_requests);
    }

    if dry_run {
        println!("DRY RUN: nothing was sent. Addresses that would be geocoded:");
        let wanted: Vec<&str> = to_geocode
            .iter()
            .take(total_to_geocode)
            .map(|a| a.address_clean.as_str())
            .collect();
        for line in address_listing(&wanted, verbose) {
            println!("{}", line);
        }
        return Ok(EXIT_OK);
    }

    if total_to_geocode == 0 {
        info!("Nothing to geocode — all addresses are cached.");
        return Ok(EXIT_OK);
    }

    // Load API key. Only a real run needs it; a dry run sends nothing.
    dotenvy::dotenv().ok();
    let api_key = std::env::var("GOOGLE_MAPS_API_KEY")
        .map_err(|_| anyhow::anyhow!("GOOGLE_MAPS_API_KEY not set. Check .env file."))?;

    let batch_input: Vec<AddressInput> = to_geocode.iter().take(total_to_geocode).map(|a| (*a).clone()).collect();

    // Geocode via the batch method
    let mut client = geocode::GeocoderClient::new(api_key, concurrency as usize, qps, country);
    if let Some(url) = api_base_url {
        client = client.with_base_url(url);
    }
    let max_req = if max_requests > 0 { Some(max_requests) } else { None };
    let summary = client.geocode_batch(batch_input, &cache_dir, max_req).await;

    info!(
        "Geocode summary: {} OK, {} ZERO_RESULTS (both cached), {} not cached, {} not sent",
        summary.ok,
        summary.zero,
        summary.failed.len(),
        summary.not_sent
    );

    report_failures(&summary);

    exit_code(&summary)
}

/// List the addresses that were tried and have no cache entry.
fn report_failures(summary: &geocode::BatchSummary) {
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
}

async fn cmd_places(args: PlacesArgs) -> anyhow::Result<u8> {
    let PlacesArgs {
        input,
        address_column,
        cache_dir,
        concurrency,
        qps,
        max_requests,
        country,
        bias,
        bias_column,
        dry_run,
        verbose,
        api_base_url,
    } = args;
    let rows = input::read_rows(&input, &address_column, bias_column.as_deref(), bias)?;
    let addresses = input::dedup_addresses(rows);
    info!("Read {} unique queries from {}", addresses.len(), input.display());

    let params = RequestParams::new(country.as_deref());
    let plan = places::plan(&addresses, &cache_dir, &params);
    let cap = |n: usize| if max_requests > 0 { n.min(max_requests) } else { n };
    let (searches, details) = (cap(plan.searches.len()), cap(plan.details.len()));

    println!("{}", places_preflight(plan.unique, searches, details));
    if max_requests > 0 && (plan.searches.len() > searches || plan.details.len() > details) {
        println!("(limited to {} requests in each step by --max-requests)", max_requests);
    }

    if dry_run {
        println!("DRY RUN: nothing was sent. Queries that would be searched:");
        let wanted: Vec<&str> = plan.searches.iter().take(searches).map(|a| a.address_clean.as_str()).collect();
        for line in address_listing(&wanted, verbose) {
            println!("{}", line);
        }
        return Ok(EXIT_OK);
    }

    if searches == 0 && details == 0 {
        info!("Nothing to fetch — all queries are cached.");
        return Ok(EXIT_OK);
    }

    dotenvy::dotenv().ok();
    let api_key = std::env::var("GOOGLE_MAPS_API_KEY")
        .map_err(|_| anyhow::anyhow!("GOOGLE_MAPS_API_KEY not set. Check .env file."))?;

    let mut client = places::PlacesClient::new(api_key, concurrency as usize, qps, country);
    if let Some(url) = api_base_url {
        client = client.with_base_url(url);
    }
    let max_req = if max_requests > 0 { Some(max_requests) } else { None };
    let summary = client.run(&addresses, &cache_dir, max_req).await;

    info!(
        "Places summary: {} details fetched, {} searches found nothing (cached), {} not cached, {} not sent",
        summary.ok,
        summary.zero,
        summary.failed.len(),
        summary.not_sent
    );
    report_failures(&summary);
    exit_code(&summary)
}

/// Environment variable holding the Azure Maps key. Read from the environment
/// only (inject it with `op run`); never from a file, never logged.
const AZURE_KEY_VAR: &str = "AZURE_MAPS_KEY";

async fn cmd_azure(args: AzureArgs) -> anyhow::Result<u8> {
    let AzureArgs {
        mode,
        input,
        address_column,
        cache_dir,
        concurrency,
        qps,
        max_requests,
        country,
        bounds,
        bounds_column,
        dry_run,
        verbose,
        api_base_url,
    } = args;
    let rows = input::read_rows(&input, &address_column, bounds_column.as_deref(), bounds)?;
    let addresses = input::dedup_addresses(rows);
    info!("Read {} unique queries from {}", addresses.len(), input.display());

    let params = RequestParams::new(country.as_deref());
    let todo = azure::plan(mode, &addresses, &cache_dir, &params);
    let to_fetch = if max_requests > 0 { todo.len().min(max_requests) } else { todo.len() };
    println!(
        "Unique queries:   {}\nAlready cached:   {}\nTo fetch:         {}\nEstimated cost:   not estimated (see Azure Maps pricing for your plan)",
        addresses.len(),
        addresses.len() - todo.len(),
        to_fetch
    );
    if max_requests > 0 && todo.len() > to_fetch {
        println!("(limited to {} requests by --max-requests)", max_requests);
    }
    if dry_run {
        println!("DRY RUN: nothing was sent. Queries that would be sent:");
        let wanted: Vec<&str> = todo.iter().take(to_fetch).map(|a| a.address_clean.as_str()).collect();
        for line in address_listing(&wanted, verbose) {
            println!("{}", line);
        }
        return Ok(EXIT_OK);
    }
    if to_fetch == 0 {
        info!("Nothing to fetch — all queries are cached.");
        return Ok(EXIT_OK);
    }

    let api_key = std::env::var(AZURE_KEY_VAR).map_err(|_| anyhow::anyhow!("{AZURE_KEY_VAR} not set (inject it with `op run`)"))?;
    let mut client = azure::AzureClient::new(api_key, mode, concurrency as usize, qps, country);
    if let Some(url) = api_base_url {
        client = client.with_base_url(url);
    }
    let max_req = if max_requests > 0 { Some(max_requests) } else { None };
    let summary = client.run(&addresses, &cache_dir, max_req).await;
    info!(
        "Azure summary: {} OK, {} ZERO_RESULTS (both cached), {} not cached, {} not sent; {} requests sent, {} were 429",
        summary.ok,
        summary.zero,
        summary.failed.len(),
        summary.not_sent,
        client.requests(),
        client.throttled()
    );
    report_failures(&summary);
    exit_code(&summary)
}

fn cmd_extract(
    rows: Vec<types::Row>,
    cache_dir: PathBuf,
    output: PathBuf,
    country: Option<String>,
) -> anyhow::Result<()> {
    let params = RequestParams::new(country.as_deref());
    let records = extract::extract_geocoded(rows, &cache_dir, &output, &params)?;
    report_extract(&records);
    Ok(())
}

fn report_extract(records: &[types::GeocodedAddress]) {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(fatal: Option<&str>, failed: usize) -> geocode::BatchSummary {
        geocode::BatchSummary {
            fatal: fatal.map(String::from),
            failed: (0..failed)
                .map(|i| geocode::Failure {
                    address_raw: format!("a{i}"),
                    status: "UNKNOWN_ERROR".into(),
                    message: String::new(),
                })
                .collect(),
            not_sent: 7,
            ..Default::default()
        }
    }

    #[test]
    fn defaults_are_ten_in_flight_and_forty_per_second() {
        let Commands::Geocode(args) = Cli::try_parse_from(["geocoder", "geocode"]).unwrap().command else {
            panic!("expected geocode");
        };
        assert_eq!((args.concurrency, args.qps), (10, 40));
    }

    #[test]
    fn bounds_flag_is_parsed_and_a_bad_one_is_rejected() {
        let Commands::Geocode(args) =
            Cli::try_parse_from(["geocoder", "geocode", "--bounds", "-41.4,174.6,-41.1,175.2", "--bounds-column", "b"])
                .unwrap()
                .command
        else {
            panic!("expected geocode");
        };
        assert_eq!(args.bounds.unwrap().to_string(), "-41.4,174.6,-41.1,175.2");
        assert_eq!(args.bounds_column.as_deref(), Some("b"));
        let err = Cli::try_parse_from(["geocoder", "geocode", "--bounds", "1,2,3"]).err().unwrap().to_string();
        assert!(err.contains("S,W,N,E"), "{err}");
    }

    #[test]
    fn places_flags_parse_with_a_negative_bias() {
        let Commands::Places(args) =
            Cli::try_parse_from(["geocoder", "places", "--bias", "-41.4,174.6,-41.1,175.2", "--bias-column", "bounds"])
                .unwrap()
                .command
        else {
            panic!("expected places");
        };
        assert_eq!(args.bias.unwrap().to_string(), "-41.4,174.6,-41.1,175.2");
        assert_eq!((args.concurrency, args.qps), (10, 40));
        assert!(Cli::try_parse_from(["geocoder", "extract-places", "--bias", "-41.4,174.6"]).is_err());
    }

    #[test]
    fn places_preflight_says_searches_are_free_and_prices_details() {
        let text = places_preflight(5_000, 4_000, 20_000);
        assert!(text.contains("Searches cached:    1000"), "{text}");
        assert!(text.contains("Searches to fetch:  4000 (Text Search, IDs only: free)"), "{text}");
        assert!(text.contains("20000 known, up to 4000 more"), "{text}");
        // 20,000 at USD 5 per 1,000 is USD 100; with 24,000 it is USD 120.
        assert!(text.contains("USD 100.00 to USD 120.00"), "{text}");
        // Past the 10,000 free calls: 10,000 and 14,000 billed.
        assert!(text.contains("USD 50.00 to USD 70.00 if none"), "{text}");
    }

    #[test]
    fn places_preflight_is_free_inside_the_free_calls() {
        assert!(places_preflight(100, 100, 0).contains("USD 0.00 to USD 0.50"));
        assert!(places_preflight(100, 100, 0).contains("USD 0.00 to USD 0.00 if none"));
    }

    #[test]
    fn exit_code_is_0_for_a_clean_run() {
        assert_eq!(exit_code(&summary(None, 0)).unwrap(), 0);
    }

    #[test]
    fn exit_code_is_2_when_addresses_were_left_uncached() {
        assert_eq!(exit_code(&summary(None, 3)).unwrap(), EXIT_UNCACHED);
        assert_eq!(EXIT_UNCACHED, 2);
    }

    #[test]
    fn a_fatal_stop_is_an_error_even_with_uncached_failures() {
        let err = exit_code(&summary(Some("REQUEST_DENIED: bad key"), 3)).unwrap_err().to_string();
        assert!(err.contains("REQUEST_DENIED: bad key") && err.contains("7 addresses not sent"), "{err}");
    }

    #[test]
    fn preflight_reports_counts_and_cost_at_five_dollars_per_thousand() {
        let text = preflight_summary(50_000, 8_000, 42_000);
        assert!(text.contains("Unique addresses: 50000"), "{text}");
        assert!(text.contains("Already cached:   8000"), "{text}");
        assert!(text.contains("To fetch:         42000"), "{text}");
        assert!(text.contains("USD 210.00"), "{text}");
    }

    #[test]
    fn preflight_cost_is_zero_when_everything_is_cached() {
        assert!(preflight_summary(10, 10, 0).contains("USD 0.00"));
    }

    #[test]
    fn preflight_cost_is_shown_in_cents() {
        assert!(preflight_summary(250, 0, 250).contains("USD 1.25 "));
    }

    #[test]
    fn listing_stops_at_twenty_without_verbose() {
        let addrs: Vec<String> = (1..=25).map(|i| format!("{i} Example St")).collect();
        let refs: Vec<&str> = addrs.iter().map(String::as_str).collect();

        let lines = address_listing(&refs, false);

        assert_eq!(lines.len(), 21);
        assert!(lines[19].ends_with("20 Example St"), "{}", lines[19]);
        assert!(lines[20].contains("and 5 more"), "{}", lines[20]);
    }

    #[test]
    fn listing_shows_everything_with_verbose() {
        let addrs: Vec<String> = (1..=25).map(|i| format!("{i} Example St")).collect();
        let refs: Vec<&str> = addrs.iter().map(String::as_str).collect();

        let lines = address_listing(&refs, true);

        assert_eq!(lines.len(), 25);
        assert!(lines.iter().all(|l| !l.contains("more")));
    }

    #[test]
    fn short_listing_has_no_more_line() {
        assert_eq!(address_listing(&["1 A St", "2 B St"], false).len(), 2);
        assert!(address_listing(&[], false).is_empty());
    }
}

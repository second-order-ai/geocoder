use std::collections::HashSet;
use std::fs;
use std::path::Path;

use arrow::array::{Array, AsArray};
use arrow::compute::cast;
use arrow::datatypes::DataType;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;

use crate::address::{clean_address, dedup_key};
use crate::types::AddressInput;

/// Locate a column by NAME (ignoring case and padding).
///
/// This used to be `record.get(0)` while the CLI help and README both promised
/// an `address_raw` column. Any input with that column somewhere other than
/// first was silently geocoded on the wrong field — wrong answers, and billed
/// for them. Failing loudly with the names listed is the only honest option:
/// there is no way to detect "these strings are not addresses" downstream.
fn find_column<'a>(names: impl IntoIterator<Item = &'a str> + Clone, wanted: &str) -> anyhow::Result<usize> {
    names
        .clone()
        .into_iter()
        .position(|n| n.trim().eq_ignore_ascii_case(wanted))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "input has no '{}' column. Found: [{}]",
                wanted,
                names.into_iter().collect::<Vec<_>>().join(", ")
            )
        })
}

/// Read the values of one column of a CSV or Parquet file, chosen by the file
/// extension (`.parquet`, otherwise CSV). Values come back in file order,
/// duplicates included. Null, empty and whitespace-only values are skipped,
/// as are values that clean to nothing (such as `,.-`).
pub fn read_addresses(path: &Path, column: &str) -> anyhow::Result<Vec<String>> {
    let is_parquet = path
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("parquet"));
    let values = if is_parquet {
        read_parquet_column(path, column)?
    } else {
        read_csv_column(path, column)?
    };
    Ok(values
        .into_iter()
        .filter(|v| !clean_address(v).is_empty())
        .collect())
}

fn read_csv_column(path: &Path, column: &str) -> anyhow::Result<Vec<String>> {
    let mut rdr = csv::Reader::from_path(path)
        .map_err(|e| anyhow::anyhow!("could not read input CSV {}: {}", path.display(), e))?;
    let col = find_column(rdr.headers()?.iter(), column)?;
    let mut values = Vec::new();
    for result in rdr.records() {
        values.push(result?.get(col).unwrap_or("").to_string());
    }
    Ok(values)
}

/// Read one column of a Parquet file. Accepts Utf8, LargeUtf8 (what Polars
/// writes by default) and Utf8View; nulls come back as empty strings.
fn read_parquet_column(path: &Path, column: &str) -> anyhow::Result<Vec<String>> {
    let file = fs::File::open(path)
        .map_err(|e| anyhow::anyhow!("could not read input Parquet {}: {}", path.display(), e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| anyhow::anyhow!("could not read input Parquet {}: {}", path.display(), e))?;
    let schema = builder.schema().clone();
    let col = find_column(schema.fields().iter().map(|f| f.name().as_str()), column)?;
    let data_type = schema.field(col).data_type();
    if !matches!(data_type, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) {
        anyhow::bail!("column '{}' must be a string column, found {}", column, data_type);
    }

    let mask = ProjectionMask::roots(builder.parquet_schema(), [col]);
    let reader = builder.with_projection(mask).build()?;
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch?;
        let strings = cast(batch.column(0), &DataType::LargeUtf8)?;
        for v in strings.as_string::<i64>().iter() {
            values.push(v.unwrap_or("").to_string());
        }
    }
    Ok(values)
}

/// Clean and deduplicate addresses by dedup key, keeping the first raw form
/// seen of each and the order of first appearance.
pub fn dedup_addresses(raws: Vec<String>) -> Vec<AddressInput> {
    let mut seen = HashSet::new();
    let mut addresses = Vec::new();
    for raw in raws {
        let key = dedup_key(&raw);
        if seen.insert(key.clone()) {
            addresses.push(AddressInput {
                address_clean: clean_address(&raw),
                address_raw: raw,
                dedup_key: key,
            });
        }
    }
    addresses
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, LargeStringArray, StringArray};
    use arrow::datatypes::{Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use tempfile::TempDir;

    // ── find_column ───────────────────────────────────────────────────

    #[test]
    fn finds_address_column_first() {
        assert_eq!(find_column(["address_raw", "id"], "address_raw").unwrap(), 0);
    }

    #[test]
    fn finds_address_column_anywhere() {
        // The regression that motivated this: the column exists but is not
        // first, and the old code geocoded column 0 regardless.
        assert_eq!(find_column(["id", "site", "address_raw"], "address_raw").unwrap(), 2);
    }

    #[test]
    fn header_match_ignores_case_and_padding() {
        assert_eq!(find_column(["id", " Address_Raw "], "address_raw").unwrap(), 1);
    }

    #[test]
    fn missing_column_errors_and_lists_what_was_found() {
        let err = find_column(["id", "street"], "address_raw").unwrap_err().to_string();
        assert!(err.contains("no 'address_raw' column"), "{err}");
        assert!(err.contains("id"), "must name what it did find: {err}");
        assert!(err.contains("street"), "{err}");
    }

    // ── CSV ───────────────────────────────────────────────────────────

    fn write_csv(dir: &Path, text: &str) -> std::path::PathBuf {
        let path = dir.join("in.csv");
        fs::write(&path, text).unwrap();
        path
    }

    #[test]
    fn csv_reads_the_named_column_and_skips_empty_values() {
        let tmp = TempDir::new().unwrap();
        let path = write_csv(
            tmp.path(),
            "id,address_raw\n1,17 Example Drive\n2,\n3,   \n4,\",.-\"\n5,17 Example Drive\n",
        );
        let got = read_addresses(&path, "address_raw").unwrap();
        // Duplicates are kept: callers decide what to do with them.
        assert_eq!(got, ["17 Example Drive", "17 Example Drive"]);
    }

    #[test]
    fn csv_reads_a_custom_column() {
        let tmp = TempDir::new().unwrap();
        let path = write_csv(tmp.path(), "address_raw,site_address\nwrong,1 Right St\n");
        assert_eq!(read_addresses(&path, "site_address").unwrap(), ["1 Right St"]);
    }

    #[test]
    fn csv_without_the_column_errors() {
        let tmp = TempDir::new().unwrap();
        let path = write_csv(tmp.path(), "id,street\n1,x\n");
        let err = read_addresses(&path, "address_raw").unwrap_err().to_string();
        assert!(err.contains("no 'address_raw' column") && err.contains("street"), "{err}");
    }

    #[test]
    fn missing_file_names_the_path() {
        let err = read_addresses(Path::new("/nonexistent/in.csv"), "address_raw").unwrap_err().to_string();
        assert!(err.contains("/nonexistent/in.csv"), "{err}");
    }

    // ── Parquet ───────────────────────────────────────────────────────

    fn write_parquet(path: &Path, columns: Vec<(&str, ArrayRef)>) {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, a)| Field::new(*name, a.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(schema.clone(), columns.into_iter().map(|(_, a)| a).collect()).unwrap();
        let mut writer = ArrowWriter::try_new(fs::File::create(path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn ids(n: usize) -> ArrayRef {
        Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>()))
    }

    const VALUES: [Option<&str>; 5] = [Some("17 Example Drive"), None, Some(""), Some("  "), Some("1 Right St")];

    #[test]
    fn parquet_utf8_skips_null_and_empty() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("in.parquet");
        write_parquet(&path, vec![("id", ids(5)), ("address_raw", Arc::new(StringArray::from(VALUES.to_vec())))]);

        assert_eq!(read_addresses(&path, "address_raw").unwrap(), ["17 Example Drive", "1 Right St"]);
    }

    #[test]
    fn parquet_large_utf8_skips_null_and_empty() {
        // Polars writes large_string by default.
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("in.parquet");
        write_parquet(&path, vec![("address_raw", Arc::new(LargeStringArray::from(VALUES.to_vec())))]);

        assert_eq!(read_addresses(&path, "address_raw").unwrap(), ["17 Example Drive", "1 Right St"]);
    }

    #[test]
    fn parquet_reads_a_custom_column_not_in_first_position() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("in.PARQUET"); // extension match ignores case
        write_parquet(
            &path,
            vec![
                ("address_raw", Arc::new(LargeStringArray::from(vec!["wrong"]))),
                ("site_address", Arc::new(LargeStringArray::from(vec!["1 Right St"]))),
            ],
        );
        assert_eq!(read_addresses(&path, "site_address").unwrap(), ["1 Right St"]);
    }

    #[test]
    fn parquet_without_the_column_errors() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("in.parquet");
        write_parquet(&path, vec![("street", Arc::new(StringArray::from(vec!["x"])))]);

        let err = read_addresses(&path, "address_raw").unwrap_err().to_string();
        assert!(err.contains("no 'address_raw' column") && err.contains("street"), "{err}");
    }

    #[test]
    fn parquet_non_string_column_errors() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("in.parquet");
        write_parquet(&path, vec![("address_raw", ids(2))]);

        let err = read_addresses(&path, "address_raw").unwrap_err().to_string();
        assert!(err.contains("must be a string column"), "{err}");
    }

    // ── dedup_addresses ───────────────────────────────────────────────

    #[test]
    fn dedup_keeps_first_raw_form_in_first_seen_order() {
        let raws = ["B Street", "a street,", "A  Street", "b street"].map(String::from).to_vec();
        let got = dedup_addresses(raws);
        let raw: Vec<_> = got.iter().map(|a| a.address_raw.as_str()).collect();
        assert_eq!(raw, ["B Street", "a street,"]);
        assert_eq!(got[1].address_clean, "a street");
        assert_eq!(got[1].dedup_key, "A STREET");
    }
}

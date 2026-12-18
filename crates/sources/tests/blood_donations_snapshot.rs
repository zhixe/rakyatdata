//! Deterministic snapshot preparation and compiled command coverage.

use std::{
    fs,
    path::{Path, PathBuf},
    process::{self, Command},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use arrow_array::{Date32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use rakyatdata_core::fingerprint::hex_digest;
use rakyatdata_sources::{
    blood_donations::{DecodeLimits, decode_blood_donations},
    blood_donations_snapshot::prepare_blood_donations,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

const LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 64 * 1024,
    max_footer_bytes: 16 * 1024,
    max_uncompressed_bytes: 64 * 1024,
    max_row_groups: 8,
    max_rows: 32,
};

fn parquet(rows: &[(i32, &str, i64)]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("date", DataType::Date32, false),
        Field::new("blood_type", DataType::Utf8, false),
        Field::new("donations", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|(day, _, _)| *day),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|(_, blood_type, _)| *blood_type),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|(_, _, donations)| *donations),
            )),
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(bytes)
}

fn sha256(bytes: &[u8]) -> String {
    hex_digest(&Sha256::digest(bytes).into())
}

#[test]
fn normalizes_order_preserves_counts_and_pins_the_logical_identity() {
    let rows = [
        (2, "o", 7),
        (1, "all", 99),
        (-1, "b", 8),
        (1, "ab", 10),
        (1, "a", 11),
    ];
    let raw = parquet(&rows);
    let mut reversed = rows;
    reversed.reverse();
    let reordered = parquet(&reversed);
    assert_ne!(raw, reordered);
    let candidate = prepare_blood_donations(raw.clone(), LIMITS).unwrap();
    let repeat = prepare_blood_donations(raw.clone(), LIMITS).unwrap();
    let other = prepare_blood_donations(reordered, LIMITS).unwrap();
    assert_eq!(candidate.normalized_parquet, repeat.normalized_parquet);
    assert_eq!(candidate.normalized_parquet, other.normalized_parquet);
    let receipt = &candidate.receipt;
    assert_eq!(receipt.version_id, repeat.receipt.version_id);
    assert_eq!(receipt.version_id, other.receipt.version_id);
    assert_ne!(receipt.raw_sha256, other.receipt.raw_sha256);
    assert_eq!(receipt.partition_key, "national");
    assert_eq!(receipt.row_count, rows.len());
    assert_eq!(receipt.raw_sha256, sha256(&raw));
    assert_eq!(
        receipt.normalized_sha256,
        sha256(&candidate.normalized_parquet)
    );
    assert_eq!(
        receipt.normalized_size_bytes,
        candidate.normalized_parquet.len()
    );
    assert_eq!(
        receipt.schema_fingerprint,
        sha256(receipt.canonical_schema_json.as_bytes())
    );
    assert_eq!(
        receipt.version_id,
        sha256(receipt.canonical_identity_preimage_json.as_bytes())
    );

    let decoded = decode_blood_donations(candidate.normalized_parquet, LIMITS).unwrap();
    let decoded: Vec<_> = decoded
        .iter()
        .map(|row| {
            (
                row.date.days_since_epoch(),
                row.blood_type.as_str(),
                row.donations,
            )
        })
        .collect();
    assert_eq!(
        decoded,
        [
            (-1, "b", 8),
            (1, "a", 11),
            (1, "ab", 10),
            (1, "all", 99),
            (2, "o", 7)
        ]
    );

    let mut changed = rows;
    changed[1].2 += 1;
    let modified = prepare_blood_donations(parquet(&changed), LIMITS).unwrap();
    assert_ne!(receipt.version_id, modified.receipt.version_id);
    assert_ne!(receipt.partition_digest, modified.receipt.partition_digest);
    assert_ne!(
        receipt.normalized_sha256,
        modified.receipt.normalized_sha256
    );
}

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new() -> Self {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "rakyatdata-prepare-test-{}-{unique}",
            process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        for name in ["raw.parquet", "invalid.parquet", "out.parquet"] {
            let _ = fs::remove_file(self.0.join(name));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

fn prepare_cli(dir: &Path, input: &str, output: &str) -> process::Output {
    Command::new(env!("CARGO_BIN_EXE_prepare-blood-donations"))
        .current_dir(dir)
        .args([input, output])
        .output()
        .unwrap()
}

#[test]
fn cli_verifies_output_and_leaves_no_partial_or_overwritten_files() {
    let dir = TestDirectory::new();
    let raw = parquet(&[(2, "all", 40), (2, "a", 4)]);
    fs::write(dir.0.join("raw.parquet"), &raw).unwrap();
    fs::write(dir.0.join("invalid.parquet"), b"invalid input").unwrap();

    let failed = prepare_cli(&dir.0, "invalid.parquet", "out.parquet");
    assert!(!failed.status.success());
    assert!(failed.stdout.is_empty());
    assert!(!dir.0.join("out.parquet").exists());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 2);

    let published = prepare_cli(&dir.0, "raw.parquet", "out.parquet");
    assert!(
        published.status.success(),
        "{}",
        String::from_utf8_lossy(&published.stderr)
    );
    let receipt: Value = serde_json::from_slice(&published.stdout).unwrap();
    let normalized = fs::read(dir.0.join("out.parquet")).unwrap();
    assert_eq!(receipt["row_count"], 2);
    assert_eq!(receipt["raw_sha256"], sha256(&raw));
    assert_eq!(receipt["normalized_sha256"], sha256(&normalized));
    assert_eq!(receipt["normalized_size_bytes"], normalized.len());
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 3);

    let failed = prepare_cli(&dir.0, "raw.parquet", "out.parquet");
    assert!(!failed.status.success());
    assert!(failed.stdout.is_empty());
    assert_eq!(fs::read(dir.0.join("out.parquet")).unwrap(), normalized);
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 3);
}

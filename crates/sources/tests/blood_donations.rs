//! Real synthetic Parquet fixtures for the local preflight.

use std::{process::Command, sync::Arc};

use arrow_array::{ArrayRef, Date32Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use bytes::Bytes;
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use rakyatdata_sources::blood_donations::{
    BloodType, DecodeError, DecodeLimits, decode_blood_donations,
};

const LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 64 * 1024,
    max_footer_bytes: 16 * 1024,
    max_uncompressed_bytes: 64 * 1024,
    max_row_groups: 8,
    max_rows: 32,
};

fn batch(
    days: Vec<Option<i32>>,
    groups: Vec<Option<&str>>,
    counts: Vec<Option<i64>>,
) -> RecordBatch {
    let columns: [ArrayRef; 3] = [
        Arc::new(Date32Array::from(days)),
        Arc::new(StringArray::from(groups)),
        Arc::new(Int64Array::from(counts)),
    ];
    let fields = ["date", "blood_type", "donations"]
        .into_iter()
        .zip(&columns)
        .map(|(name, column)| Field::new(name, column.data_type().clone(), true))
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns.to_vec()).unwrap()
}

fn parquet(batch: &RecordBatch) -> Bytes {
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    for index in 0..batch.num_rows() {
        writer.write(&batch.slice(index, 1)).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    Bytes::from(bytes)
}

fn candidate() -> RecordBatch {
    batch(
        vec![Some(2), Some(2), Some(-1)],
        vec![Some("all"), Some("a"), Some("ab")],
        vec![Some(i64::MAX), Some(0), Some(3)],
    )
}

#[test]
fn preserves_source_order_and_counts_without_inferring_coverage() {
    let rows = decode_blood_donations(parquet(&candidate()), LIMITS).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].date.to_string(), "1970-01-03");
    assert_eq!(rows[0].blood_type, BloodType::All);
    assert_eq!(rows[0].donations, i64::MAX);
    assert_eq!(rows[1].date, rows[0].date);
    assert_eq!(rows[1].blood_type, BloodType::A);
    assert_eq!(rows[1].donations, 0);
    assert_eq!(rows[2].date.days_since_epoch(), -1);
    assert_eq!(rows[2].date.to_string(), "1969-12-31");
    assert_eq!(rows[2].blood_type, BloodType::Ab);
    assert_eq!(rows[2].donations, 3);
}

#[test]
fn rejects_wrong_types_and_column_order() {
    let original = candidate();
    let schema = original.schema();
    let fields = [
        schema.field(0).clone(),
        schema.field(1).clone(),
        Field::new("donations", arrow_schema::DataType::Int32, true),
    ];
    let columns = vec![
        Arc::clone(original.column(0)),
        Arc::clone(original.column(1)),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
    ];
    let wrong_type = RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())), columns).unwrap();
    let wrong_order = original.project(&[1, 0, 2]).unwrap();
    for drift in [wrong_type, wrong_order] {
        assert_eq!(
            decode_blood_donations(parquet(&drift), LIMITS),
            Err(DecodeError::Schema)
        );
    }
}

#[test]
fn rejects_any_null_field_and_out_of_domain_values() {
    for (day, group, count, error) in [
        (None, Some("a"), Some(1), DecodeError::NullField),
        (Some(0), None, Some(1), DecodeError::NullField),
        (Some(0), Some("a"), None, DecodeError::NullField),
        (Some(i32::MAX), Some("a"), Some(1), DecodeError::InvalidDate),
        (Some(0), Some("A"), Some(1), DecodeError::InvalidBloodType),
        (Some(0), Some("a"), Some(-1), DecodeError::NegativeDonations),
    ] {
        let rows = batch(vec![day], vec![group], vec![count]);
        assert_eq!(decode_blood_donations(parquet(&rows), LIMITS), Err(error));
    }
}

#[test]
fn rejects_duplicate_keys_across_row_groups() {
    let duplicate = batch(
        vec![Some(1), Some(1)],
        vec![Some("o"), Some("o")],
        vec![Some(1), Some(2)],
    );
    assert_eq!(
        decode_blood_donations(parquet(&duplicate), LIMITS),
        Err(DecodeError::DuplicateKey)
    );
}

#[test]
fn rejects_invalid_empty_and_over_budget_files() {
    let bytes = parquet(&candidate());
    assert_eq!(
        decode_blood_donations(bytes.slice(..bytes.len() - 1), LIMITS),
        Err(DecodeError::Parquet)
    );
    assert_eq!(
        decode_blood_donations(parquet(&candidate().slice(0, 0)), LIMITS),
        Err(DecodeError::Empty)
    );
    for limits in [
        DecodeLimits {
            max_file_bytes: bytes.len() - 1,
            ..LIMITS
        },
        DecodeLimits {
            max_footer_bytes: 1,
            ..LIMITS
        },
        DecodeLimits {
            max_uncompressed_bytes: 1,
            ..LIMITS
        },
        DecodeLimits {
            max_row_groups: 2,
            ..LIMITS
        },
        DecodeLimits {
            max_rows: 2,
            ..LIMITS
        },
    ] {
        assert_eq!(
            decode_blood_donations(bytes.clone(), limits),
            Err(DecodeError::Budget)
        );
    }
}

#[test]
fn cli_rejects_non_file_without_exposing_the_path_or_a_summary() {
    let output = Command::new(env!("CARGO_BIN_EXE_validate-blood-donations"))
        .arg(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap().trim_end(),
        "blood donations preflight: input must be a regular file"
    );
}

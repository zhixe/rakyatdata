//! Real synthetic Parquet round trips and rejection fixtures.

use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use rakyatdata_core::{
    catalogue_discovery::{CatalogueSourceRow, CatalogueValidationError, profile_catalogue},
    fingerprint::{PartitionLimits, hex_digest},
};
use rakyatdata_sources::catalogue::{DecodeError, DecodeLimits, decode_catalogue};

const LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 1024 * 1024,
    max_uncompressed_bytes: 1024 * 1024,
    max_row_groups: 16,
    partition: PartitionLimits {
        max_rows: 16,
        max_row_bytes: 1024,
        max_encoded_bytes: 16 * 1024,
    },
};

const NAMES: [&str; 14] = [
    "id",
    "date_created",
    "title_en",
    "category_en",
    "subcategory_en",
    "title_bm",
    "category_bm",
    "subcategory_bm",
    "source",
    "frequency",
    "geography",
    "demography",
    "dataset_begin",
    "dataset_end",
];

const A: [&str; 13] = [
    "fixture_a",
    "Synthetic A",
    "Economy",
    "Prices",
    "Sintetik A",
    "Ekonomi",
    "Harga",
    "Fixture publisher",
    "daily",
    "",
    "",
    "2020",
    "2026",
];
const B: [&str; 13] = [
    "fixture_b",
    "Synthetic B",
    "Health",
    "Blood",
    "Sintetik B",
    "Kesihatan",
    "Darah",
    "Fixture publisher",
    "",
    "Malaysia",
    "",
    "0200",
    "2026",
];

fn batch(dates: Vec<Option<i32>>, text: &[[&str; 13]]) -> RecordBatch {
    let mut columns: Vec<ArrayRef> = Vec::new();
    let mut fields = Vec::new();
    for (index, name) in NAMES.iter().enumerate() {
        if index == 1 {
            columns.push(Arc::new(Date32Array::from(dates.clone())));
            fields.push(Field::new(*name, DataType::Date32, true));
        } else {
            let text_index = if index == 0 { 0 } else { index - 1 };
            let values: Vec<_> = text.iter().map(|row| row[text_index]).collect();
            columns.push(Arc::new(StringArray::from(values)));
            fields.push(Field::new(*name, DataType::Utf8, true));
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

fn parquet(batch: &RecordBatch, compression: Compression) -> Bytes {
    let mut bytes = Vec::new();
    let properties = WriterProperties::builder()
        .set_compression(compression)
        .build();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).unwrap();
    // Distinct row groups exercise the cross-batch complete-candidate checks.
    for index in 0..batch.num_rows() {
        writer.write(&batch.slice(index, 1)).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    Bytes::from(bytes)
}

fn core_row<'a>(text: &'a [&'a str; 13], date: &'a str) -> CatalogueSourceRow<'a> {
    CatalogueSourceRow {
        id: Some(text[0]),
        date_created: Some(date),
        title_en: Some(text[1]),
        category_en: Some(text[2]),
        subcategory_en: Some(text[3]),
        title_bm: Some(text[4]),
        category_bm: Some(text[5]),
        subcategory_bm: Some(text[6]),
        source: Some(text[7]),
        frequency: Some(text[8]),
        geography: Some(text[9]),
        demography: Some(text[10]),
        dataset_begin: Some(text[11]),
        dataset_end: Some(text[12]),
    }
}

#[test]
fn physical_roundtrip_matches_approved_golden_digest() {
    let first = batch(vec![Some(20_454), Some(19_782)], &[A, B]);
    let reversed = batch(vec![Some(19_782), Some(20_454)], &[B, A]);
    let profile = decode_catalogue(parquet(&first, Compression::SNAPPY), LIMITS).unwrap();
    assert_eq!(profile.row_count, 2);
    assert_eq!(
        hex_digest(&profile.logical_digest),
        "23516c11183179edc6c3318b58ef3cdf24fb02b0283a88ee40e0a17c02244d70"
    );
    assert_eq!(
        decode_catalogue(parquet(&reversed, Compression::UNCOMPRESSED), LIMITS).unwrap(),
        profile
    );
}

#[test]
fn date32_boundaries_match_canonical_text() {
    for (days, date) in [
        (-719_162, "0001-01-01"),
        (-1, "1969-12-31"),
        (0, "1970-01-01"),
        (19_782, "2024-02-29"),
        (2_932_896, "9999-12-31"),
    ] {
        let bytes = parquet(&batch(vec![Some(days)], &[A]), Compression::SNAPPY);
        let expected = profile_catalogue(&[core_row(&A, date)], LIMITS.partition).unwrap();
        assert_eq!(decode_catalogue(bytes, LIMITS).unwrap(), expected);
    }
    for days in [i32::MIN, -719_163, 2_932_897, i32::MAX] {
        let bytes = parquet(&batch(vec![Some(days)], &[A]), Compression::SNAPPY);
        assert_eq!(
            decode_catalogue(bytes, LIMITS),
            Err(DecodeError::Validation(
                CatalogueValidationError::InvalidDate
            ))
        );
    }
}

#[test]
fn duplicate_ids_across_row_groups_and_nulls_fail() {
    let duplicate = parquet(&batch(vec![Some(0), Some(1)], &[A, A]), Compression::SNAPPY);
    assert_eq!(
        decode_catalogue(duplicate, LIMITS),
        Err(DecodeError::Validation(
            CatalogueValidationError::DuplicateIdentifier
        ))
    );
    let missing = parquet(&batch(vec![None], &[A]), Compression::SNAPPY);
    assert_eq!(
        decode_catalogue(missing, LIMITS),
        Err(DecodeError::Validation(CatalogueValidationError::NullField))
    );
    let base = batch(vec![Some(0)], &[A]);
    let mut columns = base.columns().to_vec();
    columns[0] = Arc::new(StringArray::from(vec![None::<&str>]));
    let null_text = RecordBatch::try_new(base.schema(), columns).unwrap();
    assert_eq!(
        decode_catalogue(parquet(&null_text, Compression::SNAPPY), LIMITS),
        Err(DecodeError::Validation(CatalogueValidationError::NullField))
    );
}

#[test]
fn incorrect_physical_type_and_missing_column_fail() {
    let base = batch(vec![Some(0)], &[A]);
    let mut fields: Vec<_> = base.schema().fields().iter().cloned().collect();
    fields[1] = Arc::new(Field::new("date_created", DataType::Int32, true));
    let mut columns = base.columns().to_vec();
    columns[1] = Arc::new(Int32Array::from(vec![0]));
    let wrong = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    assert_eq!(
        decode_catalogue(parquet(&wrong, Compression::SNAPPY), LIMITS),
        Err(DecodeError::Schema)
    );
    let missing = base.project(&[0, 1]).unwrap();
    assert_eq!(
        decode_catalogue(parquet(&missing, Compression::SNAPPY), LIMITS),
        Err(DecodeError::Schema)
    );
}

#[test]
fn malformed_empty_and_over_budget_inputs_fail_closed() {
    assert_eq!(
        decode_catalogue(Bytes::from_static(b"not parquet"), LIMITS),
        Err(DecodeError::Parquet)
    );
    let bytes = parquet(&batch(vec![Some(0)], &[A]), Compression::SNAPPY);
    assert!(decode_catalogue(bytes.slice(..bytes.len() - 1), LIMITS).is_err());
    for limits in [
        DecodeLimits {
            max_file_bytes: 0,
            ..LIMITS
        },
        DecodeLimits {
            max_uncompressed_bytes: 0,
            ..LIMITS
        },
        DecodeLimits {
            max_row_groups: 0,
            ..LIMITS
        },
        DecodeLimits {
            partition: PartitionLimits {
                max_rows: 0,
                ..LIMITS.partition
            },
            ..LIMITS
        },
        DecodeLimits {
            partition: PartitionLimits {
                max_encoded_bytes: 1,
                ..LIMITS.partition
            },
            ..LIMITS
        },
    ] {
        assert_eq!(
            decode_catalogue(bytes.clone(), limits),
            Err(DecodeError::Budget)
        );
    }
    let empty = parquet(&batch(vec![], &[]), Compression::UNCOMPRESSED);
    assert_eq!(
        decode_catalogue(empty, LIMITS),
        Err(DecodeError::Validation(CatalogueValidationError::Empty))
    );
}

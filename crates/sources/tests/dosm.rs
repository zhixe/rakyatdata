//! Native Parquet round-trip and validation for GDP and population.

use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Float64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use bytes::Bytes;
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use rakyatdata_sources::{
    blood_donations::{DecodeError, DecodeLimits},
    dosm::{DosmDecodeError, decode_gdp, decode_population, prepare_gdp, prepare_population},
};

const LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 64 * 1024,
    max_footer_bytes: 16 * 1024,
    max_uncompressed_bytes: 64 * 1024,
    max_row_groups: 8,
    max_rows: 32,
};

fn parquet(names: &[&str], columns: Vec<ArrayRef>) -> Bytes {
    let schema = Arc::new(Schema::new(
        names
            .iter()
            .zip(&columns)
            .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let properties = WriterProperties::builder()
        .set_compression(Compression::BROTLI(Default::default()))
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(properties)).unwrap();
    for row in 0..batch.num_rows() {
        writer.write(&batch.slice(row, 1)).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    Bytes::from(bytes)
}

fn gdp(rows: &[(Option<&str>, i32, f64)]) -> Bytes {
    parquet(
        &["series", "date", "value"],
        vec![
            Arc::new(rows.iter().map(|row| row.0).collect::<StringArray>()),
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
}

fn population(rows: &[(i32, &str, &str, &str, f64)]) -> Bytes {
    parquet(
        &["date", "sex", "age", "ethnicity", "population"],
        vec![
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.3))),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.4))),
        ],
    )
}

#[test]
fn normalizes_gdp_order_and_preserves_signed_growth_and_float_bits() {
    let rows = [
        (Some("growth_yoy"), 90, -18.4),
        (Some("abs"), 0, 123.4567),
        (Some("growth_qoq"), 90, -0.0),
    ];
    let first = prepare_gdp(gdp(&rows), LIMITS).unwrap();
    let second = prepare_gdp(gdp(&[rows[1], rows[2], rows[0]]), LIMITS).unwrap();
    assert_eq!(first.receipt.version_id, second.receipt.version_id);
    assert_ne!(first.receipt.raw_sha256, second.receipt.raw_sha256);
    assert_eq!(first.normalized_parquet, second.normalized_parquet);
    let decoded = decode_gdp(first.normalized_parquet, LIMITS).unwrap();
    assert_eq!(
        decoded.iter().map(|row| row.series).collect::<Vec<_>>(),
        ["abs", "growth_qoq", "growth_yoy"]
    );
    assert_eq!(decoded[1].value.to_bits(), (-0.0_f64).to_bits());
    assert_eq!(decoded[2].value, -18.4);
    let mut changed = rows;
    changed[0].2 = f64::from_bits(rows[0].2.to_bits() + 1);
    assert_ne!(
        first.receipt.version_id,
        prepare_gdp(gdp(&changed), LIMITS)
            .unwrap()
            .receipt
            .version_id
    );
}

#[test]
fn preserves_population_historical_categories_and_rejects_invalid_inputs() {
    let rows = [
        (0, "both", "80+", "other", 2.1),
        (0, "both", "70+", "bumi", 3.7),
    ];
    let first = prepare_population(population(&rows), LIMITS).unwrap();
    let second = prepare_population(population(&[rows[1], rows[0]]), LIMITS).unwrap();
    assert_eq!(first.receipt.version_id, second.receipt.version_id);
    assert_eq!(first.normalized_parquet, second.normalized_parquet);
    let restored = decode_population(first.normalized_parquet, LIMITS).unwrap();
    assert_eq!(
        (
            restored[0].age,
            restored[0].ethnicity,
            restored[0].population
        ),
        ("70+", "bumi", 3.7)
    );
    assert_eq!((restored[1].age, restored[1].ethnicity), ("80+", "other"));
    assert_eq!(
        decode_population(population(&[rows[0], rows[0]]), LIMITS),
        Err(DosmDecodeError::Duplicate)
    );
    assert_eq!(
        decode_population(
            population(&[(0, "both", "overall", "overall", -1.0)]),
            LIMITS
        ),
        Err(DosmDecodeError::Number)
    );
    assert_eq!(
        decode_population(
            population(&[(90, "both", "overall", "overall", 1.0)]),
            LIMITS
        ),
        Err(DosmDecodeError::Date)
    );
    assert_eq!(
        decode_population(population(&[(0, "both", "91+", "overall", 1.0)]), LIMITS),
        Err(DosmDecodeError::Category)
    );
    assert_eq!(
        decode_population(
            population(&rows),
            DecodeLimits {
                max_rows: 1,
                ..LIMITS
            }
        ),
        Err(DosmDecodeError::Physical(DecodeError::Budget))
    );
}

#[test]
fn rejects_gdp_nulls_date_errors_schema_drift_and_nonfinite_numbers() {
    for (row, error) in [
        (
            (None, 0, 1.0),
            DosmDecodeError::Physical(DecodeError::NullField),
        ),
        ((Some("abs"), 31, 1.0), DosmDecodeError::Date),
        ((Some("abs"), 0, -1.0), DosmDecodeError::Number),
        ((Some("growth_qoq"), 0, f64::NAN), DosmDecodeError::Number),
    ] {
        assert_eq!(decode_gdp(gdp(&[row]), LIMITS), Err(error));
    }
    assert_eq!(
        decode_gdp(
            population(&[(0, "both", "overall", "overall", 1.0)]),
            LIMITS
        ),
        Err(DosmDecodeError::Physical(DecodeError::Schema))
    );
}

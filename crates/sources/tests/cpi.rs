//! CPI source schema, numeric identity and rejection tests.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use arrow_schema::{Field, Schema};
use bytes::Bytes;
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use rakyatdata_sources::{
    blood_donations::{DecodeError, DecodeLimits},
    cpi::{CpiDecodeError, decode_cpi, prepare_cpi},
};

const DAY_NANOS: i64 = 86_400_000_000_000;
const LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 64 * 1024,
    max_footer_bytes: 16 * 1024,
    max_uncompressed_bytes: 64 * 1024,
    max_row_groups: 8,
    max_rows: 32,
};

fn parquet(dates: ArrayRef, divisions: Vec<Option<&str>>, indices: Vec<Option<f64>>) -> Bytes {
    let columns: Vec<ArrayRef> = vec![
        dates,
        Arc::new(StringArray::from(divisions)),
        Arc::new(Float64Array::from(indices)),
    ];
    let fields: Vec<_> = ["date", "division", "index"]
        .into_iter()
        .zip(&columns)
        .map(|(name, column)| Field::new(name, column.data_type().clone(), true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let mut bytes = Vec::new();
    let properties = WriterProperties::builder()
        .set_compression(Compression::BROTLI(Default::default()))
        .build();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(properties)).unwrap();
    for row in 0..batch.num_rows() {
        writer.write(&batch.slice(row, 1)).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    Bytes::from(bytes)
}

#[test]
fn preserves_nulls_and_exact_index_bits_across_reordered_physical_inputs() {
    let original_value = 100.1_f64;
    let raw = parquet(
        Arc::new(TimestampNanosecondArray::from(vec![
            Some(31 * DAY_NANOS),
            Some(0),
            Some(0),
        ])),
        vec![Some("overall"), Some("13"), Some("01")],
        vec![Some(original_value), None, Some(17.3)],
    );
    let reordered = parquet(
        Arc::new(Date32Array::from(vec![Some(0), Some(0), Some(31)])),
        vec![Some("01"), Some("13"), Some("overall")],
        vec![Some(17.3), None, Some(original_value)],
    );
    let first = prepare_cpi(raw, LIMITS).unwrap();
    let second = prepare_cpi(reordered, LIMITS).unwrap();
    assert_ne!(first.receipt.raw_sha256, second.receipt.raw_sha256);
    assert_eq!(first.receipt.version_id, second.receipt.version_id);
    assert_eq!(first.normalized_parquet, second.normalized_parquet);
    let restored = decode_cpi(first.normalized_parquet, LIMITS).unwrap();
    assert_eq!(restored.len(), 3);
    assert_eq!(restored[0].division.as_str(), "01");
    assert_eq!(restored[1].division.as_str(), "13");
    assert_eq!(restored[1].index, None);
    assert_eq!(restored[2].date.to_string(), "1970-02-01");
    assert_eq!(
        restored[2].index.unwrap().to_bits(),
        original_value.to_bits()
    );
    let changed = parquet(
        Arc::new(Date32Array::from(vec![Some(0), Some(0), Some(31)])),
        vec![Some("01"), Some("13"), Some("overall")],
        vec![
            Some(17.3),
            None,
            Some(f64::from_bits(original_value.to_bits() + 1)),
        ],
    );
    assert_ne!(
        first.receipt.version_id,
        prepare_cpi(changed, LIMITS).unwrap().receipt.version_id
    );
}

#[test]
fn rejects_invalid_dates_divisions_indices_and_duplicate_keys() {
    let plain_integer_date = parquet(
        Arc::new(Int64Array::from(vec![0])),
        vec![Some("01")],
        vec![Some(10.0)],
    );
    assert_eq!(
        decode_cpi(plain_integer_date, LIMITS),
        Err(CpiDecodeError::Physical(DecodeError::Schema))
    );
    for (stamp, division, index, expected) in [
        (
            None,
            Some("01"),
            Some(10.0),
            CpiDecodeError::Physical(DecodeError::NullField),
        ),
        (
            Some(0),
            None,
            Some(10.0),
            CpiDecodeError::Physical(DecodeError::NullField),
        ),
        (Some(0), Some("00"), Some(10.0), CpiDecodeError::Division),
        (Some(0), Some("14"), Some(10.0), CpiDecodeError::Division),
        (Some(1), Some("01"), Some(10.0), CpiDecodeError::Date),
        (
            Some(DAY_NANOS),
            Some("01"),
            Some(10.0),
            CpiDecodeError::Date,
        ),
        (
            Some(0),
            Some("01"),
            Some(f64::INFINITY),
            CpiDecodeError::Index,
        ),
        (Some(0), Some("01"), Some(f64::NAN), CpiDecodeError::Index),
        (Some(0), Some("01"), Some(-0.0), CpiDecodeError::Index),
    ] {
        let raw = parquet(
            Arc::new(TimestampNanosecondArray::from(vec![stamp])),
            vec![division],
            vec![index],
        );
        assert_eq!(decode_cpi(raw, LIMITS), Err(expected));
    }
    let duplicate = parquet(
        Arc::new(Date32Array::from(vec![0, 0])),
        vec![Some("01"), Some("01")],
        vec![None, Some(10.0)],
    );
    assert_eq!(
        decode_cpi(duplicate.clone(), LIMITS),
        Err(CpiDecodeError::Duplicate)
    );
    let tiny = DecodeLimits {
        max_row_groups: 1,
        ..LIMITS
    };
    assert_eq!(
        decode_cpi(duplicate, tiny),
        Err(CpiDecodeError::Physical(DecodeError::Budget))
    );
}

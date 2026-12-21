//! Bounded local OpenDOSM national headline CPI decoding and preparation.

use std::{collections::HashSet, fmt, sync::Arc};

use arrow_array::{
    Array, Date32Array, Float64Array, RecordBatch, StringArray, StringViewArray,
    TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use rakyatdata_core::fingerprint::{FingerprintError, PartitionLimits, partition_digest};

use crate::{
    blood_donations::{
        DecodeError, DecodeLimits, DonationDate, bounded_builder, bounded_row_count,
    },
    blood_donations_snapshot::{
        PreparedSnapshot, SnapshotDefinition, prepare_receipt, write_normalized,
    },
};

const DIVISIONS: [&str; 14] = [
    "01", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11", "12", "13", "overall",
];
const FIELD_NAMES: [&str; 3] = ["date", "division", "index"];
const NANOS_PER_DAY: i64 = 86_400_000_000_000;
const DEFINITION: SnapshotDefinition = SnapshotDefinition {
    dataset_id: "cpi_headline",
    source_id: "dosm_cpi_headline",
    source_url: "https://storage.dosm.gov.my/cpi/cpi_2d.parquet",
    attribution: "Department of Statistics Malaysia",
    attribution_url: "https://open.dosm.gov.my/data-catalogue/cpi_headline",
    transform_revision: "cpi_headline_v1",
    schema_json: concat!(
        r#"{"fields":[{"logical_type":"date","name":"date","nullable":false},"#,
        r#"{"logical_type":"string","name":"division","nullable":false},"#,
        r#"{"logical_type":"float64","name":"index","nullable":true}]}"#,
    ),
};

/// A CPI category in ascending order of its exact source code.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CpiDivision(usize);

impl CpiDivision {
    fn parse(value: &str) -> Option<Self> {
        DIVISIONS.binary_search(&value).ok().map(Self)
    }

    /// Return the exact normalized source label.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        DIVISIONS[self.0]
    }
}

/// One published monthly national CPI index observation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CpiRow {
    /// First calendar day of the reference month.
    pub date: DonationDate,
    /// Overall or a two-digit division code.
    pub division: CpiDivision,
    /// Positive finite index as supplied in binary64, or a published missing value.
    pub index: Option<f64>,
}

/// A sanitized failure of the complete CPI candidate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CpiDecodeError {
    /// Parquet structure, resource budget, schema or null-field error.
    Physical(DecodeError),
    /// Invalid Gregorian month-start date.
    Date,
    /// Unknown overall or division code.
    Division,
    /// A nonpositive or nonfinite index.
    Index,
    /// Multiple rows use the same month and division.
    Duplicate,
}

impl fmt::Display for CpiDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Physical(DecodeError::Budget) => "CPI decoding budget exceeded",
            Self::Physical(DecodeError::Schema) => "unexpected CPI schema",
            Self::Physical(DecodeError::NullField) => "CPI row contains a null field",
            Self::Physical(_) => "CPI Parquet decoding or row-count validation failed",
            Self::Date => "invalid CPI month-start date",
            Self::Division => "unsupported CPI division",
            Self::Index => "CPI index must be positive and finite",
            Self::Duplicate => "duplicate CPI date and division",
        })
    }
}

impl std::error::Error for CpiDecodeError {}

impl From<DecodeError> for CpiDecodeError {
    fn from(error: DecodeError) -> Self {
        Self::Physical(error)
    }
}

/// Decode the bounded national headline CPI Parquet in source row order.
///
/// # Errors
/// Rejects invalid or out-of-budget Parquet, schema drift, invalid values and duplicate keys.
pub fn decode_cpi(bytes: Bytes, limits: DecodeLimits) -> Result<Vec<CpiRow>, CpiDecodeError> {
    let builder = bounded_builder(bytes, limits)?;
    let fields = builder.schema().fields();
    if !fields
        .iter()
        .map(|field| field.name().as_str())
        .eq(FIELD_NAMES)
        || !matches!(
            fields[0].data_type(),
            DataType::Date32 | DataType::Timestamp(TimeUnit::Nanosecond, None)
        )
        || !matches!(fields[1].data_type(), DataType::Utf8 | DataType::Utf8View)
        || fields[2].data_type() != &DataType::Float64
    {
        return Err(DecodeError::Schema.into());
    }
    let expected = bounded_row_count(&builder, limits)?;
    let reader = builder
        .with_batch_size(1024)
        .build()
        .map_err(|_| DecodeError::Parquet)?;
    let mut rows = Vec::new();
    let mut seen = HashSet::new();
    for batch in reader {
        let batch = batch.map_err(|_| DecodeError::Parquet)?;
        if batch.num_rows() > expected - rows.len() {
            return Err(DecodeError::RowCount.into());
        }
        let dates = batch.column(0);
        let epoch_days = dates.as_any().downcast_ref::<Date32Array>();
        let stamps = dates.as_any().downcast_ref::<TimestampNanosecondArray>();
        let divisions = batch.column(1);
        let utf8 = divisions.as_any().downcast_ref::<StringArray>();
        let utf8_view = divisions.as_any().downcast_ref::<StringViewArray>();
        let indexes = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or(DecodeError::Schema)?;
        for row in 0..batch.num_rows() {
            if dates.is_null(row) || divisions.is_null(row) {
                return Err(DecodeError::NullField.into());
            }
            let day = match (epoch_days, stamps) {
                (Some(column), _) => column.value(row),
                (_, Some(column)) => {
                    let stamp = column.value(row);
                    if stamp % NANOS_PER_DAY != 0 {
                        return Err(CpiDecodeError::Date);
                    }
                    i32::try_from(stamp / NANOS_PER_DAY).map_err(|_| CpiDecodeError::Date)?
                }
                _ => return Err(DecodeError::Schema.into()),
            };
            let date = DonationDate::from_days(day).ok_or(CpiDecodeError::Date)?;
            if !date.to_string().ends_with("-01") {
                return Err(CpiDecodeError::Date);
            }
            let label = match (utf8, utf8_view) {
                (Some(text), _) => text.value(row),
                (_, Some(text)) => text.value(row),
                _ => return Err(DecodeError::Schema.into()),
            };
            let division = CpiDivision::parse(label).ok_or(CpiDecodeError::Division)?;
            let index = (!indexes.is_null(row)).then(|| indexes.value(row));
            if index.is_some_and(|value| !value.is_finite() || value <= 0.0) {
                return Err(CpiDecodeError::Index);
            }
            if !seen.insert((date, division)) {
                return Err(CpiDecodeError::Duplicate);
            }
            rows.push(CpiRow {
                date,
                division,
                index,
            });
        }
    }
    if rows.len() != expected {
        return Err(DecodeError::RowCount.into());
    }
    Ok(rows)
}

/// Offline CPI snapshot preparation failed before a candidate was complete.
#[derive(Debug)]
pub enum CpiPrepareError {
    /// Input decoding failed.
    Input(CpiDecodeError),
    /// The canonical representation could not be fingerprinted.
    Fingerprint(FingerprintError),
    /// Normalized Parquet encoding failed.
    Parquet,
}

impl fmt::Display for CpiPrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(error) => error.fmt(f),
            Self::Fingerprint(error) => error.fmt(f),
            Self::Parquet => f.write_str("CPI Parquet encoding failed"),
        }
    }
}

impl std::error::Error for CpiPrepareError {}

/// Prepare the sorted CPI Parquet and an immutable national snapshot receipt.
///
/// Binary64 index values are preserved in Parquet and identified by their exact
/// 16-digit lowercase IEEE 754 bit strings in the canonical row encoding.
///
/// # Errors
/// Returns a sanitized error for invalid input, fingerprinting or output encoding.
pub fn prepare_cpi(
    input: Bytes,
    limits: DecodeLimits,
) -> Result<PreparedSnapshot, CpiPrepareError> {
    let mut rows = decode_cpi(input.clone(), limits).map_err(CpiPrepareError::Input)?;
    rows.sort_unstable_by_key(|row| (row.date, row.division));
    let text: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row.date.to_string(),
                row.index.map(|index| format!("{:016x}", index.to_bits())),
            )
        })
        .collect();
    let canonical: Vec<_> = rows
        .iter()
        .zip(&text)
        .map(|(row, (date, index))| {
            [
                Some(date.as_str()),
                Some(row.division.as_str()),
                index.as_deref(),
            ]
        })
        .collect();
    let records: Vec<_> = canonical.iter().map(|row| row.as_slice()).collect();
    let digest = partition_digest(
        &records,
        PartitionLimits {
            max_rows: limits.max_rows,
            max_row_bytes: 64,
            max_encoded_bytes: limits.max_rows.saturating_mul(64),
        },
    )
    .map_err(CpiPrepareError::Fingerprint)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("date", DataType::Date32, false),
        Field::new("division", DataType::Utf8, false),
        Field::new("index", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|row| row.date.days_since_epoch()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.division.as_str()),
            )),
            Arc::new(rows.iter().map(|row| row.index).collect::<Float64Array>()),
        ],
    )
    .map_err(|_| CpiPrepareError::Parquet)?;
    let normalized = write_normalized(&batch, "rakyatdata CPI normalization v1")
        .map_err(|_| CpiPrepareError::Parquet)?;
    prepare_receipt(&input, normalized, rows.len(), digest, DEFINITION)
        .map_err(CpiPrepareError::Fingerprint)
}

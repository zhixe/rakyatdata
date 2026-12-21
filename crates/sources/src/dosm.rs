//! Bounded national GDP and population Parquet preparation for OpenDOSM.

use std::{collections::HashSet, fmt, hash::Hash, sync::Arc};

use arrow_array::{
    Array, ArrayRef, Date32Array, Float64Array, RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema};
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

const SERIES: &[&str] = &["abs", "growth_qoq", "growth_yoy"];
const SEXES: &[&str] = &["both", "female", "male"];
const AGES: &[&str] = &[
    "0-4", "10-14", "15-19", "20-24", "25-29", "30-34", "35-39", "40-44", "45-49", "5-9", "50-54",
    "55-59", "60-64", "65-69", "70+", "70-74", "75-79", "80+", "80-84", "85+", "overall",
];
const ETHNICITIES: &[&str] = &[
    "bumi",
    "bumi_malay",
    "bumi_other",
    "chinese",
    "indian",
    "other",
    "other_citizen",
    "other_noncitizen",
    "overall",
];
const QUARTER_STARTS: &[&str] = &["01-01", "04-01", "07-01", "10-01"];

const GDP: SnapshotDefinition = SnapshotDefinition {
    dataset_id: "gdp_qtr_nominal",
    source_id: "dosm_gdp_qtr_nominal",
    source_url: "https://storage.dosm.gov.my/gdp/gdp_qtr_nominal.parquet",
    attribution: "Department of Statistics Malaysia",
    attribution_url: "https://open.dosm.gov.my/data-catalogue/gdp_qtr_nominal",
    transform_revision: "gdp_qtr_nominal_v1",
    schema_json: concat!(
        r#"{"fields":[{"logical_type":"string","name":"series","nullable":false},"#,
        r#"{"logical_type":"date","name":"date","nullable":false},"#,
        r#"{"logical_type":"float64","name":"value","nullable":false}]}"#,
    ),
};
const POPULATION: SnapshotDefinition = SnapshotDefinition {
    dataset_id: "population_malaysia",
    source_id: "dosm_population_malaysia",
    source_url: "https://storage.dosm.gov.my/population/population_malaysia.parquet",
    attribution: "Department of Statistics Malaysia",
    attribution_url: "https://open.dosm.gov.my/data-catalogue/population_malaysia",
    transform_revision: "population_malaysia_v1",
    schema_json: concat!(
        r#"{"fields":[{"logical_type":"date","name":"date","nullable":false},"#,
        r#"{"logical_type":"string","name":"sex","nullable":false},"#,
        r#"{"logical_type":"string","name":"age","nullable":false},"#,
        r#"{"logical_type":"string","name":"ethnicity","nullable":false},"#,
        r#"{"logical_type":"float64","name":"population","nullable":false}]}"#,
    ),
};

const GDP_FIELDS: [(&str, DataType); 3] = [
    ("series", DataType::Utf8),
    ("date", DataType::Date32),
    ("value", DataType::Float64),
];
const POPULATION_FIELDS: [(&str, DataType); 5] = [
    ("date", DataType::Date32),
    ("sex", DataType::Utf8),
    ("age", DataType::Utf8),
    ("ethnicity", DataType::Utf8),
    ("population", DataType::Float64),
];

/// One nominal quarterly GDP or associated growth observation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GdpRow {
    /// Exact DOSM series code.
    pub series: &'static str,
    /// First calendar day of the reference quarter.
    pub date: DonationDate,
    /// Published binary64 value in the source series' units.
    pub value: f64,
}

/// One national mid-year population estimate.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PopulationRow {
    /// First calendar day of the reference year.
    pub date: DonationDate,
    /// Exact DOSM sex category.
    pub sex: &'static str,
    /// Exact DOSM age bracket, including historical groupings.
    pub age: &'static str,
    /// Exact DOSM ethnicity category, including historical groupings.
    pub ethnicity: &'static str,
    /// Published binary64 estimate in thousands of people.
    pub population: f64,
}

/// Sanitized decoder failure for a complete DOSM candidate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DosmDecodeError {
    /// Parquet structure, resource limits, schema or field-presence error.
    Physical(DecodeError),
    /// Invalid Gregorian date or invalid period start.
    Date,
    /// Unrecognized exact source category.
    Category,
    /// Non-finite or disallowed negative number.
    Number,
    /// Two rows share the dataset key.
    Duplicate,
}

impl fmt::Display for DosmDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Physical(DecodeError::Budget) => "DOSM decoding budget exceeded",
            Self::Physical(DecodeError::Schema) => "unexpected DOSM schema",
            Self::Physical(DecodeError::NullField) => "DOSM row contains a null field",
            Self::Physical(_) => "DOSM Parquet decoding or row-count validation failed",
            Self::Date => "invalid DOSM period start date",
            Self::Category => "unsupported DOSM category",
            Self::Number => "invalid DOSM numeric value",
            Self::Duplicate => "duplicate DOSM record key",
        })
    }
}

impl std::error::Error for DosmDecodeError {}

impl From<DecodeError> for DosmDecodeError {
    fn from(error: DecodeError) -> Self {
        Self::Physical(error)
    }
}

fn decode<T, K: Eq + Hash>(
    bytes: Bytes,
    limits: DecodeLimits,
    fields: &[(&str, DataType)],
    project: impl Fn(&RecordBatch, usize) -> Result<(K, T), DosmDecodeError>,
) -> Result<Vec<T>, DosmDecodeError> {
    let builder = bounded_builder(bytes, limits)?;
    let schema = builder.schema().fields();
    if schema.len() != fields.len()
        || schema.iter().zip(fields).any(|(field, (name, kind))| {
            field.name() != name
                || (field.data_type() != kind
                    && !matches!(
                        (kind, field.data_type()),
                        (DataType::Utf8, DataType::Utf8View)
                    ))
        })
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
        for row in 0..batch.num_rows() {
            if batch.columns().iter().any(|column| column.is_null(row)) {
                return Err(DecodeError::NullField.into());
            }
            let (key, value) = project(&batch, row)?;
            if !seen.insert(key) {
                return Err(DosmDecodeError::Duplicate);
            }
            rows.push(value);
        }
    }
    if rows.len() != expected {
        return Err(DecodeError::RowCount.into());
    }
    Ok(rows)
}

fn category(
    column: &dyn Array,
    row: usize,
    allowed: &[&'static str],
) -> Result<&'static str, DosmDecodeError> {
    let text = if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        array.value(row)
    } else if let Some(array) = column.as_any().downcast_ref::<StringViewArray>() {
        array.value(row)
    } else {
        return Err(DecodeError::Schema.into());
    };
    allowed
        .iter()
        .copied()
        .find(|&value| value == text)
        .ok_or(DosmDecodeError::Category)
}

fn period_start(
    column: &dyn Array,
    row: usize,
    allowed: &[&str],
) -> Result<DonationDate, DosmDecodeError> {
    let days = column
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or(DecodeError::Schema)?
        .value(row);
    let date = DonationDate::from_days(days).ok_or(DosmDecodeError::Date)?;
    if !allowed.contains(&&date.to_string()[5..]) {
        return Err(DosmDecodeError::Date);
    }
    Ok(date)
}

fn number(column: &dyn Array, row: usize, signed: bool) -> Result<f64, DosmDecodeError> {
    let value = column
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or(DecodeError::Schema)?
        .value(row);
    if !value.is_finite() || (!signed && value < 0.0) {
        return Err(DosmDecodeError::Number);
    }
    Ok(value)
}

/// Decode the exact nominal quarterly GDP mapping in source row order.
///
/// # Errors
/// Rejects incompatible, invalid, duplicate or out-of-budget inputs.
pub fn decode_gdp(bytes: Bytes, limits: DecodeLimits) -> Result<Vec<GdpRow>, DosmDecodeError> {
    decode(bytes, limits, &GDP_FIELDS, |batch, row| {
        let series = category(batch.column(0).as_ref(), row, SERIES)?;
        let date = period_start(batch.column(1).as_ref(), row, QUARTER_STARTS)?;
        let value = number(batch.column(2).as_ref(), row, series != "abs")?;
        Ok((
            (date, series),
            GdpRow {
                series,
                date,
                value,
            },
        ))
    })
}

/// Decode the national population mapping in source row order.
///
/// # Errors
/// Rejects incompatible, invalid, duplicate or out-of-budget inputs.
pub fn decode_population(
    bytes: Bytes,
    limits: DecodeLimits,
) -> Result<Vec<PopulationRow>, DosmDecodeError> {
    decode(bytes, limits, &POPULATION_FIELDS, |batch, row| {
        let date = period_start(batch.column(0).as_ref(), row, &["01-01"])?;
        let sex = category(batch.column(1).as_ref(), row, SEXES)?;
        let age = category(batch.column(2).as_ref(), row, AGES)?;
        let ethnicity = category(batch.column(3).as_ref(), row, ETHNICITIES)?;
        let population = number(batch.column(4).as_ref(), row, false)?;
        Ok((
            (date, sex, age, ethnicity),
            PopulationRow {
                date,
                sex,
                age,
                ethnicity,
                population,
            },
        ))
    })
}

/// Sanitized DOSM snapshot preparation error.
#[derive(Debug)]
pub enum DosmPrepareError {
    /// Source validation failed.
    Input(DosmDecodeError),
    /// The canonical rows could not be fingerprinted.
    Fingerprint(FingerprintError),
    /// Normalized Parquet encoding failed.
    Parquet,
}

impl fmt::Display for DosmPrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(error) => error.fmt(f),
            Self::Fingerprint(error) => error.fmt(f),
            Self::Parquet => f.write_str("DOSM Parquet encoding failed"),
        }
    }
}

impl std::error::Error for DosmPrepareError {}

fn prepare<const N: usize>(
    input: &[u8],
    limits: DecodeLimits,
    definition: SnapshotDefinition,
    fields: &[(&str, DataType)],
    columns: Vec<ArrayRef>,
    rows: &[[Option<&str>; N]],
) -> Result<PreparedSnapshot, DosmPrepareError> {
    let references: Vec<_> = rows.iter().map(|row| row.as_slice()).collect();
    let digest = partition_digest(
        &references,
        PartitionLimits {
            max_rows: limits.max_rows,
            max_row_bytes: 96,
            max_encoded_bytes: limits.max_rows.saturating_mul(96),
        },
    )
    .map_err(DosmPrepareError::Fingerprint)?;
    let schema = Arc::new(Schema::new(
        fields
            .iter()
            .map(|(name, kind)| Field::new(*name, kind.clone(), false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(schema, columns).map_err(|_| DosmPrepareError::Parquet)?;
    let normalized = write_normalized(&batch, definition.transform_revision)
        .map_err(|_| DosmPrepareError::Parquet)?;
    prepare_receipt(input, normalized, rows.len(), digest, definition)
        .map_err(DosmPrepareError::Fingerprint)
}

/// Prepare a national GDP snapshot sorted by date and series.
///
/// # Errors
/// Rejects invalid inputs, fingerprinting errors or output encoding failures.
pub fn prepare_gdp(
    input: Bytes,
    limits: DecodeLimits,
) -> Result<PreparedSnapshot, DosmPrepareError> {
    let mut rows = decode_gdp(input.clone(), limits).map_err(DosmPrepareError::Input)?;
    rows.sort_unstable_by_key(|row| (row.date, row.series));
    let text: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row.date.to_string(),
                format!("{:016x}", row.value.to_bits()),
            )
        })
        .collect();
    let canonical: Vec<_> = rows
        .iter()
        .zip(&text)
        .map(|(row, (date, value))| [Some(row.series), Some(date.as_str()), Some(value.as_str())])
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.series),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|row| row.date.days_since_epoch()),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.value),
        )),
    ];
    prepare(&input, limits, GDP, &GDP_FIELDS, columns, &canonical)
}

/// Prepare a national population snapshot sorted by date, sex, age and ethnicity.
///
/// # Errors
/// Rejects invalid inputs, fingerprinting errors or output encoding failures.
pub fn prepare_population(
    input: Bytes,
    limits: DecodeLimits,
) -> Result<PreparedSnapshot, DosmPrepareError> {
    let mut rows = decode_population(input.clone(), limits).map_err(DosmPrepareError::Input)?;
    rows.sort_unstable_by_key(|row| (row.date, row.sex, row.age, row.ethnicity));
    let text: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row.date.to_string(),
                format!("{:016x}", row.population.to_bits()),
            )
        })
        .collect();
    let canonical: Vec<_> = rows
        .iter()
        .zip(&text)
        .map(|(row, (date, value))| {
            [
                Some(date.as_str()),
                Some(row.sex),
                Some(row.age),
                Some(row.ethnicity),
                Some(value.as_str()),
            ]
        })
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|row| row.date.days_since_epoch()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.sex),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.age),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.ethnicity),
        )),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|row| row.population),
        )),
    ];
    prepare(
        &input,
        limits,
        POPULATION,
        &POPULATION_FIELDS,
        columns,
        &canonical,
    )
}

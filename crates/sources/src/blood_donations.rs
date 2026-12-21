//! Offline decoding for the national daily blood-donation source.
//!
//! These limits are for explicitly supplied local files. They do not sandbox
//! decompression of hostile Parquet inputs or prove source completeness.

use std::{collections::HashSet, fmt};

use arrow_array::{
    Array, Date32Array, Int64Array, StringArray, StringViewArray,
    temporal_conversions::date32_to_datetime,
};
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};

const MIN_DAY: i32 = -719_162;
const MAX_DAY: i32 = 2_932_896;

/// A validated Gregorian date represented as days since 1970-01-01.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DonationDate(i32);

impl DonationDate {
    pub(crate) fn from_days(days: i32) -> Option<Self> {
        (MIN_DAY..=MAX_DAY).contains(&days).then_some(Self(days))
    }

    /// Return the signed day offset from 1970-01-01.
    #[must_use]
    pub fn days_since_epoch(self) -> i32 {
        self.0
    }
}

impl fmt::Display for DonationDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let date = date32_to_datetime(self.0).ok_or(fmt::Error)?.date();
        write!(f, "{date}")
    }
}

/// The source's blood type categories, including its supplied aggregate.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum BloodType {
    /// Group A.
    A,
    /// Group AB.
    Ab,
    /// Group B.
    B,
    /// Group O.
    O,
    /// The independently supplied all-groups count.
    All,
}

impl BloodType {
    fn parse(value: &str) -> Result<Self, DecodeError> {
        match value {
            "a" => Ok(Self::A),
            "ab" => Ok(Self::Ab),
            "b" => Ok(Self::B),
            "o" => Ok(Self::O),
            "all" => Ok(Self::All),
            _ => Err(DecodeError::InvalidBloodType),
        }
    }

    /// Return the exact lowercase source label.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::A => "a",
            Self::Ab => "ab",
            Self::B => "b",
            Self::O => "o",
            Self::All => "all",
        }
    }
}

/// One validated source row, preserving the supplied signed-64 count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BloodDonation {
    /// Observation date.
    pub date: DonationDate,
    /// Component or aggregate category as supplied by the source.
    pub blood_type: BloodType,
    /// The nonnegative source count.
    pub donations: i64,
}

/// Resource limits for one complete Parquet scan.
#[derive(Clone, Copy, Debug)]
pub struct DecodeLimits {
    /// Maximum input byte length.
    pub max_file_bytes: usize,
    /// Maximum encoded Parquet footer metadata length.
    pub max_footer_bytes: usize,
    /// Maximum sum of declared uncompressed column sizes.
    pub max_uncompressed_bytes: u64,
    /// Maximum row-group count.
    pub max_row_groups: usize,
    /// Maximum total number of rows.
    pub max_rows: usize,
}

/// A sanitized failure of the complete candidate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    /// Invalid Parquet bytes or a failed reader operation.
    Parquet,
    /// Physical schema differs from the reviewed mapping.
    Schema,
    /// A configured resource limit was exceeded.
    Budget,
    /// Metadata or decoded row counts disagree.
    RowCount,
    /// No source rows were supplied.
    Empty,
    /// A required value is null.
    NullField,
    /// An observation date is outside the supported Gregorian year range.
    InvalidDate,
    /// An unsupported blood type label was supplied.
    InvalidBloodType,
    /// A donation count is negative.
    NegativeDonations,
    /// A date and blood type pair occurs more than once.
    DuplicateKey,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Parquet => "blood donations Parquet decoding failed",
            Self::Schema => "unexpected blood donations schema",
            Self::Budget => "blood donations decoding budget exceeded",
            Self::RowCount => "blood donations row count mismatch",
            Self::Empty => "blood donations file contains no rows",
            Self::NullField => "blood donations row contains a null field",
            Self::InvalidDate => "blood donations row contains an invalid date",
            Self::InvalidBloodType => "blood donations row contains an unsupported blood type",
            Self::NegativeDonations => "blood donations row contains a negative count",
            Self::DuplicateKey => "blood donations file contains a duplicate date and blood type",
        })
    }
}

impl std::error::Error for DecodeError {}

fn check_footer(bytes: &[u8], limits: DecodeLimits) -> Result<(), DecodeError> {
    if bytes.len() > limits.max_file_bytes {
        return Err(DecodeError::Budget);
    }
    if !bytes.starts_with(b"PAR1") {
        return Err(DecodeError::Parquet);
    }
    let [a, b, c, d, b'P', b'A', b'R', b'1'] =
        *bytes.last_chunk::<8>().ok_or(DecodeError::Parquet)?
    else {
        return Err(DecodeError::Parquet);
    };
    let footer_bytes = u32::from_le_bytes([a, b, c, d]) as usize;
    if bytes.len() < 12 || footer_bytes > bytes.len() - 12 {
        return Err(DecodeError::Parquet);
    }
    if footer_bytes > limits.max_footer_bytes {
        return Err(DecodeError::Budget);
    }
    Ok(())
}

pub(crate) fn bounded_builder(
    bytes: Bytes,
    limits: DecodeLimits,
) -> Result<ParquetRecordBatchReaderBuilder<Bytes>, DecodeError> {
    check_footer(&bytes, limits)?;
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options)
        .map_err(|_| DecodeError::Parquet)
}

fn check_schema(schema: &Schema) -> Result<(), DecodeError> {
    let [date, blood_type, donations] = schema.fields().as_ref() else {
        return Err(DecodeError::Schema);
    };
    if date.name() != "date"
        || date.data_type() != &DataType::Date32
        || blood_type.name() != "blood_type"
        || !matches!(blood_type.data_type(), DataType::Utf8 | DataType::Utf8View)
        || donations.name() != "donations"
        || donations.data_type() != &DataType::Int64
    {
        return Err(DecodeError::Schema);
    }
    Ok(())
}

/// Decode the exact reviewed three-column mapping in source row order.
///
/// Supply verified local Parquet bytes. The complete scan preserves each
/// observed row and does not derive aggregate counts or fill missing dates.
///
/// # Errors
///
/// Returns a sanitized error for invalid or empty files, incompatible schemas,
/// invalid or duplicate rows, count mismatches, or exceeded limits.
pub fn decode_blood_donations(
    bytes: Bytes,
    limits: DecodeLimits,
) -> Result<Vec<BloodDonation>, DecodeError> {
    let builder = bounded_builder(bytes, limits)?;
    check_schema(builder.schema().as_ref())?;
    let expected_rows = bounded_row_count(&builder, limits)?;
    decode_rows(builder, expected_rows)
}

pub(crate) fn bounded_row_count(
    builder: &ParquetRecordBatchReaderBuilder<Bytes>,
    limits: DecodeLimits,
) -> Result<usize, DecodeError> {
    let metadata = builder.metadata();
    let expected_rows =
        usize::try_from(metadata.file_metadata().num_rows()).map_err(|_| DecodeError::RowCount)?;
    if expected_rows > limits.max_rows || metadata.num_row_groups() > limits.max_row_groups {
        return Err(DecodeError::Budget);
    }
    let mut declared_rows = 0_usize;
    let mut uncompressed_bytes = 0_u64;
    for group in metadata.row_groups() {
        let rows = usize::try_from(group.num_rows()).map_err(|_| DecodeError::RowCount)?;
        declared_rows = declared_rows.checked_add(rows).ok_or(DecodeError::Budget)?;
        let group_bytes =
            u64::try_from(group.total_byte_size()).map_err(|_| DecodeError::Parquet)?;
        let column_bytes = group.columns().iter().try_fold(0_u64, |total, column| {
            let size =
                u64::try_from(column.uncompressed_size()).map_err(|_| DecodeError::Parquet)?;
            total.checked_add(size).ok_or(DecodeError::Budget)
        })?;
        uncompressed_bytes = uncompressed_bytes
            .checked_add(group_bytes.max(column_bytes))
            .ok_or(DecodeError::Budget)?;
        if declared_rows > limits.max_rows || uncompressed_bytes > limits.max_uncompressed_bytes {
            return Err(DecodeError::Budget);
        }
    }
    if declared_rows != expected_rows {
        return Err(DecodeError::RowCount);
    }
    if expected_rows == 0 {
        return Err(DecodeError::Empty);
    }
    Ok(expected_rows)
}

fn decode_rows(
    builder: ParquetRecordBatchReaderBuilder<Bytes>,
    expected_rows: usize,
) -> Result<Vec<BloodDonation>, DecodeError> {
    let reader = builder
        .with_batch_size(1024)
        .build()
        .map_err(|_| DecodeError::Parquet)?;
    let mut donations = Vec::new();
    let mut keys = HashSet::new();
    for batch in reader {
        let batch = batch.map_err(|_| DecodeError::Parquet)?;
        if batch.num_rows() > expected_rows - donations.len() {
            return Err(DecodeError::RowCount);
        }
        let dates = batch
            .column(0)
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or(DecodeError::Schema)?;
        let types = batch.column(1);
        let utf8 = types.as_any().downcast_ref::<StringArray>();
        let utf8_view = types.as_any().downcast_ref::<StringViewArray>();
        let counts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or(DecodeError::Schema)?;
        for row in 0..batch.num_rows() {
            if dates.is_null(row) || types.is_null(row) || counts.is_null(row) {
                return Err(DecodeError::NullField);
            }
            let date = DonationDate::from_days(dates.value(row)).ok_or(DecodeError::InvalidDate)?;
            let label = match (utf8, utf8_view) {
                (Some(column), _) => column.value(row),
                (_, Some(column)) => column.value(row),
                _ => return Err(DecodeError::Schema),
            };
            let blood_type = BloodType::parse(label)?;
            let count = counts.value(row);
            if count < 0 {
                return Err(DecodeError::NegativeDonations);
            }
            if !keys.insert((date, blood_type)) {
                return Err(DecodeError::DuplicateKey);
            }
            donations.push(BloodDonation {
                date,
                blood_type,
                donations: count,
            });
        }
    }
    if donations.len() != expected_rows {
        return Err(DecodeError::RowCount);
    }
    Ok(donations)
}

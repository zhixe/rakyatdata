//! Decode a complete in-memory catalogue Parquet candidate.
//!
//! This adapter accepts trusted synthetic fixture bytes in DEV. Metadata and
//! decoded-data limits are not a sandbox for hostile compressed input.

use std::fmt;

use arrow_array::{Array, Date32Array, RecordBatch, StringArray, StringViewArray};
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use rakyatdata_core::{
    catalogue_discovery::{
        CatalogueProfile, CatalogueSourceRow, CatalogueValidationError, profile_catalogue,
    },
    fingerprint::PartitionLimits,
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

// Date32 epoch-day bounds for the approved four-digit Gregorian year range.
const MIN_DAY: i32 = -719_162;
const MAX_DAY: i32 = 2_932_896;

/// Resource limits for a synthetic catalogue decoding operation.
#[derive(Clone, Copy, Debug)]
pub struct DecodeLimits {
    /// Maximum input byte length.
    pub max_file_bytes: usize,
    /// Maximum sum of declared uncompressed row-group sizes.
    pub max_uncompressed_bytes: u64,
    /// Maximum row-group count.
    pub max_row_groups: usize,
    /// Existing logical row and canonical encoding limits.
    pub partition: PartitionLimits,
}

/// Failure of the complete candidate; never returns a partial profile.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecodeError {
    /// Invalid Parquet bytes or a failed reader operation.
    Parquet,
    /// Physical schema differs from the reviewed mapping.
    Schema,
    /// Count or byte limit exceeded.
    Budget,
    /// Decoded row count differs from the footer count.
    RowCount,
    /// Core validation rejected the decoded rows.
    Validation(CatalogueValidationError),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parquet => f.write_str("catalogue Parquet decoding failed"),
            Self::Schema => f.write_str("unexpected catalogue schema"),
            Self::Budget => f.write_str("catalogue decoding budget exceeded"),
            Self::RowCount => f.write_str("catalogue row count mismatch"),
            Self::Validation(error) => write!(f, "catalogue validation: {error}"),
        }
    }
}

impl std::error::Error for DecodeError {}

fn check_schema(schema: &Schema) -> Result<(), DecodeError> {
    if schema.fields().len() != NAMES.len() {
        return Err(DecodeError::Schema);
    }
    for (index, (field, name)) in schema.fields().iter().zip(NAMES).enumerate() {
        let valid_type = if index == 1 {
            field.data_type() == &DataType::Date32
        } else {
            matches!(field.data_type(), DataType::Utf8 | DataType::Utf8View)
        };
        if field.name() != name || !valid_type {
            return Err(DecodeError::Schema);
        }
    }
    Ok(())
}

// Utf8 and Utf8View are alternate Arrow layouts for the same logical text.
enum TextColumn<'a> {
    Utf8(&'a StringArray),
    View(&'a StringViewArray),
}

impl<'a> TextColumn<'a> {
    fn new(array: &'a dyn Array) -> Result<Self, DecodeError> {
        if let Some(text) = array.as_any().downcast_ref::<StringArray>() {
            Ok(Self::Utf8(text))
        } else if let Some(text) = array.as_any().downcast_ref::<StringViewArray>() {
            Ok(Self::View(text))
        } else {
            Err(DecodeError::Schema)
        }
    }

    fn is_null(&self, index: usize) -> bool {
        match self {
            Self::Utf8(array) => array.is_null(index),
            Self::View(array) => array.is_null(index),
        }
    }

    fn value(&self, index: usize) -> &str {
        match self {
            Self::Utf8(array) => array.value(index),
            Self::View(array) => array.value(index),
        }
    }
}

type DecodedRow = [String; 14];

fn borrowed_row(row: &DecodedRow) -> CatalogueSourceRow<'_> {
    CatalogueSourceRow {
        id: Some(&row[0]),
        date_created: Some(&row[1]),
        title_en: Some(&row[2]),
        category_en: Some(&row[3]),
        subcategory_en: Some(&row[4]),
        title_bm: Some(&row[5]),
        category_bm: Some(&row[6]),
        subcategory_bm: Some(&row[7]),
        source: Some(&row[8]),
        frequency: Some(&row[9]),
        geography: Some(&row[10]),
        demography: Some(&row[11]),
        dataset_begin: Some(&row[12]),
        dataset_end: Some(&row[13]),
    }
}

fn decode_batch(
    batch: &RecordBatch,
    rows: &mut Vec<DecodedRow>,
    remaining: &mut usize,
    limits: PartitionLimits,
    expected_rows: usize,
) -> Result<(), DecodeError> {
    check_schema(batch.schema().as_ref())?;
    if batch.num_rows() > expected_rows.saturating_sub(rows.len()) {
        return Err(DecodeError::RowCount);
    }
    let dates = batch
        .column(1)
        .as_any()
        .downcast_ref::<Date32Array>()
        .ok_or(DecodeError::Schema)?;
    let text_columns = (0..NAMES.len())
        .filter(|&index| index != 1)
        .map(|index| TextColumn::new(batch.column(index).as_ref()).map(|array| (index, array)))
        .collect::<Result<Vec<_>, _>>()?;

    for index in 0..batch.num_rows() {
        if dates.is_null(index) || text_columns.iter().any(|(_, array)| array.is_null(index)) {
            return Err(DecodeError::Validation(CatalogueValidationError::NullField));
        }
        let days = dates.value(index);
        if !(MIN_DAY..=MAX_DAY).contains(&days) {
            return Err(DecodeError::Validation(
                CatalogueValidationError::InvalidDate,
            ));
        }
        let date = dates
            .value_as_date(index)
            .ok_or(DecodeError::Validation(
                CatalogueValidationError::InvalidDate,
            ))?
            .format("%Y-%m-%d")
            .to_string();

        // Check raw text before allocating owned copies. Canonical JSON
        // framing and escaping can only increase this size; core checks those.
        let mut size = date.len();
        for (_, column) in &text_columns {
            size = size
                .checked_add(column.value(index).len())
                .ok_or(DecodeError::Budget)?;
        }
        if size > limits.max_row_bytes || size > *remaining {
            return Err(DecodeError::Budget);
        }
        *remaining -= size;
        let mut row = std::array::from_fn(|_| String::new());
        row[1] = date;
        for (column_index, column) in &text_columns {
            row[*column_index] = column.value(index).to_owned();
        }
        rows.push(row);
    }
    Ok(())
}

/// Decode all rows and compute the reviewed catalogue logical profile.
///
/// Embedded Arrow schema hints are ignored so the actual Parquet schema
/// determines the types. Column names and order must match the reviewed
/// fourteen-field mapping. Footer counts are checked against the full scan.
/// This function does not authenticate source identity or prove transport
/// completeness; the caller must provide the entire verified artifact.
///
/// # Errors
///
/// Returns a sanitized error for invalid files, incompatible schemas,
/// invalid rows, count mismatches or exceeded limits.
pub fn decode_catalogue(
    bytes: Bytes,
    limits: DecodeLimits,
) -> Result<CatalogueProfile, DecodeError> {
    if bytes.len() > limits.max_file_bytes {
        return Err(DecodeError::Budget);
    }
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options)
        .map_err(|_| DecodeError::Parquet)?;
    check_schema(builder.schema().as_ref())?;
    let metadata = builder.metadata();
    let expected_rows =
        usize::try_from(metadata.file_metadata().num_rows()).map_err(|_| DecodeError::RowCount)?;
    if expected_rows > limits.partition.max_rows
        || metadata.num_row_groups() > limits.max_row_groups
    {
        return Err(DecodeError::Budget);
    }
    let mut declared_bytes = 0_u64;
    for group in metadata.row_groups() {
        let size = u64::try_from(group.total_byte_size()).map_err(|_| DecodeError::Parquet)?;
        declared_bytes = declared_bytes
            .checked_add(size)
            .ok_or(DecodeError::Budget)?;
        if declared_bytes > limits.max_uncompressed_bytes {
            return Err(DecodeError::Budget);
        }
    }

    let reader = builder
        .with_batch_size(256)
        .build()
        .map_err(|_| DecodeError::Parquet)?;
    let mut rows = Vec::new();
    let mut remaining = limits.partition.max_encoded_bytes;
    for batch in reader {
        let batch = batch.map_err(|_| DecodeError::Parquet)?;
        decode_batch(
            &batch,
            &mut rows,
            &mut remaining,
            limits.partition,
            expected_rows,
        )?;
    }
    if rows.len() != expected_rows {
        return Err(DecodeError::RowCount);
    }
    let borrowed: Vec<_> = rows.iter().map(borrowed_row).collect();
    profile_catalogue(&borrowed, limits.partition).map_err(DecodeError::Validation)
}

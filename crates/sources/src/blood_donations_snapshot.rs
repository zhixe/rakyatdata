//! Prepare an offline national blood donations snapshot and its receipt.

use std::{fmt, sync::Arc};

use arrow_array::{Date32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::{
    arrow::ArrowWriter,
    basic::Compression,
    file::properties::{WriterProperties, WriterVersion},
};
use rakyatdata_core::{
    domain::DatasetId,
    fingerprint::{
        FingerprintError, Hash, Partition, PartitionLimits, Snapshot, canonical_snapshot,
        hex_digest, partition_digest,
    },
};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::blood_donations::{BloodDonation, DecodeError, DecodeLimits, decode_blood_donations};

const DATASET_ID: &str = "blood_donations";
const SOURCE_ID: &str = "moh_pdn_blood_donations";
const SOURCE_URL: &str = "https://storage.data.gov.my/healthcare/blood_donations.parquet";
const ATTRIBUTION: &str = "Ministry of Health Malaysia and National Blood Centre";
const ATTRIBUTION_URL: &str = "https://data.moh.gov.my/data-catalogue/blood_donations";
const LICENSE: &str = "CC-BY-4.0";
const LICENSE_URL: &str = "https://creativecommons.org/licenses/by/4.0/";
const TRANSFORM_REVISION: &str = "blood_donations_v1";
const PARTITION_KEY: &str = "national";
const SCHEMA_JSON: &str = concat!(
    r#"{"fields":[{"logical_type":"date","name":"date","nullable":false},"#,
    r#"{"logical_type":"string","name":"blood_type","nullable":false},"#,
    r#"{"logical_type":"int64","name":"donations","nullable":false}]}"#,
);

/// An unpublished candidate and its exact normalized Parquet bytes.
#[derive(Debug)]
pub struct PreparedSnapshot {
    /// Immutable candidate and source provenance.
    pub receipt: SnapshotReceipt,
    /// Normalized Parquet artifact covered by the receipt.
    pub normalized_parquet: Bytes,
}

/// Evidence from one offline preparation, without a publication claim.
#[derive(Debug, Serialize)]
pub struct SnapshotReceipt {
    /// Registry dataset identifier.
    pub dataset_id: &'static str,
    /// Full lowercase SHA-256 of the logical identity preimage.
    pub version_id: String,
    /// SHA-256 of the canonical logical schema.
    pub schema_fingerprint: String,
    /// Exact schema JSON used to compute the fingerprint.
    pub canonical_schema_json: &'static str,
    /// Exact snapshot JSON used to compute the version.
    pub canonical_identity_preimage_json: String,
    /// Stable partition identifier.
    pub partition_key: &'static str,
    /// SHA-256 of the canonical logical row multiset.
    pub partition_digest: String,
    /// Number of validated rows in the artifact.
    pub row_count: usize,
    /// Stable source identifier used in logical identity.
    pub source_id: &'static str,
    /// Direct location of the published Parquet source.
    pub source_url: &'static str,
    /// Attribution to the dataset's publishers.
    pub attribution: &'static str,
    /// Publisher's dataset page.
    pub attribution_url: &'static str,
    /// Source license identifier.
    pub license: &'static str,
    /// Source license URL.
    pub license_url: &'static str,
    /// Semantic transform revision used in logical identity.
    pub transform_revision: &'static str,
    /// SHA-256 of the supplied Parquet bytes.
    pub raw_sha256: String,
    /// SHA-256 of the normalized Parquet bytes.
    pub normalized_sha256: String,
    /// Exact normalized artifact length.
    pub normalized_size_bytes: usize,
}

/// A sanitized failure before the candidate is complete.
#[derive(Debug)]
pub enum PrepareError {
    /// Validation failed before normalization.
    Input(DecodeError),
    /// The canonical representation could not be fingerprinted.
    Fingerprint(FingerprintError),
    /// The normalized Parquet artifact could not be encoded.
    Parquet,
}

impl fmt::Display for PrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(error) => error.fmt(f),
            Self::Fingerprint(error) => error.fmt(f),
            Self::Parquet => f.write_str("blood donations Parquet encoding failed"),
        }
    }
}

impl std::error::Error for PrepareError {}

fn sha256(bytes: &[u8]) -> Hash {
    Sha256::digest(bytes).into()
}

fn logical_digest(rows: &[BloodDonation], max_rows: usize) -> Result<Hash, FingerprintError> {
    let strings: Vec<_> = rows
        .iter()
        .map(|row| (row.date.to_string(), row.donations.to_string()))
        .collect();
    let canonical_rows: Vec<_> = rows
        .iter()
        .zip(&strings)
        .map(|(row, (date, donations))| {
            [
                Some(date.as_str()),
                Some(row.blood_type.as_str()),
                Some(donations.as_str()),
            ]
        })
        .collect();
    let references: Vec<_> = canonical_rows.iter().map(|row| row.as_slice()).collect();
    partition_digest(
        &references,
        PartitionLimits {
            max_rows,
            max_row_bytes: 64,
            max_encoded_bytes: max_rows.saturating_mul(64),
        },
    )
}

fn normalized_parquet(rows: &[BloodDonation]) -> Result<Bytes, PrepareError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("date", DataType::Date32, false),
        Field::new("blood_type", DataType::Utf8, false),
        Field::new("donations", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|row| row.date.days_since_epoch()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|row| row.blood_type.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|row| row.donations),
            )),
        ],
    )
    .map_err(|_| PrepareError::Parquet)?;
    write_normalized(&batch, "rakyatdata blood donations normalization v1")
        .map_err(|_| PrepareError::Parquet)
}

pub(crate) fn write_normalized(
    batch: &RecordBatch,
    creator: &str,
) -> Result<Bytes, parquet::errors::ParquetError> {
    let properties = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_created_by(creator.to_owned())
        .set_max_row_group_row_count(Some(16_384))
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(false)
        .build();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(Bytes::from(bytes))
}

/// Validate raw bytes and prepare one sorted Parquet artifact with a receipt.
///
/// The version is determined by the logical rows and snapshot identity, while
/// each physical file is identified separately by its content hash. No files
/// are written by this function.
///
/// # Errors
///
/// Returns a sanitized error when input validation, logical fingerprinting,
/// or normalized Parquet encoding fails.
pub fn prepare_blood_donations(
    input: Bytes,
    limits: DecodeLimits,
) -> Result<PreparedSnapshot, PrepareError> {
    let mut rows = decode_blood_donations(input.clone(), limits).map_err(PrepareError::Input)?;
    rows.sort_unstable_by_key(|row| (row.date, row.blood_type.as_str()));
    let digest = logical_digest(&rows, limits.max_rows).map_err(PrepareError::Fingerprint)?;
    prepare_receipt(
        &input,
        normalized_parquet(&rows)?,
        rows.len(),
        digest,
        SnapshotDefinition {
            dataset_id: DATASET_ID,
            source_id: SOURCE_ID,
            source_url: SOURCE_URL,
            attribution: ATTRIBUTION,
            attribution_url: ATTRIBUTION_URL,
            transform_revision: TRANSFORM_REVISION,
            schema_json: SCHEMA_JSON,
        },
    )
    .map_err(PrepareError::Fingerprint)
}

pub(crate) struct SnapshotDefinition {
    pub dataset_id: &'static str,
    pub source_id: &'static str,
    pub source_url: &'static str,
    pub attribution: &'static str,
    pub attribution_url: &'static str,
    pub transform_revision: &'static str,
    pub schema_json: &'static str,
}

pub(crate) fn prepare_receipt(
    input: &[u8],
    normalized_parquet: Bytes,
    row_count: usize,
    digest: Hash,
    definition: SnapshotDefinition,
) -> Result<PreparedSnapshot, FingerprintError> {
    let schema_fingerprint = sha256(definition.schema_json.as_bytes());
    let identity = canonical_snapshot(
        &Snapshot {
            dataset_id: DatasetId::new(definition.dataset_id).expect("registry dataset ID"),
            schema_fingerprint,
            transform_revision: definition.transform_revision,
            source_id: definition.source_id,
            attribution: definition.attribution,
            license: LICENSE,
            partitions: &[Partition {
                key: PARTITION_KEY,
                logical_digest: digest,
            }],
            input_pins: &[],
        },
        1,
        2048,
    )?;
    Ok(PreparedSnapshot {
        receipt: SnapshotReceipt {
            dataset_id: definition.dataset_id,
            version_id: hex_digest(&sha256(identity.as_bytes())),
            schema_fingerprint: hex_digest(&schema_fingerprint),
            canonical_schema_json: definition.schema_json,
            canonical_identity_preimage_json: identity,
            partition_key: PARTITION_KEY,
            partition_digest: hex_digest(&digest),
            row_count,
            source_id: definition.source_id,
            source_url: definition.source_url,
            attribution: definition.attribution,
            attribution_url: definition.attribution_url,
            license: LICENSE,
            license_url: LICENSE_URL,
            transform_revision: definition.transform_revision,
            raw_sha256: hex_digest(&sha256(input)),
            normalized_sha256: hex_digest(&sha256(&normalized_parquet)),
            normalized_size_bytes: normalized_parquet.len(),
        },
        normalized_parquet,
    })
}

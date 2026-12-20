//! Publication transaction port and request validation.
//!
//! Database and storage concerns remain in adapters.

use crate::{
    domain::{DatasetId, VersionId},
    fingerprint::Hash,
};
use std::{collections::BTreeSet, fmt, future::Future};

/// Maximum artifacts accepted in one publication transaction.
pub const MAX_ARTIFACTS: usize = 1024;
/// Largest allowed absolute Unix-microsecond value, UTC.
pub const MAX_SAFE_MICROS: i64 = (1_i64 << 53) - 1;
const MAX_ID_BYTES: usize = 128;

/// Identity of the fenced ingestion attempt finalizing a request.
#[derive(Clone, Copy, Debug)]
pub struct RunIdentity<'a> {
    /// Dataset owning the job and run.
    pub dataset_id: DatasetId<'a>,
    /// Bounded opaque ingestion job identifier.
    pub job_id: &'a str,
    /// Bounded opaque ingestion run identifier.
    pub run_id: &'a str,
    /// Positive attempt number captured by the run.
    pub attempt: i64,
    /// Positive lease fence captured by the run.
    pub fence: i64,
    /// Current lease owner expected to finalize the run.
    pub lease_owner: &'a str,
}

/// Append-only source retrieval evidence.
#[derive(Clone, Copy, Debug)]
pub struct ObservationRecord<'a> {
    /// Bounded opaque observation identifier.
    pub observation_id: &'a str,
    /// Dataset-local source identifier.
    pub source_id: &'a str,
    /// Source partition represented by this observation.
    pub partition_key: &'a str,
    /// Retrieval time as Unix microseconds, UTC.
    pub retrieved_at_micros: i64,
    /// Optional source publication time as Unix microseconds, UTC.
    pub source_published_at_micros: Option<i64>,
    /// Optional non-empty source validator.
    pub validator: Option<&'a str>,
    /// Optional verified raw blob digest.
    pub raw_blob_sha256: Option<Hash>,
}

/// A verified, durable private blob.
#[derive(Clone, Copy, Debug)]
pub struct BlobRecord<'a> {
    /// SHA-256 digest of the verified bytes.
    pub sha256: Hash,
    /// Verified byte size, which is non-negative.
    pub size_bytes: i64,
    /// Non-empty private storage locator.
    pub storage_key: &'a str,
}

/// Immutable artifact role.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ArtifactRole {
    /// Raw source artifact.
    Raw,
    /// Canonical normalized artifact.
    Normalized,
}
impl ArtifactRole {
    /// Return the database representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Normalized => "normalized",
        }
    }
}

/// A blob reference in an immutable version.
#[derive(Clone, Copy, Debug)]
pub struct VersionArtifactRecord<'a> {
    /// Artifact kind.
    pub role: ArtifactRole,
    /// Non-negative position within the role.
    pub ordinal: i64,
    /// Digest of a blob supplied in the same request.
    pub sha256: Hash,
    /// Partition represented by this artifact.
    pub partition_key: &'a str,
    /// Non-negative canonical row count.
    pub row_count: i64,
}

/// Immutable snapshot version data.
#[derive(Clone, Copy, Debug)]
pub struct VersionRecord<'a> {
    /// Dataset-scoped immutable version identifier.
    pub version_id: VersionId<'a>,
    /// SHA-256 digest of the canonical schema.
    pub schema_fingerprint: Hash,
    /// Non-empty schema canonicalization algorithm identifier.
    pub schema_algorithm: &'a str,
    /// Canonical schema JSON object text.
    pub canonical_schema_json: &'a str,
    /// Non-empty source attribution retained with the version.
    pub source_attribution: &'a str,
    /// Non-empty source license retained with the version.
    pub source_license: &'a str,
    /// Non-empty transformation revision.
    pub transform_revision: &'a str,
    /// First retrieval time as Unix microseconds, UTC.
    pub first_retrieved_at_micros: i64,
    /// Optional first source publication time as Unix microseconds, UTC.
    pub first_source_published_at_micros: Option<i64>,
    /// Canonical identity preimage JSON object text.
    pub canonical_identity_preimage_json: &'a str,
    /// First-publication provenance manifest JSON object text.
    pub first_publication_manifest_json: &'a str,
    /// SHA-256 logical snapshot fingerprint.
    pub snapshot_fingerprint: Hash,
}

/// Inputs required to pass a snapshot publication transaction.
#[derive(Clone, Copy, Debug)]
pub struct PublicationRequest<'a> {
    /// Fenced run being finalized.
    pub run: RunIdentity<'a>,
    /// Expected current generation; zero means no current pointer.
    pub expected_generation: i64,
    /// Immutable version proposed by the run.
    pub version: VersionRecord<'a>,
    /// Verified blob metadata referenced by artifacts or the observation.
    pub blobs: &'a [BlobRecord<'a>],
    /// Immutable artifacts for a newly seen version.
    pub artifacts: &'a [VersionArtifactRecord<'a>],
    /// Retrieval evidence to append.
    pub observation: ObservationRecord<'a>,
    /// Quality-check JSON object text.
    pub quality_checks_json: &'a str,
    /// Check time as Unix microseconds, UTC.
    pub checked_at_micros: i64,
    /// Bounded opaque outbox event identifier.
    pub event_id: &'a str,
    /// Non-empty logical manifest URL.
    pub logical_manifest_url: &'a str,
}

/// Terminal non-publication state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RejectionStatus {
    /// The run failed validation or processing.
    Failed,
    /// The run was isolated for later operator review.
    Quarantined,
}
impl RejectionStatus {
    /// Return the database representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Quarantined => "quarantined",
        }
    }
}

/// Inputs required to terminally reject a run.
#[derive(Clone, Copy, Debug)]
pub struct RejectionRequest<'a> {
    /// Fenced run being finalized.
    pub run: RunIdentity<'a>,
    /// Terminal outcome to record.
    pub status: RejectionStatus,
    /// Non-empty sanitized failure code.
    pub error_code: &'a str,
    /// Retrieval evidence to append.
    pub observation: ObservationRecord<'a>,
    /// Verified raw-blob metadata when the observation names a raw blob.
    pub blob: Option<BlobRecord<'a>>,
    /// Quality-check JSON object text.
    pub quality_checks_json: &'a str,
    /// Check time as Unix microseconds, UTC.
    pub checked_at_micros: i64,
}

/// Result durably associated with a successful run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PublicationResult {
    /// A pointer change and durable outbox event.
    Published {
        /// Immutable version identifier selected by the pointer.
        version_id: String,
        /// New positive current-pointer generation.
        generation: i64,
        /// Opaque durable outbox event identifier.
        event_id: String,
        /// Globally ordered durable outbox sequence.
        sequence: i64,
    },
    /// A successful no-op that recorded no generation or event.
    Unchanged {
        /// Existing immutable version identifier.
        version_id: String,
    },
}

/// Publication result plus whether it was recovered from a committed run.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationOutcome {
    /// Durable result for this run.
    pub result: PublicationResult,
    /// Whether this call replayed an already committed run result.
    pub replayed: bool,
}

/// Sanitized publication failure classification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationError {
    /// The supplied request violates port or database-shape bounds.
    InvalidRequest,
    /// The dataset is disabled or unavailable for publication.
    NotEnabled,
    /// The source configuration revision no longer matches the run.
    SourceRevisionChanged,
    /// The run no longer owns a live matching lease.
    LeaseLost,
    /// The run has a terminal result incompatible with this request.
    AlreadyFinalized,
    /// The supplied expected generation is stale.
    Stale {
        /// Current durable generation, with zero meaning no pointer.
        current_generation: i64,
    },
    /// Immutable identity or event identity conflicts with stored data.
    Conflict,
    /// Retry the entire call with the identical request.
    Retryable,
    /// Re-invoke with the identical request to resolve the durable run result.
    CommitUnknown,
    /// An unclassified backend failure occurred.
    Unavailable,
}
impl fmt::Display for PublicationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidRequest => "invalid publication request",
            Self::NotEnabled => "dataset not enabled",
            Self::SourceRevisionChanged => "source revision changed",
            Self::LeaseLost => "lease lost",
            Self::AlreadyFinalized => "run already finalized",
            Self::Stale { .. } => "publication generation stale",
            Self::Conflict => "immutable publication conflict",
            Self::Retryable => "publication retryable",
            Self::CommitUnknown => "publication commit unknown",
            Self::Unavailable => "publication unavailable",
        })
    }
}
impl std::error::Error for PublicationError {}

/// Storage port for fenced publication and rejection.
pub trait Publisher: Sync {
    /// Publish a fenced run, returning its durable result or a sanitized error.
    fn publish(
        &self,
        request: &PublicationRequest<'_>,
    ) -> impl Future<Output = Result<PublicationOutcome, PublicationError>> + Send;
    /// Finalize a fenced run without moving the current-version pointer.
    fn reject(
        &self,
        request: &RejectionRequest<'_>,
    ) -> impl Future<Output = Result<(), PublicationError>> + Send;
}

fn nonempty(value: &str) -> bool {
    !value.trim().is_empty()
}
pub(crate) fn bounded_id(value: &str) -> bool {
    nonempty(value) && value.len() <= MAX_ID_BYTES
}
fn micros(value: i64) -> bool {
    value.unsigned_abs() <= MAX_SAFE_MICROS as u64
}
fn validate_run(run: RunIdentity<'_>) -> bool {
    run.attempt >= 1
        && run.fence >= 1
        && bounded_id(run.job_id)
        && bounded_id(run.run_id)
        && nonempty(run.lease_owner)
}
fn validate_observation(o: ObservationRecord<'_>) -> bool {
    bounded_id(o.observation_id)
        && nonempty(o.source_id)
        && nonempty(o.partition_key)
        && micros(o.retrieved_at_micros)
        && o.source_published_at_micros.is_none_or(micros)
        && o.validator.is_none_or(nonempty)
}

/// Validate a publication before an adapter opens a transaction.
pub fn validate_publication(request: &PublicationRequest<'_>) -> Result<(), PublicationError> {
    if !validate_run(request.run)
        || request.expected_generation < 0
        || !validate_observation(request.observation)
        || !micros(request.checked_at_micros)
        || !micros(request.version.first_retrieved_at_micros)
        || request
            .version
            .first_source_published_at_micros
            .is_some_and(|value| !micros(value))
        || !nonempty(request.version.schema_algorithm)
        || !nonempty(request.version.canonical_schema_json)
        || !nonempty(request.version.source_attribution)
        || !nonempty(request.version.source_license)
        || !nonempty(request.version.transform_revision)
        || !nonempty(request.version.canonical_identity_preimage_json)
        || !nonempty(request.version.first_publication_manifest_json)
        || !nonempty(request.quality_checks_json)
        || !bounded_id(request.event_id)
        || !nonempty(request.logical_manifest_url)
        || request.artifacts.len() > MAX_ARTIFACTS
    {
        return Err(PublicationError::InvalidRequest);
    }
    let mut blobs = BTreeSet::new();
    if request.blobs.iter().any(|blob| {
        blob.size_bytes < 0 || !nonempty(blob.storage_key) || !blobs.insert(blob.sha256)
    }) {
        return Err(PublicationError::InvalidRequest);
    }
    let mut keys = BTreeSet::new();
    let mut referenced = BTreeSet::new();
    let mut normalized = false;
    for artifact in request.artifacts {
        if artifact.ordinal < 0
            || artifact.row_count < 0
            || !nonempty(artifact.partition_key)
            || !keys.insert((artifact.role, artifact.ordinal))
            || !blobs.contains(&artifact.sha256)
        {
            return Err(PublicationError::InvalidRequest);
        }
        normalized |= artifact.role == ArtifactRole::Normalized;
        referenced.insert(artifact.sha256);
    }
    if !normalized {
        return Err(PublicationError::InvalidRequest);
    }
    if let Some(hash) = request.observation.raw_blob_sha256 {
        if !blobs.contains(&hash) {
            return Err(PublicationError::InvalidRequest);
        }
        referenced.insert(hash);
    }
    if referenced != blobs {
        return Err(PublicationError::InvalidRequest);
    }
    Ok(())
}

/// Validate a rejection before an adapter opens a transaction.
pub fn validate_rejection(request: &RejectionRequest<'_>) -> Result<(), PublicationError> {
    if !validate_run(request.run)
        || !validate_observation(request.observation)
        || !nonempty(request.error_code)
        || !nonempty(request.quality_checks_json)
        || !micros(request.checked_at_micros)
    {
        return Err(PublicationError::InvalidRequest);
    }
    match (request.observation.raw_blob_sha256, request.blob) {
        (None, None) => Ok(()),
        (Some(hash), Some(blob))
            if hash == blob.sha256 && blob.size_bytes >= 0 && nonempty(blob.storage_key) =>
        {
            Ok(())
        }
        _ => Err(PublicationError::InvalidRequest),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn hash(value: u8) -> Hash {
        [value; 32]
    }
    fn valid() -> PublicationRequest<'static> {
        static BLOBS: [BlobRecord<'static>; 1] = [BlobRecord {
            sha256: [1; 32],
            size_bytes: 0,
            storage_key: "key",
        }];
        static ARTIFACTS: [VersionArtifactRecord<'static>; 1] = [VersionArtifactRecord {
            role: ArtifactRole::Normalized,
            ordinal: 0,
            sha256: [1; 32],
            partition_key: "partition",
            row_count: 0,
        }];
        PublicationRequest {
            run: RunIdentity {
                dataset_id: DatasetId::new("test").unwrap(),
                job_id: "job",
                run_id: "run",
                attempt: 1,
                fence: 1,
                lease_owner: "worker",
            },
            expected_generation: 0,
            version: VersionRecord {
                version_id: VersionId::new("version").unwrap(),
                schema_fingerprint: hash(2),
                schema_algorithm: "algorithm",
                canonical_schema_json: "{}",
                source_attribution: "attribution",
                source_license: "license",
                transform_revision: "transform",
                first_retrieved_at_micros: 0,
                first_source_published_at_micros: None,
                canonical_identity_preimage_json: "{}",
                first_publication_manifest_json: "{}",
                snapshot_fingerprint: hash(3),
            },
            blobs: &BLOBS,
            artifacts: &ARTIFACTS,
            observation: ObservationRecord {
                observation_id: "observation",
                source_id: "source",
                partition_key: "partition",
                retrieved_at_micros: 0,
                source_published_at_micros: None,
                validator: None,
                raw_blob_sha256: None,
            },
            quality_checks_json: "{}",
            checked_at_micros: 0,
            event_id: "event",
            logical_manifest_url: "url",
        }
    }
    fn invalid(request: PublicationRequest<'_>) {
        assert_eq!(
            validate_publication(&request),
            Err(PublicationError::InvalidRequest)
        );
    }
    fn invalid_parts(
        blobs: &[BlobRecord<'_>],
        artifacts: &[VersionArtifactRecord<'_>],
        raw_blob_sha256: Option<Hash>,
    ) {
        let mut request = valid();
        request.blobs = blobs;
        request.artifacts = artifacts;
        request.observation.raw_blob_sha256 = raw_blob_sha256;
        invalid(request);
    }
    #[test]
    fn publication_validation_covers_scalar_branches() {
        assert!(validate_publication(&valid()).is_ok());
        let mut r = valid();
        r.expected_generation = -1;
        invalid(r);
        let mut r = valid();
        r.run.attempt = 0;
        invalid(r);
        let mut r = valid();
        r.run.fence = 0;
        invalid(r);
        let mut r = valid();
        r.run.job_id = "";
        invalid(r);
        let mut r = valid();
        r.run.run_id = "";
        invalid(r);
        let mut r = valid();
        r.run.lease_owner = "";
        invalid(r);
        let mut r = valid();
        r.observation.observation_id = "";
        invalid(r);
        let mut r = valid();
        r.observation.source_id = "";
        invalid(r);
        let mut r = valid();
        r.observation.partition_key = "";
        invalid(r);
        let mut r = valid();
        r.observation.validator = Some("");
        invalid(r);
        let mut r = valid();
        r.version.schema_algorithm = "";
        invalid(r);
        let mut r = valid();
        r.version.canonical_schema_json = "";
        invalid(r);
        let mut r = valid();
        r.version.source_attribution = "";
        invalid(r);
        let mut r = valid();
        r.version.source_license = "";
        invalid(r);
        let mut r = valid();
        r.version.transform_revision = "";
        invalid(r);
        let mut r = valid();
        r.version.canonical_identity_preimage_json = "";
        invalid(r);
        let mut r = valid();
        r.version.first_publication_manifest_json = "";
        invalid(r);
        let mut r = valid();
        r.quality_checks_json = "";
        invalid(r);
        let mut r = valid();
        r.event_id = "";
        invalid(r);
        let mut r = valid();
        r.logical_manifest_url = "";
        invalid(r);
        let mut r = valid();
        r.observation.retrieved_at_micros = MAX_SAFE_MICROS + 1;
        invalid(r);
        let mut r = valid();
        r.observation.source_published_at_micros = Some(MAX_SAFE_MICROS + 1);
        invalid(r);
        let mut r = valid();
        r.checked_at_micros = MAX_SAFE_MICROS + 1;
        invalid(r);
        let mut r = valid();
        r.version.first_retrieved_at_micros = MAX_SAFE_MICROS + 1;
        invalid(r);
        let mut r = valid();
        r.version.first_source_published_at_micros = Some(MAX_SAFE_MICROS + 1);
        invalid(r);
        let long = "x".repeat(MAX_ID_BYTES + 1);
        let mut r = valid();
        r.run.job_id = &long;
        invalid(r);
        let mut r = valid();
        r.run.run_id = &long;
        invalid(r);
        let mut r = valid();
        r.observation.observation_id = &long;
        invalid(r);
        let mut r = valid();
        r.event_id = &long;
        invalid(r);
    }
    #[test]
    fn publication_validation_covers_collections() {
        let blob = BlobRecord {
            sha256: hash(1),
            size_bytes: 0,
            storage_key: "key",
        };
        let raw = VersionArtifactRecord {
            role: ArtifactRole::Raw,
            ordinal: 0,
            sha256: hash(1),
            partition_key: "p",
            row_count: 0,
        };
        let normalized = VersionArtifactRecord {
            role: ArtifactRole::Normalized,
            ..raw
        };
        invalid_parts(&[blob, blob], &[normalized], None);
        invalid_parts(
            &[BlobRecord {
                size_bytes: -1,
                ..blob
            }],
            &[normalized],
            None,
        );
        invalid_parts(
            &[BlobRecord {
                storage_key: "",
                ..blob
            }],
            &[normalized],
            None,
        );
        invalid_parts(&[blob], &[raw], None);
        invalid_parts(
            &[blob],
            &[VersionArtifactRecord {
                sha256: hash(9),
                ..normalized
            }],
            None,
        );
        invalid_parts(
            &[blob],
            &[VersionArtifactRecord {
                ordinal: -1,
                ..normalized
            }],
            None,
        );
        invalid_parts(
            &[blob],
            &[VersionArtifactRecord {
                row_count: -1,
                ..normalized
            }],
            None,
        );
        invalid_parts(
            &[blob],
            &[VersionArtifactRecord {
                partition_key: "",
                ..normalized
            }],
            None,
        );
        invalid_parts(&[blob], &[normalized, normalized], None);
        let blobs = [
            blob,
            BlobRecord {
                sha256: hash(2),
                size_bytes: 0,
                storage_key: "other",
            },
        ];
        invalid_parts(&blobs, &[normalized], None);
        invalid_parts(&[blob], &[normalized], Some(hash(2)));
        let artifacts = vec![normalized; MAX_ARTIFACTS + 1];
        invalid_parts(&[blob], &artifacts, None);
    }
    #[test]
    fn rejection_validation_matrix() {
        let base = valid();
        let mut r = RejectionRequest {
            run: base.run,
            status: RejectionStatus::Failed,
            error_code: "error",
            observation: base.observation,
            blob: None,
            quality_checks_json: "{}",
            checked_at_micros: 0,
        };
        assert!(validate_rejection(&r).is_ok());
        r.observation.raw_blob_sha256 = Some(hash(1));
        r.blob = Some(BlobRecord {
            sha256: hash(1),
            size_bytes: 0,
            storage_key: "key",
        });
        assert!(validate_rejection(&r).is_ok());
        r.blob = Some(BlobRecord {
            sha256: hash(2),
            size_bytes: 0,
            storage_key: "key",
        });
        assert_eq!(
            validate_rejection(&r),
            Err(PublicationError::InvalidRequest)
        );
        r.observation.raw_blob_sha256 = Some(hash(1));
        r.blob = None;
        assert_eq!(
            validate_rejection(&r),
            Err(PublicationError::InvalidRequest)
        );
        r.observation.raw_blob_sha256 = None;
        r.blob = Some(BlobRecord {
            sha256: hash(1),
            size_bytes: 0,
            storage_key: "key",
        });
        assert_eq!(
            validate_rejection(&r),
            Err(PublicationError::InvalidRequest)
        );
        r.observation.raw_blob_sha256 = Some(hash(1));
        r.blob = Some(BlobRecord {
            sha256: hash(1),
            size_bytes: -1,
            storage_key: "key",
        });
        assert_eq!(
            validate_rejection(&r),
            Err(PublicationError::InvalidRequest)
        );
    }
}

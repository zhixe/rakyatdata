#[cfg(feature = "staging")]
use std::{fs, sync::OnceLock};
use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use rakyatdata_artifacts::{Artifact, LocalArtifactStore, StoreLimits};
use rakyatdata_core::{catalogue::get_dataset, domain::DatasetId};
use rakyatdata_metadata::{PgCatalogueReader, PgSnapshotReader};
use rakyatdata_sources::blood_donations::{BloodDonation, DecodeLimits, decode_blood_donations};
#[cfg(feature = "staging")]
use rakyatdata_sources::cpi::{CpiRow, decode_cpi};
#[cfg(feature = "staging")]
use rakyatdata_sources::dosm::{GdpRow, PopulationRow, decode_gdp, decode_population};
use serde::Serialize;
use sha2::{Digest, Sha256};

use sqlx::PgPool;
use tokio::sync::Semaphore;

use super::{PersistedRecordQuery, Provenance, read_provenance};
use crate::ApiError;

pub(super) const PUBLIC_LICENSE: &str = "CC-BY-4.0";

#[derive(Clone, Copy)]
pub(super) enum Dataset {
    BloodDonations,
    #[cfg(feature = "staging")]
    CpiHeadline,
    #[cfg(feature = "staging")]
    GdpQuarterlyNominal,
    #[cfg(feature = "staging")]
    PopulationMalaysia,
}

impl Dataset {
    pub(super) fn id(self) -> &'static str {
        match self {
            Self::BloodDonations => "blood_donations",
            #[cfg(feature = "staging")]
            Self::CpiHeadline => "cpi_headline",
            #[cfg(feature = "staging")]
            Self::GdpQuarterlyNominal => "gdp_qtr_nominal",
            #[cfg(feature = "staging")]
            Self::PopulationMalaysia => "population_malaysia",
        }
    }

    pub(super) fn public_source(self) -> &'static str {
        match self {
            Self::BloodDonations => "https://data.gov.my/data-catalogue/blood_donations",
            #[cfg(feature = "staging")]
            Self::CpiHeadline => "https://open.dosm.gov.my/data-catalogue/cpi_headline",
            #[cfg(feature = "staging")]
            Self::GdpQuarterlyNominal => "https://open.dosm.gov.my/data-catalogue/gdp_qtr_nominal",
            #[cfg(feature = "staging")]
            Self::PopulationMalaysia => {
                "https://open.dosm.gov.my/data-catalogue/population_malaysia"
            }
        }
    }

    pub(super) fn publisher(self) -> &'static str {
        match self {
            Self::BloodDonations => "Ministry of Health Malaysia and National Blood Centre",
            #[cfg(feature = "staging")]
            Self::CpiHeadline | Self::GdpQuarterlyNominal | Self::PopulationMalaysia => {
                "Department of Statistics Malaysia"
            }
        }
    }
}
const DECODE_LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 8 * 1024 * 1024,
    max_footer_bytes: 1024 * 1024,
    max_uncompressed_bytes: 32 * 1024 * 1024,
    max_row_groups: 256,
    max_rows: 200_000,
};
const STORE_LIMITS: StoreLimits = StoreLimits {
    max_artifact_bytes: DECODE_LIMITS.max_file_bytes as u64,
    max_store_bytes: 16 * DECODE_LIMITS.max_file_bytes as u64,
    max_entries: 1024,
};

pub(super) struct Cursor<'a> {
    pub(super) version: &'a str,
    pub(super) offset: usize,
}

impl<'a> Cursor<'a> {
    pub(super) fn parse(value: &'a str) -> Option<Self> {
        let (version, offset) = value.split_once('.')?;
        if !is_version_digest(version)
            || offset.is_empty()
            || offset.len() > 6
            || offset.starts_with('0')
            || !offset.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        let offset = offset.parse().ok()?;
        (offset <= DECODE_LIMITS.max_rows).then_some(Self { version, offset })
    }
}

pub(super) fn is_version_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Serialize)]
#[serde(untagged)]
enum Record {
    BloodDonations {
        date: String,
        blood_type: &'static str,
        donations: i64,
    },
    #[cfg(feature = "staging")]
    CpiHeadline {
        date: String,
        division: &'static str,
        index: Option<f64>,
    },
    #[cfg(feature = "staging")]
    GdpQuarterlyNominal {
        series: &'static str,
        date: String,
        value: f64,
    },
    #[cfg(feature = "staging")]
    PopulationMalaysia {
        date: String,
        sex: &'static str,
        age: &'static str,
        ethnicity: &'static str,
        population: f64,
    },
}

pub(super) enum VerifiedRows {
    BloodDonations(Vec<BloodDonation>),
    #[cfg(feature = "staging")]
    CpiHeadline(Vec<CpiRow>),
    #[cfg(feature = "staging")]
    GdpQuarterlyNominal(Vec<GdpRow>),
    #[cfg(feature = "staging")]
    PopulationMalaysia(Vec<PopulationRow>),
}

impl VerifiedRows {
    fn len(&self) -> usize {
        match self {
            Self::BloodDonations(rows) => rows.len(),
            #[cfg(feature = "staging")]
            Self::CpiHeadline(rows) => rows.len(),
            #[cfg(feature = "staging")]
            Self::GdpQuarterlyNominal(rows) => rows.len(),
            #[cfg(feature = "staging")]
            Self::PopulationMalaysia(rows) => rows.len(),
        }
    }

    fn page(&self, range: std::ops::Range<usize>) -> Vec<Record> {
        match self {
            Self::BloodDonations(rows) => rows[range]
                .iter()
                .map(|row| Record::BloodDonations {
                    date: row.date.to_string(),
                    blood_type: row.blood_type.as_str(),
                    donations: row.donations,
                })
                .collect(),
            #[cfg(feature = "staging")]
            Self::CpiHeadline(rows) => rows[range]
                .iter()
                .map(|row| Record::CpiHeadline {
                    date: row.date.to_string(),
                    division: row.division.as_str(),
                    index: row.index,
                })
                .collect(),
            #[cfg(feature = "staging")]
            Self::GdpQuarterlyNominal(rows) => rows[range]
                .iter()
                .map(|row| Record::GdpQuarterlyNominal {
                    series: row.series,
                    date: row.date.to_string(),
                    value: row.value,
                })
                .collect(),
            #[cfg(feature = "staging")]
            Self::PopulationMalaysia(rows) => rows[range]
                .iter()
                .map(|row| Record::PopulationMalaysia {
                    date: row.date.to_string(),
                    sex: row.sex,
                    age: row.age,
                    ethnicity: row.ethnicity,
                    population: row.population,
                })
                .collect(),
        }
    }
}

#[derive(Serialize)]
pub(super) struct Page {
    data: Vec<Record>,
    next_cursor: Option<String>,
    metadata: Provenance,
}

pub(super) async fn read_page(
    kind: Dataset,
    pool: Option<&PgPool>,
    source: Arc<RecordSource>,
    reads: &Arc<Semaphore>,
    query: &PersistedRecordQuery,
) -> Result<Page, ApiError> {
    let invalid_query = || ApiError::InvalidRequest("Invalid record query");
    let cursor = query
        .cursor
        .as_deref()
        .map(|value| Cursor::parse(value).ok_or_else(invalid_query))
        .transpose()?;
    let pool = pool.ok_or(ApiError::Unavailable)?;
    let catalogue = PgCatalogueReader::new(pool.clone());
    let dataset = get_dataset(&catalogue, kind.id()).await?;
    if !dataset.enabled {
        return Err(ApiError::DatasetDisabled);
    }
    if let (Some(version), Some(cursor)) = (query.version.as_deref(), &cursor)
        && version != cursor.version
    {
        return Err(ApiError::SnapshotConflict);
    }

    let dataset_id = DatasetId::new(kind.id()).expect("registry dataset ID");
    let snapshot = PgSnapshotReader::new(pool.clone())
        .current(dataset_id)
        .await
        .map_err(|_| ApiError::Unavailable)?
        .ok_or(ApiError::Unavailable)?;
    if !is_version_digest(&snapshot.version_id) {
        return Err(ApiError::Unavailable);
    }
    if cursor
        .as_ref()
        .is_some_and(|cursor| cursor.version != snapshot.version_id)
    {
        return Err(ApiError::SnapshotConflict);
    }
    if query
        .version
        .as_deref()
        .is_some_and(|version| version != snapshot.version_id)
    {
        return Err(ApiError::NotFound);
    }
    let [receipt] = snapshot.artifacts.as_slice() else {
        return Err(ApiError::Unavailable);
    };
    let row_count = usize::try_from(receipt.row_count).map_err(|_| ApiError::Unavailable)?;
    if receipt.partition_key != "national"
        || !(1..=DECODE_LIMITS.max_rows).contains(&row_count)
        || receipt.size_bytes > STORE_LIMITS.max_artifact_bytes
    {
        return Err(ApiError::Unavailable);
    }
    let start = cursor.map_or(0, |cursor| cursor.offset);
    if start >= row_count {
        return Err(invalid_query());
    }
    let end = (start + usize::from(query.limit)).min(row_count);
    let metadata = read_provenance(pool, kind.id(), snapshot.version_id).await?;
    if metadata.source != kind.public_source()
        || metadata.publisher.trim().is_empty()
        || metadata.license != PUBLIC_LICENSE
        || (source.is_deployment() && metadata.publisher != kind.publisher())
    {
        return Err(ApiError::Unavailable);
    }

    let artifact = Artifact {
        sha256: receipt.sha256,
        size_bytes: receipt.size_bytes,
    };
    let permit = reads
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::Unavailable)?;
    let data = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        source.records(kind, artifact, row_count, start..end)
    })
    .await
    .map_err(|_| ApiError::Unavailable)??;
    let next_cursor = (end < row_count).then(|| format!("{}.{end}", metadata.version_id));
    Ok(Page {
        data,
        next_cursor,
        metadata,
    })
}

pub(super) enum RecordSource {
    PrivateStore(PathBuf),
    #[cfg(feature = "staging")]
    Deployment {
        path: PathBuf,
        verified: OnceLock<(Artifact, VerifiedRows)>,
    },
}

impl RecordSource {
    fn is_deployment(&self) -> bool {
        match self {
            Self::PrivateStore(_) => false,
            #[cfg(feature = "staging")]
            Self::Deployment { .. } => true,
        }
    }

    fn records(
        &self,
        kind: Dataset,
        artifact: Artifact,
        row_count: usize,
        range: std::ops::Range<usize>,
    ) -> Result<Vec<Record>, ApiError> {
        match self {
            Self::PrivateStore(directory) => {
                let rows = decode_rows(
                    kind,
                    open_private(directory, artifact)?,
                    artifact,
                    row_count,
                )?;
                Ok(rows.page(range))
            }
            #[cfg(feature = "staging")]
            Self::Deployment { path, verified } => {
                if verified.get().is_none() {
                    let metadata = fs::symlink_metadata(path).map_err(|_| ApiError::Unavailable)?;
                    if !metadata.is_file() || metadata.len() != artifact.size_bytes {
                        return Err(ApiError::Unavailable);
                    }
                    let file = File::open(path).map_err(|_| ApiError::Unavailable)?;
                    let metadata = file.metadata().map_err(|_| ApiError::Unavailable)?;
                    if !metadata.is_file() || metadata.len() != artifact.size_bytes {
                        return Err(ApiError::Unavailable);
                    }
                    let rows = decode_rows(kind, file, artifact, row_count)?;
                    let _ = verified.set((artifact, rows));
                }
                let (cached_artifact, rows) = verified.get().ok_or(ApiError::Unavailable)?;
                if *cached_artifact != artifact || rows.len() != row_count {
                    return Err(ApiError::Unavailable);
                }
                Ok(rows.page(range))
            }
        }
    }
}

fn open_private(directory: &Path, artifact: Artifact) -> Result<File, ApiError> {
    let store =
        LocalArtifactStore::new(directory, STORE_LIMITS).map_err(|_| ApiError::Unavailable)?;
    store
        .open_verified(artifact)
        .map_err(|_| ApiError::Unavailable)
}

fn decode_rows(
    kind: Dataset,
    file: File,
    artifact: Artifact,
    row_count: usize,
) -> Result<VerifiedRows, ApiError> {
    let mut bytes = Vec::new();
    file.take(artifact.size_bytes + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ApiError::Unavailable)?;
    if bytes.len() as u64 != artifact.size_bytes
        || <[u8; 32]>::from(Sha256::digest(&bytes)) != artifact.sha256
    {
        return Err(ApiError::Unavailable);
    }
    let bytes = Bytes::from(bytes);
    let rows = match kind {
        Dataset::BloodDonations => {
            let rows =
                decode_blood_donations(bytes, DECODE_LIMITS).map_err(|_| ApiError::Unavailable)?;
            verify_order(&rows, |row| (row.date, row.blood_type.as_str()))?;
            VerifiedRows::BloodDonations(rows)
        }
        #[cfg(feature = "staging")]
        Dataset::CpiHeadline => {
            let rows = decode_cpi(bytes, DECODE_LIMITS).map_err(|_| ApiError::Unavailable)?;
            verify_order(&rows, |row| (row.date, row.division.as_str()))?;
            VerifiedRows::CpiHeadline(rows)
        }
        #[cfg(feature = "staging")]
        Dataset::GdpQuarterlyNominal => {
            let rows = decode_gdp(bytes, DECODE_LIMITS).map_err(|_| ApiError::Unavailable)?;
            verify_order(&rows, |row| (row.date, row.series))?;
            VerifiedRows::GdpQuarterlyNominal(rows)
        }
        #[cfg(feature = "staging")]
        Dataset::PopulationMalaysia => {
            let rows =
                decode_population(bytes, DECODE_LIMITS).map_err(|_| ApiError::Unavailable)?;
            verify_order(&rows, |row| (row.date, row.sex, row.age, row.ethnicity))?;
            VerifiedRows::PopulationMalaysia(rows)
        }
    };
    if rows.len() != row_count {
        return Err(ApiError::Unavailable);
    }
    Ok(rows)
}

fn verify_order<T, K: Ord>(rows: &[T], key: impl Fn(&T) -> K) -> Result<(), ApiError> {
    if rows.windows(2).any(|pair| key(&pair[0]) >= key(&pair[1])) {
        return Err(ApiError::Unavailable);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const VERSION: &str = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

    #[test]
    fn cursors_require_a_digest_and_canonical_bounded_offset() {
        for offset in [1, 200_000] {
            let value = format!("{VERSION}.{offset}");
            let cursor = Cursor::parse(&value).unwrap();
            assert_eq!(cursor.version, VERSION);
            assert_eq!(cursor.offset, offset);
        }
        for offset in ["", "0", "01", "+1", "-1", "200001", "1000000", "1.2", " 1"] {
            assert!(Cursor::parse(&format!("{VERSION}.{offset}")).is_none());
        }
        for version in [
            VERSION.to_ascii_uppercase(),
            VERSION[..63].to_owned(),
            "g".repeat(64),
        ] {
            assert!(Cursor::parse(&format!("{version}.1")).is_none());
        }
    }
}

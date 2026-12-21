use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
};

use rakyatdata_core::domain::DatasetId;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use url::Url;

use super::super::{
    PersistedRecordQuery, Provenance,
    national_records::{Cursor, is_version_digest},
};
use super::DATASETS;
use crate::{ApiError, PublicDataset, UNKNOWN_FRESHNESS, representation::sha256};

pub(super) const MAX_DATASETS: usize = 128;
const MAX_MANIFEST_BYTES: usize = 256 * 1024;
const MAX_ARTIFACT_BYTES: usize = 4 * 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 64 * 1024 * 1024;
const MAX_ROWS: usize = 50_000;
const MAX_ROW_BYTES: usize = 2048;
const PUBLISHER: &str = "Department of Statistics Malaysia";
const LICENSE: &str = "CC-BY-4.0";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    format: u8,
    datasets: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    id: String,
    title: String,
    source: String,
    source_url: String,
    raw_sha256: String,
    sha256: String,
    size_bytes: usize,
    row_count: usize,
    version_id: String,
}

pub(super) struct Bundle {
    directory: PathBuf,
    entries: BTreeMap<String, Entry>,
}

impl Bundle {
    pub(super) fn load(directory: PathBuf) -> Result<Option<Self>, ApiError> {
        let path = directory.join("manifest.json");
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(ApiError::Unavailable),
        };
        if !metadata.is_file() || metadata.len() > MAX_MANIFEST_BYTES as u64 {
            return Err(ApiError::Unavailable);
        }
        let bytes = read_file(&path, metadata.len() as usize)?;
        let manifest: Manifest =
            serde_json::from_slice(&bytes).map_err(|_| ApiError::Unavailable)?;
        if manifest.format != 1 || !(1..=MAX_DATASETS).contains(&manifest.datasets.len()) {
            return Err(ApiError::Unavailable);
        }

        let mut entries = BTreeMap::new();
        let mut total_bytes = 0;
        for entry in manifest.datasets {
            if !entry.valid() {
                return Err(ApiError::Unavailable);
            }
            total_bytes += entry.size_bytes;
            if total_bytes > MAX_TOTAL_BYTES || entries.insert(entry.id.clone(), entry).is_some() {
                return Err(ApiError::Unavailable);
            }
        }
        Ok(Some(Self { directory, entries }))
    }

    pub(super) fn entry(&self, id: &str) -> Option<&Entry> {
        self.entries.get(id)
    }

    pub(super) fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.entries.values()
    }

    pub(super) fn read_page(&self, id: &str, start: usize, end: usize) -> Result<Page, ApiError> {
        let entry = self.entry(id).ok_or(ApiError::NotFound)?;
        let path = self.directory.join(format!("{id}.ndjson"));
        let bytes = read_file(&path, entry.size_bytes)?;
        if sha256(&bytes) != entry.sha256 {
            return Err(ApiError::Unavailable);
        }
        let bytes = bytes.strip_suffix(b"\n").ok_or(ApiError::Unavailable)?;
        let mut data = Vec::with_capacity(end - start);
        let mut rows = 0;
        for (index, line) in bytes.split(|byte| *byte == b'\n').enumerate() {
            if index >= entry.row_count
                || !(2..=MAX_ROW_BYTES).contains(&line.len())
                || !line.starts_with(b"{")
                || !line.ends_with(b"}")
            {
                return Err(ApiError::Unavailable);
            }
            let parsed: &RawValue =
                serde_json::from_slice(line).map_err(|_| ApiError::Unavailable)?;
            if (start..end).contains(&index) {
                data.push(parsed.to_owned());
            }
            rows += 1;
        }
        if rows != entry.row_count {
            return Err(ApiError::Unavailable);
        }
        Ok(Page {
            data,
            next_cursor: (end < rows).then(|| format!("{}.{end}", entry.version_id)),
            metadata: Provenance {
                dataset_id: entry.id.clone(),
                version_id: entry.version_id.clone(),
                source: entry.source.clone(),
                publisher: PUBLISHER.to_owned(),
                license: LICENSE.to_owned(),
                freshness: UNKNOWN_FRESHNESS,
            },
        })
    }
}

impl Entry {
    fn valid(&self) -> bool {
        DatasetId::new(&self.id).is_ok()
            && DATASETS.iter().all(|(typed, _)| typed.id() != self.id)
            && !self.title.trim().is_empty()
            && self.title.len() <= 512
            && !self.title.chars().any(char::is_control)
            && self.source == format!("https://data.gov.my/data-catalogue/{}", self.id)
            && valid_source_url(&self.source_url)
            && is_version_digest(&self.raw_sha256)
            && is_version_digest(&self.sha256)
            && (1..=MAX_ROWS).contains(&self.row_count)
            && (1..=MAX_ARTIFACT_BYTES).contains(&self.size_bytes)
            && self.version_id
                == sha256(
                    format!("rakyatdata.dosm.ndjson.v1\n{}\n{}\n", self.id, self.sha256).as_bytes(),
                )
    }

    pub(super) fn catalogue(&self) -> PublicDataset {
        PublicDataset {
            id: self.id.clone(),
            publisher: PUBLISHER.to_owned(),
            source: self.source.clone(),
            license: Some(LICENSE.to_owned()),
            enabled: true,
            current_version: Some(self.version_id.clone()),
            agency_ids: vec!["dosm".to_owned()],
            title: Some(self.title.clone()),
            row_count: Some(self.row_count),
        }
    }

    pub(super) fn page_range(
        &self,
        query: &PersistedRecordQuery,
    ) -> Result<(usize, usize), ApiError> {
        let invalid = || ApiError::InvalidRequest("Invalid record query");
        let cursor = query
            .cursor
            .as_deref()
            .map(|value| Cursor::parse(value).ok_or_else(invalid))
            .transpose()?;
        if cursor.as_ref().is_some_and(|cursor| {
            cursor.version != self.version_id
                || query
                    .version
                    .as_deref()
                    .is_some_and(|version| version != cursor.version)
        }) {
            return Err(ApiError::SnapshotConflict);
        }
        if query
            .version
            .as_ref()
            .is_some_and(|version| version != &self.version_id)
        {
            return Err(ApiError::NotFound);
        }
        let start = cursor.map_or(0, |cursor| cursor.offset);
        if start >= self.row_count {
            return Err(invalid());
        }
        Ok((
            start,
            (start + usize::from(query.limit)).min(self.row_count),
        ))
    }
}

fn valid_source_url(value: &str) -> bool {
    Url::parse(value).is_ok_and(|url| {
        url.scheme() == "https"
            && matches!(
                url.host_str(),
                Some("storage.dosm.gov.my" | "storage.data.gov.my")
            )
            && url.username().is_empty()
            && url.password().is_none()
            && url.port().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path().ends_with(".parquet")
    })
}

fn read_file(path: &Path, size: usize) -> Result<Vec<u8>, ApiError> {
    let metadata = fs::symlink_metadata(path).map_err(|_| ApiError::Unavailable)?;
    if !metadata.is_file() || metadata.len() != size as u64 {
        return Err(ApiError::Unavailable);
    }
    let file = File::open(path).map_err(|_| ApiError::Unavailable)?;
    let metadata = file.metadata().map_err(|_| ApiError::Unavailable)?;
    if !metadata.is_file() || metadata.len() != size as u64 {
        return Err(ApiError::Unavailable);
    }
    let mut bytes = Vec::with_capacity(size);
    file.take(size as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ApiError::Unavailable)?;
    if bytes.len() != size {
        return Err(ApiError::Unavailable);
    }
    Ok(bytes)
}

#[derive(Serialize)]
pub(super) struct Page {
    data: Vec<Box<RawValue>>,
    next_cursor: Option<String>,
    metadata: Provenance,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ID: &str = "dosm_test";

    fn create_bundle(directory: &Path, bytes: &[u8], destination_id: &str) {
        let digest = sha256(bytes);
        let version =
            sha256(format!("rakyatdata.dosm.ndjson.v1\n{destination_id}\n{digest}\n").as_bytes());
        let manifest = json!({"format": 1, "datasets": [{
            "id": destination_id, "title": "Synthetic DOSM test",
            "source": format!("https://data.gov.my/data-catalogue/{destination_id}"),
            "source_url": "https://storage.dosm.gov.my/test/data.parquet",
            "raw_sha256": "1".repeat(64), "sha256": digest, "size_bytes": bytes.len(),
            "row_count": 2, "version_id": version,
        }]});
        fs::write(directory.join("manifest.json"), manifest.to_string()).unwrap();
        fs::write(directory.join(format!("{ID}.ndjson")), bytes).unwrap();
    }

    #[test]
    fn validates_the_entire_artifact_and_rejects_typed_dataset_shadows() {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "rakyatdata-bulk-{}-{timestamp}",
            std::process::id()
        ));
        fs::create_dir(&directory).unwrap();
        assert!(Bundle::load(directory.clone()).ok().flatten().is_none());

        let bytes = b"{\"count\":18446744073709551616}\n{\"count\":3}\n";
        create_bundle(&directory, bytes, ID);
        let bundle = Bundle::load(directory.clone()).ok().flatten().unwrap();
        let first = bundle.read_page(ID, 0, 1).ok().unwrap();
        assert_eq!(first.data[0].get(), "{\"count\":18446744073709551616}");
        assert!(first.next_cursor.is_some());
        assert!(
            bundle
                .read_page(ID, 1, 2)
                .ok()
                .unwrap()
                .next_cursor
                .is_none()
        );

        fs::write(
            directory.join(format!("{ID}.ndjson")),
            vec![b'x'; bytes.len()],
        )
        .unwrap();
        assert!(matches!(
            bundle.read_page(ID, 0, 1),
            Err(ApiError::Unavailable)
        ));

        create_bundle(&directory, b"{\"count\":1}\n[2]\n", ID);
        let bundle = Bundle::load(directory.clone()).ok().flatten().unwrap();
        assert!(matches!(
            bundle.read_page(ID, 0, 1),
            Err(ApiError::Unavailable)
        ));

        create_bundle(&directory, bytes, "cpi_headline");
        assert!(matches!(
            Bundle::load(directory.clone()),
            Err(ApiError::Unavailable)
        ));
        fs::remove_file(directory.join("manifest.json")).unwrap();
        fs::remove_file(directory.join(format!("{ID}.ndjson"))).unwrap();
        fs::remove_dir(directory).unwrap();
    }
}

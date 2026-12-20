use std::{
    fs::{self, DirBuilder, File},
    io::Read,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::Path,
    sync::Arc,
};

use arrow_array::{Date32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use rakyatdata_artifacts::{Artifact, LocalArtifactStore, StoreLimits};
use rakyatdata_core::{
    domain::{DatasetId, VersionId},
    fingerprint::hex_digest,
    publication::{
        ArtifactRole, BlobRecord, ObservationRecord, PublicationOutcome, PublicationRequest,
        PublicationResult, Publisher, RunIdentity, VersionArtifactRecord, VersionRecord,
    },
};
use rakyatdata_metadata::{PgPublisher, PgSnapshotReader};
use rakyatdata_sources::{
    blood_donations::{BloodDonation, DecodeLimits, decode_blood_donations},
    blood_donations_snapshot::{PreparedSnapshot, SnapshotReceipt, prepare_blood_donations},
};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::PgPool;

use super::{connect_pool, verified_storage::Api, writer_pool};

const DATASET: &str = "blood_donations";
const SOURCE: &str = "moh_pdn_blood_donations";
const PARTITION: &str = "national";
const ATTRIBUTION: &str = "Ministry of Health Malaysia and National Blood Centre";
const LICENSE: &str = "CC-BY-4.0";
const PUBLIC_SOURCE: &str = "https://data.gov.my/data-catalogue/blood_donations";
const RECORDS_PATH: &str = "/v1/datasets/blood_donations/records";
const TEST_MANIFEST_URL: &str = "https://example.invalid/blood-donations/manifest";
const DECODE_LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 8 * 1024 * 1024,
    max_footer_bytes: 1024 * 1024,
    max_uncompressed_bytes: 32 * 1024 * 1024,
    max_row_groups: 256,
    max_rows: 200_000,
};
const STORE_LIMITS: StoreLimits = StoreLimits {
    max_artifact_bytes: DECODE_LIMITS.max_file_bytes as u64,
    max_store_bytes: 4 * DECODE_LIMITS.max_file_bytes as u64,
    max_entries: 32,
};
const SYNTHETIC_ROWS: [(i32, &str, i64); 4] =
    [(12, "all", 48), (11, "o", 13), (12, "a", 9), (12, "ab", 4)];

struct FixtureRun {
    job_id: &'static str,
    run_id: &'static str,
    observation_id: &'static str,
    event_id: &'static str,
    retrieved_at_micros: i64,
    expected_generation: i64,
}

const FIRST: FixtureRun = FixtureRun {
    job_id: "blood-donations-1",
    run_id: "run-blood-donations-1",
    observation_id: "obs-blood-donations-1",
    event_id: "event-blood-donations-1",
    retrieved_at_micros: 1_797_552_000_000_000,
    expected_generation: 0,
};
const SECOND: FixtureRun = FixtureRun {
    job_id: "blood-donations-2",
    run_id: "run-blood-donations-2",
    observation_id: "obs-blood-donations-2",
    event_id: "event-blood-donations-2",
    retrieved_at_micros: FIRST.retrieved_at_micros + 1_000_000,
    expected_generation: 1,
};

fn fixture_parquet(rows: &[(i32, &str, i64)]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("date", DataType::Date32, false),
        Field::new("blood_type", DataType::Utf8, false),
        Field::new("donations", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|row| row.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(bytes)
}

fn local_source(path: &Path) -> Bytes {
    let metadata = fs::metadata(path).expect("inspect selected fixture");
    assert!(metadata.is_file() && metadata.len() <= DECODE_LIMITS.max_file_bytes as u64);
    let file = File::open(path).expect("open selected fixture");
    let metadata = file.metadata().expect("inspect open fixture");
    assert!(metadata.is_file() && metadata.len() <= DECODE_LIMITS.max_file_bytes as u64);
    let mut bytes = Vec::new();
    file.take(DECODE_LIMITS.max_file_bytes as u64 + 1)
        .read_to_end(&mut bytes)
        .expect("read selected fixture");
    assert!(bytes.len() <= DECODE_LIMITS.max_file_bytes);
    Bytes::from(bytes)
}

struct VerifiedBlob {
    artifact: Artifact,
    storage_key: String,
}

impl VerifiedBlob {
    fn store(store: &LocalArtifactStore, bytes: &[u8], reported_hash: &str) -> Self {
        let artifact = store.put(bytes).unwrap();
        let hash = hex_digest(&artifact.sha256);
        assert_eq!(artifact.sha256, <[u8; 32]>::from(Sha256::digest(bytes)));
        assert_eq!(hash, reported_hash);
        assert_eq!(artifact.size_bytes, bytes.len() as u64);
        drop(store.open_verified(artifact).unwrap());
        Self {
            artifact,
            storage_key: format!("{}/{hash}", &hash[..2]),
        }
    }

    fn record(&self) -> BlobRecord<'_> {
        BlobRecord {
            sha256: self.artifact.sha256,
            size_bytes: i64::try_from(self.artifact.size_bytes).unwrap(),
            storage_key: &self.storage_key,
        }
    }
}

struct StoredCandidate<'a> {
    receipt: &'a SnapshotReceipt,
    raw: VerifiedBlob,
    normalized: VerifiedBlob,
    schema_hash: [u8; 32],
    identity_hash: [u8; 32],
    manifest: String,
}

impl<'a> StoredCandidate<'a> {
    fn new(store: &LocalArtifactStore, bytes: &[u8], prepared: &'a PreparedSnapshot) -> Self {
        let receipt = &prepared.receipt;
        let raw = VerifiedBlob::store(store, bytes, &receipt.raw_sha256);
        let normalized = VerifiedBlob::store(
            store,
            &prepared.normalized_parquet,
            &receipt.normalized_sha256,
        );
        assert_eq!(
            normalized.artifact.size_bytes,
            receipt.normalized_size_bytes as u64
        );
        let schema_hash = Sha256::digest(receipt.canonical_schema_json.as_bytes()).into();
        let identity_hash =
            Sha256::digest(receipt.canonical_identity_preimage_json.as_bytes()).into();
        assert_eq!(hex_digest(&schema_hash), receipt.schema_fingerprint);
        assert_eq!(hex_digest(&identity_hash), receipt.version_id);
        let manifest = json!({
            "input_pins": [],
            "raw_blob_hashes": [receipt.raw_sha256],
            "normalized_blob_hashes": [receipt.normalized_sha256],
            "source": receipt.source_url,
            "source_id": receipt.source_id,
            "attribution": receipt.attribution,
            "attribution_url": receipt.attribution_url,
            "license": receipt.license,
            "license_url": receipt.license_url,
        })
        .to_string();
        Self {
            receipt,
            raw,
            normalized,
            schema_hash,
            identity_hash,
            manifest,
        }
    }

    async fn publish(&self, publisher: &PgPublisher, run: &FixtureRun) -> PublicationOutcome {
        let receipt = self.receipt;
        let raw = self.raw.record();
        let normalized = self.normalized.record();
        let mut blobs = vec![raw];
        if normalized.sha256 != raw.sha256 {
            blobs.push(normalized);
        }
        let row_count = i64::try_from(receipt.row_count).unwrap();
        let artifacts = [
            (ArtifactRole::Raw, raw.sha256),
            (ArtifactRole::Normalized, normalized.sha256),
        ]
        .map(|(role, sha256)| VersionArtifactRecord {
            role,
            ordinal: 0,
            sha256,
            partition_key: receipt.partition_key,
            row_count,
        });
        let checks = json!({"row_count": row_count}).to_string();
        publisher
            .publish(&PublicationRequest {
                run: RunIdentity {
                    dataset_id: DatasetId::new(receipt.dataset_id).unwrap(),
                    job_id: run.job_id,
                    run_id: run.run_id,
                    attempt: 1,
                    fence: 1,
                    lease_owner: "worker-a",
                },
                expected_generation: run.expected_generation,
                version: VersionRecord {
                    version_id: VersionId::new(&receipt.version_id).unwrap(),
                    schema_fingerprint: self.schema_hash,
                    schema_algorithm: "rfc8785",
                    canonical_schema_json: receipt.canonical_schema_json,
                    source_attribution: receipt.attribution,
                    source_license: receipt.license,
                    transform_revision: receipt.transform_revision,
                    first_retrieved_at_micros: run.retrieved_at_micros,
                    first_source_published_at_micros: None,
                    canonical_identity_preimage_json: &receipt.canonical_identity_preimage_json,
                    first_publication_manifest_json: &self.manifest,
                    snapshot_fingerprint: self.identity_hash,
                },
                blobs: &blobs,
                artifacts: &artifacts,
                observation: ObservationRecord {
                    observation_id: run.observation_id,
                    source_id: receipt.source_id,
                    partition_key: receipt.partition_key,
                    retrieved_at_micros: run.retrieved_at_micros,
                    source_published_at_micros: None,
                    validator: None,
                    raw_blob_sha256: Some(raw.sha256),
                },
                quality_checks_json: &checks,
                checked_at_micros: run.retrieved_at_micros,
                event_id: run.event_id,
                logical_manifest_url: TEST_MANIFEST_URL,
            })
            .await
            .unwrap()
    }
}

#[derive(sqlx::FromRow)]
struct CommittedVersion {
    version_id: String,
    schema_fingerprint: Vec<u8>,
    snapshot_fingerprint: Vec<u8>,
    source_attribution: String,
    source_license: String,
    transform_revision: String,
    first_retrieved_at_micros: i64,
    schema_intact: bool,
    identity_intact: bool,
    manifest_intact: bool,
}

async fn check_committed_version(owner: &PgPool, first: &StoredCandidate<'_>) {
    let receipt = first.receipt;
    let versions = sqlx::query_as::<_, CommittedVersion>(
        "SELECT v.version_id, v.schema_fingerprint, v.snapshot_fingerprint,
                v.source_attribution, v.source_license, v.transform_revision,
                (extract(epoch FROM v.first_retrieved_at) * 1000000)::bigint AS first_retrieved_at_micros,
                s.canonical_schema = $2::text::jsonb AS schema_intact,
                v.canonical_identity_preimage = $3::text::jsonb AS identity_intact,
                v.first_publication_manifest = $4::text::jsonb AS manifest_intact
         FROM rakyatdata.dataset_version v
         JOIN rakyatdata.schema_version s USING (dataset_id, schema_fingerprint)
         WHERE v.dataset_id = $1",
    )
    .bind(DATASET)
    .bind(receipt.canonical_schema_json)
    .bind(&receipt.canonical_identity_preimage_json)
    .bind(&first.manifest)
    .fetch_all(owner)
    .await
    .unwrap();
    let [version] = versions.as_slice() else {
        panic!("expected exactly one committed version");
    };
    assert_eq!(version.version_id, receipt.version_id);
    assert_eq!(version.schema_fingerprint, first.schema_hash);
    assert_eq!(version.snapshot_fingerprint, first.identity_hash);
    assert_eq!(version.source_attribution, ATTRIBUTION);
    assert_eq!(version.source_license, LICENSE);
    assert_eq!(version.transform_revision, receipt.transform_revision);
    assert_eq!(version.first_retrieved_at_micros, FIRST.retrieved_at_micros);
    assert!(version.schema_intact && version.identity_intact && version.manifest_intact);

    let artifacts = sqlx::query_as::<_, (String, Vec<u8>, i64, String)>(
        "SELECT a.role, a.sha256, b.size_bytes, b.storage_key
         FROM rakyatdata.version_artifact a JOIN rakyatdata.artifact_blob b USING (sha256)
         WHERE a.dataset_id = $1 AND a.version_id = $2 ORDER BY a.role",
    )
    .bind(DATASET)
    .bind(&receipt.version_id)
    .fetch_all(owner)
    .await
    .unwrap();
    assert_eq!(
        artifacts,
        [("normalized", &first.normalized), ("raw", &first.raw)].map(|(role, blob)| {
            (
                role.to_owned(),
                blob.artifact.sha256.to_vec(),
                blob.record().size_bytes,
                blob.storage_key.clone(),
            )
        })
    );
}

fn record_json(row: &BloodDonation) -> serde_json::Value {
    json!({
        "date": row.date.to_string(),
        "blood_type": row.blood_type.as_str(),
        "donations": row.donations,
    })
}

fn check_http_pages(api: &Api, version: &str, expected: &[BloodDonation]) {
    let first = api.get(&format!("{RECORDS_PATH}?limit=1"), 200);
    let metadata = json!({
        "dataset_id": DATASET,
        "version_id": version,
        "source": PUBLIC_SOURCE,
        "publisher": ATTRIBUTION,
        "license": LICENSE,
        "freshness": {"status": "unknown", "retrieved_at": null, "source_published_at": null},
    });
    assert_eq!(first["metadata"], metadata);
    assert_eq!(first["data"], json!([record_json(&expected[0])]));
    assert_eq!(
        api.get(&format!("{RECORDS_PATH}?limit=1&version={version}"), 200),
        first
    );
    assert_eq!(
        api.get("/v1/datasets/blood%5Fdonations/records?limit=1", 200),
        first
    );

    let limit = expected.len().div_ceil(2).min(1000);
    let mut path = format!("{RECORDS_PATH}?limit={limit}");
    let mut chunks = expected.chunks(limit).peekable();
    while let Some(chunk) = chunks.next() {
        let page = api.get(&path, 200);
        assert_eq!(page["metadata"], metadata);
        let rows: Vec<_> = chunk.iter().map(record_json).collect();
        assert_eq!(page["data"], json!(rows));
        if chunks.peek().is_some() {
            let cursor = page["next_cursor"].as_str().expect("next page cursor");
            path = format!("{RECORDS_PATH}?limit={limit}&cursor={cursor}");
        } else {
            assert_eq!(page["next_cursor"], serde_json::Value::Null);
        }
    }
}

fn check_http_query_errors(api: &Api, version: &str) {
    let other_version = "0".repeat(64);
    assert_ne!(other_version, version);
    for (query, status, code) in [
        ("limit=0".to_owned(), 400, "INVALID_REQUEST"),
        ("limit=1001".to_owned(), 400, "INVALID_REQUEST"),
        ("cursor=invalid".to_owned(), 400, "INVALID_REQUEST"),
        ("limit=1&limit=2".to_owned(), 400, "INVALID_REQUEST"),
        (format!("cursor={version}.200000"), 400, "INVALID_REQUEST"),
        (format!("version={other_version}"), 404, "NOT_FOUND"),
        (
            format!("cursor={other_version}.1"),
            409,
            "SNAPSHOT_CONFLICT",
        ),
        (
            format!("version={other_version}&cursor={version}.1"),
            409,
            "SNAPSHOT_CONFLICT",
        ),
    ] {
        let problem = api.get(&format!("{RECORDS_PATH}?{query}"), status);
        assert_eq!(problem["code"], code);
        assert!(!problem.to_string().contains(&other_version));
    }
}

async fn check_http_denials(
    api: &Api,
    owner: &PgPool,
    socket: &str,
    artifact_path: &Path,
    normalized: &[u8],
) {
    sqlx::query("UPDATE rakyatdata.dataset SET enabled = $1 WHERE dataset_id = $2")
        .bind(false)
        .bind(DATASET)
        .execute(owner)
        .await
        .unwrap();
    assert_eq!(api.get(RECORDS_PATH, 403)["code"], "DATASET_DISABLED");
    sqlx::query("UPDATE rakyatdata.dataset SET enabled = $1 WHERE dataset_id = $2")
        .bind(true)
        .bind(DATASET)
        .execute(owner)
        .await
        .unwrap();

    let backup_path = artifact_path.with_extension("missing-probe");
    fs::rename(artifact_path, &backup_path).unwrap();
    let missing = api.get(RECORDS_PATH, 503);
    assert_eq!(missing["code"], "UNAVAILABLE");
    assert!(!missing.to_string().contains(socket));
    fs::rename(backup_path, artifact_path).unwrap();

    let mut corrupt = normalized.to_vec();
    corrupt[0] ^= 1;
    fs::set_permissions(artifact_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(artifact_path, corrupt).unwrap();
    fs::set_permissions(artifact_path, fs::Permissions::from_mode(0o400)).unwrap();
    let unavailable = api.get(RECORDS_PATH, 503);
    assert_eq!(unavailable["code"], "UNAVAILABLE");
    assert!(!unavailable.to_string().contains(socket));
    fs::set_permissions(artifact_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(artifact_path, normalized).unwrap();
    fs::set_permissions(artifact_path, fs::Permissions::from_mode(0o400)).unwrap();
    api.get(RECORDS_PATH, 200);
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn prepared_snapshot_publishes_once_and_reopens_verified_rows() {
    let writer = writer_pool().await;
    let restricted = connect_pool("snapshot_reader").await;
    let reader = PgSnapshotReader::new(restricted.clone());
    let dataset = DatasetId::new(DATASET).unwrap();
    assert!(reader.current(dataset).await.unwrap().is_none());

    let socket = std::env::var("RAKYATDATA_TEST_SOCKET").unwrap();
    let store_path = Path::new(&socket).join(DATASET);
    DirBuilder::new().mode(0o700).create(&store_path).unwrap();
    let store = LocalArtifactStore::new(&store_path, STORE_LIMITS).unwrap();
    let api = Api::start(&socket, &store_path);
    assert_eq!(api.get(RECORDS_PATH, 503)["code"], "UNAVAILABLE");
    let source = std::env::var_os("RAKYATDATA_TEST_BLOOD_DONATIONS_PARQUET");
    let raw = source.as_deref().map_or_else(
        || fixture_parquet(&SYNTHETIC_ROWS),
        |path| local_source(Path::new(path)),
    );
    let mut expected = decode_blood_donations(raw.clone(), DECODE_LIMITS).unwrap();
    expected.sort_unstable_by_key(|row| (row.date, row.blood_type.as_str()));
    if source.is_none() {
        let expected_rows: Vec<_> = expected
            .iter()
            .map(|row| {
                (
                    row.date.days_since_epoch(),
                    row.blood_type.as_str(),
                    row.donations,
                )
            })
            .collect();
        assert_eq!(
            expected_rows,
            [(11, "o", 13), (12, "a", 9), (12, "ab", 4), (12, "all", 48)]
        );
    }
    let prepared = prepare_blood_donations(raw.clone(), DECODE_LIMITS).unwrap();
    let receipt = &prepared.receipt;
    assert_eq!(
        (receipt.dataset_id, receipt.source_id, receipt.partition_key),
        (DATASET, SOURCE, PARTITION)
    );
    assert_eq!(receipt.row_count, expected.len());
    let first = StoredCandidate::new(&store, &raw, &prepared);
    let publisher = PgPublisher::new(writer.clone());
    let outcome = first.publish(&publisher, &FIRST).await;
    assert!(!outcome.replayed);
    let PublicationResult::Published {
        version_id,
        generation: 1,
        event_id,
        sequence,
    } = &outcome.result
    else {
        panic!("expected generation one, got {outcome:?}");
    };
    assert_eq!(version_id, &receipt.version_id);
    assert_eq!(event_id, FIRST.event_id);
    let snapshot = reader.current(dataset).await.unwrap().unwrap();
    assert_eq!(snapshot.version_id, receipt.version_id);
    assert_eq!(snapshot.generation, 1);
    let [artifact] = snapshot.artifacts.as_slice() else {
        panic!("expected one normalized artifact");
    };
    assert_eq!(artifact.partition_key, PARTITION);
    assert_eq!(artifact.row_count, receipt.row_count as u64);
    let stored = Artifact {
        sha256: artifact.sha256,
        size_bytes: artifact.size_bytes,
    };
    assert_eq!(stored, first.normalized.artifact);
    let mut restored = Vec::new();
    store
        .open_verified(stored)
        .unwrap()
        .read_to_end(&mut restored)
        .unwrap();
    assert_eq!(restored.as_slice(), prepared.normalized_parquet.as_ref());
    assert_eq!(
        hex_digest(&Sha256::digest(&restored).into()),
        receipt.normalized_sha256
    );
    assert_eq!(
        decode_blood_donations(restored.into(), DECODE_LIMITS).unwrap(),
        expected
    );

    let replay = first.publish(&publisher, &FIRST).await;
    assert!(replay.replayed);
    assert_eq!(replay.result, outcome.result);

    let next_raw = if raw == prepared.normalized_parquet {
        let reversed: Vec<_> = expected
            .iter()
            .rev()
            .map(|row| {
                (
                    row.date.days_since_epoch(),
                    row.blood_type.as_str(),
                    row.donations,
                )
            })
            .collect();
        fixture_parquet(&reversed)
    } else {
        prepared.normalized_parquet.clone()
    };
    let next_prepared = prepare_blood_donations(next_raw.clone(), DECODE_LIMITS).unwrap();
    assert_ne!(next_prepared.receipt.raw_sha256, receipt.raw_sha256);
    assert_eq!(next_prepared.receipt.version_id, receipt.version_id);
    assert_eq!(
        next_prepared.normalized_parquet,
        prepared.normalized_parquet
    );
    let second = StoredCandidate::new(&store, &next_raw, &next_prepared);
    let unchanged = second.publish(&publisher, &SECOND).await;
    assert!(!unchanged.replayed);
    assert_eq!(
        unchanged.result,
        PublicationResult::Unchanged {
            version_id: receipt.version_id.clone()
        }
    );
    assert_eq!(reader.current(dataset).await.unwrap(), Some(snapshot));

    let owner = connect_pool(&std::env::var("PGUSER").unwrap()).await;
    check_committed_version(&owner, &first).await;
    let observations = sqlx::query_as::<_, (String, String, String, String, Vec<u8>)>(
        "SELECT observation_id, run_id, source_id, partition_key, raw_blob_sha256
         FROM rakyatdata.source_observation WHERE dataset_id = $1 ORDER BY observation_id",
    )
    .bind(DATASET)
    .fetch_all(&owner)
    .await
    .unwrap();
    assert_eq!(
        observations,
        [(&FIRST, &first), (&SECOND, &second)].map(|(run, candidate)| (
            run.observation_id.to_owned(),
            run.run_id.to_owned(),
            SOURCE.to_owned(),
            PARTITION.to_owned(),
            candidate.raw.artifact.sha256.to_vec(),
        ))
    );
    let events = sqlx::query_as::<_, (String, i64, String, String)>(
        "SELECT event_id, sequence, version_id, logical_manifest_url
         FROM rakyatdata.event_outbox WHERE dataset_id = $1",
    )
    .bind(DATASET)
    .fetch_all(&owner)
    .await
    .unwrap();
    assert_eq!(
        events,
        [(
            FIRST.event_id.to_owned(),
            *sequence,
            receipt.version_id.clone(),
            TEST_MANIFEST_URL.to_owned()
        )]
    );
    check_http_pages(&api, &receipt.version_id, &expected);
    check_http_query_errors(&api, &receipt.version_id);
    check_http_denials(
        &api,
        &owner,
        &socket,
        &store_path.join(&first.normalized.storage_key),
        &prepared.normalized_parquet,
    )
    .await;
    println!(
        "blood donations publication and HTTP readback: rows={} version={} raw_sha256={} normalized_sha256={}",
        receipt.row_count, receipt.version_id, receipt.raw_sha256, receipt.normalized_sha256
    );
    restricted.close().await;
    writer.close().await;
    owner.close().await;
}

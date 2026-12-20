use std::{
    fs::{self, DirBuilder},
    io::{BufRead, BufReader, Read, Seek, Write},
    net::TcpStream,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{Arc, mpsc},
    thread,
};

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use rakyatdata_artifacts::{Artifact, LocalArtifactStore, StoreLimits};
use rakyatdata_core::{
    domain::{DatasetId, VersionId},
    fingerprint::{
        Partition, PartitionLimits, Snapshot, canonical_snapshot, hex_digest, partition_digest,
        snapshot_digest,
    },
    publication::{
        ArtifactRole, BlobRecord, ObservationRecord, PublicationRequest, PublicationResult,
        Publisher, RunIdentity, VersionArtifactRecord, VersionRecord,
    },
};
use rakyatdata_metadata::{PgPublisher, PgSnapshotReader};
use sha2::{Digest, Sha256};

use super::{connect_pool, generation, writer_pool};

const DATASET: &str = "verified_storage_dataset";
const SOURCE: &str = "verified_storage_source";
const JOB: &str = "verified-storage-1";
const RUN: &str = "run-verified-storage-1";
const VERSION: &str = "synthetic_records_v1";
const EVENT: &str = "event-verified-storage-1";
const ATTRIBUTION: &str = "Synthetic publisher";
const LICENSE: &str = "CC0-1.0";
const TRANSFORM: &str = "synthetic_identity_v1";
const RETRIEVED_AT_MICROS: i64 = 1_796_893_854_000_000;
const INPUT_MANIFEST: &str = r#"{"input_pins":[],"raw_blob_hashes":[]}"#;
const COLUMN_NAMES: [&str; 2] = ["id", "title_en"];
const ROW: [&str; 2] = ["fixture_a", "Synthetic A"];
const STORE_LIMITS: StoreLimits = StoreLimits {
    max_artifact_bytes: 4 * 1024,
    max_store_bytes: 4 * 1024,
    max_entries: 4,
};

pub(super) struct Api(Child, u16);

impl Api {
    pub(super) fn start(socket: &str, directory: &Path) -> Self {
        let mut child =
            Command::new(std::env::var_os("RAKYATDATA_TEST_API").expect("API binary required"))
                .args(["--port", "0", "--persisted-records"])
                .env("RAKYATDATA_DB_SOCKET", socket)
                .env("RAKYATDATA_DB_USER", "snapshot_reader")
                .env("RAKYATDATA_DB_NAME", "rakyatdata_ci")
                .env("RAKYATDATA_ARTIFACT_DIR", directory)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, receiver) = mpsc::channel();
        let reader = thread::spawn(move || {
            let mut announcement = String::new();
            let result = BufReader::new(stdout).read_line(&mut announcement);
            let _ = sender.send(result.map(|_| announcement));
        });
        let announcement = match receiver.recv_timeout(std::time::Duration::from_secs(10)) {
            Ok(Ok(announcement)) => announcement,
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                panic!("API failed to announce a loopback listener");
            }
        };
        reader.join().unwrap();
        let port = announcement
            .trim()
            .strip_prefix("Listening on http://127.0.0.1:")
            .and_then(|value| value.parse().ok());
        let Some(port) = port else {
            let _ = child.kill();
            let _ = child.wait();
            panic!("API announced an invalid loopback listener");
        };
        Self(child, port)
    }

    pub(super) fn get(&self, path: &str, status: u16) -> serde_json::Value {
        let mut stream = TcpStream::connect(("127.0.0.1", self.1)).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(
            headers.starts_with(&format!("HTTP/1.1 {status} ")),
            "{headers}"
        );
        assert!(
            headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("cache-control: no-store"))
        );
        let request_id = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("x-request-id")
                    .then(|| value.trim())
            })
            .expect("request ID header");
        assert!(!request_id.is_empty());
        let body: serde_json::Value = serde_json::from_str(body).unwrap();
        if status >= 400 {
            assert_eq!(body["request_id"], request_id);
        }
        body
    }
}

impl Drop for Api {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn fixture_parquet() -> Vec<u8> {
    let schema = Arc::new(Schema::new(
        COLUMN_NAMES
            .map(|name| Field::new(name, DataType::Utf8, false))
            .to_vec(),
    ));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        ROW.map(|value| Arc::new(StringArray::from(vec![value])) as ArrayRef)
            .to_vec(),
    )
    .unwrap();
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    bytes
}

#[derive(sqlx::FromRow)]
struct PublishedArtifact {
    version_id: String,
    generation: i64,
    schema_fingerprint: Vec<u8>,
    snapshot_fingerprint: Vec<u8>,
    schema_intact: bool,
    identity_intact: bool,
    manifest_intact: bool,
    sha256: Vec<u8>,
    size_bytes: i64,
    storage_key: String,
    partition_key: String,
    row_count: i64,
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn published_pointer_reopens_the_verified_normalized_artifact() {
    let writer = writer_pool().await;
    let socket = std::env::var("RAKYATDATA_TEST_SOCKET").unwrap();
    let store_path = Path::new(&socket).join(DATASET);
    DirBuilder::new().mode(0o700).create(&store_path).unwrap();
    let parquet = fixture_parquet();
    assert_eq!(
        parquet.as_slice(),
        include_bytes!("../../../api/fixtures/staging.parquet")
    );
    let artifact = LocalArtifactStore::new(&store_path, STORE_LIMITS)
        .unwrap()
        .put(parquet.as_slice())
        .unwrap();
    assert_eq!(artifact.sha256, <[u8; 32]>::from(Sha256::digest(&parquet)));
    assert_eq!(artifact.size_bytes, u64::try_from(parquet.len()).unwrap());
    let blob_hex = hex_digest(&artifact.sha256);
    let storage_key = format!("{}/{blob_hex}", &blob_hex[..2]);
    let blobs = [BlobRecord {
        sha256: artifact.sha256,
        size_bytes: i64::try_from(artifact.size_bytes).unwrap(),
        storage_key: &storage_key,
    }];
    let artifacts = [VersionArtifactRecord {
        role: ArtifactRole::Normalized,
        ordinal: 0,
        sha256: artifact.sha256,
        partition_key: JOB,
        row_count: 1,
    }];

    let [id, title] = COLUMN_NAMES;
    let schema = format!(
        r#"{{"fields":[{{"logical_type":"string","name":"{id}","nullable":false}},{{"logical_type":"string","name":"{title}","nullable":false}}]}}"#
    );
    let schema_fingerprint = Sha256::digest(schema.as_bytes()).into();
    let partitions = [Partition {
        key: JOB,
        logical_digest: partition_digest(
            &[&ROW.map(Some)],
            PartitionLimits {
                max_rows: 1,
                max_row_bytes: 256,
                max_encoded_bytes: 256,
            },
        )
        .unwrap(),
    }];
    let dataset_id = DatasetId::new(DATASET).unwrap();
    let identity = Snapshot {
        dataset_id,
        schema_fingerprint,
        transform_revision: TRANSFORM,
        source_id: SOURCE,
        attribution: ATTRIBUTION,
        license: LICENSE,
        partitions: &partitions,
        input_pins: &[],
    };
    let preimage = canonical_snapshot(&identity, 1, 1024).unwrap();
    let snapshot_fingerprint = snapshot_digest(&identity, 1, 1024).unwrap();
    let schema_hex = hex_digest(&schema_fingerprint);
    assert_eq!(
        schema_hex,
        "4e36103533376f1129e238c3ad25a369348bf11a38d999a10bf968a11cc4ed52"
    );
    let manifest_url =
        format!("https://example.invalid/v1/datasets/{DATASET}/manifest?version={VERSION}");
    let request = PublicationRequest {
        run: RunIdentity {
            dataset_id,
            job_id: JOB,
            run_id: RUN,
            attempt: 1,
            fence: 1,
            lease_owner: "worker-a",
        },
        expected_generation: 0,
        version: VersionRecord {
            version_id: VersionId::new(VERSION).unwrap(),
            schema_fingerprint,
            schema_algorithm: "rfc8785",
            canonical_schema_json: &schema,
            source_attribution: ATTRIBUTION,
            source_license: LICENSE,
            transform_revision: TRANSFORM,
            first_retrieved_at_micros: RETRIEVED_AT_MICROS,
            first_source_published_at_micros: None,
            canonical_identity_preimage_json: &preimage,
            first_publication_manifest_json: INPUT_MANIFEST,
            snapshot_fingerprint,
        },
        blobs: &blobs,
        artifacts: &artifacts,
        observation: ObservationRecord {
            observation_id: "obs-verified-storage-1",
            source_id: SOURCE,
            partition_key: JOB,
            retrieved_at_micros: RETRIEVED_AT_MICROS,
            source_published_at_micros: None,
            validator: None,
            raw_blob_sha256: None,
        },
        quality_checks_json: r#"{"row_count":1}"#,
        checked_at_micros: RETRIEVED_AT_MICROS,
        event_id: EVENT,
        logical_manifest_url: &manifest_url,
    };

    let first = PgPublisher::new(writer.clone())
        .publish(&request)
        .await
        .unwrap();
    assert!(!first.replayed);
    let PublicationResult::Published {
        ref version_id,
        generation: 1,
        ref event_id,
        sequence,
    } = first.result
    else {
        panic!("expected the fixture's first publication, got {first:?}");
    };
    assert_eq!(version_id, VERSION);
    assert_eq!(event_id, EVENT);
    writer.close().await;

    let observer = connect_pool(&std::env::var("PGUSER").unwrap()).await;
    let committed: PublishedArtifact = sqlx::query_as(
        "SELECT pointer.version_id, pointer.generation, snapshot.schema_fingerprint,
                snapshot.snapshot_fingerprint,
                definition.canonical_schema = $2::text::jsonb AS schema_intact,
                snapshot.canonical_identity_preimage = $3::text::jsonb AS identity_intact,
                snapshot.first_publication_manifest = $4::text::jsonb AS manifest_intact,
                blob.sha256, blob.size_bytes, blob.storage_key,
                artifact.partition_key, artifact.row_count
         FROM rakyatdata.current_version AS pointer
         JOIN rakyatdata.dataset_version AS snapshot USING (dataset_id, version_id)
         JOIN rakyatdata.schema_version AS definition USING (dataset_id, schema_fingerprint)
         JOIN rakyatdata.version_artifact AS artifact USING (dataset_id, version_id)
         JOIN rakyatdata.artifact_blob AS blob USING (sha256)
         WHERE pointer.dataset_id = $1 AND artifact.role = 'normalized' AND artifact.ordinal = 0",
    )
    .bind(DATASET)
    .bind(&schema)
    .bind(&preimage)
    .bind(INPUT_MANIFEST)
    .fetch_one(&observer)
    .await
    .unwrap();
    assert_eq!(committed.version_id, VERSION);
    assert_eq!(committed.generation, 1);
    assert_eq!(committed.schema_fingerprint, schema_fingerprint);
    assert_eq!(committed.snapshot_fingerprint, snapshot_fingerprint);
    assert!(committed.schema_intact);
    assert!(committed.identity_intact);
    assert!(committed.manifest_intact);
    assert_eq!(committed.storage_key, storage_key);
    assert_eq!(committed.partition_key, JOB);
    assert_eq!(committed.row_count, 1);

    let committed_receipt = Artifact {
        sha256: committed.sha256.try_into().unwrap(),
        size_bytes: u64::try_from(committed.size_bytes).unwrap(),
    };
    assert_eq!(committed_receipt, artifact);
    let restricted_pool = connect_pool("snapshot_reader").await;
    let reader = PgSnapshotReader::new(restricted_pool.clone());
    let snapshot = reader.current(dataset_id).await.unwrap().unwrap();
    assert_eq!(snapshot.version_id, VERSION);
    assert_eq!(snapshot.generation, 1);
    assert_eq!(snapshot.artifacts.len(), 1);
    assert_eq!(snapshot.artifacts[0].sha256, artifact.sha256);
    assert_eq!(snapshot.artifacts[0].size_bytes, artifact.size_bytes);
    assert_eq!(snapshot.artifacts[0].partition_key, JOB);
    assert_eq!(snapshot.artifacts[0].row_count, 1);
    assert!(
        reader
            .current(DatasetId::new("absent").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        reader
            .current(DatasetId::new("synthetic_dataset").unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        sqlx::query("SELECT access_url FROM rakyatdata.source")
            .execute(&restricted_pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE rakyatdata.current_version SET generation = 2")
            .execute(&restricted_pool)
            .await
            .is_err()
    );
    restricted_pool.close().await;
    let mut file = LocalArtifactStore::new(&store_path, STORE_LIMITS)
        .unwrap()
        .open_verified(committed_receipt)
        .unwrap();
    let mut restored_bytes = Vec::new();
    file.read_to_end(&mut restored_bytes).unwrap();
    assert_eq!(restored_bytes, parquet);
    file.rewind().unwrap();
    let mut rows = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let restored = rows.next().unwrap().unwrap();
    assert!(rows.next().is_none());
    assert_eq!(restored.num_rows(), 1);
    assert_eq!(restored.num_columns(), COLUMN_NAMES.len());
    let restored_schema = restored.schema();
    for (index, (name, value)) in COLUMN_NAMES.into_iter().zip(ROW).enumerate() {
        let field = restored_schema.field(index);
        assert_eq!(field.name(), name);
        assert!(!field.is_nullable());
        let column = restored
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(column.iter().next(), Some(Some(value)));
    }

    let writer = writer_pool().await;
    let replay = PgPublisher::new(writer.clone())
        .publish(&request)
        .await
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.result, first.result);
    assert_eq!(generation(&observer, DATASET).await, 1);
    assert_eq!(
        sqlx::query_as::<_, (String, i64, String, String)>(
            "SELECT event_id, sequence, version_id, logical_manifest_url
             FROM rakyatdata.event_outbox WHERE dataset_id = $1",
        )
        .bind(DATASET)
        .fetch_all(&observer)
        .await
        .unwrap(),
        [(EVENT.to_owned(), sequence, VERSION.to_owned(), manifest_url)]
    );
    let path = format!("/v1/datasets/{DATASET}/records");
    for _ in 0..2 {
        let api = Api::start(&socket, &store_path);
        let body = api.get(&path, 200);
        assert_eq!(
            body["data"],
            serde_json::json!([{"id":"fixture_a","title_en":"Synthetic A"}])
        );
        assert_eq!(body["metadata"]["version_id"], VERSION);
        assert_eq!(body["metadata"]["publisher"], ATTRIBUTION);
        assert_eq!(body["metadata"]["license"], LICENSE);
        assert_eq!(
            api.get(&format!("{path}?cursor=private_probe"), 400)["code"],
            "INVALID_REQUEST"
        );
        let unknown = api.get(&format!("{path}?version=private_probe"), 404);
        assert_eq!(unknown["code"], "NOT_FOUND");
        assert!(!unknown.to_string().contains("private_probe"));
        assert_eq!(
            api.get("/v1/datasets/synthetic_dataset/records", 403)["code"],
            "DATASET_DISABLED"
        );
        assert_eq!(
            api.get("/v1/datasets/missing_dataset/records", 404)["code"],
            "NOT_FOUND"
        );
    }
    let api = Api::start(&socket, &store_path);
    let stored_path = store_path.join(&storage_key);
    fs::set_permissions(&stored_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::remove_file(&stored_path).unwrap();
    let missing = api.get(&path, 503);
    assert_eq!(missing["code"], "UNAVAILABLE");
    assert!(!missing.to_string().contains(&socket));
    fs::write(&stored_path, &parquet).unwrap();
    fs::set_permissions(&stored_path, fs::Permissions::from_mode(0o400)).unwrap();
    assert_eq!(api.get(&path, 200)["metadata"]["version_id"], VERSION);
    fs::set_permissions(&stored_path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&stored_path, b"corrupted").unwrap();
    let unavailable = api.get(&path, 503);
    assert_eq!(unavailable["code"], "UNAVAILABLE");
    assert!(!unavailable.to_string().contains(&socket));
    sqlx::query("ALTER ROLE snapshot_reader NOLOGIN")
        .execute(&observer)
        .await
        .unwrap();
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'snapshot_reader'",
    )
    .execute(&observer)
    .await
    .unwrap();
    let database_down = api.get(&path, 503);
    assert_eq!(database_down["code"], "UNAVAILABLE");
    assert!(!database_down.to_string().contains(&socket));
    sqlx::query("ALTER ROLE snapshot_reader LOGIN")
        .execute(&observer)
        .await
        .unwrap();
    writer.close().await;
    observer.close().await;
}

use std::{
    fs::DirBuilder,
    io::{Read, Seek},
    os::unix::fs::DirBuilderExt,
    path::Path,
    sync::Arc,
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
    writer.close().await;
    observer.close().await;
}

//! Publication integration lane; it runs only in the isolated PostgreSQL 18 harness.

#[cfg(unix)]
#[path = "publication/verified_storage.rs"]
mod verified_storage;

// Run after the fixture that asserts the first global event sequence.
#[cfg(unix)]
#[path = "publication/blood_donations.rs"]
mod zz_blood_donations;

use std::{path::Path, time::Duration};

use rakyatdata_core::{
    domain::{DatasetId, VersionId},
    publication::{
        ArtifactRole, BlobRecord, ObservationRecord, PublicationError, PublicationRequest,
        PublicationResult, Publisher, RejectionRequest, RejectionStatus, RunIdentity,
        VersionArtifactRecord, VersionRecord,
    },
};
use rakyatdata_metadata::PgPublisher;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn zz_snapshot_reader_enforces_artifact_boundaries() {
    use rakyatdata_metadata::{PgSnapshotReader, snapshot_reader::SnapshotUnavailable};

    let owner = connect_pool(&std::env::var("PGUSER").unwrap()).await;
    sqlx::raw_sql(
        "INSERT INTO rakyatdata.dataset
           (dataset_id, publisher, source_url, license, cadence, evidence_date, enabled)
         SELECT id, 'Synthetic publisher', 'https://example.invalid/boundary',
                'CC0-1.0', 'daily', DATE '2026-12-11', true
         FROM unnest(ARRAY['boundary_empty', 'boundary_full', 'boundary_over']) AS id;
         INSERT INTO rakyatdata.schema_version
           (dataset_id, schema_fingerprint, schema_algorithm, canonical_schema)
         SELECT id, decode(repeat('ab', 32), 'hex'), 'test', '{}'::jsonb
         FROM unnest(ARRAY['boundary_empty', 'boundary_full', 'boundary_over']) AS id;
         INSERT INTO rakyatdata.dataset_version
           (dataset_id, version_id, schema_fingerprint, source_attribution, source_license,
            transform_revision, first_retrieved_at, published_at, canonical_identity_preimage,
            first_publication_manifest, snapshot_fingerprint, fingerprint_algorithm)
         SELECT id, 'version-1', decode(repeat('ab', 32), 'hex'), 'Synthetic publisher',
                'CC0-1.0', 'test', now(), now(), '{}'::jsonb, '{}'::jsonb,
                decode(repeat('cd', 32), 'hex'), 'rakyatdata.snapshot.v1'
         FROM unnest(ARRAY['boundary_empty', 'boundary_full', 'boundary_over']) AS id;
         INSERT INTO rakyatdata.current_version (dataset_id, version_id, generation, updated_at)
         SELECT id, 'version-1', 1, now()
         FROM unnest(ARRAY['boundary_empty', 'boundary_full', 'boundary_over']) AS id;
         INSERT INTO rakyatdata.artifact_blob (sha256, size_bytes, storage_key, verified_at)
         VALUES (decode(repeat('ef', 32), 'hex'), 42, 'boundary-only', now());
         INSERT INTO rakyatdata.version_artifact
           (dataset_id, version_id, role, ordinal, sha256, partition_key, row_count)
         SELECT id, 'version-1', 'normalized', ordinal,
                decode(repeat('ef', 32), 'hex'), 'partition-' || ordinal::text, ordinal
         FROM (VALUES ('boundary_full', 999), ('boundary_over', 1000)) AS limits(id, max_ordinal)
         CROSS JOIN LATERAL generate_series(max_ordinal, 0, -1) AS ordinal;",
    )
    .execute(&owner)
    .await
    .unwrap();

    let reader_pool = connect_pool("snapshot_reader").await;
    let reader = PgSnapshotReader::new(reader_pool.clone());
    assert_eq!(
        reader
            .current(DatasetId::new("boundary_empty").unwrap())
            .await,
        Err(SnapshotUnavailable)
    );
    let full = reader
        .current(DatasetId::new("boundary_full").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(full.version_id, "version-1");
    assert_eq!(full.generation, 1);
    assert_eq!(full.artifacts.len(), 1000);
    for (ordinal, artifact) in full.artifacts.iter().enumerate() {
        assert_eq!(artifact.partition_key, format!("partition-{ordinal}"));
        assert_eq!(artifact.row_count, ordinal as u64);
        assert_eq!(artifact.sha256, [0xef; 32]);
        assert_eq!(artifact.size_bytes, 42);
    }
    assert_eq!(
        reader
            .current(DatasetId::new("boundary_over").unwrap())
            .await,
        Err(SnapshotUnavailable)
    );
    reader_pool.close().await;
    owner.close().await;
}

async fn connect_pool(username: &str) -> sqlx::PgPool {
    let socket = std::env::var("RAKYATDATA_TEST_SOCKET").expect("isolated socket required");
    assert!(socket.starts_with("/tmp/rakyatdata-ci."));
    assert!(Path::new(&socket).is_dir());
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .username(username)
                .database("rakyatdata_ci")
                .ssl_mode(PgSslMode::Disable),
        )
        .await
        .unwrap()
}

async fn writer_pool() -> sqlx::PgPool {
    connect_pool("publication_writer").await
}

fn hash(byte: u8) -> [u8; 32] {
    [byte; 32]
}

fn request(
    dataset: &'static str,
    job: &'static str,
    run: &'static str,
    source: &'static str,
    version: &'static str,
    snapshot: u8,
    expected_generation: i64,
) -> PublicationRequest<'static> {
    let storage_key = match snapshot {
        1 => "private/blob-a",
        2 => "private/blob-b",
        3 => "private/blob-c",
        4 => "private/blob-d",
        _ => "private/blob-x",
    };
    let blob = BlobRecord {
        sha256: hash(snapshot),
        size_bytes: 10,
        storage_key,
    };
    let blobs = Box::leak(Box::new([blob]));
    let artifacts = Box::leak(Box::new([VersionArtifactRecord {
        role: ArtifactRole::Normalized,
        ordinal: 0,
        sha256: blob.sha256,
        partition_key: "p",
        row_count: 1,
    }]));
    PublicationRequest {
        run: RunIdentity {
            dataset_id: DatasetId::new(dataset).unwrap(),
            job_id: job,
            run_id: run,
            attempt: 1,
            fence: 1,
            lease_owner: "worker-a",
        },
        expected_generation,
        version: VersionRecord {
            version_id: VersionId::new(version).unwrap(),
            schema_fingerprint: hash(9),
            schema_algorithm: "schema.v1",
            canonical_schema_json: "{}",
            source_attribution: "Synthetic",
            source_license: "CC-BY-4.0",
            transform_revision: "transform.v1",
            first_retrieved_at_micros: 1,
            first_source_published_at_micros: None,
            canonical_identity_preimage_json: "{}",
            first_publication_manifest_json: "{}",
            snapshot_fingerprint: hash(snapshot),
        },
        blobs,
        artifacts,
        observation: ObservationRecord {
            observation_id: Box::leak(format!("obs-{job}").into_boxed_str()),
            source_id: source,
            partition_key: "p",
            retrieved_at_micros: 1,
            source_published_at_micros: None,
            validator: None,
            raw_blob_sha256: None,
        },
        quality_checks_json: "{}",
        checked_at_micros: 1,
        event_id: Box::leak(format!("event-{job}").into_boxed_str()),
        logical_manifest_url: "https://example.invalid/manifest",
    }
}

async fn count(pool: &sqlx::PgPool, sql: &'static str) -> i64 {
    sqlx::query_scalar::<_, i64>(sql)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn generation(pool: &sqlx::PgPool, dataset_id: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT generation FROM rakyatdata.current_version WHERE dataset_id = $1",
    )
    .bind(dataset_id)
    .fetch_optional(pool)
    .await
    .unwrap()
    .unwrap_or(0)
}

struct RejectionSnapshot {
    counter: i64,
    outbox: i64,
    job: (String, i64, Option<String>),
}

async fn rejection_snapshot(pool: &sqlx::PgPool, job_id: &str) -> RejectionSnapshot {
    RejectionSnapshot {
        counter: count(
            pool,
            "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id = 1",
        )
        .await,
        outbox: count(pool, "SELECT count(*) FROM rakyatdata.event_outbox").await,
        job: sqlx::query_as::<_, (String, i64, Option<String>)>(
            "SELECT state, fence, lease_owner FROM rakyatdata.ingestion_job WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(pool)
        .await
        .unwrap(),
    }
}

async fn assert_rejected_publish_is_unchanged(
    pool: &sqlx::PgPool,
    job_id: &str,
    run_id: &str,
    before: &RejectionSnapshot,
) {
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT outcome FROM rakyatdata.ingestion_run WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(pool)
        .await
        .unwrap(),
        "running"
    );
    assert_eq!(
        sqlx::query_as::<_, (String, i64, Option<String>)>(
            "SELECT state, fence, lease_owner FROM rakyatdata.ingestion_job WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_one(pool)
        .await
        .unwrap(),
        before.job
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM rakyatdata.quality_report WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM rakyatdata.source_observation WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_one(pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        count(
            pool,
            "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id = 1",
        )
        .await,
        before.counter
    );
    assert_eq!(
        count(pool, "SELECT count(*) FROM rakyatdata.event_outbox").await,
        before.outbox
    );
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn case_01_to_06_first_unchanged_new_correction_stale_and_replay() {
    let pool = writer_pool().await;
    let publisher = PgPublisher::new(pool.clone());
    let first_request = request(
        "publication_dataset",
        "chain-1",
        "run-chain-1",
        "publication_source",
        "version-a",
        1,
        0,
    );
    let first = publisher.publish(&first_request).await.unwrap();
    assert!(matches!(
        first.result,
        PublicationResult::Published {
            generation: 1,
            sequence: 1,
            ..
        }
    ));
    assert_eq!(count(&pool, "SELECT generation FROM rakyatdata.current_version WHERE dataset_id='publication_dataset'").await, 1);
    assert_eq!(
        count(
            &pool,
            "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id=1"
        )
        .await,
        1
    );
    let keys: Vec<String> = sqlx::query_scalar("SELECT jsonb_object_keys(payload) FROM rakyatdata.event_outbox WHERE event_id='event-chain-1' ORDER BY 1").fetch_all(&pool).await.unwrap();
    assert_eq!(
        keys,
        [
            "changed_at",
            "dataset_id",
            "event_id",
            "manifest_url",
            "previous_version_id",
            "reason",
            "schema_fingerprint",
            "type",
            "version_id"
        ]
    );
    let payload = sqlx::query_as::<
        _,
        (
            String,
            String,
            String,
            String,
            Option<String>,
            String,
            String,
            String,
            String,
        ),
    >(
        "SELECT payload->>'type', payload->>'reason', payload->>'dataset_id', \
                payload->>'version_id', payload->>'previous_version_id', \
                payload->>'schema_fingerprint', payload->>'manifest_url', \
                payload->>'event_id', payload->>'changed_at' \
         FROM rakyatdata.event_outbox WHERE event_id = 'event-chain-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(payload.0, "dataset.current_changed");
    assert_eq!(payload.1, "publication");
    assert_eq!(payload.2, "publication_dataset");
    assert_eq!(payload.3, "version-a");
    assert_eq!(payload.4, None);
    assert_eq!(payload.5, "09".repeat(32));
    assert_eq!(payload.6, "https://example.invalid/manifest");
    assert_eq!(payload.7, "event-chain-1");
    let changed_at: String = sqlx::query_scalar(
        "SELECT to_char(changed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') \
         FROM rakyatdata.event_outbox WHERE event_id = 'event-chain-1'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(payload.8, changed_at);
    let unchanged = publisher
        .publish(&request(
            "publication_dataset",
            "chain-2",
            "run-chain-2",
            "publication_source",
            "new-id-ignored",
            1,
            1,
        ))
        .await
        .unwrap();
    assert!(matches!(
        unchanged.result,
        PublicationResult::Unchanged { ref version_id } if version_id == "version-a"
    ));
    assert_eq!(
        sqlx::query_as::<_, (String, Option<String>, Option<i64>, Option<String>)>(
            "SELECT outcome, result_version_id, result_generation, result_event_id \
             FROM rakyatdata.ingestion_run WHERE run_id = 'run-chain-2'",
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        ("succeeded".to_owned(), None, None, None)
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM rakyatdata.dataset_version WHERE version_id = 'new-id-ignored'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM rakyatdata.source_observation WHERE run_id = 'run-chain-2'"
        )
        .await,
        1
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM rakyatdata.quality_report WHERE run_id = 'run-chain-2' AND status = 'passed'").await,
        1
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM rakyatdata.event_outbox WHERE dataset_id='publication_dataset'"
        )
        .await,
        1
    );
    let second = publisher
        .publish(&request(
            "publication_dataset",
            "chain-3",
            "run-chain-3",
            "publication_source",
            "version-b",
            2,
            1,
        ))
        .await
        .unwrap();
    assert!(matches!(
        second.result,
        PublicationResult::Published { generation: 2, .. }
    ));
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT previous_version_id FROM rakyatdata.event_outbox WHERE event_id = 'event-chain-3'",
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        "version-a"
    );
    let correction = publisher
        .publish(&request(
            "publication_dataset",
            "chain-4",
            "run-chain-4",
            "publication_source",
            "another-id-ignored",
            1,
            2,
        ))
        .await
        .unwrap();
    assert!(
        matches!(correction.result, PublicationResult::Published { ref version_id, generation: 3, .. } if version_id == "version-a")
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>(
            "SELECT previous_version_id FROM rakyatdata.event_outbox WHERE event_id = 'event-chain-4'",
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        "version-b"
    );
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM rakyatdata.quality_report WHERE dataset_id='publication_dataset'"
        )
        .await,
        4
    );
    let replay_outbox = count(&pool, "SELECT count(*) FROM rakyatdata.event_outbox").await;
    let replay_counter = count(
        &pool,
        "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id=1",
    )
    .await;
    let replay = publisher.publish(&first_request).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.result, first.result);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM rakyatdata.event_outbox").await,
        replay_outbox
    );
    assert_eq!(
        count(
            &pool,
            "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id=1"
        )
        .await,
        replay_counter
    );
    let unchanged_replay = publisher
        .publish(&request(
            "publication_dataset",
            "chain-2",
            "run-chain-2",
            "publication_source",
            "new-id-ignored",
            1,
            3,
        ))
        .await
        .unwrap();
    assert!(unchanged_replay.replayed);
    assert_eq!(
        unchanged_replay.result,
        PublicationResult::Unchanged {
            version_id: "version-a".to_owned()
        }
    );
    let stale_snapshot = rejection_snapshot(&pool, "stale").await;
    let stale = publisher
        .publish(&request(
            "publication_dataset",
            "stale",
            "run-stale",
            "publication_source",
            "version-c",
            5,
            0,
        ))
        .await;
    assert_eq!(
        stale,
        Err(PublicationError::Stale {
            current_generation: 3
        })
    );
    assert_rejected_publish_is_unchanged(&pool, "stale", "run-stale", &stale_snapshot).await;
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM rakyatdata.dataset_version WHERE version_id = 'version-c'"
        )
        .await,
        0
    );
    assert_eq!(count(&pool, "SELECT count(*) FROM rakyatdata.artifact_blob WHERE sha256 = decode(repeat('05', 32), 'hex')").await, 0);
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn case_07_lease_lost_fence_owner_expiry_and_state() {
    let pool = writer_pool().await;
    let publisher = PgPublisher::new(pool.clone());
    let expected_generation = generation(&pool, "publication_dataset").await;
    for (job, run) in [
        ("wrong-fence", "run-wrong-fence"),
        ("fence-advanced", "run-fence-advanced"),
        ("wrong-owner", "run-wrong-owner"),
        ("expired", "run-expired"),
        ("not-leased", "run-not-leased"),
    ] {
        let before = rejection_snapshot(&pool, job).await;
        let mut request = request(
            "publication_dataset",
            job,
            run,
            "publication_source",
            "lease-version",
            4,
            expected_generation,
        );
        if job == "wrong-fence" {
            request.run.fence = 2;
        }
        if job == "wrong-owner" {
            request.run.lease_owner = "worker-b";
        }
        assert_eq!(
            publisher.publish(&request).await,
            Err(PublicationError::LeaseLost)
        );
        assert_rejected_publish_is_unchanged(&pool, job, run, &before).await;
        if job == "fence-advanced" {
            let rejection = RejectionRequest {
                run: request.run,
                status: RejectionStatus::Failed,
                error_code: "synthetic",
                observation: request.observation,
                blob: None,
                quality_checks_json: "{}",
                checked_at_micros: 1,
            };
            assert_eq!(
                publisher.reject(&rejection).await,
                Err(PublicationError::LeaseLost)
            );
            assert_rejected_publish_is_unchanged(&pool, job, run, &before).await;
        }
    }
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn case_08_and_09_not_enabled_and_source_revision_changed() {
    let pool = writer_pool().await;
    let publisher = PgPublisher::new(pool.clone());
    let disabled_before = rejection_snapshot(&pool, "disabled").await;
    assert_eq!(
        publisher
            .publish(&request(
                "synthetic_dataset",
                "disabled",
                "run-disabled",
                "disabled_source",
                "v-disabled",
                4,
                0
            ))
            .await,
        Err(PublicationError::NotEnabled)
    );
    assert_rejected_publish_is_unchanged(&pool, "disabled", "run-disabled", &disabled_before).await;
    let source_revision_before = rejection_snapshot(&pool, "source-revision").await;
    assert_eq!(
        publisher
            .publish(&request(
                "publication_dataset",
                "source-revision",
                "run-source-revision",
                "changed_source",
                "v-source",
                4,
                generation(&pool, "publication_dataset").await
            ))
            .await,
        Err(PublicationError::SourceRevisionChanged)
    );
    assert_rejected_publish_is_unchanged(
        &pool,
        "source-revision",
        "run-source-revision",
        &source_revision_before,
    )
    .await;
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn case_10_and_11_blob_and_version_id_conflicts_rollback() {
    let pool = writer_pool().await;
    let publisher = PgPublisher::new(pool.clone());
    let expected_generation = generation(&pool, "publication_dataset").await;
    let blob_before = rejection_snapshot(&pool, "blob-conflict").await;
    let mut blob = request(
        "publication_dataset",
        "blob-conflict",
        "run-blob-conflict",
        "publication_source",
        "v-blob",
        1,
        expected_generation,
    );
    blob.blobs = Box::leak(Box::new([BlobRecord {
        sha256: hash(1),
        size_bytes: 99,
        storage_key: "private/blob-a",
    }]));
    assert_eq!(
        publisher.publish(&blob).await,
        Err(PublicationError::Conflict)
    );
    assert_rejected_publish_is_unchanged(&pool, "blob-conflict", "run-blob-conflict", &blob_before)
        .await;
    let version_before = rejection_snapshot(&pool, "version-conflict").await;
    assert_eq!(
        publisher
            .publish(&request(
                "publication_dataset",
                "version-conflict",
                "run-version-conflict",
                "publication_source",
                "version-a",
                4,
                expected_generation
            ))
            .await,
        Err(PublicationError::Conflict)
    );
    assert_rejected_publish_is_unchanged(
        &pool,
        "version-conflict",
        "run-version-conflict",
        &version_before,
    )
    .await;
    assert_eq!(count(&pool, "SELECT count(*) FROM rakyatdata.artifact_blob WHERE sha256 = decode(repeat('04', 32), 'hex')").await, 0);
    assert_eq!(count(&pool, "SELECT count(*) FROM rakyatdata.dataset_version WHERE snapshot_fingerprint = decode(repeat('04', 32), 'hex')").await, 0);
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn case_12_reject_failed_quarantined_and_replay() {
    let pool = writer_pool().await;
    let publisher = PgPublisher::new(pool.clone());
    let counter_before = count(
        &pool,
        "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id=1",
    )
    .await;
    for (job, run, status) in [
        (
            "reject-failed",
            "run-reject-failed",
            RejectionStatus::Failed,
        ),
        (
            "reject-quarantined",
            "run-reject-quarantined",
            RejectionStatus::Quarantined,
        ),
    ] {
        let base = request(
            "publication_dataset",
            job,
            run,
            "publication_source",
            "unused",
            4,
            generation(&pool, "publication_dataset").await,
        );
        let rejection = RejectionRequest {
            run: base.run,
            status,
            error_code: "synthetic",
            observation: base.observation,
            blob: None,
            quality_checks_json: "{}",
            checked_at_micros: 1,
        };
        publisher.reject(&rejection).await.unwrap();
        publisher.reject(&rejection).await.unwrap();
        if job == "reject-failed" {
            let before = rejection_snapshot(&pool, job).await;
            let reports = count(&pool, "SELECT count(*) FROM rakyatdata.quality_report").await;
            let observations =
                count(&pool, "SELECT count(*) FROM rakyatdata.source_observation").await;
            let versions = count(&pool, "SELECT count(*) FROM rakyatdata.dataset_version").await;
            let blobs = count(&pool, "SELECT count(*) FROM rakyatdata.artifact_blob").await;
            assert_eq!(
                publisher.publish(&base).await,
                Err(PublicationError::AlreadyFinalized)
            );
            let after = rejection_snapshot(&pool, job).await;
            assert_eq!(
                (after.counter, after.outbox, after.job),
                (before.counter, before.outbox, before.job)
            );
            assert_eq!(
                count(&pool, "SELECT count(*) FROM rakyatdata.quality_report").await,
                reports
            );
            assert_eq!(
                count(&pool, "SELECT count(*) FROM rakyatdata.source_observation").await,
                observations
            );
            assert_eq!(
                count(&pool, "SELECT count(*) FROM rakyatdata.dataset_version").await,
                versions
            );
            assert_eq!(
                count(&pool, "SELECT count(*) FROM rakyatdata.artifact_blob").await,
                blobs
            );
        }
        let outcome = sqlx::query_scalar::<_, String>(
            "SELECT outcome FROM rakyatdata.ingestion_run WHERE dataset_id = 'publication_dataset' AND run_id = $1",
        )
        .bind(run)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(outcome, status.as_str());
        assert_eq!(
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT version_id FROM rakyatdata.quality_report WHERE run_id = $1",
            )
            .bind(run)
            .fetch_one(&pool)
            .await
            .unwrap(),
            None
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM rakyatdata.quality_report WHERE run_id = $1",
            )
            .bind(run)
            .fetch_one(&pool)
            .await
            .unwrap(),
            1
        );
        assert_eq!(
            sqlx::query_as::<_, (String, bool, bool)>(
                "SELECT state, lease_owner IS NULL, lease_until IS NULL \
                 FROM rakyatdata.ingestion_job WHERE job_id = $1",
            )
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap(),
            (status.as_str().to_owned(), true, true)
        );
        let other_status = match status {
            RejectionStatus::Failed => RejectionStatus::Quarantined,
            RejectionStatus::Quarantined => RejectionStatus::Failed,
        };
        assert_eq!(
            publisher
                .reject(&RejectionRequest {
                    status: other_status,
                    ..rejection
                })
                .await,
            Err(PublicationError::AlreadyFinalized)
        );
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM rakyatdata.quality_report WHERE status IN ('failed','quarantined')").await, 2);
    assert_eq!(
        count(
            &pool,
            "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id=1"
        )
        .await,
        counter_before
    );
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn case_13_concurrent_first_publication_has_one_winner() {
    let pool = writer_pool().await;
    let first = PgPublisher::new(pool.clone());
    let second = PgPublisher::new(pool.clone());
    let counter_before = count(
        &pool,
        "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id=1",
    )
    .await;
    let one = request(
        "concurrent_dataset",
        "concurrent-1",
        "run-concurrent-1",
        "concurrent_source",
        "concurrent-a",
        3,
        0,
    );
    let mut two = request(
        "concurrent_dataset",
        "concurrent-2",
        "run-concurrent-2",
        "concurrent_source",
        "concurrent-b",
        4,
        0,
    );
    two.version.schema_fingerprint = hash(10);
    let owner = connect_pool(&std::env::var("PGUSER").unwrap()).await;
    let mut barrier = owner.begin().await.unwrap();
    sqlx::query(
        "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id = 1 FOR UPDATE",
    )
    .execute(&mut *barrier)
    .await
    .unwrap();
    // Hold the counter until the winner waits there and the loser waits on its
    // current_version insert; distinct inputs prevent earlier insert contention.
    let release = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let waiting = count(&owner, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND usename = 'publication_writer' AND wait_event_type = 'Lock'").await;
                if waiting == 2 { break; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.expect("both publications must wait at the barrier");
        barrier.commit().await.unwrap();
    };
    let (left, right, ()) = tokio::join!(first.publish(&one), second.publish(&two), release);
    let winner = left.as_ref().or(right.as_ref()).unwrap();
    assert!(matches!(
        winner.result,
        PublicationResult::Published { generation: 1, .. }
    ));
    assert!(matches!(
        (&left, &right),
        (
            Ok(_),
            Err(PublicationError::Stale {
                current_generation: 1
            })
        ) | (
            Err(PublicationError::Stale {
                current_generation: 1
            }),
            Ok(_)
        )
    ));
    assert_eq!(count(&pool, "SELECT generation FROM rakyatdata.current_version WHERE dataset_id='concurrent_dataset'").await, 1);
    assert_eq!(
        count(
            &pool,
            "SELECT count(*) FROM rakyatdata.event_outbox WHERE dataset_id='concurrent_dataset'"
        )
        .await,
        1
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM rakyatdata.ingestion_run WHERE run_id IN ('run-concurrent-1', 'run-concurrent-2') AND outcome = 'succeeded'").await,
        1
    );
    assert_eq!(
        count(&pool, "SELECT count(*) FROM rakyatdata.ingestion_run WHERE run_id IN ('run-concurrent-1', 'run-concurrent-2') AND outcome = 'running'").await,
        1
    );
    assert_eq!(
        count(
            &pool,
            "SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id=1"
        )
        .await,
        counter_before + 1
    );
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 fixtures; run via database CI script"]
async fn case_14_writer_cannot_mutate_immutable_or_dataset_rows() {
    let pool = writer_pool().await;
    for statement in [
        "UPDATE rakyatdata.dataset_version SET version_id = version_id",
        "DELETE FROM rakyatdata.event_outbox",
        "UPDATE rakyatdata.dataset SET enabled = false",
    ] {
        let error = sqlx::query(statement).execute(&pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("42501")
        );
    }
    pool.close().await;
}

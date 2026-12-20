//! Disposable PostgreSQL 18 outbox reader integration lane.
use rakyatdata_core::{
    domain::{DatasetId, VersionId},
    event_outbox::{EventReader, MAX_BATCH, ReaderError},
    publication::{
        ArtifactRole, BlobRecord, ObservationRecord, PublicationRequest, Publisher, RunIdentity,
        VersionArtifactRecord, VersionRecord,
    },
};
use rakyatdata_metadata::{PgEventReader, PgPublisher};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::{path::Path, time::Duration};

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
    let storage_key = Box::leak(format!("private/event-blob-{snapshot}").into_boxed_str());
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

#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 harness"]
async fn ordered_reader_and_privileges() {
    let owner = connect_pool(&std::env::var("PGUSER").unwrap()).await;
    let reader_pool = connect_pool("event_reader").await;
    let reader = PgEventReader::new(reader_pool.clone());
    let publisher = PgPublisher::new(connect_pool("publication_writer").await);
    let t0 = reader.tail().await.unwrap();
    // This disposable lane runs without concurrent writers.
    for (job, run, version, snapshot, generation) in [
        ("event-1", "run-event-1", "event-version-1", 21, 0),
        ("event-2", "run-event-2", "event-version-2", 22, 1),
        ("event-3", "run-event-3", "event-version-3", 23, 2),
    ] {
        let r = request(
            "event_dataset",
            job,
            run,
            "event_source",
            version,
            snapshot,
            generation,
        );
        publisher.publish(&r).await.unwrap();
    }
    assert_eq!(reader.tail().await.unwrap(), t0 + 3);
    let all = reader.read_after(t0, MAX_BATCH).await.unwrap();
    assert_eq!(all.events.len(), 3);
    assert_eq!(
        all.events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
        vec![t0 + 1, t0 + 2, t0 + 3]
    );
    let stored: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT sequence, event_id, payload::text
         FROM rakyatdata.event_outbox
         WHERE sequence > $1
         ORDER BY sequence",
    )
    .bind(t0)
    .fetch_all(&owner)
    .await
    .unwrap();
    assert_eq!(
        all.events
            .iter()
            .map(|e| (e.sequence, e.event_id.clone(), e.payload_json.clone()))
            .collect::<Vec<_>>(),
        stored
    );
    assert_eq!(all.next_cursor, t0 + 3);
    let empty = reader.read_after(all.next_cursor, 1).await.unwrap();
    assert!(empty.events.is_empty());
    assert_eq!(empty.next_cursor, all.next_cursor);
    let first = reader.read_after(t0, 2).await.unwrap();
    let second = reader.read_after(first.next_cursor, 2).await.unwrap();
    assert_eq!([first.events, second.events].concat(), all.events);
    let middle = reader.resolve(&all.events[1].event_id).await.unwrap();
    assert_eq!(middle, t0 + 2);
    assert_eq!(
        reader.read_after(middle, 10).await.unwrap().events,
        all.events[2..]
    );
    assert_eq!(
        reader.resolve("unknown-event-id").await,
        Err(ReaderError::ResyncRequired)
    );
    // Simulate an approved prune without deleting rows; no retention is enabled.
    sqlx::query(
        "UPDATE rakyatdata.event_counter
         SET pruned_through = $1
         WHERE singleton_id = 1",
    )
    .bind(middle)
    .execute(&owner)
    .await
    .unwrap();
    assert_eq!(
        reader.resolve(&all.events[0].event_id).await,
        Err(ReaderError::ResyncRequired)
    );
    assert_eq!(
        reader.resolve(&all.events[1].event_id).await.unwrap(),
        middle
    );
    assert_eq!(
        reader.read_after(t0, 10).await,
        Err(ReaderError::ResyncRequired)
    );
    assert_eq!(
        reader.read_after(middle, 10).await.unwrap().events,
        all.events[2..]
    );
    sqlx::query(
        "UPDATE rakyatdata.event_counter
         SET pruned_through = 0
         WHERE singleton_id = 1",
    )
    .execute(&owner)
    .await
    .unwrap();
    for (cursor, limit) in [(t0 + 4, 1), (-1, 1), (0, 0), (0, MAX_BATCH + 1)] {
        assert_eq!(
            reader.read_after(cursor, limit).await,
            Err(ReaderError::InvalidRequest)
        );
    }
    for sql in [
        "SELECT rollback_actor FROM rakyatdata.event_outbox",
        "SELECT * FROM rakyatdata.event_outbox",
        "SELECT * FROM rakyatdata.current_version",
        "UPDATE rakyatdata.event_counter SET last_sequence = 0",
        "INSERT INTO rakyatdata.event_outbox (sequence) VALUES (1)",
        "DELETE FROM rakyatdata.event_outbox",
    ] {
        let error = sqlx::query(sql).execute(&reader_pool).await.unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|e| e.code()).as_deref(),
            Some("42501"),
            "{sql}"
        );
    }
    let mut barrier = owner.begin().await.unwrap();
    sqlx::query(
        "SELECT last_sequence
         FROM rakyatdata.event_counter
         WHERE singleton_id = 1
         FOR UPDATE",
    )
    .execute(&mut *barrier)
    .await
    .unwrap();
    let fourth = request(
        "event_dataset",
        "event-4",
        "run-event-4",
        "event_source",
        "event-version-4",
        24,
        3,
    );
    let check_and_release = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let waiting: i64 = sqlx::query_scalar(
                    "SELECT count(*)
                     FROM pg_stat_activity
                     WHERE datname = current_database()
                       AND usename = 'publication_writer'
                       AND wait_event_type = 'Lock'",
                )
                .fetch_one(&owner)
                .await
                .unwrap();
                if waiting == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("publisher must wait on counter");
        assert_eq!(reader.tail().await.unwrap(), t0 + 3);
        assert!(
            reader
                .read_after(t0 + 3, 10)
                .await
                .unwrap()
                .events
                .is_empty()
        );
        barrier.commit().await.unwrap();
    };
    let (published, ()) = tokio::join!(publisher.publish(&fourth), check_and_release);
    published.unwrap();
    assert_eq!(reader.tail().await.unwrap(), t0 + 4);
    assert_eq!(reader.read_after(t0 + 3, 10).await.unwrap().events.len(), 1);

    let tail = t0 + 4;
    // Simulate rows becoming physically out of order; correctness depends on
    // sequence rather than heap order.
    for (sequence, event_id, generation) in [
        (tail + 2, "event-reversed-2", 1000_i64),
        (tail + 1, "event-reversed-1", 1001_i64),
    ] {
        sqlx::query(
            "INSERT INTO rakyatdata.event_outbox
                 (sequence, event_id, dataset_id, version_id, previous_version_id,
                  generation, schema_fingerprint, changed_at, reason, logical_manifest_url, payload)
             SELECT $1, $2, dataset_id, version_id, previous_version_id,
                    $3, schema_fingerprint, changed_at, reason, logical_manifest_url, payload
             FROM rakyatdata.event_outbox
             WHERE sequence = $4",
        )
        .bind(sequence)
        .bind(event_id)
        .bind(generation)
        .bind(tail)
        .execute(&owner)
        .await
        .unwrap();
    }
    sqlx::query(
        "UPDATE rakyatdata.event_counter
         SET last_sequence = $1
         WHERE singleton_id = 1",
    )
    .bind(tail + 2)
    .execute(&owner)
    .await
    .unwrap();
    let reversed = reader.read_after(tail, 2).await.unwrap();
    assert_eq!(
        reversed
            .events
            .iter()
            .map(|event| event.sequence)
            .collect::<Vec<_>>(),
        vec![tail + 1, tail + 2]
    );
    let page = reader.read_after(tail, 1).await.unwrap();
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].sequence, tail + 1);

    // Hold the outbox relation lock while committing a synthetic next event.
    // The reader can capture its counter snapshot, but must wait before it
    // can read the outbox. READ COMMITTED would observe the new event after
    // the lock is released; REPEATABLE READ must keep the original snapshot.
    let before = reader.tail().await.unwrap();
    let next = before + 1;
    let mut snapshot_barrier = owner.begin().await.unwrap();
    let blocker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *snapshot_barrier)
        .await
        .unwrap();
    sqlx::query("LOCK TABLE rakyatdata.event_outbox IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *snapshot_barrier)
        .await
        .unwrap();
    // Copy a real synthetic publication's metadata and adjust its event ID
    // and sequence. This owner-only fixture is not a product writer.
    let inserted = sqlx::query(
        "INSERT INTO rakyatdata.event_outbox
             (sequence, event_id, dataset_id, version_id, previous_version_id,
              generation, schema_fingerprint, changed_at, reason, logical_manifest_url, payload)
         SELECT $1, $2, dataset_id, version_id, previous_version_id,
                $3, schema_fingerprint, changed_at, reason, logical_manifest_url,
                payload || jsonb_build_object('event_id', $2::text)
         FROM rakyatdata.event_outbox
         WHERE sequence = $4",
    )
    .bind(next)
    .bind("event-snapshot-barrier")
    .bind(1002_i64)
    .bind(tail)
    .execute(&mut *snapshot_barrier)
    .await
    .unwrap();
    assert_eq!(inserted.rows_affected(), 1);
    sqlx::query(
        "UPDATE rakyatdata.event_counter
         SET last_sequence = $1
         WHERE singleton_id = 1",
    )
    .bind(next)
    .execute(&mut *snapshot_barrier)
    .await
    .unwrap();

    let observe_and_commit = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                // Require the actual reader's ungranted outbox relation lock
                // and the exact blocker, not merely an arbitrary lock wait.
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1
                         FROM pg_locks l
                         JOIN pg_stat_activity a ON a.pid = l.pid
                         WHERE a.datname = current_database()
                           AND a.usename = 'event_reader'
                           AND l.locktype = 'relation'
                           AND l.relation = 'rakyatdata.event_outbox'::regclass
                           AND l.mode = 'AccessShareLock'
                           AND NOT l.granted
                           AND $1 = ANY(pg_blocking_pids(a.pid))
                     )",
                )
                .bind(blocker)
                .fetch_one(&owner)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("reader must wait on outbox after reading counter");
        snapshot_barrier.commit().await.unwrap();
    };
    let (during, ()) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(reader.read_after(before, 10), observe_and_commit)
    })
    .await
    .expect("snapshot reader and barrier must complete");
    let during = during.unwrap();
    assert!(during.events.is_empty(), "reader snapshot changed");
    assert_eq!(during.next_cursor, before);
    assert_eq!(reader.tail().await.unwrap(), next);
    let after = reader.read_after(before, 10).await.unwrap();
    assert_eq!(after.events.len(), 1);
    assert_eq!(after.events[0].sequence, next);
    assert_eq!(after.events[0].event_id, "event-snapshot-barrier");
    assert_eq!(after.next_cursor, next);
}

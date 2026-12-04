//! Job lease integration lane for the isolated PostgreSQL 18 harness.
use rakyatdata_core::job_lease::{
    ClaimRequest, JobLeaser, LeaseError, MIN_LEASE_MICROS, RenewRequest, RetryRequest,
};
use rakyatdata_core::{
    domain::VersionId,
    publication::{
        ArtifactRole, BlobRecord, ObservationRecord, PublicationError, PublicationRequest,
        Publisher, VersionArtifactRecord, VersionRecord,
    },
};
use rakyatdata_metadata::{PgJobLeaser, PgPublisher};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use std::{path::Path, time::Duration};

async fn pool(user: &str) -> sqlx::PgPool {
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
                .username(user)
                .database("rakyatdata_ci")
                .ssl_mode(PgSslMode::Disable),
        )
        .await
        .unwrap()
}

// One ordered scenario keeps the globally selected due job deterministic.
#[tokio::test]
#[ignore = "requires isolated PostgreSQL 18 harness"]
async fn claim_renew_reclaim_and_retry() {
    let leaser_pool = pool("job_leaser").await;
    let owner = pool(&std::env::var("PGUSER").unwrap()).await;
    let leaser = PgJobLeaser::new(leaser_pool.clone());
    let request = ClaimRequest {
        lease_owner: "worker-a",
        run_id: "lease-run-1",
        lease_micros: MIN_LEASE_MICROS * 30,
    };
    let first = leaser.claim(&request).await.unwrap().unwrap();
    assert_eq!(
        (&*first.dataset_id, &*first.job_id),
        ("lease_dataset", "lease-due")
    );
    assert_eq!(
        (
            first.attempt,
            first.fence,
            first.source_config_revision.as_str(),
            first.reclaimed
        ),
        (1, 1, "v7", false)
    );
    // Cases 1–3: inspect the committed rows and replay.
    let job: (String, Option<String>, i64, i64, bool) = sqlx::query_as(
        "SELECT state, lease_owner, fence, attempt_count, lease_until > clock_timestamp()
         FROM rakyatdata.ingestion_job
         WHERE job_id = 'lease-due'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(job, ("leased".into(), Some("worker-a".into()), 1, 1, true));
    let run: (i64, i64, String, String, bool) = sqlx::query_as(
        "SELECT attempt, captured_fence, source_config_revision, outcome, ended_at IS NULL
         FROM rakyatdata.ingestion_run
         WHERE dataset_id = 'lease_dataset' AND run_id = 'lease-run-1'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(run, (1, 1, "v7".into(), "running".into(), true));
    let replay = leaser.claim(&request).await.unwrap().unwrap();
    assert_eq!(first, replay);
    let replay_rows: (i64, i64) = sqlx::query_as(
        "SELECT j.fence, count(r.run_id)
         FROM rakyatdata.ingestion_job j
         JOIN rakyatdata.ingestion_run r ON r.dataset_id = j.dataset_id AND r.job_id = j.job_id
         WHERE j.job_id = 'lease-due'
         GROUP BY j.fence",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(replay_rows, (1, 1));
    assert_eq!(
        leaser
            .claim(&ClaimRequest {
                lease_owner: "intruder",
                ..request
            })
            .await,
        Err(LeaseError::Conflict)
    );
    let after_conflict: (i64, i64, Option<String>, i64) = sqlx::query_as(
        "SELECT j.fence, j.attempt_count, j.lease_owner, count(r.run_id)
         FROM rakyatdata.ingestion_job j
         JOIN rakyatdata.ingestion_run r ON r.dataset_id = j.dataset_id AND r.job_id = j.job_id
         WHERE j.job_id = 'lease-due'
         GROUP BY j.fence, j.attempt_count, j.lease_owner",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(after_conflict, (1, 1, Some("worker-a".into()), 1));
    let empty = ClaimRequest {
        run_id: "no-due",
        ..request
    };
    assert_eq!(leaser.claim(&empty).await.unwrap(), None);
    // Case 2: neither ineligible fixture was modified or given a run.
    let untouched: Vec<(String, String, i64, i64, i64)> = sqlx::query_as(
        "SELECT j.job_id, j.state, j.fence, j.attempt_count, count(r.run_id)
         FROM rakyatdata.ingestion_job j
         LEFT JOIN rakyatdata.ingestion_run r ON r.dataset_id = j.dataset_id AND r.job_id = j.job_id
         WHERE j.job_id IN ('lease-future', 'lease-disabled')
         GROUP BY j.job_id, j.state, j.fence, j.attempt_count
         ORDER BY j.job_id",
    )
    .fetch_all(&owner)
    .await
    .unwrap();
    assert_eq!(
        untouched,
        vec![
            ("lease-disabled".into(), "queued".into(), 0, 0, 0),
            ("lease-future".into(), "queued".into(), 0, 0, 0)
        ]
    );
    let identity = first.run_identity("worker-a").unwrap();
    let renewed = leaser
        .renew(&RenewRequest {
            run: identity,
            lease_micros: MIN_LEASE_MICROS * 60,
        })
        .await
        .unwrap();
    assert!(renewed > first.lease_until_micros);
    let mut wrong = identity;
    wrong.fence += 1;
    assert_eq!(
        leaser
            .renew(&RenewRequest {
                run: wrong,
                lease_micros: MIN_LEASE_MICROS
            })
            .await,
        Err(LeaseError::LeaseLost)
    );
    let mut wrong = identity;
    wrong.lease_owner = "other";
    assert_eq!(
        leaser
            .renew(&RenewRequest {
                run: wrong,
                lease_micros: MIN_LEASE_MICROS
            })
            .await,
        Err(LeaseError::LeaseLost)
    );
    // Case 6: owner fixture simulates expiry without waiting.
    sqlx::query(
        "UPDATE rakyatdata.ingestion_job
                 SET lease_until = clock_timestamp() - interval '1 second'
                 WHERE job_id = 'lease-due'",
    )
    .execute(&owner)
    .await
    .unwrap();
    let expired_before: (i64, bool) = sqlx::query_as(
        "SELECT (extract(epoch FROM lease_until) * 1000000)::bigint,
                lease_until < clock_timestamp()
         FROM rakyatdata.ingestion_job WHERE job_id = 'lease-due'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert!(expired_before.1);
    assert_eq!(
        leaser
            .renew(&RenewRequest {
                run: identity,
                lease_micros: MIN_LEASE_MICROS
            })
            .await,
        Err(LeaseError::LeaseLost)
    );
    let expired_after: (i64, bool) = sqlx::query_as(
        "SELECT (extract(epoch FROM lease_until) * 1000000)::bigint,
                lease_until < clock_timestamp()
         FROM rakyatdata.ingestion_job WHERE job_id = 'lease-due'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(expired_after, expired_before);
    let expired_replay = leaser.claim(&request).await.unwrap().unwrap();
    assert_eq!(
        (
            &expired_replay.job_id,
            &expired_replay.run_id,
            expired_replay.fence
        ),
        (&first.job_id, &first.run_id, first.fence)
    );
    let expired: bool = sqlx::query_scalar(
        "SELECT to_timestamp($1::double precision / 1000000)
                < clock_timestamp()",
    )
    .bind(expired_replay.lease_until_micros)
    .fetch_one(&owner)
    .await
    .unwrap();
    assert!(expired);
    let second_request = ClaimRequest {
        lease_owner: "worker-b",
        run_id: "lease-run-2",
        ..request
    };
    let second = leaser.claim(&second_request).await.unwrap().unwrap();
    assert_eq!(
        (second.attempt, second.fence, second.reclaimed),
        (2, 2, true)
    );
    let old: (String, Option<String>, bool) = sqlx::query_as(
        "SELECT outcome, error_code, ended_at IS NOT NULL
         FROM rakyatdata.ingestion_run
         WHERE dataset_id = 'lease_dataset' AND run_id = 'lease-run-1'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(
        old,
        (
            "lease_lost".to_owned(),
            Some("lease_expired".to_owned()),
            true
        )
    );
    assert_eq!(
        leaser
            .renew(&RenewRequest {
                run: identity,
                lease_micros: MIN_LEASE_MICROS
            })
            .await,
        Err(LeaseError::AlreadyFinalized)
    );
    assert_eq!(
        leaser
            .release_for_retry(&RetryRequest {
                run: identity,
                error_code: "transient",
                delay_micros: 0
            })
            .await,
        Err(LeaseError::AlreadyFinalized)
    );
    assert_eq!(leaser.claim(&request).await, Err(LeaseError::Conflict));
    // Case 7: publication sees the terminal old run before touching artifacts.
    let blobs = [BlobRecord {
        sha256: [1; 32],
        size_bytes: 10,
        storage_key: "private/lease",
    }];
    let artifacts = [VersionArtifactRecord {
        role: ArtifactRole::Normalized,
        ordinal: 0,
        sha256: [1; 32],
        partition_key: "p",
        row_count: 1,
    }];
    let publication = PublicationRequest {
        run: identity,
        expected_generation: 0,
        version: VersionRecord {
            version_id: VersionId::new("lease-v1").unwrap(),
            schema_fingerprint: [9; 32],
            schema_algorithm: "schema.v1",
            canonical_schema_json: "{}",
            source_attribution: "Synthetic",
            source_license: "CC-BY-4.0",
            transform_revision: "transform.v1",
            first_retrieved_at_micros: 1,
            first_source_published_at_micros: None,
            canonical_identity_preimage_json: "{}",
            first_publication_manifest_json: "{}",
            snapshot_fingerprint: [1; 32],
        },
        blobs: &blobs,
        artifacts: &artifacts,
        observation: ObservationRecord {
            observation_id: "lease-obs",
            source_id: "lease_source",
            partition_key: "p",
            retrieved_at_micros: 1,
            source_published_at_micros: None,
            validator: None,
            raw_blob_sha256: None,
        },
        quality_checks_json: "{}",
        checked_at_micros: 1,
        event_id: "lease-event",
        logical_manifest_url: "https://example.invalid/manifest",
    };
    let publisher = PgPublisher::new(pool("publication_writer").await);
    assert_eq!(
        publisher.publish(&publication).await,
        Err(PublicationError::AlreadyFinalized)
    );
    let active: (String, Option<String>, i64, String) = sqlx::query_as(
        "SELECT j.state, j.lease_owner, j.fence, r.outcome
         FROM rakyatdata.ingestion_job j
         JOIN rakyatdata.ingestion_run r ON r.dataset_id = j.dataset_id AND r.job_id = j.job_id
         WHERE j.job_id = 'lease-due' AND r.run_id = 'lease-run-2'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(
        active,
        (
            "leased".into(),
            Some("worker-b".into()),
            2,
            "running".into()
        )
    );
    let versions: i64 = sqlx::query_scalar(
        "SELECT count(*)
         FROM rakyatdata.current_version
         WHERE dataset_id = 'lease_dataset'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(versions, 0);
    // Case 8: a delayed retry is not claimable until its due time.
    let delayed = RetryRequest {
        run: second.run_identity("worker-b").unwrap(),
        error_code: "transient",
        delay_micros: 60_000_000,
    };
    leaser.release_for_retry(&delayed).await.unwrap();
    let failed: (String, Option<String>, bool, String) = sqlx::query_as(
        "SELECT r.outcome, r.error_code, r.ended_at IS NOT NULL, j.state
         FROM rakyatdata.ingestion_run r
         JOIN rakyatdata.ingestion_job j ON j.dataset_id = r.dataset_id AND j.job_id = r.job_id
         WHERE r.dataset_id = 'lease_dataset' AND r.run_id = 'lease-run-2'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(
        failed,
        (
            "failed".into(),
            Some("transient".into()),
            true,
            "retry_wait".into()
        )
    );
    leaser.release_for_retry(&delayed).await.unwrap();
    let in_window: bool = sqlx::query_scalar(
        "SELECT next_attempt_at - clock_timestamp() BETWEEN interval '55 seconds' AND interval '60 seconds'
         FROM rakyatdata.ingestion_job
         WHERE job_id = 'lease-due'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert!(in_window);
    assert_eq!(leaser.claim(&empty).await.unwrap(), None);
    // Owner fixture advances the delayed retry without a wall-clock wait.
    sqlx::query(
        "UPDATE rakyatdata.ingestion_job
                 SET next_attempt_at = clock_timestamp() - interval '1 second'
                 WHERE job_id = 'lease-due'",
    )
    .execute(&owner)
    .await
    .unwrap();
    let delayed_claim = leaser
        .claim(&ClaimRequest {
            lease_owner: "worker-c",
            run_id: "lease-run-3",
            ..request
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!((delayed_claim.attempt, delayed_claim.fence), (3, 3));
    let retry = RetryRequest {
        run: delayed_claim.run_identity("worker-c").unwrap(),
        error_code: "transient",
        delay_micros: 0,
    };
    leaser.release_for_retry(&retry).await.unwrap();
    leaser.release_for_retry(&retry).await.unwrap();
    let third = leaser
        .claim(&ClaimRequest {
            lease_owner: "worker-d",
            run_id: "lease-run-4",
            ..request
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!((third.attempt, third.fence), (4, 4));
    leaser.release_for_retry(&retry).await.unwrap();
    let current: (String, i64, i64) = sqlx::query_as(
        "SELECT state, fence, attempt_count FROM rakyatdata.ingestion_job WHERE job_id='lease-due'",
    )
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(current, ("leased".to_owned(), 4, 4));
    // A terminal E2-style failure at the same fence is not a retry replay.
    // Owner fixture represents the rows written by reject(Failed).
    sqlx::query(
        "UPDATE rakyatdata.ingestion_run
                 SET outcome = 'failed', error_code = 'terminal', ended_at = clock_timestamp()
                 WHERE dataset_id = 'lease_dataset' AND run_id = 'lease-run-4'",
    )
    .execute(&owner)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE rakyatdata.ingestion_job
                 SET state = 'failed', lease_owner = NULL, lease_until = NULL
                 WHERE job_id = 'lease-due'",
    )
    .execute(&owner)
    .await
    .unwrap();
    assert_eq!(
        leaser
            .release_for_retry(&RetryRequest {
                run: third.run_identity("worker-d").unwrap(),
                error_code: "terminal",
                delay_micros: 0
            })
            .await,
        Err(LeaseError::AlreadyFinalized)
    );

    // Case 9: lease_dataset is terminal or future, so only concurrency jobs are due.
    sqlx::query(
        "UPDATE rakyatdata.ingestion_job
                 SET next_attempt_at = clock_timestamp() - interval '1 hour'
                 WHERE job_id = 'lease-concurrent-1'",
    )
    .execute(&owner)
    .await
    .unwrap();
    let other = PgJobLeaser::new(pool("job_leaser").await);
    let c1 = ClaimRequest {
        lease_owner: "concurrent-a",
        run_id: "concurrent-run-1",
        ..request
    };
    let c2 = ClaimRequest {
        lease_owner: "concurrent-b",
        run_id: "concurrent-run-2",
        ..request
    };
    let (a, b) = tokio::join!(leaser.claim(&c1), other.claim(&c2));
    let claims: Vec<_> = [a.unwrap(), b.unwrap()].into_iter().flatten().collect();
    assert_eq!(claims.len(), 1);
    assert_eq!(
        (claims[0].job_id.as_str(), claims[0].fence),
        ("lease-concurrent-1", 1)
    );
    // Owner fixture resets the claimed job and makes both jobs due, preserving its fence.
    sqlx::query(
        "UPDATE rakyatdata.ingestion_job
                 SET state = 'queued', lease_owner = NULL, lease_until = NULL, next_attempt_at = clock_timestamp() - interval '1 hour'
                 WHERE dataset_id = 'lease_concurrency'",
    )
    .execute(&owner)
    .await
    .unwrap();
    let c3 = ClaimRequest {
        run_id: "concurrent-run-3",
        ..c1
    };
    let c4 = ClaimRequest {
        run_id: "concurrent-run-4",
        ..c2
    };
    let (a, b) = tokio::join!(leaser.claim(&c3), other.claim(&c4));
    let (a, b) = (a.unwrap().unwrap(), b.unwrap().unwrap());
    assert_ne!(a.job_id, b.job_id);
    for claim in [&a, &b] {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*)
            FROM rakyatdata.ingestion_run
            WHERE dataset_id = 'lease_concurrency' AND job_id = $1",
        )
        .bind(&claim.job_id)
        .fetch_one(&owner)
        .await
        .unwrap();
        assert_eq!(count, claim.attempt);
        assert_eq!(claim.fence, claim.attempt);
    }
    // Owner fixture resets X and schedules Y in the future. lease_dataset's
    // only formerly due job is terminal, and its other job is still future.
    sqlx::query(
        "UPDATE rakyatdata.ingestion_job
         SET state = 'queued', lease_owner = NULL, lease_until = NULL,
             next_attempt_at = CASE WHEN job_id = 'lease-concurrent-1'
                 THEN clock_timestamp() - interval '1 hour'
                 ELSE clock_timestamp() + interval '1 day' END
         WHERE dataset_id = 'lease_concurrency'",
    )
    .execute(&owner)
    .await
    .unwrap();
    let mut hold = owner.begin().await.unwrap();
    sqlx::query(
        "SELECT 1 FROM rakyatdata.ingestion_job
         WHERE job_id = 'lease-concurrent-1' FOR UPDATE",
    )
    .fetch_one(&mut *hold)
    .await
    .unwrap();
    let blocked = ClaimRequest {
        run_id: "barrier-run-x",
        ..c1
    };
    let skipped = tokio::time::timeout(Duration::from_secs(5), leaser.claim(&blocked))
        .await
        .expect("claim blocked on the held job instead of skipping it")
        .expect("claim with held job failed");
    assert_eq!(skipped, None);
    // Owner fixture makes Y due while X remains locked.
    sqlx::query(
        "UPDATE rakyatdata.ingestion_job
         SET next_attempt_at = clock_timestamp() - interval '1 hour'
         WHERE job_id = 'lease-concurrent-2'",
    )
    .execute(&owner)
    .await
    .unwrap();
    let unblocked = ClaimRequest {
        run_id: "barrier-run-y",
        ..c2
    };
    let y = tokio::time::timeout(Duration::from_secs(5), leaser.claim(&unblocked))
        .await
        .expect("claim blocked on X instead of skipping to Y")
        .expect("claim of Y failed")
        .expect("Y should be claimable while X is locked");
    assert_eq!(y.job_id, "lease-concurrent-2");
    hold.rollback().await.unwrap();
    let x = leaser.claim(&blocked).await.unwrap().unwrap();
    assert_eq!(x.job_id, "lease-concurrent-1");
    // Case 10: every forbidden operation is denied by PostgreSQL itself.
    for sql in [
        "INSERT INTO rakyatdata.ingestion_job (job_id)
         VALUES ('forbidden')",
        "UPDATE rakyatdata.dataset
         SET enabled = false",
        "UPDATE rakyatdata.current_version
         SET generation = 1",
        "INSERT INTO rakyatdata.event_outbox (event_id)
         VALUES ('forbidden')",
        "DELETE
         FROM rakyatdata.ingestion_run",
    ] {
        let err = sqlx::query(sql).execute(&leaser_pool).await.unwrap_err();
        assert_eq!(
            err.as_database_error().unwrap().code().as_deref(),
            Some("42501")
        );
    }

    // X remains leased after case 10. These owner fixtures simulate inconsistent
    // states the adapter itself never produces, isolating each guard. No further
    // claim depends on the eligibility of either concurrency job.
    let x_identity = x.run_identity("concurrent-a").unwrap();
    sqlx::query("UPDATE rakyatdata.ingestion_job SET fence = fence + 1 WHERE job_id = $1")
        .bind(&x.job_id)
        .execute(&owner)
        .await
        .unwrap();
    assert_eq!(
        leaser
            .release_for_retry(&RetryRequest {
                run: x_identity,
                error_code: "synthetic",
                delay_micros: 0
            })
            .await,
        Err(LeaseError::LeaseLost)
    );
    assert_eq!(
        leaser
            .renew(&RenewRequest {
                run: x_identity,
                lease_micros: MIN_LEASE_MICROS
            })
            .await,
        Err(LeaseError::LeaseLost)
    );
    let bumped: (String, Option<String>, i64, i64, String, bool) = sqlx::query_as(
        "SELECT j.state, j.lease_owner, j.fence,
                (extract(epoch FROM j.lease_until) * 1000000)::bigint,
                r.outcome, r.ended_at IS NULL
         FROM rakyatdata.ingestion_job j
         JOIN rakyatdata.ingestion_run r ON r.dataset_id = j.dataset_id AND r.job_id = j.job_id
         WHERE j.job_id = $1 AND r.run_id = $2",
    )
    .bind(&x.job_id)
    .bind(&x.run_id)
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(
        bumped,
        (
            "leased".into(),
            Some("concurrent-a".into()),
            x.fence + 1,
            x.lease_until_micros,
            "running".into(),
            true
        )
    );

    // Restore the fence and finalize only the run, leaving its job leased.
    sqlx::query("UPDATE rakyatdata.ingestion_job SET fence = fence - 1 WHERE job_id = $1")
        .bind(&x.job_id)
        .execute(&owner)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE rakyatdata.ingestion_run
         SET outcome = 'failed', error_code = 'synthetic', ended_at = clock_timestamp()
         WHERE dataset_id = $1 AND run_id = $2",
    )
    .bind(&x.dataset_id)
    .bind(&x.run_id)
    .execute(&owner)
    .await
    .unwrap();
    assert_eq!(
        leaser
            .renew(&RenewRequest {
                run: x_identity,
                lease_micros: MIN_LEASE_MICROS
            })
            .await,
        Err(LeaseError::AlreadyFinalized)
    );
    let finalized: (String, i64, i64, String, Option<String>, bool) = sqlx::query_as(
        "SELECT j.state, j.fence, (extract(epoch FROM j.lease_until) * 1000000)::bigint,
                r.outcome, r.error_code, r.ended_at IS NOT NULL
         FROM rakyatdata.ingestion_job j
         JOIN rakyatdata.ingestion_run r ON r.dataset_id = j.dataset_id AND r.job_id = j.job_id
         WHERE j.job_id = $1 AND r.run_id = $2",
    )
    .bind(&x.job_id)
    .bind(&x.run_id)
    .fetch_one(&owner)
    .await
    .unwrap();
    assert_eq!(
        finalized,
        (
            "leased".into(),
            x.fence,
            x.lease_until_micros,
            "failed".into(),
            Some("synthetic".into()),
            true
        )
    );
}

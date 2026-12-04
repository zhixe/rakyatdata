//! PostgreSQL publication adapter.
//!
//! The lock order is job, run, immutable blobs (digest order), schema/version,
//! `current_version`, then `event_counter`.  This deliberately differs from
//! the dataset-first protocol: the writer must not receive UPDATE on dataset.

use rakyatdata_core::publication::{
    BlobRecord, PublicationError, PublicationOutcome, PublicationRequest, PublicationResult,
    Publisher, RejectionRequest, validate_publication, validate_rejection,
};
use sqlx::{PgPool, Postgres, Transaction};

/// PostgreSQL implementation using a caller-owned, least-privilege pool.
pub struct PgPublisher {
    pool: PgPool,
}
impl PgPublisher {
    /// Wrap an existing pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

fn classify(code: Option<&str>) -> PublicationError {
    match code {
        Some("23514" | "22P02" | "22023" | "23503") => PublicationError::InvalidRequest,
        Some("40001" | "40P01") => PublicationError::Retryable,
        Some("23505") => PublicationError::Conflict,
        _ => PublicationError::Unavailable,
    }
}

fn map_db(error: sqlx::Error) -> PublicationError {
    match error.as_database_error().and_then(|error| error.code()) {
        Some(code) => classify(Some(&code)),
        None => classify(None),
    }
}

async fn put_blob(
    tx: &mut Transaction<'_, Postgres>,
    blob: BlobRecord<'_>,
) -> Result<(), PublicationError> {
    sqlx::query!(
        r#"INSERT INTO rakyatdata.artifact_blob (sha256, size_bytes, storage_key, verified_at)
           VALUES ($1, $2, $3, clock_timestamp())
           ON CONFLICT (sha256) DO NOTHING"#,
        &blob.sha256[..],
        blob.size_bytes,
        blob.storage_key
    )
    .execute(&mut **tx)
    .await
    .map_err(map_db)?;
    let row = sqlx::query!(
        r#"SELECT size_bytes, storage_key
           FROM rakyatdata.artifact_blob
           WHERE sha256 = $1"#,
        &blob.sha256[..]
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_db)?;
    if row
        .is_some_and(|row| row.size_bytes == blob.size_bytes && row.storage_key == blob.storage_key)
    {
        Ok(())
    } else {
        Err(PublicationError::Conflict)
    }
}

async fn live_run(
    tx: &mut Transaction<'_, Postgres>,
    r: rakyatdata_core::publication::RunIdentity<'_>,
) -> Result<String, PublicationError> {
    let job = sqlx::query!(
        r#"SELECT source_id, state, fence, lease_owner,
                  COALESCE(lease_until > clock_timestamp(), false) AS "lease_valid!"
           FROM rakyatdata.ingestion_job
           WHERE dataset_id = $1 AND job_id = $2
           FOR UPDATE"#,
        r.dataset_id.as_str(),
        r.job_id
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_db)?;
    let Some(job) = job else {
        return Err(PublicationError::LeaseLost);
    };
    if job.state != "leased"
        || job.fence != r.fence
        || job.lease_owner.as_deref() != Some(r.lease_owner)
        || !job.lease_valid
    {
        return Err(PublicationError::LeaseLost);
    }
    let run = sqlx::query!(
        r#"SELECT outcome, source_config_revision
           FROM rakyatdata.ingestion_run
           WHERE dataset_id = $1 AND run_id = $2
           FOR UPDATE"#,
        r.dataset_id.as_str(),
        r.run_id
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_db)?;
    let Some(run) = run else {
        return Err(PublicationError::LeaseLost);
    };
    if run.outcome != "running" {
        return Err(PublicationError::AlreadyFinalized);
    }
    let source = sqlx::query!(
        r#"SELECT config_revision
           FROM rakyatdata.source
           WHERE dataset_id = $1 AND source_id = $2"#,
        r.dataset_id.as_str(),
        job.source_id
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(map_db)?;
    let Some(source) = source else {
        return Err(PublicationError::Unavailable);
    };
    if source.config_revision != run.source_config_revision {
        return Err(PublicationError::SourceRevisionChanged);
    }
    Ok(job.source_id)
}

async fn observation(
    tx: &mut Transaction<'_, Postgres>,
    request: &PublicationRequest<'_>,
    source_id: &str,
) -> Result<(), PublicationError> {
    let o = request.observation;
    if o.source_id != source_id {
        return Err(PublicationError::InvalidRequest);
    }
    let raw = o.raw_blob_sha256.map(|hash| hash.to_vec());
    sqlx::query!(
        r#"INSERT INTO rakyatdata.source_observation
               (dataset_id, observation_id, source_id, run_id, partition_key,
                retrieved_at, source_published_at, validator, raw_blob_sha256)
           VALUES ($1, $2, $3, $4, $5,
                   timestamptz 'epoch' + $6::bigint * interval '1 microsecond',
                   CASE WHEN $7::bigint IS NULL THEN NULL
                        ELSE timestamptz 'epoch' + $7::bigint * interval '1 microsecond' END,
                   $8, $9)"#,
        request.run.dataset_id.as_str(),
        o.observation_id,
        o.source_id,
        request.run.run_id,
        o.partition_key,
        o.retrieved_at_micros,
        o.source_published_at_micros,
        o.validator,
        raw
    )
    .execute(&mut **tx)
    .await
    .map_err(map_db)?;
    Ok(())
}

impl Publisher for PgPublisher {
    async fn publish(
        &self,
        request: &PublicationRequest<'_>,
    ) -> Result<PublicationOutcome, PublicationError> {
        validate_publication(request)?;
        let mut tx = self.pool.begin().await.map_err(map_db)?;
        // Lock order is job, then run, then decide replay before lease validation.
        let job_locked = sqlx::query_scalar!(
            r#"SELECT true AS "locked!" FROM rakyatdata.ingestion_job
               WHERE dataset_id = $1 AND job_id = $2 FOR UPDATE"#,
            request.run.dataset_id.as_str(),
            request.run.job_id
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        if job_locked.is_none() {
            return Err(PublicationError::LeaseLost);
        }
        let replay = sqlx::query!(
            r#"SELECT job_id, attempt, captured_fence, outcome, result_version_id,
                      result_generation, result_event_id
               FROM rakyatdata.ingestion_run
               WHERE dataset_id = $1 AND run_id = $2
               FOR UPDATE"#,
            request.run.dataset_id.as_str(),
            request.run.run_id
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let Some(replay) = replay else {
            return Err(PublicationError::LeaseLost);
        };
        if replay.job_id != request.run.job_id
            || replay.attempt != request.run.attempt
            || replay.captured_fence != request.run.fence
        {
            return Err(PublicationError::LeaseLost);
        }
        if replay.outcome == "succeeded" {
            if let (Some(version_id), Some(generation), Some(event_id)) = (
                replay.result_version_id,
                replay.result_generation,
                replay.result_event_id,
            ) {
                let sequence = sqlx::query_scalar!(
                    r#"SELECT sequence
                       FROM rakyatdata.event_outbox
                       WHERE dataset_id = $1 AND event_id = $2"#,
                    request.run.dataset_id.as_str(),
                    event_id
                )
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_db)?
                .ok_or(PublicationError::Unavailable)?;
                return Ok(PublicationOutcome {
                    result: PublicationResult::Published {
                        version_id,
                        generation,
                        event_id,
                        sequence,
                    },
                    replayed: true,
                });
            }
            let version_id = sqlx::query_scalar!(
                r#"SELECT version_id
                   FROM rakyatdata.quality_report
                   WHERE dataset_id = $1 AND run_id = $2 AND status = 'passed'"#,
                request.run.dataset_id.as_str(),
                request.run.run_id
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_db)?
            .flatten()
            .ok_or(PublicationError::Unavailable)?;
            return Ok(PublicationOutcome {
                result: PublicationResult::Unchanged { version_id },
                replayed: true,
            });
        }
        if replay.outcome != "running" {
            return Err(PublicationError::AlreadyFinalized);
        }
        let enabled = sqlx::query_scalar!(
            r#"SELECT enabled
               FROM rakyatdata.dataset
               WHERE dataset_id = $1"#,
            request.run.dataset_id.as_str()
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        if enabled != Some(true) {
            return Err(PublicationError::NotEnabled);
        }
        let source_id = live_run(&mut tx, request.run).await?;
        let mut blobs = request.blobs.to_vec();
        blobs.sort_by_key(|b| b.sha256);
        for blob in blobs {
            put_blob(&mut tx, blob).await?;
        }
        let existing = sqlx::query!(
            r#"SELECT version_id, schema_fingerprint, source_attribution, source_license,
                      transform_revision, fingerprint_algorithm
               FROM rakyatdata.dataset_version
               WHERE dataset_id = $1 AND snapshot_fingerprint = $2"#,
            request.run.dataset_id.as_str(),
            &request.version.snapshot_fingerprint[..]
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let version_id = if let Some(row) = existing {
            if row.schema_fingerprint != request.version.schema_fingerprint
                || row.source_attribution != request.version.source_attribution
                || row.source_license != request.version.source_license
                || row.transform_revision != request.version.transform_revision
                || row.fingerprint_algorithm != "rakyatdata.snapshot.v1"
            {
                return Err(PublicationError::Conflict);
            }
            row.version_id
        } else {
            sqlx::query!(
                r#"INSERT INTO rakyatdata.schema_version
                       (dataset_id, schema_fingerprint, schema_algorithm, canonical_schema)
                   VALUES ($1, $2, $3, $4::text::jsonb)
                   ON CONFLICT (dataset_id, schema_fingerprint) DO NOTHING"#,
                request.run.dataset_id.as_str(),
                &request.version.schema_fingerprint[..],
                request.version.schema_algorithm,
                request.version.canonical_schema_json
            )
            .execute(&mut *tx)
            .await
            .map_err(map_db)?;
            let schema = sqlx::query!(
                r#"SELECT schema_algorithm, canonical_schema = $3::text::jsonb AS "same!"
                   FROM rakyatdata.schema_version
                   WHERE dataset_id = $1 AND schema_fingerprint = $2"#,
                request.run.dataset_id.as_str(),
                &request.version.schema_fingerprint[..],
                request.version.canonical_schema_json
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_db)?;
            if !schema
                .is_some_and(|s| s.schema_algorithm == request.version.schema_algorithm && s.same)
            {
                return Err(PublicationError::Conflict);
            }
            sqlx::query!(
                r#"INSERT INTO rakyatdata.dataset_version
                       (dataset_id, version_id, schema_fingerprint, source_attribution,
                        source_license, transform_revision, first_retrieved_at,
                        first_source_published_at, published_at, canonical_identity_preimage,
                        first_publication_manifest, snapshot_fingerprint, fingerprint_algorithm)
                   VALUES ($1, $2, $3, $4, $5, $6,
                           timestamptz 'epoch' + $7::bigint * interval '1 microsecond',
                           CASE WHEN $8::bigint IS NULL THEN NULL
                                ELSE timestamptz 'epoch' + $8::bigint * interval '1 microsecond' END,
                           clock_timestamp(), $9::text::jsonb, $10::text::jsonb, $11,
                           'rakyatdata.snapshot.v1')"#,
                request.run.dataset_id.as_str(),
                request.version.version_id.as_str(),
                &request.version.schema_fingerprint[..],
                request.version.source_attribution,
                request.version.source_license,
                request.version.transform_revision,
                request.version.first_retrieved_at_micros,
                request.version.first_source_published_at_micros,
                request.version.canonical_identity_preimage_json,
                request.version.first_publication_manifest_json,
                &request.version.snapshot_fingerprint[..]
            )
            .execute(&mut *tx)
            .await
            .map_err(map_db)?;
            for a in request.artifacts {
                sqlx::query!(
                    r#"INSERT INTO rakyatdata.version_artifact
                           (dataset_id, version_id, role, ordinal, sha256, partition_key, row_count)
                       VALUES ($1, $2, $3, $4, $5, $6, $7)"#,
                    request.run.dataset_id.as_str(),
                    request.version.version_id.as_str(),
                    a.role.as_str(),
                    a.ordinal,
                    &a.sha256[..],
                    a.partition_key,
                    a.row_count
                )
                .execute(&mut *tx)
                .await
                .map_err(map_db)?;
            }
            request.version.version_id.as_str().to_owned()
        };
        observation(&mut tx, request, &source_id).await?;
        sqlx::query!(
            r#"INSERT INTO rakyatdata.quality_report
                   (dataset_id, run_id, version_id, checked_at, status, checks)
               VALUES ($1, $2, $3,
                       timestamptz 'epoch' + $4::bigint * interval '1 microsecond',
                       'passed', $5::text::jsonb)"#,
            request.run.dataset_id.as_str(),
            request.run.run_id,
            &version_id,
            request.checked_at_micros,
            request.quality_checks_json
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        let current = sqlx::query!(
            r#"SELECT version_id, generation
               FROM rakyatdata.current_version
               WHERE dataset_id = $1
               FOR UPDATE"#,
            request.run.dataset_id.as_str()
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let generation = current.as_ref().map_or(0, |row| row.generation);
        if generation != request.expected_generation {
            return Err(PublicationError::Stale {
                current_generation: generation,
            });
        }
        let (next, event_id, sequence) = if current
            .as_ref()
            .is_some_and(|row| row.version_id == version_id)
        {
            (None, None, None)
        } else {
            let next = generation + 1;
            if current.is_some() {
                sqlx::query!(
                    r#"UPDATE rakyatdata.current_version
                       SET version_id = $2, generation = $3, updated_at = clock_timestamp()
                       WHERE dataset_id = $1"#,
                    request.run.dataset_id.as_str(),
                    &version_id,
                    next
                )
                .execute(&mut *tx)
                .await
                .map_err(map_db)?;
            } else {
                let inserted = sqlx::query!(
                    r#"INSERT INTO rakyatdata.current_version
                           (dataset_id, version_id, generation, updated_at)
                       VALUES ($1, $2, 1, clock_timestamp())
                       ON CONFLICT (dataset_id) DO NOTHING"#,
                    request.run.dataset_id.as_str(),
                    &version_id
                )
                .execute(&mut *tx)
                .await
                .map_err(map_db)?;
                if inserted.rows_affected() != 1 {
                    return Err(PublicationError::Stale {
                        current_generation: sqlx::query_scalar!(
                            r#"SELECT generation
                               FROM rakyatdata.current_version
                               WHERE dataset_id = $1"#,
                            request.run.dataset_id.as_str()
                        )
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(map_db)?,
                    });
                }
            }
            let counter = sqlx::query_scalar!(
                r#"UPDATE rakyatdata.event_counter
                   SET last_sequence = last_sequence + 1
                   WHERE singleton_id = 1
                   RETURNING last_sequence"#
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(map_db)?;
            // statement_timestamp() is stable within this INSERT, keeping payload and column equal.
            sqlx::query!(
                r#"INSERT INTO rakyatdata.event_outbox
                       (sequence, event_id, dataset_id, version_id, previous_version_id,
                        generation, changed_at, reason, schema_fingerprint,
                        logical_manifest_url, payload)
                   VALUES ($1, $2, $3, $4, $5, $6, statement_timestamp(), 'publication', $7, $8,
                       jsonb_build_object(
                           'event_id', $2::text, 'dataset_id', $3::text,
                           'version_id', $4::text, 'type', 'dataset.current_changed',
                           'changed_at', to_char(statement_timestamp() AT TIME ZONE 'UTC',
                               'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
                           'previous_version_id', $5::text,
                           'schema_fingerprint', encode($7, 'hex'),
                           'manifest_url', $8::text, 'reason', 'publication'))"#,
                counter,
                request.event_id,
                request.run.dataset_id.as_str(),
                &version_id,
                current.as_ref().map(|row| row.version_id.as_str()),
                next,
                &request.version.schema_fingerprint[..],
                request.logical_manifest_url
            )
            .execute(&mut *tx)
            .await
            .map_err(map_db)?;
            (Some(next), Some(request.event_id), Some(counter))
        };
        sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_run
               SET outcome = 'succeeded', ended_at = clock_timestamp(),
                   result_version_id = CASE WHEN $3::bigint IS NULL THEN NULL ELSE $4 END,
                   result_generation = $3, result_event_id = $5
               WHERE dataset_id = $1 AND run_id = $2"#,
            request.run.dataset_id.as_str(),
            request.run.run_id,
            next,
            &version_id,
            event_id
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_job
               SET state = 'succeeded', lease_owner = NULL, lease_until = NULL
               WHERE dataset_id = $1 AND job_id = $2"#,
            request.run.dataset_id.as_str(),
            request.run.job_id
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        tx.commit()
            .await
            .map_err(|_| PublicationError::CommitUnknown)?;
        Ok(PublicationOutcome {
            result: match (next, sequence) {
                (Some(generation), Some(sequence)) => PublicationResult::Published {
                    version_id,
                    generation,
                    event_id: request.event_id.to_owned(),
                    sequence,
                },
                _ => PublicationResult::Unchanged { version_id },
            },
            replayed: false,
        })
    }

    async fn reject(&self, request: &RejectionRequest<'_>) -> Result<(), PublicationError> {
        validate_rejection(request)?;
        let mut tx = self.pool.begin().await.map_err(map_db)?;
        let job_locked = sqlx::query_scalar!(
            r#"SELECT true AS "locked!" FROM rakyatdata.ingestion_job
               WHERE dataset_id = $1 AND job_id = $2 FOR UPDATE"#,
            request.run.dataset_id.as_str(),
            request.run.job_id
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        if job_locked.is_none() {
            return Err(PublicationError::LeaseLost);
        }
        let state = sqlx::query!(
            r#"SELECT job_id, attempt, captured_fence, outcome
               FROM rakyatdata.ingestion_run
               WHERE dataset_id = $1 AND run_id = $2
               FOR UPDATE"#,
            request.run.dataset_id.as_str(),
            request.run.run_id
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?
        .ok_or(PublicationError::LeaseLost)?;
        if state.job_id != request.run.job_id
            || state.attempt != request.run.attempt
            || state.captured_fence != request.run.fence
        {
            return Err(PublicationError::LeaseLost);
        }
        if state.outcome == request.status.as_str() {
            return Ok(());
        }
        if state.outcome != "running" {
            return Err(PublicationError::AlreadyFinalized);
        }
        let source_id = live_run(&mut tx, request.run).await?;
        if let Some(blob) = request.blob {
            put_blob(&mut tx, blob).await?;
        }
        let o = request.observation;
        if o.source_id != source_id {
            return Err(PublicationError::InvalidRequest);
        }
        let raw = o.raw_blob_sha256.map(|hash| hash.to_vec());
        sqlx::query!(
            r#"INSERT INTO rakyatdata.source_observation
                   (dataset_id, observation_id, source_id, run_id, partition_key,
                    retrieved_at, source_published_at, validator, raw_blob_sha256)
               VALUES ($1, $2, $3, $4, $5,
                       timestamptz 'epoch' + $6::bigint * interval '1 microsecond',
                       CASE WHEN $7::bigint IS NULL THEN NULL
                            ELSE timestamptz 'epoch' + $7::bigint * interval '1 microsecond' END,
                       $8, $9)"#,
            request.run.dataset_id.as_str(),
            o.observation_id,
            o.source_id,
            request.run.run_id,
            o.partition_key,
            o.retrieved_at_micros,
            o.source_published_at_micros,
            o.validator,
            raw
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        sqlx::query!(
            r#"INSERT INTO rakyatdata.quality_report
                   (dataset_id, run_id, version_id, checked_at, status, checks)
               VALUES ($1, $2, NULL,
                       timestamptz 'epoch' + $3::bigint * interval '1 microsecond',
                       $4, $5::text::jsonb)"#,
            request.run.dataset_id.as_str(),
            request.run.run_id,
            request.checked_at_micros,
            request.status.as_str(),
            request.quality_checks_json
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_run
               SET outcome = $3, error_code = $4, ended_at = clock_timestamp()
               WHERE dataset_id = $1 AND run_id = $2"#,
            request.run.dataset_id.as_str(),
            request.run.run_id,
            request.status.as_str(),
            request.error_code
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_job
               SET state = $3, lease_owner = NULL, lease_until = NULL
               WHERE dataset_id = $1 AND job_id = $2"#,
            request.run.dataset_id.as_str(),
            request.run.job_id,
            request.status.as_str()
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        tx.commit()
            .await
            .map_err(|_| PublicationError::CommitUnknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_sqlstate_is_sanitized_and_complete() {
        for code in ["23514", "22P02", "22023", "23503"] {
            assert_eq!(classify(Some(code)), PublicationError::InvalidRequest);
        }
        assert_eq!(classify(Some("23505")), PublicationError::Conflict);
        for code in ["40001", "40P01"] {
            assert_eq!(classify(Some(code)), PublicationError::Retryable);
        }
        assert_eq!(classify(None), PublicationError::Unavailable);
        assert_eq!(classify(Some("XX000")), PublicationError::Unavailable);
    }
}

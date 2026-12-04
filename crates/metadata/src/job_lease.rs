//! PostgreSQL implementation of the fenced job lease port.
use crate::db_error::{DbClass, classify};
use rakyatdata_core::job_lease::{
    ClaimRequest, ClaimedJob, JobLeaser, LeaseError, RenewRequest, RetryRequest, validate_claim,
    validate_renew, validate_retry,
};
use sqlx::PgPool;

/// Job leaser using a caller-provided least-privilege pool.
pub struct PgJobLeaser {
    pool: PgPool,
}
impl PgJobLeaser {
    /// Wrap an existing pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}
fn map_db(error: sqlx::Error) -> LeaseError {
    let code = error.as_database_error().and_then(|error| error.code());
    match classify(code.as_deref()) {
        DbClass::InvalidRequest => LeaseError::InvalidRequest,
        DbClass::Retryable => LeaseError::Retryable,
        DbClass::Conflict => LeaseError::Conflict,
        DbClass::Unavailable => LeaseError::Unavailable,
    }
}
impl JobLeaser for PgJobLeaser {
    async fn claim(&self, request: &ClaimRequest<'_>) -> Result<Option<ClaimedJob>, LeaseError> {
        validate_claim(request)?;
        let mut tx = self.pool.begin().await.map_err(map_db)?;
        let existing = sqlx::query!(
            r#"SELECT r.dataset_id, r.run_id, r.job_id, r.attempt, r.captured_fence,
                   r.source_config_revision, r.outcome, j.source_id, j.partition_key,
                   (extract(epoch FROM j.scheduled_at) * 1000000)::bigint AS "scheduled_at_micros!",
                   (extract(epoch FROM j.lease_until) * 1000000)::bigint AS "lease_until_micros?", j.state, j.fence, j.lease_owner
            FROM rakyatdata.ingestion_run r
            JOIN rakyatdata.ingestion_job j ON j.dataset_id = r.dataset_id AND j.job_id = r.job_id
            WHERE r.run_id = $1"#,
            request.run_id,
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(map_db)?;
        if !existing.is_empty() {
            if existing.len() != 1 {
                return Err(LeaseError::Conflict);
            }
            let row = &existing[0];
            if row.outcome != "running"
                || row.state != "leased"
                || row.fence != row.captured_fence
                || row.lease_owner.as_deref() != Some(request.lease_owner)
            {
                return Err(LeaseError::Conflict);
            }
            let Some(lease_until_micros) = row.lease_until_micros else {
                return Err(LeaseError::Conflict);
            };
            let claimed = ClaimedJob {
                dataset_id: row.dataset_id.clone(),
                job_id: row.job_id.clone(),
                source_id: row.source_id.clone(),
                partition_key: row.partition_key.clone(),
                scheduled_at_micros: row.scheduled_at_micros,
                run_id: row.run_id.clone(),
                attempt: row.attempt,
                fence: row.captured_fence,
                lease_until_micros,
                source_config_revision: row.source_config_revision.clone(),
                reclaimed: false,
            };
            tx.commit().await.map_err(|_| LeaseError::CommitUnknown)?;
            return Ok(Some(claimed));
        }
        // READ COMMITTED re-evaluates the WHERE clause on the latest locked row version.
        let job = sqlx::query!(
            r#"SELECT j.dataset_id, j.job_id, j.source_id, j.partition_key, j.state,
                   j.attempt_count, s.config_revision,
                   (extract(epoch FROM j.scheduled_at) * 1000000)::bigint AS "scheduled_at_micros!"
            FROM rakyatdata.ingestion_job j
            JOIN rakyatdata.dataset d ON d.dataset_id = j.dataset_id
            JOIN rakyatdata.source s ON s.dataset_id = j.dataset_id AND s.source_id = j.source_id
            WHERE d.enabled
              AND ((j.state IN ('queued', 'retry_wait') AND j.next_attempt_at <= clock_timestamp())
                   OR (j.state = 'leased' AND j.lease_until <= clock_timestamp()))
            ORDER BY (CASE WHEN j.state = 'leased' THEN j.lease_until ELSE j.next_attempt_at END), j.job_id
            FOR UPDATE OF j SKIP LOCKED
            LIMIT 1"#
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let Some(job) = job else {
            tx.commit().await.map_err(|_| LeaseError::CommitUnknown)?;
            return Ok(None);
        };
        let reclaimed = job.state == "leased";
        if reclaimed {
            sqlx::query!(
                r#"UPDATE rakyatdata.ingestion_run
            SET outcome = 'lease_lost', ended_at = clock_timestamp(), error_code = 'lease_expired'
            WHERE dataset_id = $1 AND job_id = $2 AND attempt = $3 AND outcome = 'running'"#,
                job.dataset_id,
                job.job_id,
                job.attempt_count,
            )
            .execute(&mut *tx)
            .await
            .map_err(map_db)?;
        }
        let lease = sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_job
            SET state = 'leased', fence = fence + 1, attempt_count = attempt_count + 1, lease_owner = $3, lease_until = clock_timestamp() + $4::bigint * interval '1 microsecond'
            WHERE dataset_id = $1 AND job_id = $2
            RETURNING fence, attempt_count, (extract(epoch FROM lease_until) * 1000000)::bigint AS "lease_until_micros!""#,
            job.dataset_id,
            job.job_id,
            request.lease_owner,
            request.lease_micros,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db)?;
        sqlx::query!(
            r#"INSERT INTO rakyatdata.ingestion_run (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, outcome)
            VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), 'running')"#,
            job.dataset_id,
            request.run_id,
            job.job_id,
            lease.attempt_count,
            lease.fence,
            job.config_revision,
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        let result = ClaimedJob {
            dataset_id: job.dataset_id,
            job_id: job.job_id,
            source_id: job.source_id,
            partition_key: job.partition_key,
            scheduled_at_micros: job.scheduled_at_micros,
            run_id: request.run_id.to_owned(),
            attempt: lease.attempt_count,
            fence: lease.fence,
            lease_until_micros: lease.lease_until_micros,
            source_config_revision: job.config_revision,
            reclaimed,
        };
        tx.commit().await.map_err(|_| LeaseError::CommitUnknown)?;
        Ok(Some(result))
    }
    async fn renew(&self, request: &RenewRequest<'_>) -> Result<i64, LeaseError> {
        validate_renew(request)?;
        let r = request.run;
        let mut tx = self.pool.begin().await.map_err(map_db)?;
        let row = sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_job j
            SET lease_until = clock_timestamp() + $7::bigint * interval '1 microsecond'
            WHERE j.dataset_id = $1 AND j.job_id = $2 AND j.state = 'leased'
              AND j.fence = $5 AND j.lease_owner = $6 AND j.lease_until > clock_timestamp()
              AND EXISTS (SELECT 1
                          FROM rakyatdata.ingestion_run r
                          WHERE r.dataset_id = $1 AND r.job_id = $2 AND r.run_id = $3
                            AND r.attempt = $4 AND r.captured_fence = $5 AND r.outcome = 'running')
            RETURNING (extract(epoch FROM j.lease_until) * 1000000)::bigint AS "lease_until_micros!""#,
            r.dataset_id.as_str(),
            r.job_id,
            r.run_id,
            r.attempt,
            r.fence,
            r.lease_owner,
            request.lease_micros,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let Some(row) = row else {
            let run = sqlx::query!(
                r#"SELECT outcome
            FROM rakyatdata.ingestion_run
            WHERE dataset_id = $1 AND run_id = $2 AND job_id = $3 AND attempt = $4 AND captured_fence = $5"#,
                r.dataset_id.as_str(),
                r.run_id,
                r.job_id,
                r.attempt,
                r.fence,
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_db)?;
            return Err(if run.is_some_and(|run| run.outcome != "running") {
                LeaseError::AlreadyFinalized
            } else {
                LeaseError::LeaseLost
            });
        };
        tx.commit().await.map_err(|_| LeaseError::CommitUnknown)?;
        Ok(row.lease_until_micros)
    }
    async fn release_for_retry(&self, request: &RetryRequest<'_>) -> Result<(), LeaseError> {
        validate_retry(request)?;
        let r = request.run;
        let mut tx = self.pool.begin().await.map_err(map_db)?;
        let job = sqlx::query!(
            r#"SELECT state, fence, lease_owner, COALESCE(lease_until > clock_timestamp(), false) AS "lease_valid!"
            FROM rakyatdata.ingestion_job
            WHERE dataset_id = $1 AND job_id = $2
            FOR UPDATE"#,
            r.dataset_id.as_str(),
            r.job_id,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let Some(job) = job else {
            return Err(LeaseError::LeaseLost);
        };
        let run = sqlx::query!(
            r#"SELECT outcome, error_code
            FROM rakyatdata.ingestion_run
            WHERE dataset_id = $1 AND run_id = $2 AND job_id = $3 AND attempt = $4 AND captured_fence = $5
            FOR UPDATE"#,
            r.dataset_id.as_str(),
            r.run_id,
            r.job_id,
            r.attempt,
            r.fence,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let Some(run) = run else {
            return Err(LeaseError::LeaseLost);
        };
        if run.outcome == "failed"
            && run.error_code.as_deref() == Some(request.error_code)
            && ((job.state == "retry_wait" && job.fence == r.fence) || job.fence > r.fence)
        {
            tx.commit().await.map_err(|_| LeaseError::CommitUnknown)?;
            return Ok(());
        }
        if run.outcome != "running" {
            return Err(LeaseError::AlreadyFinalized);
        }
        if job.state != "leased"
            || job.fence != r.fence
            || job.lease_owner.as_deref() != Some(r.lease_owner)
            || !job.lease_valid
        {
            return Err(LeaseError::LeaseLost);
        }
        sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_run
            SET outcome = 'failed', error_code = $3, ended_at = clock_timestamp()
            WHERE dataset_id = $1 AND run_id = $2"#,
            r.dataset_id.as_str(),
            r.run_id,
            request.error_code,
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        let released = sqlx::query!(
            r#"UPDATE rakyatdata.ingestion_job
            SET state = 'retry_wait', lease_owner = NULL, lease_until = NULL, next_attempt_at = clock_timestamp() + $3::bigint * interval '1 microsecond'
            WHERE dataset_id = $1 AND job_id = $2 AND lease_until > clock_timestamp()"#,
            r.dataset_id.as_str(),
            r.job_id,
            request.delay_micros,
        )
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
        if released.rows_affected() == 0 {
            return Err(LeaseError::LeaseLost);
        }
        tx.commit().await.map_err(|_| LeaseError::CommitUnknown)?;
        Ok(())
    }
}

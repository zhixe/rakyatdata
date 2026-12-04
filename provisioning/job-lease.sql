-- Execute as the reviewed publication schema/table owner.
BEGIN;
DO $guard$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rakyatdata_job_lease'
        AND NOT rolcanlogin AND NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole
        AND NOT rolreplication AND NOT rolbypassrls) THEN
        RAISE EXCEPTION 'job lease capability role missing or unsafe';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_auth_members WHERE member = 'rakyatdata_job_lease'::regrole) THEN
        RAISE EXCEPTION 'job lease capability role must not inherit other roles';
    END IF;
END
$guard$;
GRANT USAGE ON SCHEMA rakyatdata TO rakyatdata_job_lease;
GRANT SELECT (dataset_id, enabled) ON rakyatdata.dataset TO rakyatdata_job_lease;
GRANT SELECT (dataset_id, source_id, config_revision) ON rakyatdata.source TO rakyatdata_job_lease;
GRANT SELECT (dataset_id, job_id, source_id, partition_key, scheduled_at, state, next_attempt_at,
              attempt_count, fence, lease_owner, lease_until),
    UPDATE (state, fence, attempt_count, lease_owner, lease_until, next_attempt_at)
    ON rakyatdata.ingestion_job TO rakyatdata_job_lease;
GRANT SELECT (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, outcome, error_code),
    INSERT (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, outcome),
    UPDATE (outcome, error_code, ended_at) ON rakyatdata.ingestion_run TO rakyatdata_job_lease;
COMMIT;

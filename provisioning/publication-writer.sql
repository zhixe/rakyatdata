-- Execute as the reviewed publication schema/table owner.
-- This capability deliberately cannot lock or update the dataset row.
BEGIN;
DO $guard$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rakyatdata_publication_write'
        AND NOT rolcanlogin AND NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole
        AND NOT rolreplication AND NOT rolbypassrls) THEN
        RAISE EXCEPTION 'publication capability role missing or unsafe';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_auth_members WHERE member = 'rakyatdata_publication_write'::regrole) THEN
        RAISE EXCEPTION 'publication capability role must not inherit other roles';
    END IF;
END
$guard$;

GRANT USAGE ON SCHEMA rakyatdata TO rakyatdata_publication_write;
GRANT SELECT (dataset_id, enabled) ON rakyatdata.dataset TO rakyatdata_publication_write;
GRANT SELECT (dataset_id, source_id, config_revision) ON rakyatdata.source TO rakyatdata_publication_write;
GRANT SELECT (job_id, dataset_id, source_id, state, fence, lease_owner, lease_until),
    UPDATE (state, lease_owner, lease_until) ON rakyatdata.ingestion_job TO rakyatdata_publication_write;
GRANT SELECT (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, outcome,
              result_version_id, result_generation, result_event_id),
    UPDATE (outcome, error_code, ended_at, result_version_id, result_generation, result_event_id)
    ON rakyatdata.ingestion_run TO rakyatdata_publication_write;
GRANT SELECT, INSERT ON rakyatdata.artifact_blob, rakyatdata.schema_version,
    rakyatdata.dataset_version, rakyatdata.version_artifact, rakyatdata.source_observation,
    rakyatdata.quality_report, rakyatdata.event_outbox TO rakyatdata_publication_write;
GRANT SELECT, INSERT, UPDATE (version_id, generation, updated_at)
    ON rakyatdata.current_version TO rakyatdata_publication_write;
GRANT SELECT, UPDATE (last_sequence) ON rakyatdata.event_counter TO rakyatdata_publication_write;
COMMIT;

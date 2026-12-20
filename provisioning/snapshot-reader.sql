-- Execute as the reviewed catalogue schema/table owner.
BEGIN;
DO $guard$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'rakyatdata_snapshot_read'
          AND NOT rolcanlogin AND NOT rolsuper AND NOT rolcreatedb
          AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls
    ) THEN
        RAISE EXCEPTION 'snapshot capability role missing or unsafe';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_auth_members
        WHERE member = 'rakyatdata_snapshot_read'::regrole
    ) THEN
        RAISE EXCEPTION 'snapshot capability role must not inherit other roles';
    END IF;
END
$guard$;
GRANT USAGE ON SCHEMA rakyatdata TO rakyatdata_snapshot_read;
GRANT SELECT (dataset_id, enabled, source_url) ON rakyatdata.dataset TO rakyatdata_snapshot_read;
GRANT SELECT (dataset_id, version_id, source_attribution, source_license)
    ON rakyatdata.dataset_version TO rakyatdata_snapshot_read;
GRANT SELECT (dataset_id, version_id, generation) ON rakyatdata.current_version TO rakyatdata_snapshot_read;
GRANT SELECT (dataset_id, version_id, role, ordinal, sha256, partition_key, row_count)
    ON rakyatdata.version_artifact TO rakyatdata_snapshot_read;
GRANT SELECT (sha256, size_bytes) ON rakyatdata.artifact_blob TO rakyatdata_snapshot_read;
COMMIT;

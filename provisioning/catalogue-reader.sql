-- Execute as the reviewed catalogue schema/table owner.
-- Administrator creates the isolated NOLOGIN capability role first.
BEGIN;
DO $guard$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'rakyatdata_catalogue_read'
          AND NOT rolcanlogin AND NOT rolsuper AND NOT rolcreatedb
          AND NOT rolcreaterole AND NOT rolreplication AND NOT rolbypassrls
    ) THEN
        RAISE EXCEPTION 'catalogue capability role missing or unsafe';
    END IF;
    IF EXISTS (
        SELECT 1 FROM pg_auth_members
        WHERE member = 'rakyatdata_catalogue_read'::regrole
    ) THEN
        RAISE EXCEPTION 'catalogue capability role must not inherit other roles';
    END IF;
END
$guard$;

GRANT USAGE ON SCHEMA rakyatdata TO rakyatdata_catalogue_read;
GRANT SELECT (dataset_id, publisher, source_url, license, enabled)
    ON rakyatdata.dataset TO rakyatdata_catalogue_read;
GRANT SELECT (dataset_id, agency_id)
    ON rakyatdata.dataset_agency TO rakyatdata_catalogue_read;
COMMIT;

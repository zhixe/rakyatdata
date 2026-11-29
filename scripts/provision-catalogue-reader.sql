-- Apply as the approved catalogue schema/table owner, after migration.
-- The environment administrator creates the dedicated NOLOGIN role first.
-- Do not grant credentials, membership or database-wide access here.
BEGIN;

DO $check$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles
        WHERE rolname = 'rakyatdata_catalogue_read'
          AND NOT (rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb
                   OR rolreplication OR rolbypassrls)
    ) THEN
        RAISE EXCEPTION 'Expected dedicated non-login catalogue read role';
    END IF;

    IF EXISTS (
        SELECT 1 FROM pg_auth_members
        WHERE member = 'rakyatdata_catalogue_read'::regrole
    ) THEN
        RAISE EXCEPTION 'Catalogue read role must not inherit other roles';
    END IF;
END
$check$;

GRANT USAGE ON SCHEMA rakyatdata TO rakyatdata_catalogue_read;
GRANT SELECT (dataset_id, publisher, source_url, license, enabled)
    ON rakyatdata.dataset TO rakyatdata_catalogue_read;
GRANT SELECT (dataset_id, agency_id)
    ON rakyatdata.dataset_agency TO rakyatdata_catalogue_read;

-- Fail atomically on excessive effective privileges rather than silently
-- revoking permissions from a potentially misconfigured existing environment.
DO $check$
DECLARE
    relation record;
    col record;
    expected boolean;
BEGIN
    IF has_schema_privilege('rakyatdata_catalogue_read', 'rakyatdata', 'CREATE')
       OR has_schema_privilege('rakyatdata_catalogue_read', 'rakyatdata',
                               'USAGE WITH GRANT OPTION') THEN
        RAISE EXCEPTION 'Catalogue read role has excessive schema privileges';
    END IF;

    FOR relation IN
        SELECT c.oid, c.relname
        FROM pg_class AS c
        JOIN pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname = 'rakyatdata' AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
    LOOP
        IF has_table_privilege('rakyatdata_catalogue_read', relation.oid,
                              'SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER, MAINTAIN')
           OR has_any_column_privilege('rakyatdata_catalogue_read', relation.oid,
                                      'INSERT, UPDATE, REFERENCES, SELECT WITH GRANT OPTION') THEN
            RAISE EXCEPTION 'Excessive catalogue relation privileges';
        END IF;

        FOR col IN
            SELECT attnum, attname FROM pg_attribute
            WHERE attrelid = relation.oid AND attnum > 0 AND NOT attisdropped
        LOOP
            expected := (relation.relname = 'dataset'
                         AND col.attname IN ('dataset_id', 'publisher', 'source_url', 'license', 'enabled'))
                     OR (relation.relname = 'dataset_agency'
                         AND col.attname IN ('dataset_id', 'agency_id'));
            IF has_column_privilege('rakyatdata_catalogue_read', relation.oid,
                                    col.attnum, 'SELECT') IS DISTINCT FROM expected THEN
                RAISE EXCEPTION 'Catalogue column privilege does not match allowlist';
            END IF;
        END LOOP;
    END LOOP;
END
$check$;

COMMIT;

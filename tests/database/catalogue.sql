-- Synthetic fixtures only, executed against a freshly migrated CI database.
BEGIN;
SET LOCAL ROLE catalogue_owner;

INSERT INTO rakyatdata.agency (agency_id, name)
VALUES ('synthetic_agency', 'Synthetic agency'), ('other_agency', 'Other agency');

INSERT INTO rakyatdata.dataset
    (dataset_id, publisher, source_url, cadence, evidence_date)
VALUES
    ('synthetic_dataset', 'Synthetic publisher', 'https://example.invalid/catalogue',
     'daily', DATE '2026-01-01'),
    ('other_dataset', 'Synthetic publisher', 'https://example.invalid/other',
     'weekly', DATE '2026-01-01');

INSERT INTO rakyatdata.dataset_agency VALUES ('synthetic_dataset', 'synthetic_agency');
INSERT INTO rakyatdata.source
    (dataset_id, source_id, access_url, source_type, cadence, evidence_date, config_revision)
VALUES
    ('synthetic_dataset', 'fixture', 'https://example.invalid/data', 'parquet',
     'daily', DATE '2026-01-01', 'v1'),
    ('other_dataset', 'fixture', 'https://example.invalid/other-data', 'parquet',
     'weekly', DATE '2026-01-01', 'v1');

DO $test$
BEGIN
    IF (SELECT count(*) FROM rakyatdata.source) <> 2 THEN
        RAISE EXCEPTION 'source identities must be scoped to dataset';
    END IF;
    IF EXISTS (SELECT 1 FROM rakyatdata.dataset WHERE enabled) THEN
        RAISE EXCEPTION 'datasets must default to disabled';
    END IF;

    BEGIN
        UPDATE rakyatdata.dataset
        SET enabled = true, verification = 'approved', license = 'CC-BY-4.0'
        WHERE dataset_id = 'synthetic_dataset';
        RAISE EXCEPTION 'activation should be blocked';
    EXCEPTION WHEN check_violation THEN
        NULL;
    END;

    BEGIN
        INSERT INTO rakyatdata.dataset
            (dataset_id, publisher, source_url, cadence, evidence_date)
        VALUES ('Invalid-ID', 'Synthetic', 'https://example.invalid/data',
                'daily', DATE '2026-01-01');
        RAISE EXCEPTION 'invalid dataset ID accepted';
    EXCEPTION WHEN check_violation THEN
        NULL;
    END;

    BEGIN
        UPDATE rakyatdata.dataset
        SET dataset_id = repeat('a', 129)
        WHERE dataset_id = 'other_dataset';
        RAISE EXCEPTION 'oversized dataset ID accepted';
    EXCEPTION WHEN check_violation THEN
        NULL;
    END;

    BEGIN
        UPDATE rakyatdata.dataset
        SET verification = 'unknown'
        WHERE dataset_id = 'synthetic_dataset';
        RAISE EXCEPTION 'invalid verification accepted';
    EXCEPTION WHEN check_violation THEN
        NULL;
    END;

    BEGIN
        UPDATE rakyatdata.dataset SET license = ''
        WHERE dataset_id = 'synthetic_dataset';
        RAISE EXCEPTION 'blank license accepted';
    EXCEPTION WHEN check_violation THEN
        NULL;
    END;

    BEGIN
        INSERT INTO rakyatdata.dataset_agency VALUES ('synthetic_dataset', 'missing_agency');
        RAISE EXCEPTION 'orphan agency relation accepted';
    EXCEPTION WHEN foreign_key_violation THEN
        NULL;
    END;

    BEGIN
        INSERT INTO rakyatdata.dataset_agency VALUES ('missing_dataset', 'synthetic_agency');
        RAISE EXCEPTION 'orphan dataset relation accepted';
    EXCEPTION WHEN foreign_key_violation THEN
        NULL;
    END;

    BEGIN
        INSERT INTO rakyatdata.dataset_agency VALUES ('synthetic_dataset', 'synthetic_agency');
        RAISE EXCEPTION 'duplicate agency relation accepted';
    EXCEPTION WHEN unique_violation THEN
        NULL;
    END;

    BEGIN
        INSERT INTO rakyatdata.source
            (dataset_id, source_id, access_url, source_type, cadence, evidence_date, config_revision)
        SELECT 'missing_dataset', source_id, access_url, source_type, cadence, evidence_date,
               config_revision
        FROM rakyatdata.source WHERE dataset_id = 'synthetic_dataset';
        RAISE EXCEPTION 'orphan source accepted';
    EXCEPTION WHEN foreign_key_violation THEN
        NULL;
    END;

    BEGIN
        INSERT INTO rakyatdata.source
            (dataset_id, source_id, access_url, source_type, cadence, verification,
             evidence_date, config_revision)
        SELECT dataset_id, source_id, 'https://example.invalid/changed-url',
               source_type, cadence, verification, evidence_date, config_revision
        FROM rakyatdata.source WHERE dataset_id = 'synthetic_dataset';
        RAISE EXCEPTION 'duplicate source identity accepted';
    EXCEPTION WHEN unique_violation THEN
        NULL;
    END;

    -- PostgreSQL 18 reports ON DELETE RESTRICT as 23001, not 23503.
    -- Keep orphan insert assertions on foreign_key_violation (23503).
    BEGIN
        DELETE FROM rakyatdata.agency WHERE agency_id = 'synthetic_agency';
        RAISE EXCEPTION 'referenced agency deletion accepted';
    EXCEPTION WHEN restrict_violation THEN
        NULL;
    END;

    BEGIN
        DELETE FROM rakyatdata.dataset WHERE dataset_id = 'synthetic_dataset';
        RAISE EXCEPTION 'referenced dataset deletion accepted';
    EXCEPTION WHEN restrict_violation THEN
        NULL;
    END;

    -- Check the actual primary key, not merely some unique constraint.
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'rakyatdata.source'::regclass
          AND contype = 'p'
          AND conkey = ARRAY[
              (SELECT attnum FROM pg_attribute
               WHERE attrelid = 'rakyatdata.source'::regclass AND attname = 'dataset_id'),
              (SELECT attnum FROM pg_attribute
               WHERE attrelid = 'rakyatdata.source'::regclass AND attname = 'source_id')
          ]
    ) THEN
        RAISE EXCEPTION 'source primary key must be (dataset_id, source_id)';
    END IF;

    -- The schema denial must not mask leaked table privileges.
    IF has_schema_privilege('catalogue_untrusted', 'rakyatdata', 'USAGE')
        OR has_schema_privilege('catalogue_untrusted', 'rakyatdata', 'CREATE') THEN
        RAISE EXCEPTION 'untrusted role has catalogue schema privilege';
    END IF;
    IF EXISTS (
        SELECT 1
        FROM pg_class AS relation
        JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
        WHERE namespace.nspname = 'rakyatdata'
          AND relation.relkind = 'r'
          AND (
              has_table_privilege('catalogue_untrusted', relation.oid, 'SELECT')
              OR has_table_privilege('catalogue_untrusted', relation.oid, 'INSERT')
              OR has_table_privilege('catalogue_untrusted', relation.oid, 'UPDATE')
              OR has_table_privilege('catalogue_untrusted', relation.oid, 'DELETE')
              OR has_table_privilege('catalogue_untrusted', relation.oid, 'TRUNCATE')
              OR has_table_privilege('catalogue_untrusted', relation.oid, 'REFERENCES')
              OR has_table_privilege('catalogue_untrusted', relation.oid, 'TRIGGER')
          )
    ) THEN
        RAISE EXCEPTION 'untrusted role has catalogue table privilege';
    END IF;

    IF NOT EXISTS (
        SELECT 1 FROM pg_indexes
        WHERE schemaname = 'rakyatdata' AND indexname = 'dataset_agency_agency_idx'
    ) THEN
        RAISE EXCEPTION 'reverse relation index missing';
    END IF;
    RAISE NOTICE 'Catalogue fixture and constraint assertions passed';
END
$test$;

RESET ROLE;
SET LOCAL ROLE catalogue_untrusted;

DO $test$
BEGIN
    BEGIN
        PERFORM 1 FROM rakyatdata.dataset;
        RAISE EXCEPTION 'untrusted catalogue read accepted';
    EXCEPTION WHEN insufficient_privilege THEN
        NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.agency VALUES ('unauthorized', 'Unauthorized');
        RAISE EXCEPTION 'untrusted catalogue write accepted';
    EXCEPTION WHEN insufficient_privilege THEN
        NULL;
    END;
    RAISE NOTICE 'Catalogue privilege assertions passed';
END
$test$;

ROLLBACK;

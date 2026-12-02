-- Synthetic publication-schema fixtures. Every mutation is rolled back.
BEGIN;
SET LOCAL ROLE catalogue_owner;

INSERT INTO rakyatdata.agency (agency_id, name) VALUES ('publication_agency', 'Publication agency');
INSERT INTO rakyatdata.dataset (dataset_id, publisher, source_url, cadence, evidence_date)
VALUES
    ('publication_dataset', 'Synthetic publisher', 'https://example.invalid/publication', 'daily', DATE '2026-12-02'),
    ('publication_other', 'Synthetic publisher', 'https://example.invalid/other', 'daily', DATE '2026-12-02');
INSERT INTO rakyatdata.source
    (dataset_id, source_id, access_url, source_type, cadence, evidence_date, config_revision)
VALUES
    ('publication_dataset', 'source', 'https://example.invalid/source', 'parquet', 'daily', DATE '2026-12-02', 'v1'),
    ('publication_other', 'source', 'https://example.invalid/other-source', 'parquet', 'daily', DATE '2026-12-02', 'v1');

INSERT INTO rakyatdata.schema_version (dataset_id, schema_fingerprint, schema_algorithm, canonical_schema)
VALUES
    ('publication_dataset', decode(repeat('01', 32), 'hex'), 'synthetic.v1', '{}'::jsonb),
    ('publication_other', decode(repeat('02', 32), 'hex'), 'synthetic.v1', '{}'::jsonb);
INSERT INTO rakyatdata.ingestion_job
    (job_id, dataset_id, source_id, partition_key, scheduled_at, state, next_attempt_at, attempt_count, fence)
VALUES
    ('job-one', 'publication_dataset', 'source', '2026-12', TIMESTAMPTZ '2026-12-02 00:00Z',
     'queued', TIMESTAMPTZ '2026-12-02 00:00Z', 0, 0);
INSERT INTO rakyatdata.ingestion_run
    (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, ended_at, outcome)
VALUES
    ('publication_dataset', 'run-one', 'job-one', 1, 1, 'v1', TIMESTAMPTZ '2026-12-02 00:00Z',
     TIMESTAMPTZ '2026-12-02 00:01Z', 'succeeded');
INSERT INTO rakyatdata.ingestion_run
    (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, outcome)
VALUES
    ('publication_dataset', 'run-active', 'job-one', 4, 1, 'v1', TIMESTAMPTZ '2026-12-02 00:00Z', 'running');
INSERT INTO rakyatdata.artifact_blob (sha256, size_bytes, storage_key, verified_at)
VALUES (decode(repeat('03', 32), 'hex'), 1, 'private/synthetic/blob', TIMESTAMPTZ '2026-12-02 00:00Z');
INSERT INTO rakyatdata.source_observation
    (dataset_id, observation_id, source_id, run_id, partition_key, retrieved_at, raw_blob_sha256)
VALUES
    ('publication_dataset', 'observation-one', 'source', 'run-one', '2026-12',
     TIMESTAMPTZ '2026-12-02 00:00Z', decode(repeat('03', 32), 'hex'));
INSERT INTO rakyatdata.dataset_version
    (dataset_id, version_id, schema_fingerprint, source_attribution, source_license, transform_revision,
     first_retrieved_at, published_at, canonical_identity_preimage, first_publication_manifest,
     snapshot_fingerprint, fingerprint_algorithm)
VALUES
    ('publication_dataset', 'version-one', decode(repeat('01', 32), 'hex'), 'Synthetic attribution',
     'CC-BY-4.0', 'transform.v1', TIMESTAMPTZ '2026-12-02 00:00Z', TIMESTAMPTZ '2026-12-02 00:01Z',
     '{}'::jsonb, '{}'::jsonb, decode(repeat('04', 32), 'hex'), 'rakyatdata.snapshot.v1');
INSERT INTO rakyatdata.version_artifact
    (dataset_id, version_id, role, ordinal, sha256, partition_key, row_count)
VALUES ('publication_dataset', 'version-one', 'normalized', 0, decode(repeat('03', 32), 'hex'), '2026-12', 1);
INSERT INTO rakyatdata.quality_report (dataset_id, run_id, version_id, checked_at, status, checks)
VALUES ('publication_dataset', 'run-one', 'version-one', TIMESTAMPTZ '2026-12-02 00:02Z', 'passed', '{}'::jsonb);
INSERT INTO rakyatdata.current_version (dataset_id, version_id, generation, updated_at)
VALUES ('publication_dataset', 'version-one', 1, TIMESTAMPTZ '2026-12-02 00:03Z');
INSERT INTO rakyatdata.event_outbox
    (sequence, event_id, dataset_id, version_id, generation, changed_at, reason, schema_fingerprint,
     logical_manifest_url, payload)
VALUES
    (1, 'event-one', 'publication_dataset', 'version-one', 1, TIMESTAMPTZ '2026-12-02 00:03Z',
     'publication', decode(repeat('01', 32), 'hex'), 'https://example.invalid/manifest', '{}'::jsonb);
UPDATE rakyatdata.ingestion_run
SET result_version_id = 'version-one', result_generation = 1, result_event_id = 'event-one'
WHERE dataset_id = 'publication_dataset' AND run_id = 'run-one';

DO $test$
DECLARE
    truncate_table text;
    table_has_rows boolean;
BEGIN
    IF (SELECT last_sequence FROM rakyatdata.event_counter WHERE singleton_id = 1) <> 0 THEN
        RAISE EXCEPTION 'event counter must be seeded once at zero';
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM rakyatdata.ingestion_run
        WHERE dataset_id = 'publication_dataset' AND run_id = 'run-one'
          AND outcome = 'succeeded' AND ended_at >= started_at
          AND attempt >= 1 AND captured_fence >= 1
    ) OR NOT EXISTS (
        SELECT 1
        FROM rakyatdata.ingestion_run
        WHERE dataset_id = 'publication_dataset' AND run_id = 'run-active'
          AND outcome = 'running' AND ended_at IS NULL
          AND attempt >= 1 AND captured_fence >= 1
    ) THEN
        RAISE EXCEPTION 'valid terminal run lifecycle was not retained';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM rakyatdata.schema_version
        WHERE dataset_id = 'publication_dataset'
          AND jsonb_typeof(canonical_schema) = 'object'
    ) OR NOT EXISTS (
        SELECT 1 FROM rakyatdata.dataset_version
        WHERE dataset_id = 'publication_dataset'
          AND jsonb_typeof(canonical_identity_preimage) = 'object'
          AND jsonb_typeof(first_publication_manifest) = 'object'
    ) OR NOT EXISTS (
        SELECT 1 FROM rakyatdata.quality_report
        WHERE dataset_id = 'publication_dataset' AND jsonb_typeof(checks) = 'object'
    ) OR NOT EXISTS (
        SELECT 1 FROM rakyatdata.event_outbox
        WHERE dataset_id = 'publication_dataset' AND jsonb_typeof(payload) = 'object'
    ) THEN
        RAISE EXCEPTION 'valid JSON object fixture was not retained';
    END IF;

    BEGIN
        INSERT INTO rakyatdata.schema_version VALUES ('publication_dataset', decode(repeat('ff', 31), 'hex'), 'x', '{}'::jsonb);
        RAISE EXCEPTION 'short schema fingerprint accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.schema_version VALUES
            ('publication_dataset', decode(repeat('fe', 32), 'hex'), 'x', '[]'::jsonb);
        RAISE EXCEPTION 'non-object canonical schema accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.artifact_blob VALUES (decode(repeat('ff', 31), 'hex'), 0, 'private/bad-hash', now());
        RAISE EXCEPTION 'short artifact hash accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.artifact_blob VALUES (decode(repeat('ff', 32), 'hex'), -1, 'private/negative-size', now());
        RAISE EXCEPTION 'negative artifact size accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_job
            (job_id, dataset_id, source_id, partition_key, scheduled_at, state, next_attempt_at)
        VALUES ('bad-lease', 'publication_dataset', 'source', 'p', now(), 'leased', now());
        RAISE EXCEPTION 'leased job without coherent lease accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_job
            (job_id, dataset_id, source_id, partition_key, scheduled_at, state, next_attempt_at, lease_owner, lease_until)
        VALUES ('bad-queued-lease', 'publication_dataset', 'source', 'p2', now(), 'queued', now(), 'worker', now());
        RAISE EXCEPTION 'non-leased job with lease accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_job
            (job_id, dataset_id, source_id, partition_key, scheduled_at, state, next_attempt_at)
        VALUES ('cross-source', 'publication_dataset', 'source-missing', 'p3', now(), 'queued', now());
        RAISE EXCEPTION 'cross-dataset or missing source accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, ended_at, outcome)
        VALUES ('publication_dataset', 'run-duplicate-attempt', 'job-one', 1, 1, 'v1', now(), now(), 'failed');
        RAISE EXCEPTION 'duplicate job attempt accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, ended_at, outcome)
        VALUES ('publication_other', 'cross-job', 'job-one', 1, 1, 'v1', now(), now(), 'failed');
        RAISE EXCEPTION 'cross-dataset job reference accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, ended_at, outcome)
        VALUES ('publication_dataset', 'run-running-ended', 'job-one', 2, 1, 'v1', now(), now(), 'running');
        RAISE EXCEPTION 'running run with end time accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, outcome)
        VALUES ('publication_dataset', 'run-terminal-open', 'job-one', 2, 1, 'v1', now(), 'failed');
        RAISE EXCEPTION 'terminal run without end time accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, ended_at, outcome)
        VALUES ('publication_dataset', 'run-backwards-time', 'job-one', 2, 1, 'v1', now(), now() - interval '1 second', 'failed');
        RAISE EXCEPTION 'run ending before start accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, outcome)
        VALUES ('publication_dataset', 'run-zero-attempt', 'job-one', 0, 1, 'v1', now(), 'running');
        RAISE EXCEPTION 'zero run attempt accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, outcome)
        VALUES ('publication_dataset', 'run-zero-fence', 'job-one', 2, 0, 'v1', now(), 'running');
        RAISE EXCEPTION 'zero captured fence accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, ended_at, outcome,
             result_version_id, result_generation, result_event_id)
        VALUES ('publication_dataset', 'run-bad-result', 'job-one', 2, 1, 'v1', now(), now(), 'failed', 'version-one', 1, 'x');
        RAISE EXCEPTION 'failed run result accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.ingestion_run
            (dataset_id, run_id, job_id, attempt, captured_fence, source_config_revision, started_at, ended_at, outcome,
             result_version_id)
        VALUES ('publication_dataset', 'run-partial-result', 'job-one', 3, 1, 'v1', now(), now(), 'succeeded', 'version-one');
        RAISE EXCEPTION 'partial run result accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.source_observation
            (dataset_id, observation_id, source_id, run_id, partition_key, retrieved_at)
        VALUES ('publication_other', 'cross-run', 'source', 'run-one', 'p', now());
        RAISE EXCEPTION 'cross-dataset run reference accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.source_observation
            (dataset_id, observation_id, source_id, run_id, partition_key, retrieved_at, raw_blob_sha256)
        VALUES ('publication_dataset', 'bad-observation-hash', 'source', 'run-one', 'p', now(),
                decode(repeat('ff', 31), 'hex'));
        RAISE EXCEPTION 'short observation hash accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.dataset_version
            (dataset_id, version_id, schema_fingerprint, source_attribution, source_license, transform_revision,
             first_retrieved_at, published_at, canonical_identity_preimage, first_publication_manifest,
             snapshot_fingerprint, fingerprint_algorithm)
        VALUES ('publication_dataset', 'bad-fingerprint', decode(repeat('01', 32), 'hex'), 'a', 'l', 't', now(), now(),
                '{}'::jsonb, '{}'::jsonb, decode(repeat('04', 32), 'hex'), 'wrong');
        RAISE EXCEPTION 'invalid fingerprint algorithm accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.dataset_version
            (dataset_id, version_id, schema_fingerprint, source_attribution, source_license, transform_revision,
             first_retrieved_at, published_at, canonical_identity_preimage, first_publication_manifest,
             snapshot_fingerprint, fingerprint_algorithm)
        VALUES ('publication_dataset', 'bad-identity-shape', decode(repeat('01', 32), 'hex'), 'a', 'l', 't', now(), now(),
                '[]'::jsonb, '{}'::jsonb, decode(repeat('05', 32), 'hex'), 'rakyatdata.snapshot.v1');
        RAISE EXCEPTION 'non-object canonical identity preimage accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.dataset_version
            (dataset_id, version_id, schema_fingerprint, source_attribution, source_license, transform_revision,
             first_retrieved_at, published_at, canonical_identity_preimage, first_publication_manifest,
             snapshot_fingerprint, fingerprint_algorithm)
        VALUES ('publication_dataset', 'bad-manifest-shape', decode(repeat('01', 32), 'hex'), 'a', 'l', 't', now(), now(),
                '{}'::jsonb, '[]'::jsonb, decode(repeat('06', 32), 'hex'), 'rakyatdata.snapshot.v1');
        RAISE EXCEPTION 'non-object first publication manifest accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.dataset_version
            (dataset_id, version_id, schema_fingerprint, source_attribution, source_license, transform_revision,
             first_retrieved_at, published_at, canonical_identity_preimage, first_publication_manifest,
             snapshot_fingerprint, fingerprint_algorithm)
        VALUES ('publication_dataset', 'duplicate-fingerprint', decode(repeat('01', 32), 'hex'), 'a', 'l', 't', now(), now(),
                '{}'::jsonb, '{}'::jsonb, decode(repeat('04', 32), 'hex'), 'rakyatdata.snapshot.v1');
        RAISE EXCEPTION 'duplicate dataset fingerprint accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.quality_report VALUES
            ('publication_dataset', 'run-one', NULL, now(), 'passed', '{}'::jsonb);
        RAISE EXCEPTION 'passed quality without version accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        UPDATE rakyatdata.quality_report SET checks = '[]'::jsonb
        WHERE dataset_id = 'publication_dataset' AND run_id = 'run-one';
        RAISE EXCEPTION 'non-object quality checks accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.version_artifact
            (dataset_id, version_id, role, ordinal, sha256, partition_key, row_count)
        VALUES ('publication_dataset', 'version-one', 'normalized', 1, decode(repeat('03', 32), 'hex'), 'p', -1);
        RAISE EXCEPTION 'negative artifact row count accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.quality_report VALUES
            ('publication_dataset', 'run-one', 'version-one', now(), 'failed', '{}'::jsonb);
        RAISE EXCEPTION 'failed quality with version accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.current_version VALUES ('publication_other', 'version-one', 1, now());
        RAISE EXCEPTION 'cross-dataset current version accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.current_version VALUES ('publication_dataset', 'version-one', 0, now());
        RAISE EXCEPTION 'zero generation accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.event_counter VALUES (2, 0, 0);
        RAISE EXCEPTION 'second event counter accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.event_outbox
            (sequence, event_id, dataset_id, version_id, generation, changed_at, reason, schema_fingerprint, logical_manifest_url, payload)
        VALUES (2, 'event-one', 'publication_dataset', 'version-one', 2, now(), 'publication',
                decode(repeat('01', 32), 'hex'), 'https://example.invalid/manifest', '{}'::jsonb);
        RAISE EXCEPTION 'duplicate event ID accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.event_outbox
            (sequence, event_id, dataset_id, version_id, generation, changed_at, reason, schema_fingerprint, logical_manifest_url, payload)
        VALUES (3, 'event-bad-payload', 'publication_dataset', 'version-one', 3, now(), 'publication',
                decode(repeat('01', 32), 'hex'), 'https://example.invalid/manifest', '[]'::jsonb);
        RAISE EXCEPTION 'non-object outbox payload accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.event_outbox
            (sequence, event_id, dataset_id, version_id, generation, changed_at, reason, schema_fingerprint, logical_manifest_url, payload)
        VALUES (0, 'event-zero', 'publication_dataset', 'version-one', 2, now(), 'publication',
                decode(repeat('01', 32), 'hex'), 'https://example.invalid/manifest', '{}'::jsonb);
        RAISE EXCEPTION 'zero outbox sequence accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO rakyatdata.event_outbox
            (sequence, event_id, dataset_id, version_id, generation, changed_at, reason, schema_fingerprint, logical_manifest_url, payload)
        VALUES (2, 'event-two', 'publication_dataset', 'version-one', 1, now(), 'publication',
                decode(repeat('01', 32), 'hex'), 'https://example.invalid/manifest', '{}'::jsonb);
        RAISE EXCEPTION 'duplicate dataset generation accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        UPDATE rakyatdata.artifact_blob SET size_bytes = 2;
        RAISE EXCEPTION 'artifact blob update accepted';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        DELETE FROM rakyatdata.dataset_version WHERE version_id = 'version-one';
        RAISE EXCEPTION 'dataset version delete accepted';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        UPDATE rakyatdata.version_artifact SET row_count = 2;
        RAISE EXCEPTION 'version artifact update accepted';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        UPDATE rakyatdata.event_outbox SET payload = '{"changed":true}'::jsonb;
        RAISE EXCEPTION 'outbox update accepted';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    FOR truncate_table IN
        SELECT unnest(ARRAY['artifact_blob', 'dataset_version', 'version_artifact', 'event_outbox'])
    LOOP
        BEGIN
            EXECUTE format('TRUNCATE TABLE rakyatdata.%I CASCADE', truncate_table);
            RAISE EXCEPTION 'truncate accepted for %', truncate_table;
        EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
        END;
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM rakyatdata.%I)', truncate_table)
            INTO table_has_rows;
        IF NOT table_has_rows THEN
            RAISE EXCEPTION 'truncate rejection did not retain rows in %', truncate_table;
        END IF;
    END LOOP;
    RAISE NOTICE 'Publication fixture and constraint assertions passed';
END
$test$;

RESET ROLE;
SET LOCAL ROLE catalogue_untrusted;
DO $test$
BEGIN
    BEGIN
        PERFORM 1 FROM rakyatdata.event_outbox;
        RAISE EXCEPTION 'untrusted publication read accepted';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END
$test$;

ROLLBACK;

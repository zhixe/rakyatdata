-- Disposable owner fixture, after sqlx-publication.sql has dropped dataset_activation_blocked.
-- E2 tests have already run. Disable their datasets in this disposable cluster so
-- their expired and queued jobs cannot interfere with deterministic E3 claims.
BEGIN;
SET LOCAL ROLE catalogue_owner;
UPDATE rakyatdata.dataset SET enabled = false WHERE dataset_id IN ('publication_dataset', 'concurrent_dataset');
INSERT INTO rakyatdata.dataset (dataset_id, publisher, source_url, license, cadence, evidence_date, enabled)
VALUES ('lease_dataset', 'Synthetic publisher', 'https://example.invalid/lease', 'CC-BY-4.0', 'daily', DATE '2026-01-01', true),
       ('lease_concurrency', 'Synthetic publisher', 'https://example.invalid/concurrency', 'CC-BY-4.0', 'daily', DATE '2026-01-01', true);
INSERT INTO rakyatdata.source (dataset_id, source_id, access_url, source_type, cadence, evidence_date, config_revision)
VALUES ('lease_dataset', 'lease_source', 'https://example.invalid/lease-source', 'parquet', 'daily', DATE '2026-01-01', 'v7'),
       ('lease_concurrency', 'lease_source', 'https://example.invalid/concurrency-source', 'parquet', 'daily', DATE '2026-01-01', 'v7');
INSERT INTO rakyatdata.ingestion_job (job_id, dataset_id, source_id, partition_key, scheduled_at, state, next_attempt_at)
VALUES ('lease-due', 'lease_dataset', 'lease_source', 'due', now(), 'queued', now() - interval '1 hour'),
       ('lease-future', 'lease_dataset', 'lease_source', 'future', now(), 'queued', now() + interval '1 day'),
       ('lease-disabled', 'synthetic_dataset', 'disabled_source', 'disabled', now(), 'queued', now() - interval '1 hour'),
       ('lease-concurrent-1', 'lease_concurrency', 'lease_source', 'one', now(), 'queued', now() + interval '1 day'),
       ('lease-concurrent-2', 'lease_concurrency', 'lease_source', 'two', now(), 'queued', now() + interval '1 day');
COMMIT;

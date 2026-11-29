-- Only called within the disposable PostgreSQL harness.
BEGIN;
CREATE ROLE catalogue_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
SET LOCAL ROLE catalogue_owner;
GRANT USAGE ON SCHEMA rakyatdata TO catalogue_reader;
GRANT SELECT ON rakyatdata.dataset, rakyatdata.dataset_agency TO catalogue_reader;

INSERT INTO rakyatdata.agency (agency_id, name)
VALUES ('z_agency', 'Synthetic Z'), ('a_agency', 'Synthetic A');

INSERT INTO rakyatdata.dataset
    (dataset_id, publisher, source_url, license, cadence, evidence_date)
VALUES
    ('synthetic_dataset', 'Synthetic publisher', 'https://example.invalid/catalogue',
     'CC-BY-4.0', 'daily', DATE '2026-01-01'),
    ('empty_dataset', 'Synthetic publisher', 'https://example.invalid/empty',
     NULL, 'daily', DATE '2026-01-01');

INSERT INTO rakyatdata.dataset_agency
VALUES ('synthetic_dataset', 'z_agency'), ('synthetic_dataset', 'a_agency');

INSERT INTO rakyatdata.source
    (dataset_id, source_id, access_url, source_type, cadence, evidence_date, config_revision)
VALUES
    ('synthetic_dataset', 'fixture', 'https://example.invalid/private-source',
     'parquet', 'daily', DATE '2026-01-01', 'v1');
COMMIT;

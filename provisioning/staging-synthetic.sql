-- Owner-run, once in the dedicated staging database after the migrations.
BEGIN;
DO $database_guard$
BEGIN
    IF current_database() <> 'rakyatdata_staging' THEN
        RAISE EXCEPTION 'dedicated rakyatdata_staging database required';
    END IF;
END
$database_guard$;

ALTER TABLE rakyatdata.dataset
    DROP CONSTRAINT dataset_activation_blocked,
    ADD CONSTRAINT dataset_activation_blocked
        CHECK (NOT enabled OR dataset_id = 'verified_storage_dataset');

INSERT INTO rakyatdata.dataset
    (dataset_id, publisher, source_url, license, cadence, evidence_date, enabled)
VALUES ('verified_storage_dataset', 'Synthetic publisher',
        'https://example.invalid/verified-storage', 'CC0-1.0', 'daily', DATE '2026-12-18', true);

INSERT INTO rakyatdata.schema_version
    (dataset_id, schema_fingerprint, schema_algorithm, canonical_schema)
VALUES ('verified_storage_dataset',
        decode('4e36103533376f1129e238c3ad25a369348bf11a38d999a10bf968a11cc4ed52', 'hex'),
        'rfc8785',
        '{"fields":[{"logical_type":"string","name":"id","nullable":false},{"logical_type":"string","name":"title_en","nullable":false}]}');

INSERT INTO rakyatdata.dataset_version
    (dataset_id, version_id, schema_fingerprint, source_attribution, source_license, transform_revision,
     first_retrieved_at, published_at, canonical_identity_preimage, first_publication_manifest,
     snapshot_fingerprint, fingerprint_algorithm)
VALUES ('verified_storage_dataset', 'synthetic_records_v1',
        decode('4e36103533376f1129e238c3ad25a369348bf11a38d999a10bf968a11cc4ed52', 'hex'),
        'Synthetic publisher', 'CC0-1.0', 'synthetic_identity_v1',
        TIMESTAMPTZ '2026-12-10 09:10:54+00', now(),
        '{"attribution":"Synthetic publisher","dataset_id":"verified_storage_dataset","fingerprint_algorithm":"rakyatdata.snapshot.v1","input_pins":[],"license":"CC0-1.0","partitions":[{"key":"verified-storage-1","logical_digest":"a1c546d6989a7a382b004c570cbc2e403b2a9c7ae5b3c5bf2d00488dcc1a890b"}],"schema_fingerprint":"4e36103533376f1129e238c3ad25a369348bf11a38d999a10bf968a11cc4ed52","source_id":"verified_storage_source","transform_revision":"synthetic_identity_v1"}',
        '{"input_pins":[],"raw_blob_hashes":[]}',
        decode('9a808d4eef7f5090465a382acd0d4322bd7e47884c2dd84a5319f9062b4094fd', 'hex'),
        'rakyatdata.snapshot.v1');

INSERT INTO rakyatdata.artifact_blob (sha256, size_bytes, storage_key, verified_at)
VALUES (decode('c513a99183d3a4823d9252c264313053267f1f2089b1c766655579c954cb0e2e', 'hex'),
        738, 'bundled/staging.parquet', now());

INSERT INTO rakyatdata.version_artifact
    (dataset_id, version_id, role, ordinal, sha256, partition_key, row_count)
VALUES ('verified_storage_dataset', 'synthetic_records_v1', 'normalized', 0,
        decode('c513a99183d3a4823d9252c264313053267f1f2089b1c766655579c954cb0e2e', 'hex'),
        'verified-storage-1', 1);

INSERT INTO rakyatdata.current_version (dataset_id, version_id, generation, updated_at)
VALUES ('verified_storage_dataset', 'synthetic_records_v1', 1, now());
COMMIT;

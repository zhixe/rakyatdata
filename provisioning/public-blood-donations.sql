\set ON_ERROR_STOP on
BEGIN;

DO $database_guard$
BEGIN
    IF current_database() <> 'rakyatdata_public' THEN
        RAISE EXCEPTION 'dedicated rakyatdata_public database required';
    END IF;
END
$database_guard$;

CREATE TEMP TABLE public_blood_donations_input (
    receipt jsonb NOT NULL,
    approved_version text NOT NULL,
    approved_raw text NOT NULL,
    approved_normalized text NOT NULL,
    retrieved timestamptz NOT NULL
) ON COMMIT DROP;

INSERT INTO public_blood_donations_input
VALUES (:'snapshot_receipt', :'approved_version', :'approved_raw_sha256',
        :'approved_normalized_sha256', :'retrieved_at');

DO $seed$
DECLARE
    input public_blood_donations_input%ROWTYPE;
    receipt jsonb;
    schema_json text;
    identity_json text;
    schema_hash bytea;
    snapshot_hash bytea;
    raw_hash bytea;
    normalized_hash bytea;
    normalized_size bigint;
    manifest jsonb;
    dataset_name CONSTANT text := 'blood_donations';
    source_name CONSTANT text := 'moh_pdn_blood_donations';
    publisher_name CONSTANT text := 'Ministry of Health Malaysia and National Blood Centre';
    source_page CONSTANT text := 'https://data.gov.my/data-catalogue/blood_donations';
    attribution_page CONSTANT text := 'https://data.moh.gov.my/data-catalogue/blood_donations';
    source_file CONSTANT text := 'https://storage.data.gov.my/healthcare/blood_donations.parquet';
    license_name CONSTANT text := 'CC-BY-4.0';
    license_page CONSTANT text := 'https://creativecommons.org/licenses/by/4.0/';
    transform_name CONSTANT text := 'blood_donations_v1';
    artifact_key CONSTANT text := 'bundled/public-records.parquet';
BEGIN
    SELECT * INTO STRICT input FROM public_blood_donations_input;
    receipt := input.receipt;
    IF (input.approved_version ~ '^[0-9a-f]{64}$'
        AND input.approved_raw ~ '^[0-9a-f]{64}$'
        AND input.approved_normalized ~ '^[0-9a-f]{64}$'
        AND isfinite(input.retrieved) AND input.retrieved <= transaction_timestamp()
        AND receipt @> jsonb_build_object(
            'dataset_id', dataset_name, 'source_id', source_name, 'source_url', source_file,
            'attribution', publisher_name, 'attribution_url', attribution_page,
            'license', license_name, 'license_url', license_page, 'transform_revision', transform_name,
            'partition_key', 'national', 'row_count', 38280,
            'version_id', input.approved_version, 'raw_sha256', input.approved_raw,
            'normalized_sha256', input.approved_normalized)
        AND receipt->>'schema_fingerprint' ~ '^[0-9a-f]{64}$'
        AND receipt->>'partition_digest' ~ '^[0-9a-f]{64}$'
        AND jsonb_typeof(receipt->'normalized_size_bytes') = 'number'
        AND receipt->>'normalized_size_bytes' ~ '^[0-9]{1,7}$') IS NOT TRUE THEN
        RAISE EXCEPTION 'receipt does not match the approved blood donations snapshot';
    END IF;

    schema_json := receipt->>'canonical_schema_json';
    identity_json := receipt->>'canonical_identity_preimage_json';
    schema_hash := decode(receipt->>'schema_fingerprint', 'hex');
    snapshot_hash := decode(input.approved_version, 'hex');
    raw_hash := decode(input.approved_raw, 'hex');
    normalized_hash := decode(input.approved_normalized, 'hex');
    normalized_size := (receipt->>'normalized_size_bytes')::bigint;
    IF (normalized_size BETWEEN 1 AND 8388608
        AND raw_hash <> normalized_hash
        AND sha256(convert_to(schema_json, 'UTF8')) = schema_hash
        AND schema_json::jsonb =
            '{"fields":[{"logical_type":"date","name":"date","nullable":false},{"logical_type":"string","name":"blood_type","nullable":false},{"logical_type":"int64","name":"donations","nullable":false}]}'::jsonb
        AND sha256(convert_to(identity_json, 'UTF8')) = snapshot_hash
        AND identity_json::jsonb = jsonb_build_object(
            'attribution', publisher_name, 'dataset_id', dataset_name,
            'fingerprint_algorithm', 'rakyatdata.snapshot.v1', 'input_pins', '[]'::jsonb,
            'license', license_name, 'partitions', jsonb_build_array(jsonb_build_object(
                'key', 'national', 'logical_digest', receipt->>'partition_digest')),
            'schema_fingerprint', receipt->>'schema_fingerprint',
            'source_id', source_name, 'transform_revision', transform_name)) IS NOT TRUE THEN
        RAISE EXCEPTION 'receipt has an invalid schema, artifact or snapshot identity';
    END IF;
    manifest := jsonb_build_object(
        'input_pins', '[]'::jsonb, 'raw_blob_hashes', jsonb_build_array(input.approved_raw),
        'normalized_blob_hashes', jsonb_build_array(input.approved_normalized),
        'source', source_file, 'source_id', source_name, 'attribution', publisher_name,
        'attribution_url', attribution_page, 'license', license_name, 'license_url', license_page);

    ALTER TABLE rakyatdata.dataset
        DROP CONSTRAINT dataset_activation_blocked,
        ADD CONSTRAINT dataset_activation_blocked
            CHECK (NOT enabled OR (dataset_id = 'blood_donations' AND verification = 'approved'));

    INSERT INTO rakyatdata.agency (agency_id, name)
    VALUES ('moh', 'Ministry of Health Malaysia'), ('pdn', 'National Blood Centre')
    ON CONFLICT DO NOTHING;
    INSERT INTO rakyatdata.dataset
        (dataset_id, publisher, source_url, license, cadence, verification, evidence_date, enabled)
    VALUES (dataset_name, publisher_name, source_page, license_name, 'daily', 'approved',
            (input.retrieved AT TIME ZONE 'UTC')::date, true)
    ON CONFLICT DO NOTHING;
    INSERT INTO rakyatdata.dataset_agency (dataset_id, agency_id)
    VALUES (dataset_name, 'moh'), (dataset_name, 'pdn')
    ON CONFLICT DO NOTHING;
    INSERT INTO rakyatdata.source
        (dataset_id, source_id, access_url, source_type, cadence, verification, evidence_date, config_revision)
    VALUES (dataset_name, source_name, source_file, 'parquet', 'daily', 'approved',
            (input.retrieved AT TIME ZONE 'UTC')::date, 'v1')
    ON CONFLICT DO NOTHING;

    INSERT INTO rakyatdata.schema_version
        (dataset_id, schema_fingerprint, schema_algorithm, canonical_schema)
    VALUES (dataset_name, schema_hash, 'rfc8785', schema_json::jsonb)
    ON CONFLICT DO NOTHING;
    INSERT INTO rakyatdata.dataset_version
        (dataset_id, version_id, schema_fingerprint, source_attribution, source_license, transform_revision,
         first_retrieved_at, published_at, canonical_identity_preimage, first_publication_manifest,
         snapshot_fingerprint, fingerprint_algorithm)
    VALUES (dataset_name, input.approved_version, schema_hash, publisher_name, license_name, transform_name,
            input.retrieved, transaction_timestamp(), identity_json::jsonb, manifest,
            snapshot_hash, 'rakyatdata.snapshot.v1')
    ON CONFLICT DO NOTHING;
    INSERT INTO rakyatdata.artifact_blob (sha256, size_bytes, storage_key, verified_at)
    VALUES (normalized_hash, normalized_size, artifact_key, transaction_timestamp())
    ON CONFLICT DO NOTHING;
    INSERT INTO rakyatdata.version_artifact
        (dataset_id, version_id, role, ordinal, sha256, partition_key, row_count)
    VALUES (dataset_name, input.approved_version, 'normalized', 0, normalized_hash, 'national', 38280)
    ON CONFLICT DO NOTHING;
    INSERT INTO rakyatdata.current_version (dataset_id, version_id, generation, updated_at)
    VALUES (dataset_name, input.approved_version, 1, transaction_timestamp())
    ON CONFLICT DO NOTHING;

    IF NOT EXISTS (
        SELECT 1 FROM rakyatdata.dataset AS d
        JOIN rakyatdata.current_version AS c USING (dataset_id)
        JOIN rakyatdata.dataset_version AS v USING (dataset_id, version_id)
        JOIN rakyatdata.schema_version AS s USING (dataset_id, schema_fingerprint)
        JOIN rakyatdata.version_artifact AS a USING (dataset_id, version_id)
        JOIN rakyatdata.artifact_blob AS b ON b.sha256 = a.sha256
        JOIN rakyatdata.source AS src ON src.dataset_id = d.dataset_id AND src.source_id = source_name
        WHERE d.dataset_id = dataset_name AND d.enabled AND d.verification = 'approved'
          AND d.publisher = publisher_name AND d.source_url = source_page AND d.license = license_name
          AND d.cadence = 'daily' AND d.evidence_date = (input.retrieved AT TIME ZONE 'UTC')::date
          AND src.access_url = source_file AND src.source_type = 'parquet'
          AND src.cadence = 'daily' AND src.config_revision = 'v1' AND src.verification = 'approved'
          AND src.evidence_date = d.evidence_date
          AND c.version_id = input.approved_version AND c.generation = 1
          AND v.snapshot_fingerprint = snapshot_hash AND v.first_retrieved_at = input.retrieved
          AND v.source_attribution = publisher_name AND v.source_license = license_name
          AND v.transform_revision = transform_name AND v.first_source_published_at IS NULL
          AND v.canonical_identity_preimage = identity_json::jsonb AND v.first_publication_manifest = manifest
          AND s.schema_fingerprint = schema_hash AND s.schema_algorithm = 'rfc8785'
          AND s.canonical_schema = schema_json::jsonb
          AND a.role = 'normalized' AND a.ordinal = 0 AND a.partition_key = 'national' AND a.row_count = 38280
          AND b.sha256 = normalized_hash AND b.size_bytes = normalized_size AND b.storage_key = artifact_key
    ) OR (SELECT count(*) FROM rakyatdata.dataset_version WHERE dataset_id = dataset_name) <> 1
      OR (SELECT count(*) FROM rakyatdata.version_artifact WHERE dataset_id = dataset_name) <> 1
      OR (SELECT array_agg(a.agency_id ORDER BY a.agency_id)
          FROM rakyatdata.dataset_agency AS a
          JOIN rakyatdata.agency AS agency ON agency.agency_id = a.agency_id
          WHERE a.dataset_id = dataset_name
            AND (a.agency_id, agency.name) IN (('moh', 'Ministry of Health Malaysia'), ('pdn', 'National Blood Centre')))
          IS DISTINCT FROM ARRAY['moh', 'pdn']::text[]
      OR (SELECT count(*) FROM rakyatdata.dataset_agency WHERE dataset_id = dataset_name) <> 2 THEN
        RAISE EXCEPTION 'existing metadata conflicts with the approved public snapshot';
    END IF;
END
$seed$;

COMMIT;

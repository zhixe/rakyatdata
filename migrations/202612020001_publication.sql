-- First-ingestion publication metadata. Publication transactions and role grants
-- are intentionally deferred; source activation remains blocked by dataset's CHECK.

CREATE TABLE rakyatdata.schema_version (
    dataset_id text COLLATE "C" NOT NULL
        REFERENCES rakyatdata.dataset (dataset_id) ON DELETE RESTRICT,
    schema_fingerprint bytea NOT NULL CHECK (octet_length(schema_fingerprint) = 32),
    schema_algorithm text NOT NULL CHECK (btrim(schema_algorithm) <> ''),
    canonical_schema jsonb NOT NULL CHECK (jsonb_typeof(canonical_schema) = 'object'),
    PRIMARY KEY (dataset_id, schema_fingerprint)
);

CREATE TABLE rakyatdata.ingestion_job (
    job_id text COLLATE "C" PRIMARY KEY
        CHECK (octet_length(job_id) BETWEEN 1 AND 128 AND btrim(job_id) <> ''),
    dataset_id text COLLATE "C" NOT NULL,
    source_id text COLLATE "C" NOT NULL,
    partition_key text NOT NULL CHECK (btrim(partition_key) <> ''),
    scheduled_at timestamptz NOT NULL,
    state text NOT NULL CHECK (state IN
        ('queued', 'leased', 'retry_wait', 'succeeded', 'failed', 'quarantined')),
    next_attempt_at timestamptz NOT NULL,
    attempt_count bigint NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    lease_owner text COLLATE "C",
    lease_until timestamptz,
    fence bigint NOT NULL DEFAULT 0 CHECK (fence >= 0),
    UNIQUE (dataset_id, job_id),
    UNIQUE (dataset_id, source_id, partition_key, scheduled_at),
    FOREIGN KEY (dataset_id, source_id)
        REFERENCES rakyatdata.source (dataset_id, source_id) ON DELETE RESTRICT,
    CHECK (
        (state = 'leased' AND lease_owner IS NOT NULL AND btrim(lease_owner) <> ''
            AND lease_until IS NOT NULL)
        OR (state <> 'leased' AND lease_owner IS NULL AND lease_until IS NULL)
    )
);

CREATE INDEX ingestion_job_due_idx
    ON rakyatdata.ingestion_job (next_attempt_at, job_id)
    WHERE state IN ('queued', 'retry_wait');
CREATE INDEX ingestion_job_lease_idx
    ON rakyatdata.ingestion_job (lease_until, job_id)
    WHERE state = 'leased';

CREATE TABLE rakyatdata.artifact_blob (
    sha256 bytea PRIMARY KEY CHECK (octet_length(sha256) = 32),
    size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
    storage_key text NOT NULL UNIQUE CHECK (btrim(storage_key) <> ''),
    verified_at timestamptz NOT NULL
);

CREATE TABLE rakyatdata.ingestion_run (
    dataset_id text COLLATE "C" NOT NULL,
    run_id text COLLATE "C" NOT NULL
        CHECK (octet_length(run_id) BETWEEN 1 AND 128 AND btrim(run_id) <> ''),
    job_id text COLLATE "C" NOT NULL,
    attempt bigint NOT NULL CHECK (attempt >= 1),
    captured_fence bigint NOT NULL CHECK (captured_fence >= 1),
    source_config_revision text NOT NULL CHECK (btrim(source_config_revision) <> ''),
    started_at timestamptz NOT NULL,
    ended_at timestamptz,
    outcome text NOT NULL CHECK (outcome IN ('running', 'succeeded', 'failed', 'quarantined', 'lease_lost')),
    error_code text CHECK (error_code IS NULL OR btrim(error_code) <> ''),
    private_diagnostics_ref text,
    result_version_id text COLLATE "C",
    result_generation bigint CHECK (result_generation > 0),
    result_event_id text COLLATE "C",
    PRIMARY KEY (dataset_id, run_id),
    UNIQUE (dataset_id, job_id, attempt),
    FOREIGN KEY (dataset_id, job_id)
        REFERENCES rakyatdata.ingestion_job (dataset_id, job_id) ON DELETE RESTRICT,
    CHECK ((outcome = 'running') = (ended_at IS NULL)),
    CHECK (ended_at IS NULL OR ended_at >= started_at),
    CHECK (
        (result_version_id IS NULL AND result_generation IS NULL AND result_event_id IS NULL)
        OR (result_version_id IS NOT NULL AND result_generation IS NOT NULL
            AND result_event_id IS NOT NULL AND outcome = 'succeeded')
    )
);

CREATE INDEX ingestion_run_dataset_started_idx
    ON rakyatdata.ingestion_run (dataset_id, started_at DESC, run_id);

CREATE TABLE rakyatdata.source_observation (
    dataset_id text COLLATE "C" NOT NULL,
    observation_id text COLLATE "C" NOT NULL
        CHECK (octet_length(observation_id) BETWEEN 1 AND 128 AND btrim(observation_id) <> ''),
    source_id text COLLATE "C" NOT NULL,
    run_id text COLLATE "C" NOT NULL,
    partition_key text NOT NULL CHECK (btrim(partition_key) <> ''),
    retrieved_at timestamptz NOT NULL,
    source_published_at timestamptz,
    validator text,
    raw_blob_sha256 bytea CHECK (raw_blob_sha256 IS NULL OR octet_length(raw_blob_sha256) = 32),
    PRIMARY KEY (dataset_id, observation_id),
    FOREIGN KEY (dataset_id, source_id)
        REFERENCES rakyatdata.source (dataset_id, source_id) ON DELETE RESTRICT,
    FOREIGN KEY (dataset_id, run_id)
        REFERENCES rakyatdata.ingestion_run (dataset_id, run_id) ON DELETE RESTRICT,
    FOREIGN KEY (raw_blob_sha256)
        REFERENCES rakyatdata.artifact_blob (sha256) ON DELETE RESTRICT
);

CREATE INDEX source_observation_source_partition_retrieved_idx
    ON rakyatdata.source_observation (dataset_id, source_id, partition_key, retrieved_at DESC);
CREATE INDEX source_observation_run_idx
    ON rakyatdata.source_observation (dataset_id, run_id);

CREATE TABLE rakyatdata.dataset_version (
    dataset_id text COLLATE "C" NOT NULL,
    version_id text COLLATE "C" NOT NULL
        CHECK (octet_length(version_id) BETWEEN 1 AND 128 AND btrim(version_id) <> ''),
    schema_fingerprint bytea NOT NULL CHECK (octet_length(schema_fingerprint) = 32),
    source_attribution text NOT NULL CHECK (btrim(source_attribution) <> ''),
    source_license text NOT NULL CHECK (btrim(source_license) <> ''),
    transform_revision text NOT NULL CHECK (btrim(transform_revision) <> ''),
    first_retrieved_at timestamptz NOT NULL,
    first_source_published_at timestamptz,
    published_at timestamptz NOT NULL,
    canonical_identity_preimage jsonb NOT NULL
        CHECK (jsonb_typeof(canonical_identity_preimage) = 'object'),
    first_publication_manifest jsonb NOT NULL
        CHECK (jsonb_typeof(first_publication_manifest) = 'object'),
    snapshot_fingerprint bytea NOT NULL CHECK (octet_length(snapshot_fingerprint) = 32),
    fingerprint_algorithm text NOT NULL
        CHECK (fingerprint_algorithm = 'rakyatdata.snapshot.v1'),
    PRIMARY KEY (dataset_id, version_id),
    UNIQUE (dataset_id, snapshot_fingerprint),
    FOREIGN KEY (dataset_id, schema_fingerprint)
        REFERENCES rakyatdata.schema_version (dataset_id, schema_fingerprint) ON DELETE RESTRICT
);

CREATE INDEX dataset_version_schema_idx
    ON rakyatdata.dataset_version (dataset_id, schema_fingerprint);
CREATE INDEX dataset_version_dataset_published_idx
    ON rakyatdata.dataset_version (dataset_id, published_at DESC, version_id);

ALTER TABLE rakyatdata.ingestion_run
    ADD FOREIGN KEY (dataset_id, result_version_id)
        REFERENCES rakyatdata.dataset_version (dataset_id, version_id) ON DELETE RESTRICT;

CREATE TABLE rakyatdata.version_artifact (
    dataset_id text COLLATE "C" NOT NULL,
    version_id text COLLATE "C" NOT NULL,
    role text NOT NULL CHECK (role IN ('raw', 'normalized')),
    ordinal bigint NOT NULL CHECK (ordinal >= 0),
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    partition_key text NOT NULL CHECK (btrim(partition_key) <> ''),
    row_count bigint NOT NULL CHECK (row_count >= 0),
    PRIMARY KEY (dataset_id, version_id, role, ordinal),
    FOREIGN KEY (dataset_id, version_id)
        REFERENCES rakyatdata.dataset_version (dataset_id, version_id) ON DELETE RESTRICT,
    FOREIGN KEY (sha256) REFERENCES rakyatdata.artifact_blob (sha256) ON DELETE RESTRICT
);

CREATE INDEX version_artifact_sha256_idx ON rakyatdata.version_artifact (sha256);

CREATE TABLE rakyatdata.quality_report (
    dataset_id text COLLATE "C" NOT NULL,
    run_id text COLLATE "C" NOT NULL,
    version_id text COLLATE "C",
    checked_at timestamptz NOT NULL,
    status text NOT NULL CHECK (status IN ('passed', 'failed', 'quarantined')),
    checks jsonb NOT NULL CHECK (jsonb_typeof(checks) = 'object'),
    PRIMARY KEY (dataset_id, run_id),
    FOREIGN KEY (dataset_id, run_id)
        REFERENCES rakyatdata.ingestion_run (dataset_id, run_id) ON DELETE RESTRICT,
    FOREIGN KEY (dataset_id, version_id)
        REFERENCES rakyatdata.dataset_version (dataset_id, version_id) ON DELETE RESTRICT,
    CHECK (
        (status = 'passed' AND version_id IS NOT NULL)
        OR (status IN ('failed', 'quarantined') AND version_id IS NULL)
    )
);

CREATE INDEX quality_report_dataset_version_checked_idx
    ON rakyatdata.quality_report (dataset_id, version_id, checked_at DESC, run_id DESC);

CREATE TABLE rakyatdata.current_version (
    dataset_id text COLLATE "C" PRIMARY KEY,
    version_id text COLLATE "C" NOT NULL,
    generation bigint NOT NULL CHECK (generation > 0),
    updated_at timestamptz NOT NULL,
    FOREIGN KEY (dataset_id, version_id)
        REFERENCES rakyatdata.dataset_version (dataset_id, version_id) ON DELETE RESTRICT
);

CREATE TABLE rakyatdata.event_counter (
    singleton_id smallint PRIMARY KEY CHECK (singleton_id = 1),
    last_sequence bigint NOT NULL CHECK (last_sequence >= 0),
    pruned_through bigint NOT NULL DEFAULT 0 CHECK (pruned_through >= 0)
        CHECK (pruned_through <= last_sequence)
);

INSERT INTO rakyatdata.event_counter (singleton_id, last_sequence, pruned_through)
VALUES (1, 0, 0);

CREATE TABLE rakyatdata.event_outbox (
    sequence bigint PRIMARY KEY CHECK (sequence > 0),
    event_id text COLLATE "C" NOT NULL UNIQUE
        CHECK (octet_length(event_id) BETWEEN 1 AND 128 AND btrim(event_id) <> ''),
    dataset_id text COLLATE "C" NOT NULL,
    version_id text COLLATE "C" NOT NULL,
    previous_version_id text COLLATE "C",
    generation bigint NOT NULL CHECK (generation > 0),
    changed_at timestamptz NOT NULL,
    reason text NOT NULL CHECK (reason IN ('publication', 'rollback')),
    schema_fingerprint bytea NOT NULL CHECK (octet_length(schema_fingerprint) = 32),
    logical_manifest_url text NOT NULL CHECK (btrim(logical_manifest_url) <> ''),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    rollback_actor text COLLATE "C",
    rollback_reason text,
    UNIQUE (dataset_id, generation),
    UNIQUE (dataset_id, event_id),
    FOREIGN KEY (dataset_id, version_id)
        REFERENCES rakyatdata.dataset_version (dataset_id, version_id) ON DELETE RESTRICT,
    FOREIGN KEY (dataset_id, previous_version_id)
        REFERENCES rakyatdata.dataset_version (dataset_id, version_id) ON DELETE RESTRICT,
    FOREIGN KEY (dataset_id, schema_fingerprint)
        REFERENCES rakyatdata.schema_version (dataset_id, schema_fingerprint) ON DELETE RESTRICT,
    CHECK (
        (reason = 'rollback' AND rollback_actor IS NOT NULL AND btrim(rollback_actor) <> ''
            AND rollback_reason IS NOT NULL AND btrim(rollback_reason) <> '')
        OR (reason = 'publication' AND rollback_actor IS NULL AND rollback_reason IS NULL)
    )
);

CREATE INDEX event_outbox_version_idx
    ON rakyatdata.event_outbox (dataset_id, version_id);
CREATE INDEX event_outbox_schema_idx
    ON rakyatdata.event_outbox (dataset_id, schema_fingerprint);

ALTER TABLE rakyatdata.ingestion_run
    ADD FOREIGN KEY (dataset_id, result_event_id)
        REFERENCES rakyatdata.event_outbox (dataset_id, event_id) ON DELETE RESTRICT;

CREATE FUNCTION rakyatdata.reject_immutable_change()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION '% rows are immutable', TG_TABLE_NAME
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER artifact_blob_immutable
BEFORE UPDATE OR DELETE ON rakyatdata.artifact_blob
FOR EACH ROW EXECUTE FUNCTION rakyatdata.reject_immutable_change();
CREATE TRIGGER dataset_version_immutable
BEFORE UPDATE OR DELETE ON rakyatdata.dataset_version
FOR EACH ROW EXECUTE FUNCTION rakyatdata.reject_immutable_change();
CREATE TRIGGER version_artifact_immutable
BEFORE UPDATE OR DELETE ON rakyatdata.version_artifact
FOR EACH ROW EXECUTE FUNCTION rakyatdata.reject_immutable_change();
CREATE TRIGGER event_outbox_immutable
BEFORE UPDATE OR DELETE ON rakyatdata.event_outbox
FOR EACH ROW EXECUTE FUNCTION rakyatdata.reject_immutable_change();
CREATE TRIGGER artifact_blob_immutable_truncate
BEFORE TRUNCATE ON rakyatdata.artifact_blob
FOR EACH STATEMENT EXECUTE FUNCTION rakyatdata.reject_immutable_change();
CREATE TRIGGER dataset_version_immutable_truncate
BEFORE TRUNCATE ON rakyatdata.dataset_version
FOR EACH STATEMENT EXECUTE FUNCTION rakyatdata.reject_immutable_change();
CREATE TRIGGER version_artifact_immutable_truncate
BEFORE TRUNCATE ON rakyatdata.version_artifact
FOR EACH STATEMENT EXECUTE FUNCTION rakyatdata.reject_immutable_change();
CREATE TRIGGER event_outbox_immutable_truncate
BEFORE TRUNCATE ON rakyatdata.event_outbox
FOR EACH STATEMENT EXECUTE FUNCTION rakyatdata.reject_immutable_change();

REVOKE ALL ON TABLE rakyatdata.schema_version, rakyatdata.ingestion_job,
    rakyatdata.ingestion_run, rakyatdata.source_observation, rakyatdata.artifact_blob,
    rakyatdata.dataset_version, rakyatdata.version_artifact, rakyatdata.quality_report,
    rakyatdata.current_version, rakyatdata.event_counter, rakyatdata.event_outbox FROM PUBLIC;

-- These simple triggers defend append-only records in depth. Runtime role grants
-- remain a later slice and are the primary authorization boundary.

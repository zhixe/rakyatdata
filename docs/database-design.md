# PostgreSQL metadata architecture

Status: proposed design, not migrations. Normative standard: Portfolio Engineering Standard v1.5.0. Approved frozen transport checkpoint e274086; TLS policy checkpoint 833a4f0. PostgreSQL is the control plane for provenance, durable publication and scheduling; normalized Parquet and materialized exports remain in artifact storage. Do not import bulk PriceCatcher rows into metadata tables. Neon is the preferred managed candidate, local PostgreSQL for isolated development; no instance or spending authorized. Pin a supported PostgreSQL major after provider/extension compatibility review; use portable core SQL first.

## Entity model

Names are proposed physical identifiers in snake_case. All timestamps are timestamptz in UTC; observation dates remain dates in data artifacts. IDs exposed by contracts are stable opaque text with bounded lengths, dataset IDs follow the contract regex. Internal numeric counters are bigint, nonnegative, with overflow treated as operational failure. SHA-256 is binary 32 bytes internally, lowercase hex in public projections. Use NOT NULL unless explicitly nullable. Explicit foreign-key indexes where access patterns require them; restrict deletion of referenced records.

| Entity | Primary key | Responsibilities and other constraints |
|---|---|---|
| agency | agency_id | stable identifier, name |
| dataset | dataset_id | publisher attribution, source URL, enabled, approval/license evidence, cadence; independent of agency ID |
| dataset_agency | dataset_id, agency_id | FK both parents; one or more agencies required before enablement (transactional validation) |
| source | dataset_id, source_id | FK dataset, allowlisted locator/template, source type, cadence, approval evidence, connector configuration revision; no secrets |
| schema_version | dataset_id, schema_fingerprint | FK dataset, canonical schema, schema algorithm revision |
| ingestion_job | job_id | FK dataset/source, partition, scheduled time, unique schedule identity, state, next_attempt_at, attempt_count, lease_owner nullable, lease_until nullable, fence bigint |
| ingestion_run | dataset_id, run_id | FK dataset/job, attempt number, captured fence, source/config revision, start/end timestamps, outcome, error code, private diagnostics reference; unique job/attempt |
| source_observation | dataset_id, observation_id | FK source and run, partition, retrieved_at, nullable source_published_at, validator, raw blob hash; record observations independently of deduplication |
| artifact_blob | sha256 | size_bytes >=0, private storage_key unique, verified_at, lifecycle state; no public serialization |
| dataset_version | dataset_id, version_id | FK dataset and schema_version, immutable source attribution/license/transform revision, retrieved_at, source_published_at nullable, published_at, logical snapshot fingerprint; unique dataset/fingerprint |
| version_artifact | dataset_id, version_id, role, ordinal | composite FK version; FK blob; raw/normalized roles, partition and row-count metadata, pinned input references |
| version_lineage | dataset_id, version_id, input_dataset_id, input_version_id, role | composite FKs to both versions; pin lookup versions and other dependencies; no self reference, cycle prevention in publication service |
| quality_report | dataset_id, run_id | FK run; nullable version_id composite FK; checked_at, status, structured checks; passed requires version, failed/quarantined require null; provisional results remain internal until finalized |
| current_version | dataset_id | composite FK (dataset_id, version_id), generation bigint >0, updated_at |
| export_revision | dataset_id, export_revision | composite FK dataset_version; format enum csv/ndjson/parquet, serializer/config fingerprint, SHA-256 FK, immutable media type and creation time; UNIQUE(dataset_id, version_id, format, export_revision) for pointer FK |
| current_export | dataset_id, version_id, format | composite FK (dataset_id, version_id, format, export_revision), generation bigint >0, updated_at; one current revision per format |
| export_job | job_id | FK dataset_version, format, serializer/config fingerprint, job state and fencing fields; unique logical export work identity |
| event_counter | singleton_id | CHECK singleton_id=1; transactional last_sequence bigint; initialize once in migration |
| event_outbox | sequence | unique opaque event_id, dataset_id, version_id, nullable previous_version_id, changed_at, reason; composite FKs to versions; immutable payload snapshot including schema fingerprint and logical manifest URL |
| artifact_hold | sha256, hold_id | FK blob, owner, fence, purpose, expires_at; protects staging and active reads |
| cache_retention | representation_kind, representation_id | retain_until, eligibility policy revision; model actual representation identity, not URL alias; use typed FK tables during physical design |
| backup_hold | backup_id, sha256 | FK blob, retention expiry; protects coordinated backups |
| operation_receipt | operation_id | operation kind, request fingerprint, result version/revision/event identity, committed_at; unique idempotency identity for ambiguous commit retries |

Separate restricted views/projections for API catalogue, logical manifests, export discovery and public quality. Internal artifact keys and diagnostics never flow into public DTOs. API storage adapter may need private lookup by authorized export identity; grant only the minimal read interface, not unrestricted raw provenance or job tables. Mutable operational state is not part of immutable version payload. Store approval status and disablement separately from historical provenance. Do not equate source modification timestamps with observation coverage.

## Identity and concurrency invariants

1. Foreign keys include dataset_id wherever versions, runs, jobs or export revisions are dataset-scoped. Physical DDL must include matching unique keys on referenced columns (including dataset/job and dataset/source pairs); avoid relying on a globally unique string alone to enforce dataset ownership.
2. Dataset version fingerprint is a versioned canonical digest of the logical snapshot inputs: ordered partition manifest, input hashes/lookup versions, schema, transform semantics and immutable provenance identity. Define canonical encoding and distinguish provenance-only retrieval observations before implementing. Per-partition deduplication is not whole-snapshot identity. Identical source input does not suppress a later legitimate source correction.
3. Immutable version/lineage/artifact references are insert-only under runtime roles; mutable pointers are the only way to change current. Quality status/version coherence is a row CHECK plus transaction-level run/version consistency. Cross-row invariants must use constraints or controlled transaction logic, not CHECK queries against other tables.
4. Jobs transition queued/retry_wait → leased → succeeded/failed/quarantined/retry_wait. Expired leased jobs can be reclaimed with an incremented fence; terminal runs cannot be reopened. Attempt is a separate record. Use bounded retries, classify permanent errors and keep failed evidence.
5. Publication compares the expected current generation (0 for no pointer), not just version ID; rollback increments generation even if it restores an earlier ID. A stale worker cannot overwrite a newer snapshot or rollback. Multiple monthly partition updates must rebase on the current immutable partition manifest, not publish a stale partial snapshot. Explicit operator rollback also requires expected generation and audited reason. No automatic rollback of data without authorization.

## Initial indexes (proposed, confirm EXPLAIN)

PK and UNIQUE indexes provide identity lookups. Add dataset_agency(agency_id,dataset_id); source_observation(dataset_id,source_id,partition,retrieved_at DESC); ingestion_job(next_attempt_at,job_id) WHERE state IN ('queued','retry_wait'); ingestion_job(lease_until,job_id) WHERE state='leased'; ingestion_run(dataset_id,started_at DESC,run_id); dataset_version(dataset_id,published_at DESC,version_id); export_revision(dataset_id,version_id,format,created_at DESC); version_artifact(sha256); export_revision(sha256); version_lineage(input_dataset_id,input_version_id); event_outbox(event_id) unique and sequence PK. Quality by dataset/version index; enforce at most one canonical published quality report per version if the final domain cardinality requires it. Do not add speculative GIN/BRIN, partition metadata tables or cache layers until measured. Review foreign-key referencing indexes and deletion plans. Never use now() in a partial index predicate; compare time at query execution.

## Transaction and storage design

See [transaction protocols](postgres-transaction-protocols.md) for claims, publication, export and outbox semantics. Every artifact must be durable and verified before pointer commit; no network calls or file writes while holding publication locks. Application ports use a single transaction for each publication, not independent repository calls. Use READ COMMITTED with explicit row locks and generation/fence checks; use short read-only REPEATABLE READ transactions for metadata views that require a consistent multi-query snapshot. Query execution pins immutable artifacts then releases DB transaction before scanning Parquet.

## Connection, migration and role boundaries

Separate DEV/STG/PROD databases, roles and artifact roots. Synthetic data in DEV; synthetic/sanitized STG; approved live data only in PROD. Neon transaction-pooled connections are a candidate for runtime queries; direct connections for migrations, dumps and session-bound features. Do not rely on session advisory locks, LISTEN, temporary tables or session SET in pooled mode. Use schema-qualified queries and transaction-local settings where supported. SQLx pools sized against actual database budget; bounded acquisition and statement timeouts. Verify TLS hostname and CA (verify-full), not merely encryption. No credentials in docs/logs. Separate migration owner (DDL only through approved migration process), API reader, worker publisher and narrowly scoped maintenance role. Revoke unnecessary PUBLIC access; enforce read/write tests per role. No production credentials in CI.

Use SQLx checked queries and committed .sqlx metadata, offline compile lane and ephemeral migrated PostgreSQL prepare-check lane. Migrations append-only once applied; use expand/backfill/contract with compatibility review, bounded backfills, lock timeout and tested rollback/forward-fix; no destructive migrations or live DB execution authorized. Record exact schema/engine version, SQL hashes, migration order and restore evidence. Backups require coordinated metadata + artifact restore; provider PITR alone does not restore object bytes. Restore into isolated environment, reconcile references/hashes, verify current pointers/outbox and run smoke tests before approval. Recovery-point/time targets must be set by measured requirements, not assumed from hosting.

## Sources and outstanding decisions

- PostgreSQL constraints: https://www.postgresql.org/docs/18/ddl-constraints.html
- PostgreSQL locking: https://www.postgresql.org/docs/18/explicit-locking.html
- PostgreSQL isolation: https://www.postgresql.org/docs/18/transaction-iso.html
- PostgreSQL queue locking: https://www.postgresql.org/docs/18/sql-select.html
- Neon connection pooling: https://neon.com/docs/connect/connection-pooling

Physical DDL, canonical fingerprint algorithm, quality cardinality, actual PostgreSQL major, cache eligibility/GC policy, retention and operational capacity still require review. No migrations, database, tests, provider resources or production code created by this blueprint.

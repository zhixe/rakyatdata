# Storage and export revision blueprint

Status: proposed contract amendment responding to owner review of 210b9c4. Separate logical dataset publication from physical representation generation.

## Identity and invariants

Dataset version identifies normalized logical data plus schema/provenance and transform revision. Export revision identifies immutable bytes of one format for one dataset version. A serializer-only change produces a new export revision, never a new dataset version or dataset.current_changed event. Changing normalization semantics remains a dataset-version decision. A revision is opaque and immutable; never overwrite an existing tuple. SHA-256 is over exact served bytes, not the logical rows; strong ETag identifies the same bytes. Blob deduplication by hash is permitted only if representation and access policies remain correct.

Proposed keys:
- dataset_version: (dataset_id, version_id).
- artifact_blob: sha256, size_bytes, private storage_key.
- export_revision: (dataset_id, version_id, format, export_revision), blob hash FK, serializer revision/config fingerprint, media type, created_at, publication state.
- current_export: (dataset_id, version_id, format), composite FK to export_revision.
- export_revision is unique within dataset_id; current_export uses a composite FK covering dataset, version, format and revision. The public logical manifest never includes physical exports.

## Public contract

GET /v1/datasets/{id}/download?version=X&format=Y resolves the current export and returns 307 to /v1/datasets/{id}/exports/{export_revision}. Anonymous pinned-version aliases cache privately for 30 seconds; latest revalidates and keyed requests use no-store. GET /v1/datasets/{id}/exports?version=X lists current revisions (REST and GraphQL exports query). Only the revision URL serves bytes or accepts ranges, with strong ETag, exact version and revision headers. Range and If-Range on discovery are accepted and ignored for the 307; only the target evaluates them. Resume using the original revision URL or original strong If-Range validator; a bare range through a mutable alias can mix revisions. A full 200 replaces partial bytes. Return stable, sanitized Content-Disposition attachment names on 200 and 206. No legacy version-only immutable download path: no deployed clients to migrate. Logical manifests are immutable and export-independent. Serializer-only changes update current_export, never current_version or dataset.current_changed. Old revision URLs remain byte-stable for their retention period; faulty revisions can be superseded in discovery but browser caches cannot reliably be revoked. Never advertise long-lived caching for revocable data.

## Durable write protocol

1. Claim a fenced job for a dataset/version/format/serializer configuration; reuse verified completed work on retry.
2. Stream deterministic output from pinned normalized data to a temporary artifact on the same volume. Bound memory, disk and execution; record exact hash/size while writing. Deterministic ordering, nulls, decimal formatting, line endings, UTF-8, Parquet writer settings and metadata must be specified and tested.
3. Flush and sync the file, atomically install by content hash without clobbering existing blobs, sync parent directory where supported. Verify existing collision candidate byte length/hash. Object-store adapter later requires independently verified conditional writes, durability and read-after-write semantics.
4. Transactionally insert immutable export metadata and eligible discovery pointer with fencing check. Do not emit dataset.current_changed for export-only changes. Optional separate export event requires a future contract decision.
5. A crash before commit leaves unreferenced artifacts, not broken public pointers. MVP retains finalized blobs and orphans; no automatic deletion, staging/reader holds or deleting state. Stop ingestion at approved capacity limit. Future garbage collection and cache retention tracking require separately approved design and tests before deletion; never delete an artifact covered by advertised cache lifetime.

## CDN boundaries

Vary: X-API-Key is advisory only, not an authorization mechanism. Edge configuration MUST bypass shared lookup AND storage whenever the header is present, including invalid or empty keys; forward to origin. Test against actual configured CDN (not merely mock Vary semantics), with warm anonymous cache followed by invalid, empty and valid credentials. Public responses omit quota/request IDs, cookies and private metadata; edge abuse controls cover cache hits. Explicit cache key includes representation version/revision and format. Never merge latest and pinned URLs. One-year caching only for approved retention and public redistribution; browser caches cannot be reliably revoked. No CDN vendor or cost authorized.

## Required tests

Crash after staging, after finalize and before/after metadata commit; concurrent duplicate jobs and stale fencing; hash collision/corruption handling; serializer revision with unchanged dataset pointer and no dataset event; logical manifest and prior revision bytes unchanged; 200/206 reconstruction, redirect with Range/If-Range, alias switching revisions, If-Range mismatch, safe attachment filename; cache key separation across export revisions; real edge bypass with warm cache; capacity limit and orphan recovery; backup and restore; GC race tests deferred until GC is approved. None run yet.

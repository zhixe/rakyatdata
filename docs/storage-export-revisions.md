# Storage and export revision blueprint

Status: proposed follow-up to owner review of 013dbfc. This intentionally proposes a later contract revision; existing OpenAPI, manifest schemas and download behavior are unchanged by this document. Separate logical dataset publication from physical representation generation.

## Identity and invariants

Dataset version identifies normalized logical data plus schema/provenance and transform revision. Export revision identifies immutable bytes of one format for one dataset version. A serializer-only change produces a new export revision, never a new dataset version or dataset.current_changed event. Changing normalization semantics remains a dataset-version decision. A revision is opaque and immutable; never overwrite an existing tuple. SHA-256 is over exact served bytes, not the logical rows; strong ETag identifies the same bytes. Blob deduplication by hash is permitted only if representation and access policies remain correct.

Proposed keys:
- dataset_version: (dataset_id, version_id).
- artifact_blob: sha256, size_bytes, private storage_key.
- export_revision: (dataset_id, version_id, format, export_revision), blob hash FK, serializer revision/config fingerprint, media type, created_at, publication state.
- current_export: (dataset_id, version_id, format), composite FK to export_revision.
- immutable export manifest revision: version ID plus immutable manifest revision, lists exact export tuples and public hash/size/media type, no storage key. A mutable discovery pointer can expose current manifest revision without changing historical manifest bytes.

The current public manifest URL is already specified as immutable by version alone. Do NOT silently change those bytes by adding or switching exports. Proposed contract amendment: retain the original manifest as immutable, add a revision-qualified export-manifest identity and mutable export discovery endpoint; optionally extend future manifest schema with explicitly pinned export references at initial publication only. Exact endpoint names, schema changes, client compatibility and rollout need separate approval. Existing version-only download URL cannot become a mutable alias while advertised immutable; preserve its initial representation. Proposed explicit export_revision query parameter selects a distinct immutable representation, with discovery for newer revisions. A range request must pin both identities when using revision-aware URLs; legacy version-only range remains pinned to initial export. New revisions never alter old cached representations. Do not implement before the contract change is approved.

## Durable write protocol

1. Claim a fenced job for a dataset/version/format/serializer configuration; reuse verified completed work on retry.
2. Stream deterministic output from pinned normalized data to a temporary artifact on the same volume. Bound memory, disk and execution; record exact hash/size while writing. Deterministic ordering, nulls, decimal formatting, line endings, UTF-8, Parquet writer settings and metadata must be specified and tested.
3. Flush and sync the file, atomically install by content hash without clobbering existing blobs, sync parent directory where supported. Verify existing collision candidate byte length/hash. Object-store adapter later requires independently verified conditional writes, durability and read-after-write semantics.
4. Transactionally insert immutable export metadata and eligible discovery pointer with fencing check. Do not emit dataset.current_changed for export-only changes. Optional separate export event requires a future contract decision.
5. A crash before commit leaves unreferenced artifacts, not broken public pointers. Garbage collection marks reachable versions, manifests, exports and retained cache leases, then uses grace period and rechecks references before deletion. Never delete an artifact still covered by advertised cache lifetime. Recovery reconciles temporary files and incomplete jobs; no automatic destructive cleanup without policy and tests.

## CDN boundaries

Vary: X-API-Key is advisory only, not an authorization mechanism. Edge configuration MUST bypass shared lookup AND storage whenever the header is present, including invalid or empty keys; forward to origin. Test against actual configured CDN (not merely mock Vary semantics), with warm anonymous cache followed by invalid, empty and valid credentials. Public responses omit quota/request IDs, cookies and private metadata; edge abuse controls cover cache hits. Explicit cache key includes representation version/revision and format. Never merge latest and pinned URLs. One-year caching only for approved retention and public redistribution; browser caches cannot be reliably revoked. No CDN vendor or cost authorized.

## Required tests

Crash after staging, after finalize and before/after metadata commit; concurrent duplicate jobs and stale fencing; hash collision/corruption handling; serializer revision with unchanged dataset pointer and no dataset event; prior manifest and legacy export bytes unchanged; 200/206 reconstruction and If-Range mismatch; cache key separation across export revisions; real edge bypass with warm cache; retention and garbage-collection races; backup and restore. None run yet.

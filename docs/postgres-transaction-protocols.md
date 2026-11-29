# PostgreSQL transaction protocols

Proposed implementation contract; pseudocode only. Companion to database-design.md, storage-export-revisions.md and ADR 0004. No database provisioned. All operations use bound SQL parameters and bounded transactions. Establish a consistent lock order: dataset row → job row → artifact rows sorted by hash → current pointer rows → global event counter (last). Claims and heartbeats lock only the relevant job row; GC follows artifact protocol and never acquires dataset/job locks while holding artifact locks. Revalidate all preconditions after acquisition; handle deadlock and serialization errors by retrying the entire transaction with bounded jitter and stable operation ID. Never retry unclassified errors blindly.

## Claim, renew and fence

A short claim transaction selects an eligible queued/retry_wait job or expired leased job in due order with FOR UPDATE SKIP LOCKED LIMIT 1; use database clock, not worker wall time. For expired jobs, close the previous attempt as lease_lost; increment fence and attempt atomically, set owner and lease_until, insert run, commit. Export jobs follow equivalent protocol. Limit attempts and claim concurrency, enforce shared upstream quota separately. SKIP LOCKED is for work queues only, never general read consistency. A job's fence never resets or reuses a token. Renew only if owner, fence, state and unexpired lease still match; failure cancels work and prevents publication. Slow computation, external requests and storage writes run outside DB transactions. A stale worker may leave an orphan file, never commit a pointer. Retry scheduling uses next_attempt_at, upstream Retry-After, capped exponential backoff and jitter. Recover abandoned attempts with bounded reconciliation.

## Snapshot staging and publication

Capture dataset current generation and pinned input versions in a consistent read. Fetch and validate raw data, stage normalized partitions, derive canonical manifest/fingerprint, validate domain constraints, durably finalize artifacts and verify hashes. Stage immutable references with an artifact registration/hold before publication; see GC section. Do not enable unapproved sources. Fail/quarantine reports finalize under fence without updating pointer or inserting event.

Publication transaction:
1. Lock dataset row, then job; validate enabled/approved state, source revision, fence and lease using database clock. Check operation_receipt for prior committed result with same request fingerprint; a reused operation ID with different input is conflict. For ambiguous commit retries, look up receipt first with appropriate identity verification, even if lease has since expired.
2. Compare captured current generation to locked current_version (absent means 0). Reject stale plan and rebase against new manifest; never overwrite rollback/newer pointer. Lock registered artifact rows in sorted hash order; require ready, not deleting, verified blobs with active staging holds and exact hashes. No I/O under locks.
3. Insert/reuse immutable dataset_version by canonical identity, schema, artifact and lineage refs. Pin lookup/source inputs; enforce no cross-dataset pointer and no lineage cycle. Finalize run/quality and job consistently. Duplicate content observation may record retrieval evidence without new version/event; do not mutate existing immutable provenance. Canonical quality report cardinality and dedup-run linkage to be finalized before DDL.
4. If current pointer changes, increment generation, lock singleton event_counter last, increment counter transactionally and insert outbox row with opaque unique event_id and approved payload. No event for unchanged pointer; no counter consumption for no-op. Insert receipt with result IDs. Commit; return only after confirmed commit or receipt reconciliation. Any failure rolls back all metadata/pointer/event changes.
5. Release staging holds after committed references are durable. Crash after artifact finalization before commit leaves registered orphan; crash after commit before acknowledgement is handled by receipt, not another event.

Rollback: authenticated internal operator operation (no new public mutation API), audited actor/reason and expected generation. Lock dataset, verify target published and retained with usable artifacts, update pointer/generation and append rollback event in one transaction; no-op target emits nothing. Serialize with ingest publication. Do not rewrite historical version or exports.

## Export publication

Capture pinned logical dataset version plus desired format and serializer/config revision. Claim export job with fence. Materialize deterministic output, register/hold verified artifact. In transaction lock dataset/job/artifact, validate version still retained and expected current-export generation (add generation to current_export during DDL); insert/reuse immutable export revision, atomically update discovery pointer and receipt. A superseded plan must not overwrite newer export choice; replan or retain historical artifact without making it current. Different bytes require different export revision identity. No dataset.current_changed event or dataset generation increment. Resolver returns 307 to revision URL; discovery lists current revisions; range served only against exact stored artifact. Dataset version remains independent of exports.

## Ordered outbox and resume

Singleton counter row lock held through commit gives committed publication ordering, including rollback. Do not use PostgreSQL sequence allocation order as commit order. Readers query committed rows by sequence > last_seen ORDER BY sequence LIMIT bounded batch; use a fresh short transaction each iteration. All API instances can tail the same durable log; do not globally mark events consumed. Polling is correctness path; optional notification wakeups never replace replay. Resolve opaque after event ID to retained sequence; expiration/unknown returns 4409 after handshake per frozen contract. Retain seven days only after retention approval; prune contiguous oldest sequence prefix and track retention watermark atomically. Validate cursor against watermark on every batch, including slow readers; if pruned during replay close 4409 rather than skip. Protect against stale cache and unbounded buffer; use documented 4408/4429/4503. At-least-once within retained history, not exactly-once. Clients deduplicate event_id and store cursor after applying changes.

For initial connection without after, capture committed tail before accepting stream as ready, then deliver later events by same query. Clients fetch snapshot after establishment and buffer events; client synchronization semantics require test of snapshot/tail boundary, including rollback and events arriving during snapshot fetch. Do not claim a durable initial cursor or atomic catalogue watermark not present in frozen contract. If implementation cannot satisfy consistent initial synchronization, escalate contract review rather than silently invent a message.

## Artifact lifecycle, retention and GC

Registration and staging holds prevent GC racing with publication. Proposed typed hold/retention tables reference blob hash or representation identity, with owner, expiry and fencing. Artifact rows track staging/ready/deleting (no new refs when deleting). Register/claim hash before durable install; finalize and verify under owner hold, then mark ready via short transaction. Existing ready blob must be verified before reuse. Do not hold DB lock across filesystem I/O; use state/token transitions. GC phase 1 locks candidate blob, checks no live version/export/lineage references, staging/reader holds, retention floor or backup requirement, marks deleting with unique token and commits. New writers cannot attach to deleting blob. Phase 2 performs idempotent physical deletion under token, records result and reconciles interrupted attempts; no reuse until deletion finalized and new registration. Metadata deletion is restrictive, explicit and audited. Reader leases or approved minimum retention protect active streams after pinning, including long downloads; expiry/renewal bounded. CDN eligibility requires retention from last possible cacheable response; account for CDN revalidation/age and client caching, do not rely solely on observed origin hits. Prefer conservative indefinite retention until a tested upper-bound policy exists; no automated destructive GC approved. Backups pin required artifacts until coordinated snapshot retention expires.

## Verification matrix (not run)

| Test | Required result |
|---|---|
| Two workers claim same job | one lease/fence per attempt |
| Expired worker renew/publish | rejected; reclaimed attempt unaffected |
| Commit response lost | receipt resolves same IDs; no duplicate event |
| Concurrent partition updates | stale generation rejected; rebase preserves both |
| Rollback races ingest | old generation cannot restore discarded pointer |
| Failure/quarantine | quality version null; current unchanged; no event |
| Cross-dataset references | FK rejects invalid linkage |
| Export serializer-only change | new revision, same data pointer, no data event |
| Two export jobs supersede | old plan cannot override newer pointer |
| Outbox transaction abort | no visible event or counter gap from rollback |
| Replay across concurrent commits/prune | ordered batches or explicit resync, never silent skip |
| GC vs stage/publish/read | no referenced or leased bytes deleted |
| Crash after mark deleting | recovery idempotently reconciles token |
| Backup restore | pointers, manifests, outbox and hashes verified |
| API vs worker privileges | denied unauthorized mutations and private reads |
| PostgreSQL TLS | actual verify-full handshake; bad CA/hostname rejected |

Run against real isolated PostgreSQL and filesystem fixtures in DEV; STG validates migration/restore and concurrency under measured load. No test results claimed. Relevant PostgreSQL docs: https://www.postgresql.org/docs/18/sql-select.html ; https://www.postgresql.org/docs/18/explicit-locking.html ; https://www.postgresql.org/docs/18/transaction-iso.html .

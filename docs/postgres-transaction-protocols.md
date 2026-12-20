# PostgreSQL transaction protocols

Proposed implementation contract; pseudocode only. Companion to database-design.md, storage-export-revisions.md and ADR 0004. No database provisioned. All operations use bound SQL parameters and bounded transactions. Establish a consistent lock order: dataset row → job row → artifact rows sorted by hash → current pointer rows → global event counter (last). Claims and heartbeats lock only the relevant job row; no blob deletion is authorized in MVP. Revalidate all preconditions after acquisition; handle deadlock and serialization errors by retrying the entire transaction with bounded jitter and stable run identity. Never retry unclassified errors blindly.

## Claim, renew and fence

A short claim transaction selects an eligible queued/retry_wait job or expired leased job in due order with FOR UPDATE SKIP LOCKED LIMIT 1; use database clock, not worker wall time. For expired jobs, close the previous attempt as lease_lost; increment fence and attempt atomically, set owner and lease_until, insert run, commit. Export jobs follow equivalent protocol. Limit attempts and claim concurrency, enforce shared upstream quota separately. SKIP LOCKED is for work queues only, never general read consistency. A job's fence never resets or reuses a token. Renew only if owner, fence, state and unexpired lease still match; failure cancels work and prevents publication. Slow computation, external requests and storage writes run outside DB transactions. A stale worker may leave an orphan file, never commit a pointer. Retry scheduling uses next_attempt_at, upstream Retry-After, capped exponential backoff and jitter. Recover abandoned attempts with bounded reconciliation.

## Snapshot staging and publication

Capture dataset current generation and pinned input versions in a consistent read. Fetch and validate raw data, stage normalized partitions, derive canonical manifest/fingerprint, validate domain constraints, durably finalize artifacts and verify hashes. Verify immutable files before registering their hashes; no automated deletion in MVP. Do not enable unapproved sources. Fail/quarantine reports finalize under fence without updating pointer or inserting event.

Publication transaction:
1. Lock dataset row, then job; validate enabled/approved state, source revision, fence and lease using database clock. For an ambiguous commit retry, first look up the original durable run result using dataset/job/attempt/fence identity; a completed run returns its stored version/generation/event ID even if the lease expired. Never infer that its result is still current. If not committed, revalidate lease and generation.
2. Compare captured current generation to locked current_version (absent means 0). Reject stale plan and rebase against new manifest; never overwrite rollback/newer pointer. Insert/reuse verified blob metadata in sorted hash order; require exact hashes and lengths. No deleting state or staging holds in MVP. No I/O under locks.
3. Insert/reuse immutable dataset_version by canonical identity, schema and artifact refs. Pin only semantic inputs in canonical identity manifest; retain source provenance separately. PriceCatcher lookup versions used for quality checks are pinned in the run/report evidence, not in the fact version. Verify pinned references and prohibit cyclic semantic dependencies during planning. Finalize run/quality and job consistently. Repeated current fingerprint records observation and passed report referencing the existing version; no pointer event, even if upstream raw bytes changed. Never replace the first-publication provenance manifest. Correction to an older fingerprint reuses that version but increments current generation and emits publication. Preserve first immutable provenance; latest observations drive freshness. Multiple passed quality reports can refer to the same version.
4. If current pointer changes, increment generation, lock singleton event_counter last, increment counter transactionally and insert outbox row with opaque unique event_id and approved payload. No event for unchanged pointer; no counter consumption for no-op. Persist result version/generation/event ID in the original run and mark job succeeded in the same transaction. Commit; return only after confirmed commit or run-result reconciliation. Any failure rolls back all metadata/pointer/event changes.
5. Crash after artifact finalization before commit leaves an orphan file retained for manual inspection; crash after commit before acknowledgement is handled by durable run result, not another event.

Rollback: authenticated internal operator operation (no new public mutation API), audited actor/reason and expected generation; record actor/reason internally on the outbox row, never expose in event payload. Ambiguous rollback result requires operator reconciliation of generation/event; do not replay with a newly read generation. Lock dataset, verify target published and retained with usable artifacts, update pointer/generation and append rollback event in one transaction; no-op target emits nothing. Serialize with ingest publication. Do not rewrite historical version or exports.

## Export publication

Capture pinned logical dataset version plus desired format and serializer/config revision. Claim export job with fence. Materialize deterministic output, verify durable artifact. In transaction lock dataset/job/artifact, validate version still retained and expected current-export generation; insert/reuse immutable export revision, atomically update discovery pointer and terminal export job result revision/generation. On ambiguous commit inspect the job result before retrying. A superseded plan must not overwrite newer export choice; replan or retain historical artifact without making it current. Different bytes require different export revision identity. No dataset.current_changed event or dataset generation increment. Resolver returns 307 to revision URL; discovery lists current revisions; range served only against exact stored artifact. Dataset version remains independent of exports.

## Ordered outbox and resume

Singleton counter row lock held through commit gives committed publication ordering, including rollback. Do not use PostgreSQL sequence allocation order as commit order. Readers query committed rows by sequence > last_seen ORDER BY sequence LIMIT bounded batch; use a fresh short transaction each iteration. All API instances can tail the same durable log; do not globally mark events consumed. Polling is correctness path while subscribers exist; share one tail per API process, stop on last disconnect. No idle polling or persistent LISTEN assumption; active subscribers may prevent scale-to-zero. Use finite scheduled worker invocations, coalescing warning checks at the proposed 15-minute managed-pilot interval; measure managed compute usage before approval. Optional wakeups never replace replay. Resolve opaque after event ID to retained sequence; expiration/unknown returns 4409 after handshake per frozen contract. Retain seven days only after retention approval; prune contiguous oldest sequence prefix and track retention watermark atomically. Validate cursor against watermark on every batch, including slow readers; if pruned during replay close 4409 rather than skip. Protect against stale cache and unbounded buffer; use documented 4408/4429/4503. At-least-once within retained history, not exactly-once. Clients deduplicate event_id and store cursor after applying changes.

For initial connection without after, capture committed tail before accepting stream as ready, then deliver later events by same query. Clients fetch snapshot after establishment and buffer events; client synchronization semantics require test of snapshot/tail boundary, including rollback and events arriving during snapshot fetch. Do not claim a durable initial cursor or atomic catalogue watermark not present in frozen contract. If implementation cannot satisfy consistent initial synchronization, escalate contract review rather than silently invent a message.

## Artifact lifecycle and MVP retention

MVP stores verified immutable blobs and retains all finalized bytes indefinitely (including orphans) within an explicit capacity limit. No automated GC, deleting state, reader/staging holds or retention/backup tables. No operator deletion of referenced bytes. Stop ingestion with a clear capacity error before storage exhaustion; manual inspection of orphan files does not imply deletion approval. Private revalidating delivery only until long-lived caching eligibility/retention policy is approved. Later GC, CDN and backup tooling must introduce tested deletion interlocks, typed holds and retention tracking before any automated deletion. Coordinated metadata and artifact backup/restore procedure still required before production, even without backup-hold tables. Do not advertise one-year caching until retention guarantee and privacy/licensing gates are met.

## Verification matrix (not run)

| Test | Required result |
|---|---|
| Two workers claim same job | one lease/fence per attempt |
| Expired worker renew/publish | rejected; reclaimed attempt unaffected |
| Commit response lost | original committed run/job result resolves same IDs; no duplicate event |
| Concurrent partition updates | stale generation rejected; rebase preserves both |
| Rollback races ingest | old generation cannot restore discarded pointer |
| Failure/quarantine | quality version null; current unchanged; no event |
| Cross-dataset references | FK rejects invalid linkage |
| Export serializer-only change | new revision, same data pointer, no data event |
| Two export jobs supersede | old plan cannot override newer pointer |
| Outbox transaction abort | no visible event or counter gap from rollback |
| Replay across concurrent commits/prune | ordered batches or explicit resync, never silent skip |
| Repeated current A; correction B → A | same version reused; only pointer change emits event |
| Retrieval time or source re-encoding only | fingerprint unchanged; new raw provenance observation recorded |
| Independent lookup changes | lookup event only; no fact generation or partition rewrite |
| 304 and unchanged responses | append-only attempt observations; no false publication event |
| Capacity exhaustion | stop before writes exceed budget; no automatic deletion |
| Interrupted artifact publication | orphan retained; no broken pointer |
| Idle managed pilot | no idle SQL polling; measure suspend/compute hours |
| SQLx through Neon transaction pooler | test cache disabled and enabled under backend reassignment; use direct connection if needed |
| Backup restore | pointers, manifests, outbox and hashes verified |
| API vs worker privileges | denied unauthorized mutations and private reads |
| PostgreSQL TLS | actual verify-full handshake; bad CA/hostname rejected |

Run against real isolated PostgreSQL and filesystem fixtures in DEV; STG validates migration/restore and concurrency under measured load. No test results claimed. Relevant PostgreSQL docs: https://www.postgresql.org/docs/18/sql-select.html ; https://www.postgresql.org/docs/18/explicit-locking.html ; https://www.postgresql.org/docs/18/transaction-iso.html .

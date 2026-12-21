# Changelog

## Unreleased

## 0.1.0 - 2026-12-21

- Set the workspace version for the first stable release (issue #126).
  The public profile provides 100 versioned snapshots and a live relay for
  Malaysia's official catalogue. The relay follows the publisher's query,
  record-availability, and rate-limit rules.
- The staging preview uses the restricted synthetic reader. See the API guide
  for live requests and pinned snapshot reads, and the infrastructure guide
  for deployment and rollback.

- 2026-12-21: Forward public Data Catalogue queries to Malaysia's official
  API and return the publisher's JSON payload and rate-limit status.
  Advance the workspace version to `0.1.0-dev.32` (issue #134).

- 2026-12-21: Add 96 complete DOSM snapshots through a bounded bulk import,
  bringing the public release catalogue to 100 datasets and 391,039 records.
  Serve the bundled catalogue and versioned records through the public API.
  Advance the workspace version to `0.1.0-dev.31` (issue #133).

- 2026-12-21: Add DOSM quarterly nominal GDP and annual national population
  snapshots, with cursor pagination across the expanded public catalogue.
  Advance the workspace version to `0.1.0-dev.30` (issue #132).

- 2026-12-21: Add DOSM's monthly national CPI to the public snapshot profile,
  preserve missing index values, and paginate the public catalogue.
  Advance the workspace version to `0.1.0-dev.29` (issue #131).

- 2026-12-21: Add an opt-in public API profile for the published national blood
  donations snapshot, with catalogue attribution and paginated records.
  Document public requests and the upstream dataset directory.
  Advance the workspace version to `0.1.0-dev.28` (issue #130).

- 2026-12-21: Shorten the README and remove dataset case studies and launch
  commentary. Advance the workspace version to `0.1.0-dev.27` (issue #128).

- 2026-12-20: Add a tested README quickstart, endpoint reference, and guide to
  finding original dataset sources. Document the protected staging preview.
  Advance the workspace version to `0.1.0-dev.26` (issue #123).

- 2026-12-18: Add a synthetic-only Vercel staging function backed by a
  restricted Neon reader with verified TLS and a bundled Parquet artifact.
  Advance the workspace version to `0.1.0-dev.25` (issue #120).

- 2026-12-18: Serve bounded, versioned blood donations pages through the Unix
  persisted loopback API. Advance the workspace version to `0.1.0-dev.24`
  (issue #118).

- 2026-12-18: Exercise prepared blood donations snapshot publication, replay,
  and verified readback in disposable PostgreSQL. Advance the workspace
  version to `0.1.0-dev.23` (issue #116).

- 2026-12-18: Prepare deterministic national blood donations Parquet and its
  version receipt offline. Advance the workspace version to `0.1.0-dev.22`
  (issue #114).

- 2026-12-18: Validate a local national blood donations Parquet file before
  ingestion. Advance the workspace version to `0.1.0-dev.21` (issue #112).

- 2026-12-18: List the readable in-memory synthetic snapshot in the versions
  API, with the same manifest as its pinned endpoint. Advance the workspace
  version to `0.1.0-dev.20` (issue #109).

- 2026-12-18: Show the supported local API profiles in startup usage, test
  rejected startup options, and clarify where each profile is verified.
  Advance the workspace version to `0.1.0-dev.19` (issue #108).

- 2026-12-11: Add a local profile for querying a persisted synthetic
  snapshot. Advance the workspace version to `0.1.0-dev.18` (issue #106).

- 2026-12-11: Exercise snapshot reader behavior at empty and bounded
  artifact sets. Advance the workspace version to `0.1.0-dev.17` (issue #104).

- 2026-12-11: Add a restricted reader for committed snapshot artifact
  receipts. Advance the workspace version to `0.1.0-dev.16` (issue #102).

- 2026-12-10: Verify that the PostgreSQL publisher can commit and reopen a
  real stored synthetic Parquet artifact. Advance the workspace version to
  `0.1.0-dev.15` (issue #100).

- 2026-12-10: Expose the synthetic snapshot manifest and schema and link
  the CSV revision to its pinned manifest. Advance the workspace version to
  `0.1.0-dev.14` (issue #98).

- 2026-12-10: Expose deterministic CSV discovery and immutable downloads for
  the local synthetic snapshot. Advance the workspace version to
  `0.1.0-dev.13` (issue #96).

- 2026-12-10: Add a local DEV opt-in for reading one immutable synthetic
  record. Advance the workspace version to `0.1.0-dev.12` (issue #94).

- 2026-12-10: Enforce disabled-dataset policy on export discovery and the
  download alias. Advance the workspace version to `0.1.0-dev.11` (issue #92).

- 2026-12-08: Exercise the compiled API over loopback in both Rust DEV CI
  jobs. Advance the workspace version to `0.1.0-dev.10` (issue #90).

- 2026-12-07: Apply the disabled-dataset error to synthetic record reads.
  Advance the workspace version to `0.1.0-dev.9` (issue #88).

- 2026-12-07: Apply the disabled-dataset error to synthetic schema and
  quality requests. Advance the workspace version to `0.1.0-dev.8`
  (issue #86).

- 2026-12-07: Return `403 DATASET_DISABLED` for version requests against
  disabled synthetic datasets. Advance the workspace version to
  `0.1.0-dev.7` (issue #84).

- 2026-12-07: Add an unauthenticated `GET /health` liveness probe for
  the local DEV API. Advance the workspace version to `0.1.0-dev.6`
  (issue #82).

- 2026-12-07: Report unknown freshness and null timestamps for the
  never-retrieved synthetic DEV dataset. Advance the workspace version to
  `0.1.0-dev.5` (issue #80).

- 2026-12-07: Add loopback agency discovery for the synthetic DEV catalogue.
  The agency ID matches the dataset reference. Advance the workspace version
  to `0.1.0-dev.4` (issue #78).

- 2026-12-07: Add a synthetic DEV catalogue list with agency, enabled-state
  and limit filters. The single-page response has a null next cursor.
  Advance the workspace version to `0.1.0-dev.3` (issue #76).

- 2026-12-07: Add a loopback-only synthetic DEV catalogue API with
  `GET /v1/datasets/{id}`, a runnable Rust entry point, and HTTP response
  tests. Advance the workspace version to `0.1.0-dev.2` (issue #74).

- 2026-12-07: Ignore local environment files with any .env prefix while
  keeping .env.example available to contributors (issue #72).

- 2026-12-07: Prepare the environment branch rename to `dev`, `stg` and
  `prod` (issue #70). Run DEV workflows on both names during the transition
  and document promotion and review rules in `CONTRIBUTING.md`.

- Added isolated D2 custom resolver tests for exact loopback allowlisting,
  unknown and empty results, mixed answers and a changed answer across fresh
  clients. Product resolver integration remains unapproved (issue #68).

- Added a synthetic D2 shared whole-chain deadline regression across two
  controlled HTTPS redirects and a drip-fed body, with a positive control
  and partial-body deadline evidence. No product changes (issue #66).

- Added exact locked certificate-data archive license evidence and documented
  owner notice/distribution review gates for D2 and the existing product crate.
  No dependency changes or release authorization (issue #64).

- Pinned the SBOM generator archive and corrected its isolated tool lock from
  yanked xml-rs 0.8.19 to 0.8.29, retaining both locks and install evidence.
  No fixture or product dependency changes.

- Added isolated supplemental screening of the three filtered Serde packages
  with exact lockfile identity checks and combined audit evidence.

- Added exact screened-package inventory and reconciliation against the D2
  fixture lock graph, retaining filtered identities without approving adoption.

- Added isolated D2 dependency advisory, license, source and SBOM screening
  with pinned tooling and retained CI evidence; product adoption stays gated.

- Retained the exact CI-tested D2 fixture lockfile and switched fixture CI
  to locked resolution on both supported Rust toolchains. Product dependencies
  remain unchanged; advisory, license and product adoption gates remain open.

- Added an isolated D2 dependency compatibility fixture and path-filtered CI
  experiment; product dependencies are unchanged and adoption remains gated.

- Added a synthetic DEV outbox snapshot-isolation regression using a bounded
  PostgreSQL relation-lock barrier to interleave a commit between reader
  queries. No runtime or schema changes. PR #56 passed both Rust lanes and
  PostgreSQL 18 CI; the owner reported a killed READ COMMITTED mutant on
  PostgreSQL 16. The follow-up captures the committed tail directly.

- Added the synthetic DEV E4 ordered event outbox reader, bounded core port,
  column-restricted reader role, shared-nothing per-call snapshot reads with a
  retention watermark check, offline query metadata and a PostgreSQL 18
  integration scenario.

- Added the synthetic DEV E3 job lease: core claim/renew/retry port with pure
  validation, checked PostgreSQL adapter (SKIP LOCKED claim with expired-lease
  reclaim and fence increment, fenced renewal, idempotent retry release),
  guarded least-privilege job-lease capability role, shared SQLSTATE
  classification, PostgreSQL 18 integration scenario and offline query metadata.

- Added the synthetic DEV E2 publication transaction: borrowed core request and
  outcome types with pure validation, checked PostgreSQL publish/reject
  transactions, guarded least-privilege publication-writer capability role,
  and a disposable enabled-dataset fixture. SQLx metadata and PostgreSQL 18
  integration evidence remain required before runtime acceptance.

- Added an append-only synthetic DEV publication metadata migration with
  dataset-scoped constraints, immutable-record triggers, rollback-only SQL
  fixtures, and isolated database-script wiring. No publication transaction,
  Rust/SQLx publication code, export tables, role grants, or source activation
  exists. The `event_outbox` delete-blocking trigger must be revisited by the
  migration that introduces outbox pruning; `event_counter.pruned_through`
  exists for that work. These triggers are defense in depth, while runtime role
  grants in a later slice are the authorization boundary. Cross-row coherence
  (`ingestion_run.result_generation` matching its event generation and
  `source_observation.source_id` matching its job source) is deliberately left
  to the E2 publication transaction.

- Added a pure, synthetic-only transport URL/redirect and resolved-address
  policy. It performs no network I/O, DNS, TLS, retry, rate limiting or
  streaming; a future client integration remains required.

- Added deterministic, resumable local-artifact reconciliation by ascending
  hash shard. Each bounded call returns a typed continuation cursor and never
  represents an incomplete pass as complete; per-call results can be summed
  across a pass. Both whole-shard bounds resume before a later non-fitting
  shard and reject a non-fitting first shard. Earlier shards are not
  revalidated if the store changes between calls, so a multi-call pass is not
  an atomic inventory snapshot.

- Added bounded snapshot-based local artifact reconciliation. Inventory metadata is captured under the writer lock, then immutable blob verification occurs after releasing it; concurrent additions are excluded from the report, and vanished or replaced snapshot entries remain distinct from corruption. No cleanup, publication, or live source activation.

- Draft Phase 0 research, data registry, architecture and delivery gates. No runtime or release yet.

- Reviewer approved contract checkpoint 013dbfc in [PR discussion](https://github.com/zhixe/rakyatdata/pull/4#issuecomment-7251098393); reported OpenAPI external refs, SDL, five JSON Schemas, registry instance and AsyncAPI CLI passing. These are reviewer-reported, not independently reproduced.
- [Workspace review at 210b9c4](https://github.com/zhixe/rakyatdata/pull/5#issuecomment-7251163578) requested simplified export identity, offline SQLx, conformance ADR and optional combined core crate. Draft amendments; no production implementation.

- [Review at de0bb5b](https://github.com/zhixe/rakyatdata/pull/6#issuecomment-7251227962) reports OpenAPI with refs, SDL, five JSON Schemas, registry instance and AsyncAPI CLI passing (reviewer-reported); conditional approval pending relaxed Range/If-Range alias handling. Draft follow-up accepts those headers on redirects, adds attachment filenames and documents safe resume across revision changes.

- Owner review of dded2ac (https://github.com/zhixe/rakyatdata/pull/11#issuecomment-7251882956) approves metadata simplification subject to excluding raw source hashes from logical identity. Proposed ingestion blueprint and canonical fingerprint vectors address that correction; no source or runtime validation implied.

- Review at c0225d8 reproduced the partition vectors. ADR 0006 proposes independent PriceCatcher fact/lookup identity, pinned enriched reads, coalesced 15-minute managed warning checks and preserved append-only observations. Local Python reference vectors extended; runtime verification pending.

- Synthetic-only DEV authorized at f4a5750 (review comment 7253207936); integrated baseline at 9e3e48e. Initial dependency-free Rust core workspace, pinned toolchains and fail-closed TLS graph policy with synthetic Python tests. No runtime features or live connectors; Cargo/CI acceptance pending.

- Added bounded restricted v1 canonical row/partition/snapshot fingerprint implementation and golden-vector tests in DEV. Python independently reproduced all eight documented digest cases; Rust and dependency lockfile acceptance pending CI. No production integrations or contract changes.

- Added validated borrowed dataset/version identifiers, checked signed item/premise codes, exact integer-cent prices and artifact-specific binary64 recovery policy. Fingerprint snapshot/pin identifiers now require validated types without changing canonical bytes. Synthetic-only DEV; Python numerical oracle passed; Rust CI and review pending.

- Added initial disabled catalogue PostgreSQL migration, synthetic constraint/privilege fixtures and isolated PostgreSQL 16 CI lane. SQLx adapter/offline metadata follow schema acceptance; database execution pending CI.

- Proposed PostgreSQL 16 initial metadata engine via ADR 0007; strengthen composite source primary-key and PUBLIC privilege regression tests against permissive default ACLs in isolated CI. No migration or dependency changes; updated database tests pending CI.

- Revised initial PostgreSQL target from 16 to 18 after review; CI installs signed PGDG packages with verified repository key, enforces major 18 and reruns unchanged catalogue migration and strengthened fixtures. New CI and required-check transition pending; SQLx adapter follows.

- Introduced read-only SQLx catalogue lookup, internal core projection and isolated restricted-reader integration test. Draft CI generates actual lockfile/query metadata; acceptance blocked pending committed generated files, online prepare-check and both locked Rust lanes.

- Added shared catalogue read port and application service with validated IDs, distinct not-found/unavailable errors and no backend diagnostics in results. PostgreSQL adapter now implements the port; five new core tests and extended isolated integration coverage pending CI. SQL query, generated metadata and dependencies unchanged.

- Added reviewed catalogue reader provisioning with column-scoped grants, isolated role validation and regression fixtures; documented correlated redacted backend diagnostics as a telemetry acceptance gate. No managed provisioning performed; CI pending.

- Added isolated inherited-owner membership regression test for catalogue capability provisioning, including exact rejection and no residual read grants after rollback. Existing accepted provisioning SQL unchanged; CI pending.

- Added synthetic DEV validation and deterministic logical fingerprinting of decoded catalogue rows, preserving all fourteen profiled fields, opaque source IDs and exact descriptive text. Reject empty candidates, duplicate IDs, nulls, invalid dates and exceeded budgets. No parser, source activation or publication yet; CI pending.

- Added synthetic DEV Arrow/Parquet catalogue decoder, Date32 normalization and physical roundtrip/rejection fixtures. New dependency lockfile and formatter output require actual CI generation; decoder execution pending. No live source activation or publication.

- Added Unix DEV local immutable artifact storage with streaming SHA-256, bounded writes, atomic no-clobber installation, existing-blob verification and six real filesystem test functions. No new registry dependencies; CI pending. Aggregate capacity, crash recovery and fenced publication remain separate gates.

- Hardened local artifact opens with Unix no-follow flags and opened-handle verification; introduced two-hex-character hash shards with ordered directory synchronization and legacy flat-layout rejection. Reuses locked libc; nine filesystem tests pending CI.

- Added explicit local artifact aggregate payload and inventory limits with serialized advisory writer locking, retained-stage accounting and fail-closed admission. Six new filesystem test functions pending CI; physical disk quotas and crash recovery remain separate gates.

- Report actual artifact inventory above admission limits while retaining strict write enforcement. Add a real subprocess interruption regression and over-budget reporting coverage; execution pending CI. No automatic abandoned-stage deletion.

- Added test-build-only process interruption checkpoints at five artifact finalization boundaries, shared test fixtures, and ignored-helper regression coverage on both Rust toolchains. Actual execution pending CI; no production recovery deletion or power-loss guarantee.

- Added cooperative monotonic storage deadlines across lock contention, inventory scans, streaming and verified installation. Seven new regression tests pending CI. Hard blocking-I/O cancellation and read-only recovery reconciliation remain gated.

- Added read-only local artifact reconciliation with expected-hash membership, verified content, staging accounting and bounded verification. Five new regression tests pending CI. No automatic recovery deletion; transport timeouts and database reconciliation remain gated.

- Added direct-child process supervision with monotonic execution and cleanup deadlines, explicit unreaped-worker outcome and synthetic blocked-writer regression. No production worker or receipt transport; Rust execution and review pending CI.

- Added a private DEV storage-worker executable and fixed-length versioned receipt comparison against expected identity. Three new regression tests pending CI. Process-group termination, bounded receipt collection and supervised launcher remain gated.

- Added a trusted childless worker launcher with parent deadlines, relative worker budget, distinct redacted exit codes and bounded exact receipt validation. Four new regression tests pending CI. No source activation or publication integration.

- Added a dedicated bounded transfer spool with retained partial-file accounting, streamed content identity, supervised worker handoff, and explicit successful-transfer cleanup. Eleven regression tests pending CI. Review hardening: a failed release before unlink returns a retry token; cleanup holds a duplicate descriptor so inode reuse cannot match, and requires a single hard link; the destination root is validated with the store's root rules (no symlink, private) and the worker is spawned with its canonical path, and roots naming one directory (for example a bind mount) are rejected; trailing-separator symlink roots are rejected by store and spool roots. No automatic orphan deletion or live ingestion.

- Added read-only classification of retained transfer-spool entries (sealed, incomplete, malformed, unexpected) using only lstat evidence under the writer lock, with a visit bound and an explicit incomplete-scan flag. Three new regression tests pending CI. No recovery, quarantine or deletion; cleanup authorization is documented as a proposal only.

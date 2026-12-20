# RakyatData — engineering blueprint

Status: proposed, Phase 0, 2026-11-29. No implementation or release approval.

## Scope
Independent Malaysia-first open data infrastructure; not a government service. Discover public datasets, ingest permitted releases, preserve original bytes and provenance, normalize, validate and serve versioned queries. CivicLens is a downstream consumer, not MVP scope. Free self-hosting software; hosted service cost and quotas remain undecided.

## Architecture
```mermaid
flowchart TD
 A[Official sources] --> B[Connector registry and scheduler]
 B --> C[Immutable raw snapshots]
 C --> D[Validation and normalization]
 D --> E[Versioned Parquet]
 E --> F[DataFusion query engine]
 F --> G[Axum API]
 G --> H[Developers and AI agents]
 D --> I[PostgreSQL metadata and lineage]
 I --> G
```
Rust Cargo workspace, modular monolith first. Candidate dependencies: Tokio, Axum, Tower, Reqwest, Serde, SQLx, Arrow, Parquet, DataFusion, async-graphql. Verify stable compatibility and licenses before adoption. Local filesystem storage initially; object storage adapter only when needed. Avoid Kafka and Kubernetes until measured need.

## Data model
Agency, dataset, source endpoint, license evidence, schema version, ingestion run, snapshot, partition, quality result, publication pointer. Stable dataset IDs; unique source+content hash; observation time distinct from retrieval and publication time. Store UTC instants and preserve source timezone. Atomic publication via metadata transaction after durable validated files. Failed runs retain prior published snapshot. Immutable raw files subject to approved retention and license policy.

## Processing
Bounded downloads, conditional requests where supported, checksum, schema validation, typed normalization, quarantine and atomic publication. Deduplicate by documented dataset keys, not arbitrary row equality. Retry transient failures with jitter and respect Retry-After; checkpoint and reconcile orphaned files. Do not infer missing values. Record row counts, schema hash, source URL and transformation version.

## API contract proposal
GET /v1/datasets, /v1/datasets/{id}, /v1/datasets/{id}/records, /schema, /versions, /freshness, /quality and /download under dataset resource; POST /graphql; WebSocket /v1/events later. Cursor pagination pinned to snapshot; typed filters, bounded page size and query cost; structured errors, request IDs, versioned schemas. No unrestricted SQL in MVP. OpenAPI and GraphQL SDL must be generated/validated against implementation. JSON and Parquet first; CSV export when safe. No invented live endpoints.

## Security
Allowlist source hosts and redirect destinations; block private network SSRF, bound decompression and file sizes, validate types, sanitize CSV formula exports, enforce query budgets and rate limits. No secrets in repo. Public datasets only; review privacy and redistribution per dataset. Separate environments and credentials. Dependency audit, SBOM, pinned CI, signed releases and restore tests before production.

## Milestones
1. Source and competitor evidence, licensing, go/pivot/stop decision.
2. DEV connector and registry with synthetic fixtures.
3. Versioned storage and normalization.
4. Query API and documentation.
5. STG sanitized integration, failure, performance and security tests.
6. Approved PROD release and live ingestion.

## Acceptance
At least three authorized data domains; reproducible ingestion; idempotent retries; schema drift detection; snapshot-consistent pagination; source attribution; freshness; recovery; local setup; verified docs examples; independent review. No production promotion without gates.

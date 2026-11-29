# Rust workspace blueprint

Status: proposed; documentation only. Baseline: Portfolio Engineering Standard v1.5.0, 2026-11-24. Reviewed contract checkpoint: 013dbfc03f2ef367818212f8c8ae7bd1d590b9b3. Owner review approves that checkpoint and this planning milestone, not a production build. Preserve catalogue, PriceCatcher, blood donations and weather MVP scope.

## Layout and dependency direction

Proposed tree (create each crate only when its first real use case is implemented):

```text
Cargo.toml
Cargo.lock
apps/
  api/src/main.rs
  worker/src/main.rs
crates/
  domain/src/
  application/src/
  sources/src/
  metadata/src/
  artifacts/src/
  transform/src/
  query/src/
  transport/src/
  telemetry/src/
migrations/
contracts/
tests/
  fixtures/
docs/
```

Workspace uses inherited package metadata, dependencies and lint policy. Each crate has Cargo.toml; Rust modules use snake_case, custom directories lowercase kebab-case. One lockfile for executables. No empty crates or fake handlers. Cargo resolver, edition, MSRV and exact dependency pins require compatibility audit before adoption.

| Crate | Owns | Allowed internal dependencies |
|---|---|---|
| domain | DatasetId, VersionId, ExportRevision, SourceId, provenance, logical schema, query predicates, typed errors, invariants | none |
| application | Use cases, port traits, orchestration, job/fencing and publication policies | domain |
| sources | Allowlisted HTTP and bulk adapters, bounded streams, source-specific schema mappings | domain, application |
| metadata | SQLx repository, migrations, leases, outbox, transactional publication | domain, application |
| artifacts | Durable local filesystem adapter, hashes, manifests, export reads | domain, application |
| transform | Arrow batch validation, normalization, deterministic export materialization | domain, application |
| query | Read-only DataFusion adapter, predicate compilation, partition pruning, stable pagination | domain, application |
| transport | Axum/Tower REST and GraphQL adapters, response projections, error translation, WebSocket later | domain, application |
| telemetry | Tracing/OpenTelemetry initialization and redaction policy | none |
| api | Composition root, configuration, server lifecycle | domain, application, metadata, artifacts, query, transport, telemetry |
| worker | Composition root, scheduling and ingestion lifecycle | domain, application, sources, metadata, artifacts, transform, telemetry |

The domain and application modules may initially live in one core crate; split only when independent boundaries or measured maintenance needs justify it. The tree shows target boundaries, not required initial crates.

Dependencies are directed toward domain/application; no application dependency on concrete adapters, no transport-to-source calls, no cross-adapter cycles. Application ports expose domain values, not SQLx rows or DataFusion plans. Bounded record-batch data plane may use Arrow interfaces at a dedicated application boundary rather than row-wise domain allocation; isolate that dependency and benchmark before finalizing. Keep Tokio runtime construction in executable composition roots; do not start hidden runtimes in libraries. Share one query service for REST and GraphQL. No new CLI, broker or web frontend until justified.

## Candidate technology inventory (not pinned)

Rust stable; Axum, Tokio, Tower/Tower HTTP; Reqwest with rustls; Serde; SQLx PostgreSQL; Arrow/Parquet and DataFusion; async-graphql; tracing/OpenTelemetry; SHA-256 library; bounded archive and protobuf parsing only where source needs it. Choose compatible Arrow/DataFusion dependency graph, avoid duplicate incompatible Arrow types. OpenAPI and GraphQL remain reviewed contracts; choose a generation or conformance approach via ADR before introducing generators. Never generate internal storage models into public SDKs. No arbitrary SQL from callers.

## Modules and interfaces

Domain: dataset, version, artifact, schema, provenance, query, quality, event, error. Constructors validate opaque IDs, dates, decimals and hashes. Avoid secrets in Debug. Keep state transitions explicit. Application: catalogue, ingest, publish, read_snapshot, export, events, ports. Ports: SourceConnector (fetch plan and bounded source stream), MetadataStore (resolve, claim, publish atomically), ArtifactStore (stage, finalize, open range), TransformEngine (validate and normalize), QueryEngine (execute validated plan against pinned snapshot), ExportEngine (materialize exact deterministic bytes), Clock. Signatures are design responsibilities, not compilable code. Async traits and cancellation semantics selected after MSRV review; avoid unnecessary dynamic allocation. Transactional publication is a single metadata operation, not a chain of externally coordinated writes.

API: route, authenticate, rate limit, validate, call application, project public response, map typed errors. Worker: schedule, claim fenced lease, fetch, validate, materialize, verify, publish, report. Shutdown stops new claims, bounds in-flight work and lets leases expire safely. API never fetches upstream on client request.

## Resource and security boundaries

Bound request body, predicate counts, IN cardinality, GraphQL depth/cost, query execution time, scan bytes, output rows, concurrency, worker memory and spill space. Tune from measured DEV workload; fail closed on unsupported fields or types. Source adapters enforce allowlisted hosts, redirects, TLS, archive limits and SSRF defenses. Use least-privilege database roles: API reads published metadata and narrowly scoped query credentials; worker can stage and publish. No credentials in URLs, logs or manifests. Secret scans and pinned actions required. Telemetry uses bounded-cardinality dataset/status labels, correlation IDs in private logs, no API keys or record payloads. Readiness distinct from liveness; public health remains minimal.

## Acceptance

Before creating crates, approve dependency/MSRV/license matrix and contract drift strategy. Before promotion: cargo fmt, clippy, build, test, rustdoc, public symbol documentation target, dependency audit, secret scanning, SBOM, reproducibility, source/license evidence and independently reviewed critical paths. Test real adapters in isolated environments, synthetic data in DEV, sanitized or synthetic STG, live only approved PROD. No tests executed by this document. No production implementation authorized.

## SQLx build policy

Commit generated `.sqlx/` query metadata when the first checked SQLx queries exist. Default compile and test build lanes use SQLX_OFFLINE=true without a live database; a separate schema-check lane provisions ephemeral PostgreSQL, applies migrations and runs cargo sqlx prepare --check --workspace with matching pinned CLI and feature/target coverage, online and without production credentials. Regenerate metadata when SQL or migrations change. Integration tests still require a real isolated database. Reference: https://github.com/transact-rs/sqlx/blob/main/sqlx-cli/README.md

## Telemetry acceptance: catalogue adapter errors

Owner review https://github.com/zhixe/rakyatdata/pull/30#issuecomment-7259943243 requires operator diagnostics before mapping SQLx errors to CatalogueUnavailable. When tracing is introduced, retain original error context at the adapter boundary, emit a structured redacted event with correlation ID propagated from the request/use case, operation name, safe error category and SQLSTATE where available; include only explicitly reviewed safe details from the original error chain. Never log raw SQLx Display/Debug strings by default (they can contain values, connection details or server text), credentials, query parameters, private source URLs or record payloads. Preserve fixed client-safe errors and do not expose operator logs. Test success and failure paths with a captured subscriber: correlation ID present, original error category/SQLSTATE preserved, injected sensitive values absent, no duplicate error events, no diagnostics exposed to caller. Operator log access and retention separately reviewed. This is a mandatory future telemetry gate, not implemented logging.

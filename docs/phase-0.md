# RakyatData — Phase 0 blueprint

Research date: 2026-11-29. Status: draft for independent review; no production implementation or release approved.

## Product and boundaries

Data Negara, Untuk Rakyat. Independent Malaysian open-data infrastructure for developers, researchers, learners and AI agents. Inspired by public accessibility, not government-endorsed. Centralize authorized public datasets, not personal citizen records. CivicLens is a downstream consumer, not part of the MVP. Free self-hosting is the target; public hosting costs and quotas remain unknown.

## Evidence and dataset registry

Official documentation inspected on the research date. Connectivity and actual file integrity have not been tested.

| ID | Publisher | Access | Cadence | License | Evidence |
|---|---|---|---|---|---|
| datasets | JDN / Ministry of Digital | CSV, Parquet, catalogue API | daily | CC BY 4.0 | https://data.gov.my/data-catalogue/datasets |
| pricecatcher | KPDN / DOSM | monthly partition CSV/Parquet files, updated daily | daily | CC BY 4.0 | https://data.gov.my/data-catalogue/pricecatcher |
| lookup_item | KPDN / DOSM | CSV/Parquet | irregular | CC BY 4.0 | https://data.gov.my/data-catalogue/lookup_item |
| lookup_premise | KPDN / DOSM | CSV/Parquet | irregular | CC BY 4.0 | https://data.gov.my/data-catalogue/lookup_premise |
| blood_donations | MOH / National Blood Centre | CSV/Parquet/API | daily | CC BY 4.0 | https://data.gov.my/data-catalogue/blood_donations |
| weather forecast | MET Malaysia | JSON API | daily | CC BY 4.0 | https://developer.data.gov.my/realtime-api/weather.en |
| weather warning | MET Malaysia | JSON API | event driven | CC BY 4.0 | same weather documentation |

Documented example endpoints: https://api.data.gov.my/data-catalogue?id=datasets&limit=3 ; https://storage.data.gov.my/metrics/dataset_list.parquet ; https://storage.data.gov.my/pricecatcher/pricecatcher_2026-11.parquet ; https://storage.data.gov.my/pricecatcher/lookup_item.parquet ; https://storage.data.gov.my/pricecatcher/lookup_premise.parquet ; https://storage.data.gov.my/healthcare/blood_donations.parquet ; https://api.data.gov.my/weather/forecast ; https://api.data.gov.my/weather/warning .

The official quickstart https://developer.data.gov.my/quickstart documents token-free access; https://developer.data.gov.my/rate-limit.en documents four requests/minute per listed API. Use a shared upstream limiter, conservative polling and Retry-After handling. PriceCatcher is explicitly unavailable through the upstream query API; file-backed querying is a concrete opportunity. Price observations are not a representative inflation index; use CPI for inflation. Blood donations cover participating sites, not necessarily all donations. Distinguish publication time from observation time. Preserve attribution and modification notices; software license does not relicense data.

Discovery beyond MVP: OpenDOSM CPI/GDP/labour/population, BNM, MOF, JPS, DOE, GTFS, SPR and geospatial portals. Dataset-level endpoints, terms, privacy and cadence must be verified before enabling connectors. Catalogue entries default to disabled until reviewed. No claim of complete national inventory.

## Alternatives and feasibility

Official catalogue already supports query filters and bulk downloads (https://developer.data.gov.my/static-api/data-catalogue.en). CKAN offers a mature catalogue action API (https://github.com/ckan/ckan/blob/master/doc/api/index.rst). US data.gov illustrates metadata-focused federation (https://open.gsa.gov/api/datadotgov/). Differentiate through licensed file-backed queries, revision history, bounded shared ingestion and Malaysian domain semantics. Do not rebuild general catalogue or orchestration platforms unnecessarily. Airbyte, Dagster, Socrata, OpenMetadata and Frictionless remain comparison candidates; source, license, package registry, papers, commercial alternatives and name/trademark audit outstanding. Conditional go for a small proof of concept only after review; pivot to adapters atop existing software if duplication dominates.

## Architecture and decisions

Proposed modular Rust workspace: core domain contracts, connectors, ingestion, storage, transform, query, catalog and API; introduce crates only when boundaries justify them. Executables API and worker, CLI later. Axum/Tokio/Tower/Reqwest/Serde, SQLx/PostgreSQL metadata, Arrow/Parquet and DataFusion for analytical reads. Versions and compatibility to verify before adopting. Local filesystem first behind storage interface; object storage only after cost and durability review. No Kafka, distributed DB or Kubernetes in MVP.

Flow: allowlisted source -> bounded fetch -> immutable content-hashed bronze -> staged parsing/validation -> versioned silver Parquet -> atomic metadata pointer -> read-only API. Gold analytics deferred. Persist source URI, publisher, license, retrieval timestamp, source publication timestamp if known, observation interval, SHA-256, schema version and transformation revision. Never infer missing source publication time.

Proposed metadata tables: agency(id, name); dataset(id, agency_id, source_uri, license, cadence, enabled); schema_version(dataset_id, version, fingerprint, schema_json); artifact(sha256, storage_key, size_bytes); ingestion_run(id, dataset_id, status, started_at, ended_at, error_code); dataset_version(id, dataset_id, schema_version, manifest, published_at, observed_from, observed_to); current_version(dataset_id, version_id); lineage(version_id, artifact_sha, transform_revision). Enforce foreign keys and unique dataset/version and artifact hashes; index runs by dataset/time. Lease jobs with expiry and fencing; transactionally publish pointer only after durable artifacts exist. Garbage collection must preserve referenced objects and retention policy.

Algorithms: stream downloads with byte limits and SHA-256; conditional GET when supported; compare partition hashes; reprocess altered partitions including late corrections. Idempotency key dataset + partition + content hash + transform revision. Validate types, required fields and domain constraints; quarantine incompatible schema changes and preserve last known good version. Do not assume price row uniqueness until empirical key audit. Join lookup snapshots explicitly; report unmatched codes. Store decimal price with verified scale, MYR currency and unit. Retain unknown geography rather than guessing. Store timestamps UTC and preserve source timezone; date-only values remain dates. Cursor queries use stable ordering and pinned dataset version. Roll back by atomically restoring a verified previous pointer.

## Proposed public contracts

No live RakyatData endpoint exists yet. REST v1: GET /v1/datasets, /v1/datasets/{id}, /v1/datasets/{id}/schema, /versions, /records, /freshness, /quality, /download (dataset subpaths); GET /v1/agencies; GET /health. GraphQL POST /graphql with typed domain-specific records and dataset discovery. WebSocket /v1/events later; events carry dataset ID, version ID, publication time and event ID, with reconnect/resync semantics. JSON response envelope data, metadata (version, source, license, freshness, next_cursor), request_id. RFC 9457 errors for REST. Proposed page default 100/max 1000; query timeout and concurrency caps benchmark before public exposure. Allowlisted filters and typed values; no arbitrary SQL endpoint. Snapshot-consistent pagination, ETag for immutable versions, explicit stale status. OpenAPI and GraphQL SDL authoritative after contract review; generated clients and tested examples derive from contracts, not duplicated handwritten schemas. Bulk downloads must include attribution and manifest.

## Security and governance

Threats: SSRF, malicious files, decompression bombs, schema drift, injection, query abuse, leaked secrets, supply-chain compromise, malicious instructions embedded in data. Restrict upstream hosts and redirects, block private networks, enforce TLS/time/size limits, isolate parsers, parameterize filters, cap query cost, redact logs, separate worker write privileges from API read privileges, no privileged public operations. Admin authentication required before any management interface. AI clients treat data as untrusted content, not instructions. Public data eligibility and redistribution reviewed dataset by dataset; exclude personal records. Retention and incident response require explicit policy. Use secret scanning, dependency audits, pinned CI actions, SBOM, signed artifacts and restoration tests before release.

## Documentation and UI

Docs are a product. Proposed Astro Starlight static portal subject to shared UI registry review and ADR (portfolio default prefers Next.js). Shared accessible tokens, WCAG 2.2 AA target, responsive layout, light/dark, keyboard navigation, meaningful errors and copyable examples. English and Malay with translation status. Navigation: Start here, Tutorials, Dataset catalogue, API reference, Concepts, AI integration, Self-hosting, Operations, Contributing. Beginner tutorial from first request to filtered dataset, with expected errors and source attribution. Generate OpenAPI, SDL and machine-readable llms.txt from approved docs. Rust/Python/JS/cURL examples tested against actual service; Go and SDKs later. Interactive playground uses bounded read-only queries and explicit endpoint selection. Never display fabricated live status. Optional MCP read-only adapter requires separate scope approval.

## Validation and roadmap

Phase 0 exit: reviewed inventory, competitive evidence and licenses, approved ADRs, independent review, explicit implementation authorization. Phase 1: one catalogue connector and synthetic fixture, then approved source smoke test under rate limit. Phase 2: price and blood datasets, weather connector, replay and atomic versioning. Phase 3: REST and GraphQL contracts, pagination and exports. Phase 4: docs portal and SDK/CLI as justified. Phase 5: STG load/security/recovery and acceptance; only then approved signed release.
Acceptance: three domains; repeat ingestion produces no duplicate publication; interrupted fetch preserves current version; incompatible schema quarantined; corrected partition replay reproducible; provenance and license attached to every result; filters agree with fixture truth; malformed/oversized input rejected; bounded queries; no required paid service. Unit/property tests for parsing and IDs, integration tests for transactions and real permitted upstream smoke tests separately, end-to-end API and docs examples, benchmark PriceCatcher month with measured memory/latency and hardware recorded. No measurements claimed yet. Define SLOs after baseline; track freshness lag, failure rate, query latency, resource use. DEV synthetic fixtures, STG sanitized/synthetic, PROD authorized live data. No promotion without gates, rollback and independent approval.

## Delivery governance

Portfolio Engineering Standard v1.5.0 applies. Rust rustdoc explains public behavior, errors, invariants and examples; comments explain why, not obvious syntax. Reuse domain types and generated contracts; avoid duplicate logic and empty scaffolding. Conventional Commits, SemVer, changelog, immutable signed annotated release tags, protected develop/staging/main; no production deployment in this phase. Independent reviewer unavailable in this session; review remains required. Tracker synchronization requires verified canonical project record and authenticated integration. No release, benchmark, implementation or live API verification claimed.

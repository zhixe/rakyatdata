# ADR 0005: Contract-first API conformance

Status: proposed, for review before Rust implementation.

## Context and decision

OpenAPI 3.1 and GraphQL SDL are normative reviewed interfaces. Keep reviewed contracts as source of truth; implement Axum routes and Rust transport DTOs with contract-driven tests. Generate client SDKs only from reviewed bundled OpenAPI. Do not generate domain models, SQL models or business logic from transport contracts. Do not hand-maintain a second published OpenAPI spec. Serve the reviewed versioned contract from the documentation build. Record its exact commit and digest in release provenance.

Alternatives: code-first Utoipa/Aide, spec-first server generation, hand-written adapters with no conformance checks. Utoipa supports deriving route/spec information from Rust (https://docs.rs/utoipa-axum/latest/utoipa_axum/); a spec-first generator may reduce DTO repetition but requires evidence that OpenAPI 3.1 external JSON Schema refs, conditional validation, headers, redirect/range responses and custom scalars survive. Start with manual typed adapters and mandatory executable conformance; evaluate generation against a small fixture before introducing a pinned tool. No choice of generator or version approved yet.

## Gates

1. Lint and bundle reviewed OpenAPI offline from repository refs, validate schemas and instances; no network refs at runtime. Parse SDL, AsyncAPI and error registry. Pin tool versions and checksum inputs.
2. Test actual Axum router requests for each method/path and documented status with controlled fixtures, validate bodies and required headers against bundled contract. Compare registered method/path inventory against spec; incomplete milestone operations must be explicitly listed as unimplemented, never claim full conformance. Before release, zero missing/undocumented operations.
3. Test constraints that schema validation alone cannot enforce: disabled dataset, invalid credentials, cursor binding, redirects, pinned ranges, cache headers and public projections. Validate error triples against registry. Verify actual GraphQL schema against canonical SDL and equivalent REST/GraphQL queries; ensure no internal storage keys.
4. Run compatibility diff against last approved spec, require explicit approval for breaking changes; pre-release draft amendments are allowed but recorded. SDK regeneration must be deterministic, use reviewed inputs, and fail on unexplained drift.
5. Keep SQLx offline metadata committed with checked queries. Offline compile lane uses SQLX_OFFLINE=true; online schema-check lane uses ephemeral migrated PostgreSQL and matching pinned sqlx-cli, checks cargo sqlx prepare --check --workspace with relevant features/targets; no production database. Reference: https://github.com/transact-rs/sqlx/blob/main/sqlx-cli/README.md.

No conformance tooling, build, generator trial or dependency compatibility tests performed yet. Audit tool licenses, MSRV and exact dependency versions before implementation.

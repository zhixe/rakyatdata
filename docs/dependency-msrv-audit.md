# Rust dependency and MSRV audit

Date: 2026-11-29. Status: candidate resolution and compile check reviewer-reported; TLS provider correction proposed; corrected graph, security scan and build acceptance pending. Normative standard: Portfolio Engineering Standard v1.5.0. Reviewed contracts frozen at e274086ed55adcb0138465fef0b26ec2f0eafaa6; no changes to contracts in this milestone.

## Toolchain decision (proposed)

Pin development and CI to stable Rust 1.100.1 (released 2026-11-27: https://blog.rust-lang.org/2026/11/27/Rust-1.100.1/). Edition 2024, explicit workspace resolver 3. Proposed workspace rust-version 1.95: DataFusion 56 declares this floor. This is a target, not a certified MSRV; transitive dependencies, selected features and targets may raise it. Test exact 1.95.0 and pinned 1.100.1 with the same lockfile. If 1.95 fails, investigate and either choose a supported compatible graph or raise the declared floor via review. Do not downgrade security fixes merely to preserve MSRV. Cargo resolver 3 prefers MSRV-compatible dependencies but may still select incompatible ones when necessary: https://doc.rust-lang.org/stable/cargo/reference/resolver.html and https://doc.rust-lang.org/stable/edition-guide/rust-2024/cargo-resolver.html.

## Candidate matrix

These are exact candidate releases for the first resolution experiment, not installed versions or guaranteed compatible selections. Upstream documentation snapshots can lag; evidence is version-specific where available. Direct license statements are preliminary, not a transitive license audit. MIT/Apache denotes MIT OR Apache-2.0.

| Package | Candidate | Published Rust floor/evidence | Direct license evidence | Stage | Evidence |
|---|---|---|---|---|---|
| axum | 0.8.9 | 1.80 | MIT | API | https://docs.rs/crate/axum/latest/source/Cargo.toml ; https://docs.rs/crate/axum/latest |
| tokio | 1.54.1 | 1.85 observed for 1.54.0; verify patch manifest | MIT | runtime | https://docs.rs/crate/tokio/latest/source/Cargo.toml ; https://docs.rs/crate/tokio/latest |
| tower | 0.5.3 | verify exact manifest | MIT | API | https://docs.rs/crate/tower/0.5.3 |
| tower-http | 0.7.1 | 1.65 declared | verify exact SPDX | API | https://docs.rs/crate/tower-http/latest/source/Cargo.toml.orig |
| serde | 1.0.229 | 1.56 | MIT/Apache | core | https://docs.rs/crate/serde/latest/source/Cargo.toml |
| sqlx | 0.9.1 | sqlx-core 0.9.1 declares 1.94; root 0.9.0 also 1.94; verify root patch | MIT/Apache per 0.9 series; confirm exact SPDX | metadata | https://docs.rs/crate/sqlx/latest ; https://docs.rs/crate/sqlx-core/latest/source/Cargo.toml |
| datafusion | 56.0.0 | 1.95 | Apache-2.0 | query | https://datafusion.apache.org/library-user-guide/upgrading/56.0.0.html ; https://docs.rs/crate/datafusion/latest |
| arrow, parquet | 60.2.0 each | Arrow 60.0.0 declares 1.88; verify exact pair | Apache-2.0 | transform/query | https://github.com/apache/arrow-rs ; https://docs.rs/crate/parquet/60.2.0 |
| async-graphql, async-graphql-axum | 7.2.1 each | core manifest 1.89; README 1.86 is inconsistent, use higher manifest value; adapter verify | core MIT/Apache; adapter verify | GraphQL | https://docs.rs/crate/async-graphql/latest/source/Cargo.toml.orig ; https://docs.rs/crate/async-graphql-axum/latest/source/Cargo.toml.orig |
| reqwest | 0.13.5 | 1.85 | MIT/Apache | sources | https://docs.rs/crate/reqwest/latest/source/Cargo.toml |
| rustls | 0.23.46 | 1.71 | Apache-2.0 OR ISC OR MIT | TLS graph | https://docs.rs/crate/rustls/latest/source/Cargo.toml.orig |
| tracing | 0.1.44 | 1.65 | MIT | telemetry | https://docs.rs/crate/tracing/latest/source/Cargo.toml |
| opentelemetry | 0.33.1 | verify exact manifest (0.32.0 declared 1.75) | verify exact SPDX (0.32.0 Apache-2.0) | later telemetry | https://docs.rs/crate/opentelemetry/latest/source/CHANGELOG.md |
| tracing-opentelemetry | 0.34.0 | verify exact manifest and OTel dependency | MIT | later telemetry | https://docs.rs/crate/tracing-opentelemetry/latest |

Deferred direct packages: serde_json, chrono/time, SHA-256, decimal, UUID, archive, protobuf, exporter/SDK and test libraries: select only on first real use, record exact release/MSRV/SPDX and features. Do not introduce GTFS or archive support just to populate a workspace. PostgreSQL engine version and platform support belong to infrastructure audit.

## Compatibility hazards and feature policy

- DataFusion 56 was published 2026-11-24 and uses Arrow/Parquet 60, object_store 0.14. Its documented Arrow dependency is ^60.1.0; choose the aligned 60.2.0 pair for trial, not independent latest majors. Confirm the Parquet constraint, resolved arrow-array/arrow-schema/data families and RecordBatch exchange via cargo tree and an actual Parquet round trip. DataFusion-common evidence: https://docs.rs/crate/datafusion-common/56.0.0. Avoid duplicate Arrow major/type graphs; defer DataFusion until query milestone and compare 55/54 only if supported and justified by measured compatibility/security risk. Recent release is a risk, not grounds for an automatic downgrade.
- async-graphql-axum 7.2.1 declares Axum 0.8.1-compatible dependency. Align core, adapter, parser, derive and value crate versions in resolved graph; test HTTP/SDL parity. Track async-graphql 8 prereleases separately; retain stable 7.2.1 for the candidate baseline. No GraphQL playground by default. Do not infer compatibility from matching major alone.
- SQLx: PostgreSQL-only, Tokio runtime, macros/migrations and explicit tls-rustls-ring-webpki; disable unrelated MySQL/SQLite/default features where possible. Match sqlx-cli to library version. Commit generated .sqlx metadata only after real queries. Offline compile and ephemeral PostgreSQL migration/prepare-check lanes are separate.
- Reqwest: default-features=false; explicitly choose rustls-no-provider, streaming and required codecs. Do not enable rustls or default-tls features that select AWS-LC. Validate native TLS/OpenSSL exclusion and redirect/timeout policy; source transfer hashes must reflect defined stored representation, not accidental transparent decoding. Inspect actual crypto providers and native build requirements (ring/aws-lc-rs); test CA verification, no dangerous certificate overrides. Direct rustls dependency is justified in executable composition roots for explicit provider initialization.
- Tokio: select runtime, macros, net, time, sync, fs and IO capabilities only where used. Tower middleware must not block async workers; cap CPU-bound Arrow/DataFusion work. Reviewer observed tower-http 0.6.11 via Reqwest alongside 0.7.1; permit this narrowly documented duplication if types do not cross adapter boundaries. Verify middleware compatibility.
- OpenTelemetry bridge versions are not synchronized with SDK versions. Defer exporter choice until trace/metric integration; inspect bridge dependency and OTLP protocol features to avoid mismatched SDKs. No external telemetry service assumed.

## TLS provider decision (proposed after review)

Select ring consistently across API and worker. SQLx 0.9.1 documents explicit tls-rustls-ring-webpki (bundled WebPKI roots); Reqwest 0.13.5 documents rustls-no-provider for supplying ring instead of its default AWS-LC provider. Rustls 0.23.46 supports explicit process-level provider installation. Compared with AWS-LC, ring reduces native build requirements for this initial cross-platform baseline; ring still requires supported native compilation tooling. No FIPS or comparative performance claim is made.

Candidate feature fragments (not a production manifest):

```toml
reqwest = { version = "=0.13.5", default-features = false, features = ["rustls-no-provider", "stream", "json"] }
sqlx = { version = "=0.9.1", default-features = false, features = ["runtime-tokio", "postgres", "macros", "migrate", "tls-rustls-ring-webpki"] }
rustls = { version = "=0.23.46", default-features = false, features = ["ring", "std", "tls12"] }
```

Initialize once at the start of each API and worker process, before constructing any client, pool or listener; any future TLS-using executable follows the same rule. Prefer a shared initialization function invoked by composition roots, never hidden library global initialization. Fail startup cleanly with a non-secret diagnostic if installation fails; do not ignore the error or silently select another provider. Tests requiring process initialization must isolate processes or coordinate one-time setup.

```rust
rustls::crypto::ring::default_provider()
    .install_default()
    .map_err(|_| "TLS crypto provider already installed")?;
```

This is an illustrative fragment for a Result-returning entry point, not compiled code. Require cargo tree --locked -e features -i rustls (disambiguate version if needed) for each binary, target and intended feature set; fail on aws_lc_rs feature activation, unexpected TLS backends or duplicate incompatible rustls graphs in the linked runtime. Cargo feature unification can reintroduce a provider indirectly. Inspect build/dev dependency graphs separately. Match sqlx-cli TLS selection to policy where supported. Test separate-process startup for both executables, HTTPS against controlled trusted and untrusted certificates, PostgreSQL TLS with hostname and CA verification (verify-full), and negative cases. Never disable certificate or hostname checks. Retain TLS 1.2/1.3 per reviewed security policy. Custom trust roots only through explicit trusted configuration. Recheck after dependency upgrades. Corrected resolution and runtime tests are required before accepting pins.

References (checked 2026-11-29):
- https://docs.rs/reqwest/0.13.5/reqwest/tls/index.html
- https://docs.rs/sqlx/0.9.1/sqlx/
- https://docs.rs/crate/sqlx/0.9.1/features
- https://docs.rs/rustls/0.23.46/rustls/crypto/struct.CryptoProvider.html

## Reviewer evidence (original feature set)

Owner comment on PR 8 at 108c426: https://github.com/zhixe/rakyatdata/pull/8#issuecomment-7251515699. Reports all 16 releases exist and manifest Rust-version/license metadata checked; async-graphql-axum has no declared Rust floor. With rustc 1.97.0, edition 2024, rust-version 1.95 and exact candidate pins/minimal features, Cargo resolved 461 packages, lockfile SHA-256 prefix 2f7f2ea2adb68d9c, one Arrow family 60.2.0, and cargo check --locked passed in approximately two minutes on two cores. Reported runtime panic constructing rustls ClientConfig with both ring and AWS-LC enabled. The original lockfile/fixture were not supplied here; this evidence applies only to reviewer configuration, not the amended features. Approval conditional on provider decision. Exact 1.95.0 and 1.100.1 builds, clippy, tests, audit/deny and SBOM not covered.

## License and supply-chain policy

Proposed permissive allowlist for actual graph review: MIT, Apache-2.0, ISC, BSD-2-Clause, BSD-3-Clause, Zlib, Unicode-3.0; review other licenses individually. For dual licenses document selected option. Retain required notices and attribution; data-source CC BY licensing remains separate from software licensing. No claims of project-wide compatibility until all direct/transitive/build/dev/target-specific dependencies and distributed native artifacts inspected. Check yanked releases, RustSec advisories, source registries and checksums; git dependencies require immutable revision and justification; no unknown registries. Use pinned cargo-deny/cargo-audit and SBOM tool after their own audit, CI actions pinned by full SHA; fail on unresolved high-risk advisories and unapproved licenses. Record exceptions with owner, rationale and expiry. No vulnerability scan performed.

## Acceptance experiment (before adopting workspace pins)

1. On an authorized Rust-enabled DEV environment, create a temporary non-production compatibility fixture with the exact selected releases and minimal intended feature sets, not empty production crates. Record platform, compiler, dependency manifest and lockfile digest.
2. Resolve once, inspect cargo metadata --locked --format-version 1, cargo tree --locked -d and cargo tree --locked -e features. Inspect target-specific dependencies and duplicate incompatible Arrow/HTTP/GraphQL types. Verify exact manifests, SPDX, yanked status and feature combinations. Record dependency graph as evidence.
3. Compile fixture on pinned stable and proposed MSRV with --locked; exercise actual Arrow/Parquet roundtrip plus DataFusion query, Axum/Tower request, GraphQL adapter, SQLx offline/online verification against ephemeral PostgreSQL, Reqwest rustls HTTPS against controlled test endpoint, and telemetry bridge if adopted. Bound costs; no public deployment. Test Linux x86_64 first, then Linux aarch64, Windows and macOS on available CI runners before making cross-platform claims.
4. Run cargo fmt --check, cargo clippy --locked with warnings denied, cargo test --locked, cargo doc --locked; perform security/license checks and SBOM against resolved graph. Record commands, exit codes, artifacts and actual failures. Review compile time, peak memory, binary size and selected features before accepting heavy query dependencies.
5. Only after approval introduce Cargo.toml, rust-toolchain.toml, Cargo.lock and CI settings into real DEV workspace. Lockfile authoritative for applications; controlled updates through review. No release or signed tag at research milestone.

## Evidence and blockers

Registry/documentation research conducted 2026-11-29; some exact version-specific Cargo.toml URLs could not be opened, and cached latest manifests are not always current. Exact manifest metadata marked unverified where needed. Current execution container has neither cargo nor rustc on PATH; no dependency resolution, compilation, runtime tests, full license scan or advisory scan independently performed here. Reviewer results above apply to the original feature set. No production dependencies installed. This is a candidate matrix and actionable verification plan, not acceptance of a compatible graph. Corrected policy approved by owner; outstanding gates below remain pending. Portfolio sync deferred.


## Corrected fixture review (833a4f0)

Owner approval: https://github.com/zhixe/rakyatdata/pull/9#issuecomment-7251713557. Reviewer reports rustc 1.97.0, edition 2024, rust-version 1.95, exact amended feature fragments, 451 resolved packages, lock SHA-256 prefix a86f8c461be2f135, no aws-lc-rs, rustls ring/std/tls12 only. Explicit installation succeeded, repeated installation rejected, ClientConfig builder no longer panicked, Reqwest client and lazy SQLx pool with sslmode=require constructed, actual HTTPS GET returned 200. These are reviewer-reported results; no original fixture or complete lockfile received. Lazy pool construction is NOT a PostgreSQL TLS handshake and sslmode=require is not a verified hostname/CA test. Exact toolchain builds, PostgreSQL verify-full handshake, clippy/tests, audit/deny and SBOM remain pending.

Mandatory CI acceptance: each TLS-using binary and target/feature configuration MUST fail the build on aws_lc_rs activation or unexpected provider/backend in its runtime graph. Capture cargo tree --locked -e features -i rustls (with explicit package version if ambiguous), fail on command failure or missing expected ring feature, and reject aws_lc_rs activation; inspect cargo metadata/feature graph for additional rustls instances and provider packages. Do not treat a printed tree or explicit install_default alone as proof. Test the gate with a deliberately incompatible fixture so failure is observable. With only ring enabled Rustls may auto-select it, but retain explicit startup guard. No CI workflow enabled at this documentation milestone.

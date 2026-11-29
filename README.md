# RakyatData

**Data Negara, Untuk Rakyat.** · National data, for everyone.

An independent open-source initiative to unify official Malaysian open data through a Rust-powered, standardized and versioned API.

> Status: initial DEV workspace. Synthetic-only implementation approved; CI acceptance pending. No live API or installable runtime yet. Not an official government service.

## Start here

| Audience | Planned experience |
| --- | --- |
| Developers | Typed REST and GraphQL queries, bulk exports |
| Learners | Step-by-step bilingual tutorials |
| AI agents | Machine-readable contracts and source provenance |
| Researchers | Reproducible dataset snapshots and attribution |

## How it will work

Official sources → bounded ingestion → immutable source files → validated Parquet → versioned query API.

Read the [engineering blueprint](docs/system-architecture.md) for source evidence, architecture, contracts, security and acceptance gates. See [contributing](CONTRIBUTING.md) and [security](SECURITY.md).

Software license: Apache-2.0 (see [LICENSE](LICENSE)). Source datasets retain their individual licenses.

## DEV checks

Install the toolchain specified in `rust-toolchain.toml` using rustup. From the workspace root, run `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`, `cargo test --locked --workspace --all-features`, and `cargo doc --locked --workspace --no-deps`. See [workspace acceptance](docs/dev-workspace.md) for CI and the TLS policy. No live services or source credentials are required.

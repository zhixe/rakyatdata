# Publication transaction (DEV)

Slice E2 implements the typed publication port, request validation, checked
SQLx publish/reject transactions and the least-privilege publication-writer
capability role. The port accepts only
bounded microsecond timestamps, verified blobs, artifacts referencing those
blobs, and a normalized artifact. A rejected raw observation must carry its
blob metadata when it names a raw blob.

The PostgreSQL lock order is job row `FOR UPDATE`, run row `FOR UPDATE`, replay
decision, then enabled/source/lease checks, immutable blobs in ascending digest
order, schema/version/artifacts, `current_version`, and `event_counter` last.
The replay decision occurs after both row locks so a concurrent same-request
call waits and returns the durable outcome, rather than interpreting the now
terminal job as a lost lease. This deliberately differs from the protocol's
dataset-first order: `FOR UPDATE` requires UPDATE privilege, which the writer
must not have on `dataset`. Dataset/source activation state is read without
locks; activation changes remain separately gated. Lease validity uses
`clock_timestamp()` in the locked job query. The outbox insert uses one stable
`statement_timestamp()` for both `changed_at` representations.

Callers retry `Retryable` as the whole call with the identical request. On
`CommitUnknown`, they must invoke the same request again and obtain its durable
run outcome; a replay must never imply that the run's version is still current.

Out of scope: job claim/renew/expiry reclaim, rollback, outbox tail/prune,
retry jitter, exports, source activation and schema migrations. The future
disposable PG18 integration fixture will drop `dataset_activation_blocked` only
inside that cluster to exercise enabled-dataset publication; no migration is
changed.

Verification run in this worktree: `cargo fmt`, `cargo test -p rakyatdata-core
--locked --offline`, and `git diff --check`. PostgreSQL 18 integration
execution, SQLx query metadata generation, metadata compilation and Clippy
remain pending the database lane.

Local verification (reviewer, 2026-12-04), on a disposable PostgreSQL 18 container replica of the CI database lane
(PostgreSQL 18 + Rust 1.100.1 + sqlx-cli 0.9.1), running `scripts/test-catalogue-db.sh sqlx-check`: migrations, constraint
and privilege fixtures, both capability-role guard sequences, `cargo sqlx prepare --check` (31 publication queries plus the
catalogue query; the catalogue query file is unchanged), catalogue integration test 1/1 and publication integration tests
7/7 covering the 14 specified cases, and the lockfile/.sqlx no-change check all passed. Offline gates (TLS policy, fmt,
clippy `-D warnings`, workspace tests, artifacts `--include-ignored`, rustdoc `-D warnings`) passed on Rust 1.100.1 and 1.95.0.
Not yet done: mutation checks of the adapter, CI on this branch, and owner review. `.sqlx` preparation now uses a disposable
`sqlx_describe` login holding both capability roles, because PostgreSQL checks table privileges while describing statements.

# Job lease DEV slice

Baseline recorded before implementation: Portfolio Engineering Standard 1.6.0,
owner-approved, preserved at `standards/history/engineering-standard-v1.6.0.md`
on canonical portfolio-engineering main (verified main revision
`98dc849451572254dd97b981828e8b7f2066b161`, history source commit
`4051b9dd882d544637606cb1b821052da0a0ea50`, blob
`6885b862c22dd67ccde69da5092c51270e419d88`). Version 1.8.0 is proposed;
1.7.0 is owner-directed with enforcement pending verification. Project base:
`f841c47`; E3 scope and acceptance criteria are in `.slice-e3-spec.md`.
The transaction protocol and database design at that revision are the project
contracts; the former labels itself proposed. The E3 specification narrows its
scope to synthetic DEV. Assumption: the reviewed synthetic-only authorization
referenced by AGENTS.md applies; live connectors remain disabled.

Acceptance requires fenced claim, renew and transient retry release, idempotent
replay, least-privilege grants and PostgreSQL concurrency and denial tests. Risks
include ambiguous commits and stale workers; CI and independent owner review
remain mandatory. Roll back by reverting this uncommitted slice before use; no
migration or source activation is authorized.

## Draft protocol and limitations

Claim selects enabled datasets' due queued or retry-wait jobs and expired
leases in due-time/job-id order with `FOR UPDATE OF j SKIP LOCKED`. The two
partial job indexes may not satisfy the combined ordering efficiently; the
run-id-only lookup also lacks an index (roadmap F). Run IDs must be globally
unique across datasets and worker invocations. The lookup checks every dataset,
but the existing database constraint is only dataset-scoped: simultaneous
requests using the same ID on different datasets can race. Caller uniqueness is
therefore essential, and database-enforced global uniqueness is not established.

A committed claim can be replayed with the same run ID and owner; the replay
returns `reclaimed = false`, even if its recorded lease has expired. In that
case the next renewal or publication returns `LeaseLost` before reclaim. A claim with an ambiguous commit must be retried
with the same ID, never blindly with a new one. Renewal sets expiry to database
time plus the requested duration and may shorten it; after an ambiguous commit
retry the same request. Retry release locks job then run, and a matching failed
run/error code is a successful replay when the job is `retry_wait` at the same
fence or has a later fence after reclaim. A terminal failed job at the same fence
returns `AlreadyFinalized`.
Other terminal runs return `AlreadyFinalized`; a stale renewal also returns
`AlreadyFinalized` when the matching run is terminal. Retry release records a
transient failure and schedules another attempt; E2 rejection is terminal and
records evidence. An ambiguous release commit is resolved by retrying the same
request. Claim and release use database clock; no worker clock decides leases.

The fixture runs after E2 tests and disables their datasets only in the
disposable cluster, preventing E2's due jobs from affecting claims. The ordered
scenario leaves future and disabled jobs ineligible.
The concurrency scenario also holds one due job locked in an owner transaction:
claims must return promptly with no job when it is the only due job, select a
second due job while the lock is held, and select the first after rollback.

Out of scope: job scheduling/insertion, attempt limits and exhaustion,
backoff/jitter computation, Retry-After parsing, upstream quota, export jobs,
operator rollback, outbox reader, and migrations. No source is activated.

## Verification

Local verification (reviewer, 2026-12-04), on a disposable PostgreSQL 18 container replica of the CI database lane
(PostgreSQL 18 + Rust 1.100.1 + sqlx-cli 0.9.1), running `scripts/test-catalogue-db.sh sqlx-check`: all three capability-role
guard sequences, `cargo sqlx prepare --check` (11 lease queries added; E2's 31 publication queries and the catalogue query
still match), catalogue 1/1, publication 7/7, and the job lease scenario 1/1 all passed, as did the lockfile/.sqlx
no-change check. Offline gates (TLS policy, fmt, clippy `-D warnings`, workspace tests, rustdoc `-D warnings`) passed on
Rust 1.100.1 and 1.95.0.

Mutation checks (reviewer, local lane): 14 hand-written mutations of the adapter (SQL mutants with regenerated query
metadata): SKIP LOCKED, enabled filter, due filter, expired-only reclaim, fence increment, closing the expired run, claim
replay owner, renew expiry, renew run state, retry replay after reclaim, retry replay state, retry lease validity, retry
fence, and renew finalized classification. The first run killed 9; four survivors exposed test gaps that the follow-up
tests close. 13 of 14 are now killed. The survivor (removing the `lease_valid` comparison in `release_for_retry`) is judged
equivalent: the final job update re-checks `lease_until > clock_timestamp()` and rolls back with `LeaseLost`. This is a
targeted manual set, not exhaustive mutation testing. CI and owner review are not yet done.

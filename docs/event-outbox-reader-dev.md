# Event outbox reader DEV

Baseline recorded before implementation: Portfolio Engineering Standard v1.7.0,
owner-directed at `3b550a7e6b77fd1b91933bc283366234fa5439cb` (blob
`7fa12a57cf269d43f9a501ea3d0c0249dacdb625`); v1.8.0 is proposed. Project
base and contract source revision: `31987954482fb3e098033a572c5de58646c41b30`.
The transaction protocol is proposed; the E4 specification narrows work to
synthetic DEV. The frozen event contracts and synthetic-only approval referenced
in AGENTS.md apply; live connectors remain disabled. Acceptance is the E4
specification's reader, least-privilege role, validation and PostgreSQL cases.
CI and independent owner review remain required.

E2 holds the singleton counter row lock until commit. Therefore a higher
sequence cannot commit before a lower one; seeing a committed sequence implies
all committed lower sequences are visible. Reading `sequence > cursor ORDER BY
sequence LIMIT n` cannot skip a late-committing lower sequence. This depends
on every writer preserving E2's lock protocol.

A cursor is a nonnegative sequence position held by the server, never exposed
to clients, which retain event IDs. `pruned_through` is currently zero because
nothing prunes. A cursor is valid at or above it. An event ID resolves only if
its row exists and its sequence is at or above it; unknown and expired IDs
both require resynchronization. Each call uses one short repeatable-read,
read-only transaction. The watermark and rows share a snapshot and each batch
checks the watermark again, so a slow replay cannot silently skip a prune.
The original E4 tests did not interleave a commit between the counter and
outbox queries. A follow-up regression uses an owner-held outbox relation
lock in the disposable database instead of a production test hook.
A cursor beyond the committed tail is invalid. The proposed DEV batch bound
is 1000. Payloads pass through exactly as stored `jsonb::text`; the reader does
not build them or read private rollback actor or reason fields. Rollback rows
are handled like other events, although there is no rollback writer yet.

| Reader error | Future endpoint mapping |
| --- | --- |
| InvalidRequest | Request validation; no close code specified here |
| ResyncRequired | 4409 RESYNC_REQUIRED |
| Unavailable | 4503 UNAVAILABLE |

The disposable fixture uses the real E2 publisher and a synthetic enabled
dataset with leased jobs and runs. The publication fixture already removes
the activation constraint in this isolated test database. The watermark test
simulates an approved prune without deleting rows and restores the watermark.

Out of scope: WebSocket and HTTP servers, close-code mapping beyond the table,
shared process tail or fan-out, LISTEN/NOTIFY, pruning or deleting events,
rollback event writing, caching and rate limiting. Retention is not approved.

## Verification

Local verification (reviewer, 2026-12-04), on a disposable PostgreSQL 18 container replica of the CI database lane
(PostgreSQL 18 + Rust 1.100.1 + sqlx-cli 0.9.1), running `scripts/test-catalogue-db.sh sqlx-check`: all four capability-role
guard sequences, `cargo sqlx prepare --check` (6 reader queries added, including the checked `SET TRANSACTION`; the earlier 42
still match), catalogue 1/1, publication 7/7, job lease 1/1 and the reader scenario 1/1 passed, as did the lockfile/.sqlx
no-change check. Offline gates (TLS policy, fmt, clippy `-D warnings`, workspace tests, rustdoc `-D warnings`) passed on
Rust 1.100.1 and 1.95.0.

Mutation checks (reviewer, local lane): 7 hand-written mutations of the adapter: read watermark, cursor beyond tail, resolve
watermark, ORDER BY, strictly-after comparison, empty-batch cursor, and snapshot isolation level. The first run killed 5; the
missing ORDER BY survived because the outbox is only appended in sequence order, so a fixture that makes rows physically
out of order now kills it (6 of 7). At the original review checkpoint, the snapshot-isolation mutant survived;
the follow-up below proposes a regression to address it. This is a targeted manual set, not exhaustive mutation testing. CI and owner review are not yet done.
Source activation, STG and PROD require separate gates. Roll back this DEV slice by reverting its changes; no migration is added.

## Snapshot-isolation regression follow-up

Source baseline: `071063f802e7bd6245aa1e7e6f67374336d9eec5`. Approved
Engineering Standard v1.7.0 at `3b550a7e6b77fd1b91933bc283366234fa5439cb`.
The existing ignored integration scenario now holds an ACCESS EXCLUSIVE lock
on the outbox and appends a synthetic event plus counter update in one owner
transaction. A genuine restricted reader starts at the previous tail. The
observer waits for an ungranted AccessShareLock on the outbox from that reader,
blocked by the exact owner PID, before committing. The first call must return
an empty batch with unchanged cursor, then a separate call must see the event.
The lock establishes ordering without a timing-only sleep or a production
adapter hook. The owner-only fixture copies prior event metadata and updates
the event ID in the JSON payload; it does not model a full publication.

The observer and concurrent barrier have bounded timeouts. No schema, runtime
reader, privileges, dependencies, lockfile or offline SQLx metadata change.
The new regression is intended to reject a READ COMMITTED mutant; actual
PostgreSQL 18 CI execution and mutation recheck remain pending. No local Rust
or PostgreSQL executables are available in the editing environment. Roll back
by reverting this test and documentation; no persistent state changes.

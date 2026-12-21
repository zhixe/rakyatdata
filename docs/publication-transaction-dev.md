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
CI on PR #52 (commit f841c47) passed all three required jobs.

Mutation checks (reviewer, local lane): 12 hand-written Rust-only mutations of the adapter's guards (lease validity, job fence,
lease owner, source revision, generation compare, enabled check, succeeded replay, Unchanged path, first-insert race,
publish-after-terminal, reject fence, reject idempotency). The first run killed 8; three survivors exposed test gaps
(a re-claimed job whose old run is still running under the same owner; case 13 not actually racing; publishing a rejected run),
which the follow-up tests close: case 13 now holds the event counter lock from an owner connection until both publishers wait
on locks. After the follow-up 11 of 12 are killed. The survivor (removing the captured-fence comparison in `reject`) is judged
equivalent: attempt and fence advance together, so the attempt comparison and the job fence check reject the same requests.
This is a targeted manual mutation set, not exhaustive mutation testing. Owner review is not yet done.
`.sqlx` preparation now uses a disposable
`sqlx_describe` login holding both capability roles, because PostgreSQL checks table privileges while describing statements.

## Blood donations publication fixture

`bash scripts/test-catalogue-db.sh sqlx-check` builds a synthetic national
blood donations Parquet fixture and runs it through snapshot preparation and
publication. The test stores verified raw and normalized bytes, publishes with
the restricted writer, and reads the normalized receipt through the restricted
snapshot reader. It checks that replay returns the committed result and that a
new observation of equivalent rows leaves one version and one change event.

The same test starts the compiled Unix persisted API over loopback. It reads
every row through the bounded records endpoint and checks pinned requests,
invalid queries, cursor conflicts, disabled access, and missing or corrupt
artifacts in the disposable DEV database.

To exercise the same disposable PostgreSQL 18 lane with an approved local copy
of the official Parquet file, supply its absolute path on Unix:

```sh
RAKYATDATA_TEST_BLOOD_DONATIONS_PARQUET=/absolute/path/to/blood_donations.parquet \
  bash scripts/test-catalogue-db.sh sqlx-check
```

The harness confines the data and artifacts to its scratch cluster and store.
CI uses the generated fixture. Source activation remains gated in the catalogue
registry and application migrations.

## Initial public snapshots

After owner approval, apply both repository migrations to the dedicated
`rakyatdata_public` database as its owner over a verified direct connection.
The migrations keep ingestion activation blocked. The separate bootstrap
transaction permits the four approved datasets listed below. Run the
corresponding script for each reviewed receipt. It
installs generation 1, accepts an exact repeat, and rejects a different current
version or conflicting immutable metadata.

Run the preparation command for the reviewed raw Parquet file and retain its
JSON receipt.

| Dataset | Preparation command | Bundled output | Bootstrap script |
| --- | --- | --- | --- |
| `blood_donations` | `prepare-blood-donations` | `api/_data/public-records.parquet` | `provisioning/public-blood-donations.sql` |
| `cpi_headline` | `prepare-cpi` | `api/_data/cpi-records.parquet` | `provisioning/public-cpi.sql` |
| `gdp_qtr_nominal` | `prepare-gdp` | `api/_data/gdp-records.parquet` | `provisioning/public-gdp.sql` |
| `population_malaysia` | `prepare-population` | `api/_data/population-records.parquet` | `provisioning/public-population.sql` |

Independently compare the raw file and normalized output with the approved
SHA-256 digests before running the bootstrap. The normalized file size must
match the receipt. Keep the raw file and receipt in the private evidence
store.

With the owner connection supplied through the PostgreSQL client environment
and the approved values supplied from the reviewed evidence, run:

```sh
psql -X -f "$bootstrap_script" \
  -v "snapshot_receipt=$(cat "$receipt_path")" \
  -v "approved_version=$approved_version" \
  -v "approved_raw_sha256=$approved_raw_sha256" \
  -v "approved_normalized_sha256=$approved_normalized_sha256" \
  -v "retrieved_at=$observed_retrieved_at_utc"
```

Use a separate `public_snapshot_reader` login with only the
`rakyatdata_catalogue_read` and `rakyatdata_snapshot_read` capabilities. Apply
their existing provisioning scripts as the schema owner. Grant the login
inherited membership with `SET FALSE` and keep owner credentials outside the
application. The bootstrap records the approved raw digest in provenance and
registers only the bundled normalized file for serving.

## Bulk DOSM snapshots

Download the official [dataset index](https://data.gov.my/data-catalogue/datasets)
as Parquet. Run the preparation script in a Python environment with PyArrow.
Supply a private cache directory and a new output directory.

```sh
python3 scripts/prepare-dosm-catalogue.py \
  --index /path/to/dataset_list.parquet \
  --cache /path/to/private/dosm-cache \
  --output /path/to/prepared/dosm-catalogue
```

The script checks the publisher's catalogue pages and CC BY 4.0 links, then
prepares 96 complete snapshots from official Parquet downloads. Add
`--offline` to reproduce the bundle from the same index and cache.
Verify the manifest and every record file against the approved release
inputs before copying the directory to `api/_data/dosm-catalogue/`. Keep
the index, cache, and generated release files out of Git. These entries
are served from the function bundle and require no PostgreSQL bootstrap.

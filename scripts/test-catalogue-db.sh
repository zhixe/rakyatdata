#!/usr/bin/env bash
# Run the initial migration against an isolated, disposable PostgreSQL cluster.
set -euo pipefail

mode="${1:-constraints}"
case "$mode" in
    constraints|sqlx-check) ;;
    *) echo "Unsupported catalogue test mode" >&2; exit 2 ;;
esac
root="$(cd "$(dirname "$0")/.." && pwd)"
pg_bin="${PG_BIN:-/usr/lib/postgresql/18/bin}"
scratch="$(mktemp -d /tmp/rakyatdata-ci.XXXXXXXX)"
trap 'if [[ -f "$scratch/data/postmaster.pid" ]]; then "$pg_bin/pg_ctl" -D "$scratch/data" -m fast -w stop; fi; rm -rf -- "$scratch"' EXIT

mkdir -m 700 "$scratch/socket"
"$pg_bin/initdb" -D "$scratch/data" --no-locale --encoding=UTF8 --auth-local=trust --auth-host=reject
"$pg_bin/pg_ctl" -D "$scratch/data" -l "$scratch/server.log" \
    -o "-c listen_addresses='' -c unix_socket_directories=$scratch/socket -c unix_socket_permissions=0700" \
    -w start

# Discard inherited libpq settings, including PGHOSTADDR and service files.
for name in ${!PG@}; do
    unset "$name"
done
export PGHOST="$scratch/socket"
export PGPORT=5432
export PGUSER="$(id -un)"
export PGDATABASE=postgres

psql=("$pg_bin/psql" -X -v ON_ERROR_STOP=1)
"${psql[@]}" -c 'SELECT version()'
server_version="$("${psql[@]}" -Atc 'SHOW server_version_num')"
if [[ "$server_version" -lt 180000 || "$server_version" -ge 190000 ]]; then
    echo "Expected PostgreSQL major 18" >&2
    exit 1
fi
"${psql[@]}" -c 'CREATE ROLE catalogue_owner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE'
"${psql[@]}" -c 'CREATE ROLE catalogue_untrusted NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE'
"${psql[@]}" -c 'CREATE DATABASE rakyatdata_ci OWNER catalogue_owner'
export PGDATABASE=rakyatdata_ci

# Deliberately permissive defaults in this disposable database only.
# Test the migration's explicit REVOKEs independently of Postgres defaults.
"${psql[@]}" -c 'ALTER DEFAULT PRIVILEGES FOR ROLE catalogue_owner GRANT ALL ON SCHEMAS TO PUBLIC'
"${psql[@]}" -c 'ALTER DEFAULT PRIVILEGES FOR ROLE catalogue_owner GRANT ALL ON TABLES TO PUBLIC'

# DDL runs as the database owner, not the bootstrap superuser.
"${psql[@]}" --single-transaction \
    -c 'SET ROLE catalogue_owner' \
    -f "$root/migrations/202611290001_catalogue.sql"
"${psql[@]}" --single-transaction \
    -c 'SET ROLE catalogue_owner' \
    -f "$root/migrations/202612020001_publication.sql"

# Restore default privileges before fixtures or future migrations.
"${psql[@]}" -c 'ALTER DEFAULT PRIVILEGES FOR ROLE catalogue_owner REVOKE ALL ON SCHEMAS FROM PUBLIC'
"${psql[@]}" -c 'ALTER DEFAULT PRIVILEGES FOR ROLE catalogue_owner REVOKE ALL ON TABLES FROM PUBLIC'
"${psql[@]}" -f "$root/tests/database/catalogue.sql"
"${psql[@]}" -f "$root/tests/database/publication.sql"
remaining="$("${psql[@]}" -Atc "SELECT
    (SELECT count(*) FROM rakyatdata.dataset) +
    (SELECT count(*) FROM rakyatdata.schema_version) +
    (SELECT count(*) FROM rakyatdata.ingestion_job) +
    (SELECT count(*) FROM rakyatdata.ingestion_run) +
    (SELECT count(*) FROM rakyatdata.source_observation) +
    (SELECT count(*) FROM rakyatdata.artifact_blob) +
    (SELECT count(*) FROM rakyatdata.dataset_version) +
    (SELECT count(*) FROM rakyatdata.version_artifact) +
    (SELECT count(*) FROM rakyatdata.quality_report) +
    (SELECT count(*) FROM rakyatdata.current_version) +
    (SELECT count(*) FROM rakyatdata.event_outbox)")"
[[ "$remaining" == 0 ]] || { echo "Fixture rollback failed" >&2; exit 1; }
echo "Catalogue migration, constraints, privileges and fixture rollback passed."

if [[ "$mode" == constraints ]]; then
    exit 0
fi

# Missing or unsafe capability roles must fail before granting access.
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/catalogue-reader.sql"; then
    echo "Missing capability role unexpectedly accepted" >&2
    exit 1
fi
"${psql[@]}" -c 'CREATE ROLE rakyatdata_catalogue_read LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/catalogue-reader.sql"; then
    echo "Unsafe login capability unexpectedly accepted" >&2
    exit 1
fi
"${psql[@]}" -c 'DROP ROLE rakyatdata_catalogue_read'
# Apply the reviewed provisioning SQL using disposable roles only.
"${psql[@]}" -c 'CREATE ROLE rakyatdata_catalogue_read NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'

# A capability role must never acquire privileges through another role.
"${psql[@]}" -c 'GRANT catalogue_owner TO rakyatdata_catalogue_read WITH INHERIT TRUE, SET FALSE, ADMIN FALSE'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/catalogue-reader.sql" >"$scratch/membership-negative.log" 2>&1; then
    echo "Capability role with parent membership unexpectedly accepted" >&2
    exit 1
fi
grep -F 'catalogue capability role must not inherit other roles' "$scratch/membership-negative.log"
"${psql[@]}" -c 'REVOKE catalogue_owner FROM rakyatdata_catalogue_read'

# After removing the synthetic parent membership, verify that the failed
# provisioning attempt did not leave direct catalogue privileges behind.
remaining_privileges="$("${psql[@]}" -Atc "SELECT has_schema_privilege('rakyatdata_catalogue_read', 'rakyatdata', 'USAGE') OR has_any_column_privilege('rakyatdata_catalogue_read', 'rakyatdata.dataset', 'SELECT') OR has_any_column_privilege('rakyatdata_catalogue_read', 'rakyatdata.dataset_agency', 'SELECT')")"
[[ "$remaining_privileges" == f ]] || { echo "Rejected provisioning left catalogue grants" >&2; exit 1; }

"${psql[@]}" -c 'CREATE ROLE catalogue_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT rakyatdata_catalogue_read TO catalogue_reader'
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/catalogue-reader.sql"
# Reapplication must be harmless.
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/catalogue-reader.sql"

# Publication capability guards mirror the reader capability checks above.
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/publication-writer.sql"; then
    echo "Missing publication capability role unexpectedly accepted" >&2
    exit 1
fi
"${psql[@]}" -c 'CREATE ROLE rakyatdata_publication_write LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/publication-writer.sql"; then
    echo "Unsafe publication login capability unexpectedly accepted" >&2
    exit 1
fi
"${psql[@]}" -c 'DROP ROLE rakyatdata_publication_write'
"${psql[@]}" -c 'CREATE ROLE rakyatdata_publication_write NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT catalogue_owner TO rakyatdata_publication_write WITH INHERIT TRUE, SET FALSE, ADMIN FALSE'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/publication-writer.sql" >"$scratch/publication-membership-negative.log" 2>&1; then
    echo "Publication capability parent membership unexpectedly accepted" >&2
    exit 1
fi
grep -F 'publication capability role must not inherit other roles' "$scratch/publication-membership-negative.log"
"${psql[@]}" -c 'REVOKE catalogue_owner FROM rakyatdata_publication_write'
"${psql[@]}" -c 'CREATE ROLE publication_writer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT rakyatdata_publication_write TO publication_writer'
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/publication-writer.sql"
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/publication-writer.sql"
# The lease capability uses the same fail-closed guards as the publication role.
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/job-lease.sql"; then
    echo "Missing lease capability unexpectedly accepted" >&2; exit 1
fi
"${psql[@]}" -c 'CREATE ROLE rakyatdata_job_lease LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/job-lease.sql"; then
    echo "Unsafe lease capability unexpectedly accepted" >&2; exit 1
fi
"${psql[@]}" -c 'DROP ROLE rakyatdata_job_lease'
"${psql[@]}" -c 'CREATE ROLE rakyatdata_job_lease NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT catalogue_owner TO rakyatdata_job_lease WITH INHERIT TRUE, SET FALSE, ADMIN FALSE'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/job-lease.sql" >"$scratch/lease-membership-negative.log" 2>&1; then
    echo "Lease capability parent membership unexpectedly accepted" >&2; exit 1
fi
grep -F 'job lease capability role must not inherit other roles' "$scratch/lease-membership-negative.log"
"${psql[@]}" -c 'REVOKE catalogue_owner FROM rakyatdata_job_lease'
"${psql[@]}" -c 'CREATE ROLE job_leaser LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT rakyatdata_job_lease TO job_leaser'
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/job-lease.sql"
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/job-lease.sql"
# Event reader capability guards and idempotent provisioning.
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/event-reader.sql"; then
    echo "Missing event capability unexpectedly accepted" >&2; exit 1
fi
"${psql[@]}" -c 'CREATE ROLE rakyatdata_event_read LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/event-reader.sql"; then
    echo "Unsafe event capability unexpectedly accepted" >&2; exit 1
fi
"${psql[@]}" -c 'DROP ROLE rakyatdata_event_read'
"${psql[@]}" -c 'CREATE ROLE rakyatdata_event_read NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT catalogue_owner TO rakyatdata_event_read WITH INHERIT TRUE, SET FALSE, ADMIN FALSE'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/event-reader.sql" >"$scratch/event-membership-negative.log" 2>&1; then
    echo "Event capability parent membership unexpectedly accepted" >&2; exit 1
fi
grep -F 'event reader capability role must not inherit other roles' "$scratch/event-membership-negative.log"
"${psql[@]}" -c 'REVOKE catalogue_owner FROM rakyatdata_event_read'
"${psql[@]}" -c 'CREATE ROLE event_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT rakyatdata_event_read TO event_reader'
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/event-reader.sql"
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/event-reader.sql"
# PostgreSQL checks table privileges while describing statements, so query
# preparation uses a disposable login holding exactly the two capabilities.
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/snapshot-reader.sql"; then
    echo "Missing snapshot capability unexpectedly accepted" >&2; exit 1
fi
"${psql[@]}" -c 'CREATE ROLE rakyatdata_snapshot_read LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/snapshot-reader.sql"; then
    echo "Unsafe snapshot login capability unexpectedly accepted" >&2; exit 1
fi
"${psql[@]}" -c 'DROP ROLE rakyatdata_snapshot_read'
"${psql[@]}" -c 'CREATE ROLE rakyatdata_snapshot_read NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT catalogue_owner TO rakyatdata_snapshot_read WITH INHERIT TRUE, SET FALSE, ADMIN FALSE'
if "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/snapshot-reader.sql" >"$scratch/snapshot-membership-negative.log" 2>&1; then
    echo "Snapshot capability parent membership unexpectedly accepted" >&2; exit 1
fi
grep -F 'snapshot capability role must not inherit other roles' "$scratch/snapshot-membership-negative.log"
"${psql[@]}" -c 'REVOKE catalogue_owner FROM rakyatdata_snapshot_read'
"${psql[@]}" -c 'CREATE ROLE snapshot_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT rakyatdata_snapshot_read TO snapshot_reader'
"${psql[@]}" -c 'GRANT rakyatdata_catalogue_read TO snapshot_reader'
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/snapshot-reader.sql"
"${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/provisioning/snapshot-reader.sql"
"${psql[@]}" -c 'CREATE ROLE sqlx_describe LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE INHERIT NOREPLICATION NOBYPASSRLS'
"${psql[@]}" -c 'GRANT rakyatdata_catalogue_read, rakyatdata_publication_write, rakyatdata_job_lease, rakyatdata_event_read TO sqlx_describe'
# Only the disposable cluster receives synthetic data.
"${psql[@]}" -f "$root/tests/database/sqlx-catalogue.sql"
"${psql[@]}" -f "$root/tests/database/sqlx-publication.sql"
cd "$root"
export RAKYATDATA_TEST_SOCKET="$PGHOST"
# Explicit socket host overrides TCP; trust is confined to the private socket.
export DATABASE_URL="postgresql://sqlx_describe@localhost/rakyatdata_ci?host=$PGHOST&sslmode=disable"
unset SQLX_OFFLINE_DIR
export SQLX_OFFLINE=false

cargo sqlx prepare --check --workspace -- --locked --all-targets --all-features

export SQLX_OFFLINE=true
cargo build --locked --offline -p rakyatdata-api
export RAKYATDATA_TEST_API="${CARGO_TARGET_DIR:-$root/target}/debug/rakyatdata-api"
cargo test --locked --offline -p rakyatdata-metadata --test catalogue -- --ignored
cargo test --locked --offline -p rakyatdata-metadata --test publication -- --ignored --test-threads=1
"${psql[@]}" -f "$root/tests/database/sqlx-job-lease.sql"
cargo test --locked --offline -p rakyatdata-metadata --test job_lease -- --ignored --test-threads=1
"${psql[@]}" -f "$root/tests/database/sqlx-event-outbox.sql"
cargo test --locked --offline -p rakyatdata-metadata --test event_outbox -- --ignored --test-threads=1

# Ensure online preparation and locked tests do not modify reviewed artifacts.
git diff --exit-code -- Cargo.lock .sqlx
if [[ -n "$(git status --porcelain --untracked-files=all -- Cargo.lock .sqlx)" ]]; then
    echo "Unexpected change to committed lockfile or query metadata" >&2
    exit 1
fi

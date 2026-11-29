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

# Restore default privileges before fixtures or future migrations.
"${psql[@]}" -c 'ALTER DEFAULT PRIVILEGES FOR ROLE catalogue_owner REVOKE ALL ON SCHEMAS FROM PUBLIC'
"${psql[@]}" -c 'ALTER DEFAULT PRIVILEGES FOR ROLE catalogue_owner REVOKE ALL ON TABLES FROM PUBLIC'
"${psql[@]}" -f "$root/tests/database/catalogue.sql"
remaining="$("${psql[@]}" -Atc 'SELECT count(*) FROM rakyatdata.dataset')"
[[ "$remaining" == 0 ]] || { echo "Fixture rollback failed" >&2; exit 1; }
echo "Catalogue migration, constraints, privileges and fixture rollback passed."

if [[ "$mode" == constraints ]]; then
    exit 0
fi

# Exercise the same reviewed grants intended for later environment provisioning.
# Only this disposable cluster receives a passwordless synthetic login.
"${psql[@]}" -c 'CREATE ROLE rakyatdata_catalogue_read NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT'
"${psql[@]}" -c 'CREATE ROLE catalogue_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT'
"${psql[@]}" -c 'GRANT rakyatdata_catalogue_read TO catalogue_reader WITH INHERIT TRUE, SET FALSE, ADMIN FALSE'

provision_reader() {
    "${psql[@]}" -c 'SET ROLE catalogue_owner' -f "$root/scripts/provision-catalogue-reader.sql"
}

# Reapplication must be safe and must not broaden privileges.
provision_reader
provision_reader

# A broader pre-existing grant must cause a deliberate failure, not be ignored.
"${psql[@]}" -c 'SET ROLE catalogue_owner' -c 'GRANT SELECT ON rakyatdata.source TO rakyatdata_catalogue_read'
if provision_reader >"$scratch/provision-negative.log" 2>&1; then
    echo "Unexpected success with excessive source privileges" >&2
    exit 1
fi
grep -F 'Excessive catalogue relation privileges' "$scratch/provision-negative.log"
"${psql[@]}" -c 'SET ROLE catalogue_owner' -c 'REVOKE SELECT ON rakyatdata.source FROM rakyatdata_catalogue_read'
provision_reader

# Seed synthetic data only after applying and checking the actual read policy.
"${psql[@]}" -f "$root/tests/database/sqlx-catalogue.sql"
cd "$root"
export RAKYATDATA_TEST_SOCKET="$PGHOST"
# Explicit socket host overrides TCP; trust is confined to the private socket.
export DATABASE_URL="postgresql://catalogue_reader@localhost/rakyatdata_ci?host=$PGHOST&sslmode=disable"
unset SQLX_OFFLINE_DIR
export SQLX_OFFLINE=false

cargo sqlx prepare --check --workspace -- --locked --all-targets --all-features

export SQLX_OFFLINE=true
cargo test --locked --offline -p rakyatdata-metadata --test catalogue -- --ignored

# Ensure online preparation and locked tests do not modify reviewed artifacts.
git diff --exit-code -- Cargo.lock .sqlx
if [[ -n "$(git status --porcelain --untracked-files=all -- Cargo.lock .sqlx)" ]]; then
    echo "Unexpected change to committed lockfile or query metadata" >&2
    exit 1
fi

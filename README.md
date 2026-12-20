# RakyatData

**Data Negara, Untuk Rakyat.** · National data, for everyone.

An independent open-source initiative to unify official Malaysian open data through a Rust-powered, standardized and versioned API.

> Status: local DEV. The default catalogue and agency endpoints run on loopback with fixture data. RakyatData is an independent project.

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

## Run the synthetic catalogue API

Start the server from the RakyatData repository root:

```sh
cargo run --locked -p rakyatdata-api
```

Check liveness and try the catalogue routes in a second terminal:

```sh
curl http://127.0.0.1:3000/health
curl 'http://127.0.0.1:3000/v1/datasets?agency_id=synthetic_agency&enabled=false&limit=1'
curl http://127.0.0.1:3000/v1/datasets/synthetic_catalogue
curl http://127.0.0.1:3000/v1/agencies
curl http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/freshness
curl -i http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/versions
curl -i http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/schema
curl -i http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/quality
curl -i http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/records
curl -i 'http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/exports?version=synthetic_snapshot'
curl -i 'http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/download?format=csv'
```

Use `-- --port <port>` to change the port. The server always binds to `127.0.0.1`.
`GET /health` reports process liveness with `{"status":"ok"}`. It answers
without credentials and does not check the catalogue, database, or upstream
sources.
A known fixture returns dataset metadata with a null current version. The list
accepts optional `agency_id` and `enabled` filters. Agency IDs are matched
exactly, must be nonblank, and can be up to 128 bytes. The `limit` parameter
defaults to 100 and accepts values from 1 through 1000. A filter with no matches
returns an empty list. The synthetic collection fits on one page, so
`next_cursor` is null. Invalid or duplicate query parameters, including any
supplied cursor, return HTTP 400. Malformed and unknown dataset IDs return
HTTP 400 and 404, respectively. The agency list resolves the synthetic agency
ID to its display name. It accepts the same `limit` range and returns a null
next cursor. The synthetic dataset has never been retrieved or published, so
its freshness status is `unknown` and both timestamps are null. The dataset
remains discoverable. Its versions, schema, quality and records routes return
`403 DATASET_DISABLED`, including on conditional requests. Versions and records
accept the same `limit` range and reject cursors. Schema, quality and records
accept an optional opaque `version` ID. The DEV records route rejects
`filters` and `sort` parameters. Export discovery requires a `version`. The
download alias accepts an optional `version` and a `format` of `csv`,
`parquet` (the default), or `ndjson`. Both return `403 DATASET_DISABLED`
for the disabled fixture, including requests with range or conditional headers.
The default server has no readable snapshot or export storage.
An unavailable reader or invalid dataset metadata
returns a redacted HTTP 503. Responses use
`Cache-Control: no-store` and include a request ID.
This DEV slice uses the dataset, agency, freshness and problem shapes from the
[draft contract](contracts/openapi.yaml). Hosted authentication, rate limiting,
database access and live data connectors remain future work.

### Try a synthetic record

Launch a second loopback server with a readable, in-memory snapshot:

```sh
cargo run --locked -p rakyatdata-api -- --port 3001 --synthetic-records
curl 'http://127.0.0.1:3001/v1/datasets/synthetic_catalogue/records?version=synthetic_records_v1'
```

The snapshot contains one generated record under CC0-1.0. Omit `version` to
read the current snapshot. The opt-in requires no external services.

List the available version before pinning a record request:

```sh
curl -i 'http://127.0.0.1:3001/v1/datasets/synthetic_catalogue/versions?limit=1'
```

The single page contains the same manifest as the pinned manifest endpoint and
has a null `next_cursor`. The response uses `no-store` and a strong ETag.
Sending that ETag in `If-None-Match` returns a bodyless `304`.

Discover the CSV revision and download the same pinned snapshot:

```sh
curl 'http://127.0.0.1:3001/v1/datasets/synthetic_catalogue/exports?version=synthetic_records_v1'
curl -L 'http://127.0.0.1:3001/v1/datasets/synthetic_catalogue/download?version=synthetic_records_v1&format=csv'
```

Discovery includes the CSV SHA-256 and byte length. The download redirects to a
revision URL with a strong ETag. CSV is the only generated export in this
profile, so send `format=csv` explicitly. The artifact is kept in memory.
Responses use `no-store`. The CSV revision links to its version manifest, which
identifies the source, license and logical schema fingerprint:

```sh
curl 'http://127.0.0.1:3001/v1/datasets/synthetic_catalogue/manifest?version=synthetic_records_v1'
curl 'http://127.0.0.1:3001/v1/datasets/synthetic_catalogue/schema?version=synthetic_records_v1'
```

The manifest requires a version. The schema also supports the current version
when `version` is omitted. Its fingerprint is the SHA-256 of the compact
canonical JSON object containing the ordered `fields` array, with object keys
sorted lexicographically. The manifest timestamps date the synthetic fixture's
publication to the repository. Its source publication time is unknown.

### Query the persisted synthetic fixture

On Unix, the separate persisted profile reads the published
`verified_storage_dataset` using a PostgreSQL Unix socket and a private artifact
directory. Its API exposes `/health` and
`/v1/datasets/verified_storage_dataset/records`. The existing synthetic profile
provides catalogue, schema, manifest, and export routes.

Set `RAKYATDATA_DB_SOCKET` to the absolute Unix socket directory,
`RAKYATDATA_DB_NAME` to the database name, `RAKYATDATA_DB_USER` to a login
with both the catalogue and snapshot read capabilities, and
`RAKYATDATA_ARTIFACT_DIR` to the absolute private store directory. The profile
expects a previously published synthetic snapshot with one artifact and one
record, with UTF-8 `id` and `title_en` fields. Start it with:

```sh
cargo run --locked -p rakyatdata-api -- --port 3002 --persisted-records
curl 'http://127.0.0.1:3002/v1/datasets/verified_storage_dataset/records'
```

The socket and artifact directory must be accessible to the process. The
disposable PostgreSQL test harness creates and publishes its own fixture.

The persisted profile also serves a committed national blood donations snapshot
when its catalogue row is enabled in the disposable database and its normalized
artifact is in the configured store. The application registry keeps the source
disabled by default. For an enabled fixture, read a page over loopback:

```sh
curl 'http://127.0.0.1:3002/v1/datasets/blood_donations/records?limit=100'
```

Records contain `date`, `blood_type`, and `donations`, sorted by date and group.
The default limit is 100 and the maximum is 1000. Send the returned `next_cursor`
unchanged to continue. An optional `version` pins the read to the current
committed version. A cursor for a different version receives `409`. Restart the
read to select the new version. The response carries source and license
attribution. National counts reflect participating reporting sites, as described
in the [government data registry](docs/government-data-registry.md).

### Validate an official dataset file locally

Download the national Parquet file from the [Ministry of Health catalogue](https://data.moh.gov.my/data-catalogue/blood_donations)
and pass the local file to the offline validator:

```sh
cargo run --locked -p rakyatdata-sources --bin validate-blood-donations -- path/to/blood_donations.parquet
```

The command reports the row count, date range, and blood groups after checking
the complete file. It accepts up to 8 MiB of input, a 1 MiB Parquet footer,
32 MiB of declared uncompressed data, 256 row groups, and 200,000 rows. Use it
with trusted local inputs. The published data covers the collection sites in
the ministry's reporting system. See the
[government data registry](docs/government-data-registry.md) for attribution
and source coverage.

### Prepare a versioned snapshot locally

Use the same trusted source file to create a normalized Parquet file and print
its snapshot receipt as JSON:

```sh
cargo run --locked -p rakyatdata-sources --bin prepare-blood-donations -- path/to/blood_donations.parquet path/to/normalized.parquet
```

Choose a new output filename in an existing directory on a filesystem that
supports hard links. The command sorts the validated rows by date and blood
group, then installs the completed file. The receipt includes the logical
version, source attribution, row count, and SHA-256 digests for both files.
Equivalent rows produce the same version and normalized bytes with the locked
encoder. The receipt and file are a candidate for a later publication transaction.

## Synthetic staging on Vercel and Neon

The Unix function in `api/staging.rs` serves `/health` and
`/v1/datasets/verified_storage_dataset/records`. It returns the bundled
synthetic row only after the restricted reader resolves a matching committed
artifact receipt. The records endpoint accepts the existing `version` and
`limit` parameters. Its single page has a null next cursor.

Provision a dedicated `rakyatdata_staging` database on Neon Free and a personal,
non-commercial Vercel Hobby project only after owner approval. Apply the
repository migrations as the database owner through Neon's direct endpoint.
Run `provisioning/staging-synthetic.sql` in that database. It commits the
synthetic receipt and limits activation to the synthetic dataset.

Create the reader and capability roles in `psql`. Replace the password
placeholder with a strong throwaway password and keep the role set to `NOLOGIN`
until the Neon Console generates its real password.

```sql
CREATE ROLE rakyatdata_catalogue_read NOLOGIN;
CREATE ROLE rakyatdata_snapshot_read NOLOGIN;
CREATE ROLE snapshot_reader NOLOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    PASSWORD '<throwaway_password>';
REVOKE TEMPORARY ON DATABASE rakyatdata_staging FROM PUBLIC;
GRANT CONNECT ON DATABASE rakyatdata_staging TO snapshot_reader;
GRANT rakyatdata_catalogue_read, rakyatdata_snapshot_read TO snapshot_reader
    WITH INHERIT TRUE, SET FALSE;
ALTER ROLE snapshot_reader IN DATABASE rakyatdata_staging SET default_transaction_read_only = on;
```

Run `provisioning/catalogue-reader.sql` and `provisioning/snapshot-reader.sql`
as the schema owner. [Reset the reader password in the Neon Console](https://neon.com/docs/manage/roles#create-a-restricted-role-without-exposing-its-password),
then enable it with `ALTER ROLE snapshot_reader LOGIN;`. Keep the owner
credentials outside Vercel. Set
`RAKYATDATA_STAGING_DATABASE_URL` only in the staging environment to the
restricted reader's pooled Neon DSN. It must name `rakyatdata_staging`, use the
`snapshot_reader` login, and use Neon's `-pooler` hostname. Set the DSN query to
`?sslmode=verify-full` as the sole query option. The function enforces certificate
and hostname verification on every connection.

```sh
SQLX_OFFLINE=true cargo build --locked --bin staging
cargo test --locked -p rakyatdata-api --features staging
```

After the approved staging deployment, check `/health`, then read
`/v1/datasets/verified_storage_dataset/records?version=synthetic_records_v1&limit=1`.
The staging proof uses Vercel Hobby and Neon Free without trials or paid add-ons.

## DEV checks

Both Rust toolchain jobs verify rejected startup options and exercise the
default catalogue and in-memory synthetic profiles over loopback. To run those
checks from the RakyatData repository root:

```sh
cargo build --locked -p rakyatdata-api
python scripts/test-api-http.py target/debug/rakyatdata-api
```

On Windows, use `target/debug/rakyatdata-api.exe`. The smoke check chooses a free
loopback port and stops the server when it finishes.

The PostgreSQL 18 CI job exercises the Unix persisted profile. To run the same
check on Unix with PostgreSQL 18 and the matching SQLx CLI installed, use
`bash scripts/test-catalogue-db.sh sqlx-check`. The harness starts a disposable
database and publishes the synthetic fixture before testing the API over loopback.

Install the toolchain specified in `rust-toolchain.toml` using rustup. From the workspace root, run `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`, `cargo test --locked --workspace --all-features`, and `cargo doc --locked --workspace --no-deps`. See [workspace acceptance](docs/dev-workspace.md) for CI and the TLS policy. No live services or source credentials are required.

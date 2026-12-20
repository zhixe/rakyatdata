# RakyatData

**Data Negara, Untuk Rakyat.** · National data, for everyone.

RakyatData is an independent open-source project that builds a versioned API for
Malaysia's official open data. The aim is for each record to tell you who
published it, where it came from, and which snapshot you read.

**You can run the API locally today.** The hosted Vercel and Neon preview
requires sign-in and serves one synthetic dataset. A public API is still
pending. For official data, visit the publishers in the
[dataset registry](contracts/dataset-registry.json).

[Run your first query](#run-your-first-query) ·
[Look up a route](#endpoint-reference) ·
[Find the original data](#find-the-original-data) ·
[Maintainer setup](#maintainer-setup)

## Run your first query

Install [Rust with rustup](https://rustup.rs/) and Git. The repository pins
the Rust toolchain in [rust-toolchain.toml](rust-toolchain.toml). If you
already have the `dev` checkout, start in that directory.

```sh
git clone --branch dev https://github.com/zhixe/rakyatdata.git
cd rakyatdata
cargo run --locked -p rakyatdata-api -- --synthetic-records
```

Keep the server running. In a second terminal, run these commands. In Windows
PowerShell, use `curl.exe` in place of `curl`.

```sh
curl http://127.0.0.1:3000/health
curl 'http://127.0.0.1:3000/v1/datasets?enabled=true'
curl 'http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/records?version=synthetic_records_v1&limit=1'
```

Health returns `{"status":"ok"}`. The catalogue lists `synthetic_catalogue`
as enabled. The records response includes this row and its provenance.

```json
{"id":"fixture_a","title_en":"Synthetic A"}
```

Download the same version as a CSV. The `-L` flag follows the redirect to the
exact export revision.

```sh
curl -L 'http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/download?version=synthetic_records_v1&format=csv' -o synthetic.csv
```

Omit `--synthetic-records` to run the default catalogue with a disabled
fixture. It still shows dataset metadata, and data routes return
`403 DATASET_DISABLED`. Use `-- --port 3001 --synthetic-records` if port 3000
is busy. The server binds to `127.0.0.1`.

## Endpoint reference

These `GET` routes are registered by the local catalogue and in-memory
synthetic profiles. Path values in braces are required. Query parameters are
optional unless marked **required**.

| Path | Query parameters | What you get |
| --- | --- | --- |
| `/health` | None | Process liveness |
| `/v1/agencies` | `limit` | Agency IDs and names |
| `/v1/datasets` | `limit`, `agency_id`, `enabled` | Datasets filtered by exact agency ID or by enabled status (`true` or `false`) |
| `/v1/datasets/{id}` | None | Dataset metadata and source URL |
| `/v1/datasets/{id}/freshness` | None | Freshness status and timestamps |
| `/v1/datasets/{id}/versions` | `limit` | Available snapshot versions |
| `/v1/datasets/{id}/schema` | `version` | Fields, types, and schema fingerprint |
| `/v1/datasets/{id}/manifest` | `version` **required** | Snapshot identity and provenance |
| `/v1/datasets/{id}/quality` | `version` | Error response until quality reports are implemented |
| `/v1/datasets/{id}/records` | `version`, `limit` | Rows and source metadata |
| `/v1/datasets/{id}/exports` | `version` **required** | Export revision, byte length, and SHA-256 |
| `/v1/datasets/{id}/exports/{revision}` | None | Bytes for that export revision |
| `/v1/datasets/{id}/download` | `version`, `format` | Redirect to the export revision. Use `format=csv` for the synthetic snapshot. |

`limit` defaults to 100 and accepts 1 through 1000. Where supported, omit
`version` for the current snapshot. The in-memory fixture has one page and
returns `next_cursor: null`. This profile rejects `cursor`, `filters`, and
`sort` on records requests. Send `If-None-Match` on versions, schema, manifest,
or export revision reads to revalidate a stored response.

The hosted preview serves `/health` and
`/v1/datasets/verified_storage_dataset/records`. The records route accepts
optional `version` and `limit`. Use `synthetic_records_v1` to pin the read.
Open the preview URL provided to you and sign in to Vercel. Requests for live
dataset records return `404`.

The Unix persisted profile also exposes health and records. National blood
donations pagination was verified locally in disposable PostgreSQL. Use the
returned `next_cursor` unchanged to read the next page. Public prices,
GraphQL, and WebSocket events are still proposals. See the
[draft OpenAPI contract](contracts/openapi.yaml),
[GraphQL schema](contracts/schema.graphql), and
[WebSocket contract](contracts/asyncapi.yaml) for the planned interfaces.

## Find the original data

Start with the [dataset registry](contracts/dataset-registry.json).
`source` links to the publisher's catalogue page. `access` points to the
upstream download or API. Check `publisher`, `license`, and `enabled` before
using a listed dataset.

| Dataset | Where the data originates | RakyatData status |
| --- | --- | --- |
| National blood donations | [Ministry of Health Malaysia and National Blood Centre](https://data.moh.gov.my/data-catalogue/blood_donations) | A December 2026 snapshot with 38,280 rows passed local API readback. Hosted access is pending. |
| PriceCatcher | [KPDN and DOSM price observations](https://data.gov.my/data-catalogue/pricecatcher) | Historical files and lookups have been profiled. API access is pending. |
| Weather forecasts and warnings | [MET Malaysia weather API](https://developer.data.gov.my/realtime-api/weather.en) | Sample responses have been profiled. API access is pending. |

In a records response, look for `metadata.source`, `metadata.publisher`,
`metadata.license`, and `metadata.version_id`. Keep those fields with your
results so someone else can find the same source and snapshot. The synthetic
fixture points to `example.invalid`.

## Maintainer setup

<details>
<summary>Persisted PostgreSQL, offline imports, and staging provisioning</summary>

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

### Provision a synthetic preview on Vercel and Neon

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

To verify a staging deployment, check `/health`, then read
`/v1/datasets/verified_storage_dataset/records?version=synthetic_records_v1&limit=1`.
The staging proof uses Vercel Hobby and Neon Free without trials or paid add-ons.

</details>

## Contribute and verify

See the [engineering blueprint](docs/system-architecture.md) for architecture
and the [contribution guide](CONTRIBUTING.md) for development and promotion.
Report vulnerabilities through the [security policy](SECURITY.md). RakyatData
code is licensed under [Apache-2.0](LICENSE). Each source dataset keeps its
own license.

### Run the DEV checks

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

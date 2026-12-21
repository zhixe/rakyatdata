# RakyatData

**Data Negara, Untuk Rakyat.**

A Rust gateway for Malaysia's official open data, with versioned snapshots.

## Query the official catalogue

Set `BASE_URL` to your RakyatData deployment. Discover official dataset IDs,
then use an ID in a record query.

```sh
curl -fsS "$BASE_URL/data-catalogue?id=datasets&limit=400"
curl -fsS "$BASE_URL/data-catalogue?id=fuelprice&limit=5"
```

The gateway forwards these queries to Malaysia's official API. For filters,
sorting, and rate limits, see the [API guide](docs/api-contracts.md).

## Quickstart

Install [Rust with rustup](https://rustup.rs/), then start the API with its
built-in test dataset.

```sh
git clone https://github.com/zhixe/rakyatdata.git
cd rakyatdata
cargo run --locked -p rakyatdata-api -- --synthetic-records
```

In a second terminal, query the catalogue, read a pinned snapshot, or save it
as CSV. In Windows PowerShell, use `curl.exe`.

```sh
curl http://127.0.0.1:3000/v1/datasets
curl 'http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/records?version=synthetic_records_v1'
curl -L 'http://127.0.0.1:3000/v1/datasets/synthetic_catalogue/download?version=synthetic_records_v1&format=csv' -o synthetic.csv
```

The API listens on `127.0.0.1:3000`. Use `--port 3001` after
`--synthetic-records` to use a different port.

## Local API

All routes use `GET`. Values in braces are required path parameters.

| Path | Query parameters |
| --- | --- |
| `/health` | None |
| `/v1/agencies` | `limit` |
| `/v1/datasets` | `limit`, `agency_id`, `enabled` |
| `/v1/datasets/{id}` | None |
| `/v1/datasets/{id}/freshness` | None |
| `/v1/datasets/{id}/versions` | `limit` |
| `/v1/datasets/{id}/schema` | `version` |
| `/v1/datasets/{id}/manifest` | `version` (required) |
| `/v1/datasets/{id}/quality` | `version`. The local test dataset returns `503` when enabled. |
| `/v1/datasets/{id}/records` | `version`, `limit` |
| `/v1/datasets/{id}/exports` | `version` (required) |
| `/v1/datasets/{id}/exports/{revision}` | None |
| `/v1/datasets/{id}/download` | `version`, `format`. Use `format=csv` for the test dataset. |

`limit` accepts 1–1000 and defaults to 100. Omit an optional `version` to read
the current snapshot. Use `If-None-Match` with the ETag from a version list,
schema, manifest, or export revision. See the
[OpenAPI contract](contracts/openapi.yaml) for the wider API specification.

## Data sources

Look up a dataset ID in the [registry](contracts/dataset-registry.json).
`source` is the publisher's page and `access` is the download URL or upstream
API. The registry also lists the publisher and license.

To cite records, keep `metadata.source`, `metadata.publisher`,
`metadata.license`, and `metadata.version_id` with your results.

See the [API guide](docs/api-contracts.md) for public requests and pagination,
and the [source directory](docs/source-registry.md) for publisher links.

## Development

See the [contribution guide](CONTRIBUTING.md) and
[workspace setup](docs/dev-workspace.md). Report security issues as described
in the [security policy](SECURITY.md).

```sh
cargo build --locked -p rakyatdata-api
python scripts/test-api-http.py target/debug/rakyatdata-api
```

On Windows, use `target/debug/rakyatdata-api.exe`. See the
[PostgreSQL integration checks](docs/publication-transaction-dev.md) to test
the Unix persisted profile.

<details>
<summary>Staging database setup</summary>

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

The protected preview serves `/health` and
`/v1/datasets/verified_storage_dataset/records`.

</details>

The code is licensed under [Apache-2.0](LICENSE). Datasets retain their own licenses.

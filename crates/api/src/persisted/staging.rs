use std::time::Duration;

use axum::{
    Router,
    extract::{
        Path, Query, RawQuery, State,
        rejection::{PathRejection, QueryRejection},
    },
    response::Response,
    routing::get,
};
use bytes::Bytes;
use rakyatdata_core::domain::DatasetId;
use sha2::{Digest, Sha256};
use sqlx::{
    ConnectOptions, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};
use url::Url;

use super::{
    Page, PersistedRecordQuery, SYNTHETIC_DATASET, decode_record, parse_records,
    read_synthetic_receipt,
};
use crate::{ApiError, health, next_request_id, problem, respond};

const PARQUET: &[u8] = include_bytes!("../../fixtures/staging.parquet");
const VERSION: &str = "synthetic_records_v1";
const SOURCE: &str = "https://example.invalid/verified-storage";
const PUBLISHER: &str = "Synthetic publisher";
const LICENSE: &str = "CC0-1.0";
const READER: &str = "snapshot_reader";
const STAGING_DATABASE: &str = "rakyatdata_staging";

#[derive(Clone)]
struct HostedSynthetic {
    database: Option<PgPool>,
}

/// Build the synthetic-only hosted router with a dedicated Neon reader URL.
///
/// Missing or invalid connection settings leave liveness available and return
/// a redacted error on the synthetic records route.
pub fn staging_router(database_url: Option<&str>) -> Router {
    let database = database_url.and_then(neon_options).map(read_pool);
    hosted_router(HostedSynthetic { database })
}

fn hosted_router(state: HostedSynthetic) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/datasets/{id}/records", get(records))
        .fallback(|| async { problem(ApiError::NotFound, &next_request_id()) })
        .with_state(state)
}

async fn records(
    State(state): State<HostedSynthetic>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<PersistedRecordQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let (id, query) = match parse_records(path, raw, query) {
        Ok(parsed) => parsed,
        Err(error) => return problem(error, &request_id),
    };
    if query.cursor.is_some() {
        return problem(
            ApiError::InvalidRequest("Invalid record query"),
            &request_id,
        );
    }
    if DatasetId::new(&id).is_err() {
        return problem(
            ApiError::InvalidRequest("Invalid dataset identifier"),
            &request_id,
        );
    }
    if id != SYNTHETIC_DATASET {
        return problem(ApiError::NotFound, &request_id);
    }
    respond(
        staged_page(state.database.as_ref(), query.version.as_deref()).await,
        &request_id,
    )
}

async fn staged_page(pool: Option<&PgPool>, version: Option<&str>) -> Result<Page, ApiError> {
    let pool = pool.ok_or(ApiError::Unavailable)?;
    let (artifact, metadata) = read_synthetic_receipt(pool, SYNTHETIC_DATASET, version).await?;
    if metadata.version_id != VERSION
        || metadata.source != SOURCE
        || metadata.publisher != PUBLISHER
        || metadata.license != LICENSE
    {
        return Err(ApiError::Unavailable);
    }
    let record = decode_bundle(artifact, PARQUET)?;
    Ok(Page {
        data: vec![record],
        next_cursor: None,
        metadata,
    })
}

fn decode_bundle(
    expected: rakyatdata_artifacts::Artifact,
    bytes: &'static [u8],
) -> Result<super::Record, ApiError> {
    if expected.size_bytes != bytes.len() as u64
        || expected.sha256 != <[u8; 32]>::from(Sha256::digest(bytes))
    {
        return Err(ApiError::Unavailable);
    }
    decode_record(Bytes::from_static(bytes))
}

fn neon_options(value: &str) -> Option<PgConnectOptions> {
    neon_reader_options(value, STAGING_DATABASE, READER)
}

pub(super) fn neon_reader_options(
    value: &str,
    database: &str,
    reader: &str,
) -> Option<PgConnectOptions> {
    let url = Url::parse(value).ok()?;
    let host = url.host_str()?;
    let (endpoint, _) = host.split_once('.')?;
    if !matches!(url.scheme(), "postgres" | "postgresql")
        || !host.ends_with(".neon.tech")
        || !endpoint.starts_with("ep-")
        || !endpoint.ends_with("-pooler")
        || !host.split('.').all(|label| {
            !label.is_empty()
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
        || url.port().is_some_and(|port| port != 5432)
        || url.username() != reader
        || url.fragment().is_some()
    {
        return None;
    }
    if let Some(query) = url.query()
        && !matches!(query, "sslmode=require" | "sslmode=verify-full")
    {
        return None;
    }
    if url.path().strip_prefix('/')? != database {
        return None;
    }
    let password = percent_encoding::percent_decode_str(url.password()?)
        .decode_utf8()
        .ok()?;
    if password.is_empty() || password.contains('\0') {
        return None;
    }
    // SQLx otherwise reads these settings before its typed setters are applied.
    if [
        "PGHOSTADDR",
        "PGSSLROOTCERT",
        "PGSSLCERT",
        "PGSSLKEY",
        "PGOPTIONS",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some())
    {
        return None;
    }
    Some(connection_options(host, 5432, database, &password).username(reader))
}

fn connection_options(host: &str, port: u16, database: &str, password: &str) -> PgConnectOptions {
    PgConnectOptions::new_without_pgpass()
        .host(host)
        .port(port)
        .username(READER)
        .password(password)
        .database(database)
        .ssl_mode(PgSslMode::VerifyFull)
        .statement_cache_capacity(0)
        .disable_statement_logging()
}

pub(super) fn read_pool(options: PgConnectOptions) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(5))
        .idle_timeout(Duration::from_secs(20))
        .connect_lazy_with(options)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use rakyatdata_artifacts::Artifact;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    const RECORDS: &str = "/v1/datasets/verified_storage_dataset/records";

    async fn get(app: &Router, path: &str, status: StatusCode) -> Value {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert!(response.headers().contains_key("x-request-id"));
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap()
    }

    #[test]
    fn accepts_only_a_dedicated_neon_pooler_and_never_downgrades_tls() {
        let allowed = "postgresql://snapshot_reader:fixture%40password@ep-example-pooler.us-east-2.aws.neon.tech/rakyatdata_staging?sslmode=require";
        let options = neon_options(allowed).unwrap();
        assert!(matches!(options.get_ssl_mode(), PgSslMode::VerifyFull));
        assert_eq!(
            options.get_host(),
            "ep-example-pooler.us-east-2.aws.neon.tech"
        );
        assert_eq!(options.get_database(), Some("rakyatdata_staging"));
        assert_eq!(options.get_username(), READER);
        for url in [
            allowed.replace("snapshot_reader", "neondb_owner"),
            allowed.replace("-pooler", ""),
            allowed.replace("/rakyatdata_staging", "/neondb"),
            allowed.replace(".neon.tech", ".neon.tech.example.invalid"),
            allowed.replace("sslmode=require", "sslmode=disable"),
            allowed.replace("sslmode=require", "sslmode=verify-full&host=localhost"),
            allowed.replace("sslmode=require", "sslmode=require&channel_binding=require"),
            allowed.replace(
                "sslmode=require",
                "sslmode=verify-full&sslrootcert=%2Ftmp%2Fca",
            ),
            allowed.replace("sslmode=require", "user=neondb_owner"),
        ] {
            assert!(neon_options(&url).is_none());
        }
    }

    #[test]
    fn verifies_the_bundled_receipt_before_decoding() {
        let expected = Artifact {
            sha256: Sha256::digest(PARQUET).into(),
            size_bytes: PARQUET.len() as u64,
        };
        let row = decode_bundle(expected, PARQUET).ok().unwrap();
        assert_eq!(
            (row.id.as_str(), row.title_en.as_str()),
            ("fixture_a", "Synthetic A")
        );
        assert!(matches!(
            decode_bundle(
                Artifact {
                    sha256: [0; 32],
                    ..expected
                },
                PARQUET
            ),
            Err(ApiError::Unavailable)
        ));
        assert!(matches!(
            decode_bundle(
                Artifact {
                    size_bytes: 1,
                    ..expected
                },
                PARQUET
            ),
            Err(ApiError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn hosted_http_wiring_preserves_scope_and_redaction_without_a_database() {
        let staging = staging_router(Some("private_invalid_dsn"));
        assert_eq!(
            get(&staging, "/health", StatusCode::OK).await,
            json!({"status": "ok"})
        );
        for path in [
            "/v1/datasets/blood_donations/records",
            "/v1/datasets",
            "/api/staging",
        ] {
            assert_eq!(
                get(&staging, path, StatusCode::NOT_FOUND).await["code"],
                "NOT_FOUND"
            );
        }
        for query in ["limit=0", "limit=1001", "cursor=1", "limit=1&limit=2"] {
            assert_eq!(
                get(
                    &staging,
                    &format!("{RECORDS}?{query}"),
                    StatusCode::BAD_REQUEST
                )
                .await["code"],
                "INVALID_REQUEST"
            );
        }
        let unavailable = get(&staging, RECORDS, StatusCode::SERVICE_UNAVAILABLE).await;
        assert_eq!(unavailable["code"], "UNAVAILABLE");
        assert!(!unavailable.to_string().contains("private_invalid_dsn"));
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL fixture and explicit test CA"]
    async fn disposable_postgres_requires_verified_tls_and_serves_bundle() {
        let port = std::env::var("RAKYATDATA_TEST_STAGING_TLS_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let ca = std::env::var_os("RAKYATDATA_TEST_STAGING_TLS_CA").unwrap();
        let password = std::env::var("RAKYATDATA_TEST_STAGING_TLS_PASSWORD").unwrap();
        let database = std::env::var("RAKYATDATA_TEST_STAGING_TLS_DATABASE")
            .unwrap_or_else(|_| "rakyatdata_ci".to_owned());
        assert!(matches!(
            database.as_str(),
            "rakyatdata_ci" | "rakyatdata_staging"
        ));
        let ca = std::path::PathBuf::from(ca);
        let verified =
            connection_options("localhost", port, &database, &password).ssl_root_cert(&ca);
        let pool = read_pool(verified);
        assert!(
            sqlx::query_scalar::<_, bool>(
                "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        );
        assert!(
            sqlx::query("SELECT access_url FROM rakyatdata.source")
                .execute(&pool)
                .await
                .is_err()
        );
        let staging = hosted_router(HostedSynthetic {
            database: Some(pool.clone()),
        });
        let expected = json!({
            "data": [{"id": "fixture_a", "title_en": "Synthetic A"}],
            "next_cursor": null,
            "metadata": {
                "dataset_id": SYNTHETIC_DATASET,
                "version_id": VERSION,
                "source": SOURCE,
                "publisher": PUBLISHER,
                "license": LICENSE,
                "freshness": {"status": "unknown", "retrieved_at": null, "source_published_at": null}
            }
        });
        for path in [
            RECORDS.to_owned(),
            format!("{RECORDS}?version={VERSION}&limit=1"),
        ] {
            assert_eq!(get(&staging, &path, StatusCode::OK).await, expected);
        }
        assert_eq!(
            get(
                &staging,
                &format!("{RECORDS}?version=unknown"),
                StatusCode::NOT_FOUND
            )
            .await["code"],
            "NOT_FOUND"
        );
        pool.close().await;

        let bad_host =
            connection_options("127.0.0.1", port, &database, &password).ssl_root_cert(ca);
        let pool = read_pool(bad_host);
        let staging = hosted_router(HostedSynthetic {
            database: Some(pool.clone()),
        });
        assert_eq!(
            get(&staging, RECORDS, StatusCode::SERVICE_UNAVAILABLE).await["code"],
            "UNAVAILABLE"
        );
        pool.close().await;
    }
}

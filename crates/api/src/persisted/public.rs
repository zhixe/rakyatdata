use std::{
    path::PathBuf,
    sync::{Arc, OnceLock},
};

use axum::{
    Router,
    extract::{
        Path, Query, RawQuery, State,
        rejection::{PathRejection, QueryRejection},
    },
    response::Response,
    routing::get,
};
use rakyatdata_core::{catalogue::get_dataset, domain::DatasetId};
use rakyatdata_metadata::{PgCatalogueReader, PgSnapshotReader};
use sqlx::PgPool;
use tokio::sync::Semaphore;

use super::{
    PersistedRecordQuery,
    blood_donations::{
        self, DATASET, PUBLIC_LICENSE, PUBLIC_PUBLISHER, PUBLIC_SOURCE, RecordSource,
        is_version_digest,
    },
    parse_records,
    staging::{neon_reader_options, read_pool},
};
use crate::{
    ApiError, DetailEnvelope, ListEnvelope, ListQuery, PublicDataset, health, next_request_id,
    problem, respond, valid_page_query,
};

const DATABASE: &str = "rakyatdata_public";
const READER: &str = "public_snapshot_reader";
const ARTIFACT_PATH: &str = "api/_data/public-records.parquet";

struct PublicState {
    database: Option<PgPool>,
    source: Arc<RecordSource>,
    reads: Arc<Semaphore>,
}

/// Build the single-dataset public router with a dedicated Neon reader URL.
/// Missing configuration keeps liveness available and fails data reads closed.
pub fn public_router(database_url: Option<&str>) -> Router {
    let database = database_url
        .and_then(|url| neon_reader_options(url, DATABASE, READER))
        .map(read_pool);
    router(database, ARTIFACT_PATH.into())
}

fn router(database: Option<PgPool>, path: PathBuf) -> Router {
    let state = Arc::new(PublicState {
        database,
        source: Arc::new(RecordSource::Deployment {
            path,
            verified: OnceLock::new(),
        }),
        reads: Arc::new(Semaphore::new(2)),
    });
    Router::new()
        .route("/health", get(health))
        .route("/v1/datasets", get(list))
        .route("/v1/datasets/{id}", get(detail))
        .route("/v1/datasets/{id}/records", get(records))
        .fallback(|| async { problem(ApiError::NotFound, &next_request_id()) })
        .with_state(state)
}

fn check_id(id: &str) -> Result<(), ApiError> {
    DatasetId::new(id).map_err(|_| ApiError::InvalidRequest("Invalid dataset identifier"))?;
    if id != DATASET {
        return Err(ApiError::NotFound);
    }
    Ok(())
}

async fn catalogue(pool: Option<&PgPool>) -> Result<PublicDataset, ApiError> {
    let pool = pool.ok_or(ApiError::Unavailable)?;
    let dataset = get_dataset(&PgCatalogueReader::new(pool.clone()), DATASET).await?;
    if dataset.source_url != PUBLIC_SOURCE
        || dataset.publisher != PUBLIC_PUBLISHER
        || dataset.license.as_deref() != Some(PUBLIC_LICENSE)
        || dataset.agency_ids.is_empty()
    {
        return Err(ApiError::Unavailable);
    }
    let current_version = if dataset.enabled {
        let id = DatasetId::new(DATASET).expect("registry dataset ID");
        let current = PgSnapshotReader::new(pool.clone())
            .current(id)
            .await
            .map_err(|_| ApiError::Unavailable)?;
        match current {
            Some(snapshot) if is_version_digest(&snapshot.version_id) => Some(snapshot.version_id),
            Some(_) => return Err(ApiError::Unavailable),
            None => None,
        }
    } else {
        None
    };
    Ok(PublicDataset {
        id: dataset.dataset_id,
        publisher: dataset.publisher,
        source: dataset.source_url,
        license: dataset.license,
        enabled: dataset.enabled,
        current_version,
        agency_ids: dataset.agency_ids,
    })
}

async fn list(
    State(state): State<Arc<PublicState>>,
    RawQuery(raw): RawQuery,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let query = match query {
        Ok(Query(query))
            if query.valid_filters() && valid_page_query(query.limit, raw.as_deref()) =>
        {
            query
        }
        _ => {
            return problem(
                ApiError::InvalidRequest("Invalid catalogue query"),
                &request_id,
            );
        }
    };
    let result = match catalogue(state.database.as_ref()).await {
        Ok(dataset) if query.matches(&dataset) => Ok(vec![dataset]),
        Ok(_) | Err(ApiError::NotFound) => Ok(Vec::new()),
        Err(error) => Err(error),
    };
    respond(
        result.map(|data| ListEnvelope {
            data,
            next_cursor: None,
            request_id: &request_id,
        }),
        &request_id,
    )
}

async fn detail(
    State(state): State<Arc<PublicState>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let request_id = next_request_id();
    let scope = path
        .map_err(|_| ApiError::InvalidRequest("Invalid dataset identifier"))
        .and_then(|Path(id)| check_id(&id));
    if let Err(error) = scope {
        return problem(error, &request_id);
    }
    let result = catalogue(state.database.as_ref()).await;
    respond(
        result.map(|data| DetailEnvelope {
            data,
            request_id: &request_id,
        }),
        &request_id,
    )
}

async fn records(
    State(state): State<Arc<PublicState>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<PersistedRecordQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let query = parse_records(path, raw, query).and_then(|(id, query)| {
        check_id(&id)?;
        Ok(query)
    });
    let result = match query {
        Ok(query) => {
            blood_donations::read_page(
                state.database.as_ref(),
                state.source.clone(),
                &state.reads,
                &query,
            )
            .await
        }
        Err(error) => Err(error),
    };
    respond(result, &request_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use serde_json::{Value, json};
    use sqlx::postgres::{PgConnectOptions, PgSslMode};
    use tower::ServiceExt;

    const RECORDS: &str = "/v1/datasets/blood_donations/records";

    async fn get(app: &Router, path: &str, status: StatusCode) -> Value {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert!(response.headers().contains_key("x-request-id"));
        serde_json::from_slice(&to_bytes(response.into_body(), 128 * 1024).await.unwrap()).unwrap()
    }

    #[tokio::test]
    async fn public_scope_and_query_validation_precede_database_reads() {
        let app = public_router(None);
        assert_eq!(
            get(&app, "/health", StatusCode::OK).await,
            json!({"status": "ok"})
        );
        for path in [
            "/v1/datasets/verified_storage_dataset/records",
            "/v1/datasets/other",
            "/api/_data/public-records.parquet",
        ] {
            assert_eq!(
                get(&app, path, StatusCode::NOT_FOUND).await["code"],
                "NOT_FOUND"
            );
        }
        for path in [
            "/v1/datasets?cursor=1",
            "/v1/datasets/BAD",
            "/v1/datasets/blood_donations/records?cursor=bad",
            "/v1/datasets/blood_donations/records?limit=1001",
        ] {
            assert_eq!(
                get(&app, path, StatusCode::BAD_REQUEST).await["code"],
                "INVALID_REQUEST"
            );
        }
        for path in ["/v1/datasets", "/v1/datasets/blood_donations", RECORDS] {
            assert_eq!(
                get(&app, path, StatusCode::SERVICE_UNAVAILABLE).await["code"],
                "UNAVAILABLE"
            );
        }
    }

    #[tokio::test]
    #[ignore = "requires the disposable public PostgreSQL fixture and local release artifact"]
    async fn public_postgres_serves_the_verified_official_artifact() {
        let port = std::env::var("RAKYATDATA_TEST_PUBLIC_TLS_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let ca = std::env::var_os("RAKYATDATA_TEST_PUBLIC_TLS_CA").unwrap();
        let password = std::env::var("RAKYATDATA_TEST_PUBLIC_TLS_PASSWORD").unwrap();
        let artifact = PathBuf::from(std::env::var_os("RAKYATDATA_TEST_PUBLIC_ARTIFACT").unwrap());
        let pool = read_pool(
            PgConnectOptions::new_without_pgpass()
                .host("localhost")
                .port(port)
                .username(READER)
                .password(&password)
                .database(DATABASE)
                .ssl_mode(PgSslMode::VerifyFull)
                .ssl_root_cert(ca),
        );
        let app = router(Some(pool.clone()), artifact.clone());
        let detail = get(&app, "/v1/datasets/blood_donations", StatusCode::OK).await;
        let data = &detail["data"];
        assert_eq!(data["source"], PUBLIC_SOURCE);
        assert_eq!(data["publisher"], PUBLIC_PUBLISHER);
        assert_eq!(data["license"], PUBLIC_LICENSE);
        let version = data["current_version"].as_str().unwrap();
        let listing = get(&app, "/v1/datasets?enabled=true", StatusCode::OK).await;
        assert_eq!(listing["data"], json!([data]));
        let current = get(&app, &format!("{RECORDS}?limit=1"), StatusCode::OK).await;
        let pinned = get(
            &app,
            &format!("{RECORDS}?limit=1&version={version}"),
            StatusCode::OK,
        )
        .await;
        assert_eq!(current, pinned);
        let mut offset = 0;
        let mut last_key = None;
        let mut path = format!("{RECORDS}?limit=1000&version={version}");
        loop {
            let page = get(&app, &path, StatusCode::OK).await;
            assert_eq!(page["metadata"]["version_id"], version);
            for row in page["data"].as_array().unwrap() {
                let key = (
                    row["date"].as_str().unwrap().to_owned(),
                    row["blood_type"].as_str().unwrap().to_owned(),
                );
                assert!(last_key.as_ref().is_none_or(|previous| previous < &key));
                assert!(row["donations"].as_i64().is_some());
                last_key = Some(key);
                offset += 1;
            }
            let Some(cursor) = page["next_cursor"].as_str() else {
                break;
            };
            assert_eq!(cursor, format!("{version}.{offset}"));
            assert!(offset < 38_280);
            path = format!("{RECORDS}?limit=1000&cursor={cursor}");
        }
        assert_eq!(offset, 38_280);
        let stale = format!("{RECORDS}?cursor={}.1", "0".repeat(64));
        assert_eq!(
            get(&app, &stale, StatusCode::CONFLICT).await["code"],
            "SNAPSHOT_CONFLICT"
        );
        let unavailable = router(Some(pool.clone()), artifact.join("missing"));
        assert_eq!(
            get(&unavailable, RECORDS, StatusCode::SERVICE_UNAVAILABLE).await["code"],
            "UNAVAILABLE"
        );
        pool.close().await;
    }
}

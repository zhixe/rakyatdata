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
    national_records::{self, Dataset, PUBLIC_LICENSE, RecordSource, is_version_digest},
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
const CPI_ARTIFACT_PATH: &str = "api/_data/cpi-records.parquet";
const DATASETS: [Dataset; 2] = [Dataset::BloodDonations, Dataset::CpiHeadline];

struct PublicState {
    database: Option<PgPool>,
    blood_donations: Arc<RecordSource>,
    cpi: Arc<RecordSource>,
    reads: Arc<Semaphore>,
}

/// Build the public catalogue and records router with a dedicated Neon reader URL.
/// Missing configuration keeps liveness available and fails data reads closed.
pub fn public_router(database_url: Option<&str>) -> Router {
    let database = database_url
        .and_then(|url| neon_reader_options(url, DATABASE, READER))
        .map(read_pool);
    router(database, ARTIFACT_PATH.into(), CPI_ARTIFACT_PATH.into())
}

fn router(database: Option<PgPool>, blood_path: PathBuf, cpi_path: PathBuf) -> Router {
    let state = Arc::new(PublicState {
        database,
        blood_donations: Arc::new(RecordSource::Deployment {
            path: blood_path,
            verified: OnceLock::new(),
        }),
        cpi: Arc::new(RecordSource::Deployment {
            path: cpi_path,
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

fn check_id(id: &str) -> Result<Dataset, ApiError> {
    DatasetId::new(id).map_err(|_| ApiError::InvalidRequest("Invalid dataset identifier"))?;
    DATASETS
        .into_iter()
        .find(|dataset| dataset.id() == id)
        .ok_or(ApiError::NotFound)
}

async fn catalogue(pool: &PgPool, kind: Dataset) -> Result<PublicDataset, ApiError> {
    let dataset = get_dataset(&PgCatalogueReader::new(pool.clone()), kind.id()).await?;
    if dataset.source_url != kind.public_source()
        || dataset.publisher != kind.publisher()
        || dataset.license.as_deref() != Some(PUBLIC_LICENSE)
        || dataset.agency_ids.is_empty()
    {
        return Err(ApiError::Unavailable);
    }
    let current_version = if dataset.enabled {
        let id = DatasetId::new(kind.id()).expect("registry dataset ID");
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

async fn list_catalogue(
    pool: Option<&PgPool>,
    query: &ListQuery,
) -> Result<Vec<PublicDataset>, ApiError> {
    let pool = pool.ok_or(ApiError::Unavailable)?;
    let mut data = Vec::new();
    for kind in DATASETS {
        match catalogue(pool, kind).await {
            Ok(dataset) if query.matches(&dataset) => data.push(dataset),
            Ok(_) | Err(ApiError::NotFound) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(data)
}

fn list_page<'a>(
    mut data: Vec<PublicDataset>,
    query: &ListQuery,
    request_id: &'a str,
) -> Result<ListEnvelope<'a, PublicDataset>, ApiError> {
    let needs_cursor = data.len() > usize::from(query.limit);
    if query.cursor.is_none() && !needs_cursor {
        return Ok(ListEnvelope {
            data,
            next_cursor: None,
            request_id,
        });
    }

    let identity = serde_json::to_vec(&(&query.agency_id, query.enabled, &data))
        .map_err(|_| ApiError::Unavailable)?;
    let cursor = crate::representation::sha256(&identity);
    let next_cursor = if let Some(supplied) = &query.cursor {
        if data.len() != DATASETS.len() || supplied != &cursor {
            return Err(ApiError::SnapshotConflict);
        }
        data.remove(0);
        None
    } else {
        data.truncate(usize::from(query.limit));
        Some(cursor)
    };
    Ok(ListEnvelope {
        data,
        next_cursor,
        request_id,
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
            if query.valid_filters()
                && query.cursor.as_deref().is_none_or(is_version_digest)
                && valid_page_query(query.limit, raw.as_deref()) =>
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
    let result = list_catalogue(state.database.as_ref(), &query)
        .await
        .and_then(|data| list_page(data, &query, &request_id));
    respond(result, &request_id)
}

async fn detail(
    State(state): State<Arc<PublicState>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let request_id = next_request_id();
    let scope = path
        .map_err(|_| ApiError::InvalidRequest("Invalid dataset identifier"))
        .and_then(|Path(id)| check_id(&id));
    let result = match (scope, &state.database) {
        (Err(error), _) => Err(error),
        (Ok(kind), Some(pool)) => catalogue(pool, kind).await,
        (Ok(_), None) => Err(ApiError::Unavailable),
    };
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
    let query = parse_records(path, raw, query).and_then(|(id, query)| Ok((check_id(&id)?, query)));
    let result = match query {
        Ok((kind, query)) => {
            let source = match kind {
                Dataset::BloodDonations => &state.blood_donations,
                Dataset::CpiHeadline => &state.cpi,
            };
            national_records::read_page(
                kind,
                state.database.as_ref(),
                source.clone(),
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
    const CPI_RECORDS: &str = "/v1/datasets/cpi_headline/records";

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
            "/api/_data/cpi-records.parquet",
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
        for path in [
            "/v1/datasets",
            "/v1/datasets/blood_donations",
            "/v1/datasets/cpi_headline",
            RECORDS,
            CPI_RECORDS,
        ] {
            assert_eq!(
                get(&app, path, StatusCode::SERVICE_UNAVAILABLE).await["code"],
                "UNAVAILABLE"
            );
        }
    }

    fn test_pool() -> PgPool {
        let port = std::env::var("RAKYATDATA_TEST_PUBLIC_TLS_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let ca = std::env::var_os("RAKYATDATA_TEST_PUBLIC_TLS_CA").unwrap();
        let password = std::env::var("RAKYATDATA_TEST_PUBLIC_TLS_PASSWORD").unwrap();
        read_pool(
            PgConnectOptions::new_without_pgpass()
                .host("localhost")
                .port(port)
                .username(READER)
                .password(&password)
                .database(DATABASE)
                .ssl_mode(PgSslMode::VerifyFull)
                .ssl_root_cert(ca),
        )
    }

    #[tokio::test]
    #[ignore = "requires the disposable public PostgreSQL fixture and local release artifact"]
    async fn public_postgres_serves_the_verified_official_artifact() {
        let pool = test_pool();
        let artifact = PathBuf::from(std::env::var_os("RAKYATDATA_TEST_PUBLIC_ARTIFACT").unwrap());
        let app = router(
            Some(pool.clone()),
            artifact.clone(),
            CPI_ARTIFACT_PATH.into(),
        );
        let detail = get(&app, "/v1/datasets/blood_donations", StatusCode::OK).await;
        let data = &detail["data"];
        assert_eq!(data["source"], Dataset::BloodDonations.public_source());
        assert_eq!(data["publisher"], Dataset::BloodDonations.publisher());
        assert_eq!(data["license"], PUBLIC_LICENSE);
        let version = data["current_version"].as_str().unwrap();
        let listing = get(
            &app,
            "/v1/datasets?enabled=true&agency_id=moh",
            StatusCode::OK,
        )
        .await;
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
        let unavailable = router(
            Some(pool.clone()),
            artifact.join("missing"),
            CPI_ARTIFACT_PATH.into(),
        );
        assert_eq!(
            get(&unavailable, RECORDS, StatusCode::SERVICE_UNAVAILABLE).await["code"],
            "UNAVAILABLE"
        );
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires the disposable public PostgreSQL fixture and both release artifacts"]
    async fn public_postgres_serves_cpi_and_paginates_the_mixed_catalogue() {
        let pool = test_pool();
        let blood = PathBuf::from(std::env::var_os("RAKYATDATA_TEST_PUBLIC_ARTIFACT").unwrap());
        let cpi = PathBuf::from(std::env::var_os("RAKYATDATA_TEST_PUBLIC_CPI_ARTIFACT").unwrap());
        let app = router(Some(pool.clone()), blood.clone(), cpi);
        let detail = get(&app, "/v1/datasets/cpi_headline", StatusCode::OK).await;
        assert_eq!(
            detail["data"]["source"],
            Dataset::CpiHeadline.public_source()
        );
        assert_eq!(
            detail["data"]["publisher"],
            Dataset::CpiHeadline.publisher()
        );
        assert_eq!(detail["data"]["license"], PUBLIC_LICENSE);
        let version = detail["data"]["current_version"].as_str().unwrap();
        let listing = get(&app, "/v1/datasets?limit=1", StatusCode::OK).await;
        assert_eq!(listing["data"][0]["id"], Dataset::BloodDonations.id());
        let cursor = listing["next_cursor"].as_str().unwrap();
        let next = get(
            &app,
            &format!("/v1/datasets?limit=1&cursor={cursor}"),
            StatusCode::OK,
        )
        .await;
        assert_eq!(next["data"], json!([detail["data"]]));
        assert!(next["next_cursor"].is_null());
        let conflict = get(
            &app,
            &format!("/v1/datasets?enabled=true&cursor={cursor}"),
            StatusCode::CONFLICT,
        )
        .await;
        assert_eq!(conflict["code"], "SNAPSHOT_CONFLICT");

        let first = get(&app, &format!("{CPI_RECORDS}?limit=1000"), StatusCode::OK).await;
        assert_eq!(
            first,
            get(
                &app,
                &format!("{CPI_RECORDS}?version={version}&limit=1000"),
                StatusCode::OK
            )
            .await
        );
        assert_eq!(first["metadata"]["version_id"], version);
        let mut page = first;
        let mut previous = None;
        let mut row_count = 0;
        let mut null_count = 0;
        loop {
            for row in page["data"].as_array().unwrap() {
                let key = (
                    row["date"].as_str().unwrap().to_owned(),
                    row["division"].as_str().unwrap().to_owned(),
                );
                assert!(previous.as_ref().is_none_or(|prior| prior < &key));
                let index = row.get("index").expect("CPI index field");
                assert!(index.is_null() || index.as_f64().is_some_and(f64::is_finite));
                null_count += usize::from(index.is_null());
                row_count += 1;
                previous = Some(key);
            }
            let Some(cursor) = page["next_cursor"].as_str() else {
                break;
            };
            assert!(row_count < 7_882);
            page = get(
                &app,
                &format!("{CPI_RECORDS}?limit=1000&cursor={cursor}"),
                StatusCode::OK,
            )
            .await;
        }
        assert_eq!((row_count, null_count), (7_882, 1_464));

        let wrong = router(Some(pool.clone()), blood.clone(), blood);
        assert_eq!(
            get(&wrong, CPI_RECORDS, StatusCode::SERVICE_UNAVAILABLE).await["code"],
            "UNAVAILABLE"
        );
        pool.close().await;
    }
}

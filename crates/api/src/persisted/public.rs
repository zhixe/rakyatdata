mod bulk;
mod relay;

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
const DATASETS: [(Dataset, &str); 4] = [
    (Dataset::BloodDonations, "api/_data/public-records.parquet"),
    (Dataset::CpiHeadline, "api/_data/cpi-records.parquet"),
    (
        Dataset::GdpQuarterlyNominal,
        "api/_data/gdp-records.parquet",
    ),
    (
        Dataset::PopulationMalaysia,
        "api/_data/population-records.parquet",
    ),
];

struct PublicState {
    database: Option<PgPool>,
    artifacts: [Arc<RecordSource>; DATASETS.len()],
    reads: Arc<Semaphore>,
    bulk: Result<Option<Arc<bulk::Bundle>>, ApiError>,
}

/// Build the public catalogue and records router with a dedicated Neon reader URL.
/// Missing configuration keeps liveness available and fails data reads closed.
pub fn public_router(database_url: Option<&str>) -> Router {
    let database = database_url
        .and_then(|url| neon_reader_options(url, DATABASE, READER))
        .map(read_pool);
    router_with_bundle(
        database,
        DATASETS.map(|(_, path)| path.into()),
        Some("api/_data/dosm-catalogue".into()),
    )
}

#[cfg(test)]
fn router(database: Option<PgPool>, paths: [PathBuf; DATASETS.len()]) -> Router {
    router_with_bundle(database, paths, None)
}

fn router_with_bundle(
    database: Option<PgPool>,
    paths: [PathBuf; DATASETS.len()],
    directory: Option<PathBuf>,
) -> Router {
    let state = Arc::new(PublicState {
        database,
        artifacts: paths.map(|path| {
            Arc::new(RecordSource::Deployment {
                path,
                verified: OnceLock::new(),
            })
        }),
        reads: Arc::new(Semaphore::new(2)),
        bulk: directory
            .map(bulk::Bundle::load)
            .transpose()
            .map(|bundle| bundle.flatten().map(Arc::new)),
    });
    Router::new()
        .route("/health", get(health))
        .route("/v1/datasets", get(list))
        .route("/v1/datasets/{id}", get(detail))
        .route("/v1/datasets/{id}/records", get(records))
        .fallback(|| async { problem(ApiError::NotFound, &next_request_id()) })
        .with_state(state)
        .merge(relay::router())
}

impl PublicState {
    fn bulk(&self) -> Result<Option<&Arc<bulk::Bundle>>, ApiError> {
        self.bulk
            .as_ref()
            .map(Option::as_ref)
            .map_err(|_| ApiError::Unavailable)
    }
}

fn check_id(id: &str) -> Result<Option<(usize, Dataset)>, ApiError> {
    DatasetId::new(id).map_err(|_| ApiError::InvalidRequest("Invalid dataset identifier"))?;
    Ok(DATASETS
        .into_iter()
        .map(|(dataset, _)| dataset)
        .enumerate()
        .find(|(_, dataset)| dataset.id() == id))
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
        title: None,
        row_count: None,
    })
}

async fn list_catalogue(
    state: &PublicState,
    query: &ListQuery,
) -> Result<Vec<PublicDataset>, ApiError> {
    let pool = state.database.as_ref().ok_or(ApiError::Unavailable)?;
    let mut data = Vec::new();
    for (kind, _) in DATASETS {
        match catalogue(pool, kind).await {
            Ok(dataset) if query.matches(&dataset) => data.push(dataset),
            Ok(_) | Err(ApiError::NotFound) => {}
            Err(error) => return Err(error),
        }
    }
    if let Some(bundle) = state.bulk()? {
        data.extend(
            bundle
                .entries()
                .map(bulk::Entry::catalogue)
                .filter(|dataset| query.matches(dataset)),
        );
    }
    Ok(data)
}

fn catalogue_cursor(value: &str) -> Option<(&str, usize)> {
    let (digest, offset) = match value.split_once('.') {
        Some((digest, offset))
            if !offset.starts_with('0') && offset.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            (digest, offset.parse().ok()?)
        }
        None => (value, 1),
        _ => return None,
    };
    (is_version_digest(digest) && (1..DATASETS.len() + bulk::MAX_DATASETS).contains(&offset))
        .then_some((digest, offset))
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
    let digest = crate::representation::sha256(&identity);
    let start = if let Some(supplied) = &query.cursor {
        let (supplied_digest, offset) = catalogue_cursor(supplied)
            .ok_or(ApiError::InvalidRequest("Invalid catalogue query"))?;
        if supplied_digest != digest || offset >= data.len() {
            return Err(ApiError::SnapshotConflict);
        }
        offset
    } else {
        0
    };
    let end = (start + usize::from(query.limit)).min(data.len());
    let next_cursor = (end < data.len()).then(|| format!("{digest}.{end}"));
    data.truncate(end);
    drop(data.drain(..start));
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
                && query
                    .cursor
                    .as_deref()
                    .is_none_or(|value| catalogue_cursor(value).is_some())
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
    let result = list_catalogue(&state, &query)
        .await
        .and_then(|data| list_page(data, &query, &request_id));
    respond(result, &request_id)
}

async fn detail(
    State(state): State<Arc<PublicState>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let request_id = next_request_id();
    let Path(id) = match path {
        Ok(path) => path,
        Err(_) => {
            return problem(
                ApiError::InvalidRequest("Invalid dataset identifier"),
                &request_id,
            );
        }
    };
    let result = match check_id(&id) {
        Err(error) => Err(error),
        Ok(Some((_, kind))) => match &state.database {
            Some(pool) => catalogue(pool, kind).await,
            None => Err(ApiError::Unavailable),
        },
        Ok(None) => state.bulk().and_then(|bundle| {
            bundle
                .and_then(|bundle| bundle.entry(&id))
                .map(bulk::Entry::catalogue)
                .ok_or(ApiError::NotFound)
        }),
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
    let (id, query) = match parse_records(path, raw, query) {
        Ok(parsed) => parsed,
        Err(error) => return problem(error, &request_id),
    };
    match check_id(&id) {
        Ok(Some((index, kind))) => respond(
            national_records::read_page(
                kind,
                state.database.as_ref(),
                state.artifacts[index].clone(),
                &state.reads,
                &query,
            )
            .await,
            &request_id,
        ),
        Ok(None) => respond(read_bulk_page(&state, id, &query).await, &request_id),
        Err(error) => problem(error, &request_id),
    }
}

async fn read_bulk_page(
    state: &PublicState,
    id: String,
    query: &PersistedRecordQuery,
) -> Result<bulk::Page, ApiError> {
    let bundle = state.bulk()?.ok_or(ApiError::NotFound)?.clone();
    let (start, end) = bundle
        .entry(&id)
        .ok_or(ApiError::NotFound)?
        .page_range(query)?;
    let permit = state
        .reads
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::Unavailable)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        bundle.read_page(&id, start, end)
    })
    .await
    .map_err(|_| ApiError::Unavailable)?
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

    #[test]
    fn catalogue_cursors_accept_old_and_bounded_positions() {
        let digest = "a".repeat(64);
        assert_eq!(catalogue_cursor(&digest), Some((digest.as_str(), 1)));
        for offset in [1, 2, 3, 4, 131] {
            assert_eq!(
                catalogue_cursor(&format!("{digest}.{offset}")),
                Some((digest.as_str(), offset))
            );
        }
        for offset in ["0", "132", "01", "1.2", ""] {
            assert!(catalogue_cursor(&format!("{digest}.{offset}")).is_none());
        }
    }

    async fn get(app: &Router, path: &str, status: StatusCode) -> Value {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{path}");
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert!(response.headers().contains_key("x-request-id"));
        serde_json::from_slice(&to_bytes(response.into_body(), 2112 * 1024).await.unwrap()).unwrap()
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
            "/api/_data/gdp-records.parquet",
            "/api/_data/population-records.parquet",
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

    fn test_artifacts() -> [PathBuf; DATASETS.len()] {
        let variables = [
            "RAKYATDATA_TEST_PUBLIC_ARTIFACT",
            "RAKYATDATA_TEST_PUBLIC_CPI_ARTIFACT",
            "RAKYATDATA_TEST_PUBLIC_GDP_ARTIFACT",
            "RAKYATDATA_TEST_PUBLIC_POPULATION_ARTIFACT",
        ];
        std::array::from_fn(|index| {
            std::env::var_os(variables[index])
                .map_or_else(|| DATASETS[index].1.into(), PathBuf::from)
        })
    }

    #[tokio::test]
    #[ignore = "requires the disposable public PostgreSQL fixture and local release artifact"]
    async fn public_postgres_serves_the_verified_official_artifact() {
        let pool = test_pool();
        let mut paths = test_artifacts();
        let app = router(Some(pool.clone()), paths.clone());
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
        paths[0].push("missing");
        let unavailable = router(Some(pool.clone()), paths);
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
        let mut paths = test_artifacts();
        let app = router(Some(pool.clone()), paths.clone());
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

        paths[1] = paths[0].clone();
        let wrong = router(Some(pool.clone()), paths);
        assert_eq!(
            get(&wrong, CPI_RECORDS, StatusCode::SERVICE_UNAVAILABLE).await["code"],
            "UNAVAILABLE"
        );
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires the disposable public PostgreSQL fixture and four release artifacts"]
    async fn public_postgres_serves_gdp_and_population_with_a_four_dataset_catalogue() {
        let pool = test_pool();
        let mut paths = test_artifacts();
        let app = router(Some(pool.clone()), paths.clone());

        let mut catalogue_path = "/v1/datasets?enabled=true&limit=1".to_owned();
        for (position, (kind, _)) in DATASETS.iter().enumerate() {
            let page = get(&app, &catalogue_path, StatusCode::OK).await;
            assert_eq!(page["data"].as_array().unwrap().len(), 1);
            assert_eq!(page["data"][0]["id"], kind.id());
            if position + 1 < DATASETS.len() {
                let cursor = page["next_cursor"].as_str().unwrap();
                let (digest, offset) = catalogue_cursor(cursor).unwrap();
                assert_eq!(offset, position + 1);
                let cursor = if position == 0 { digest } else { cursor };
                catalogue_path = format!("/v1/datasets?enabled=true&limit=1&cursor={cursor}");
            } else {
                assert!(page["next_cursor"].is_null());
            }
        }
        let dosm = get(&app, "/v1/datasets?agency_id=dosm", StatusCode::OK).await;
        assert_eq!(
            dosm["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["cpi_headline", "gdp_qtr_nominal", "population_malaysia"]
        );

        for (kind, keys, measure, expected_rows, first_date, last_date, has_negative) in [
            (
                Dataset::GdpQuarterlyNominal,
                &["date", "series"][..],
                "value",
                136,
                "2015-01-01",
                "2026-07-01",
                true,
            ),
            (
                Dataset::PopulationMalaysia,
                &["date", "sex", "age", "ethnicity"][..],
                "population",
                17_814,
                "1970-01-01",
                "2026-01-01",
                false,
            ),
        ] {
            let path = format!("/v1/datasets/{}", kind.id());
            let detail = get(&app, &path, StatusCode::OK).await;
            assert_eq!(detail["data"]["source"], kind.public_source());
            assert_eq!(detail["data"]["publisher"], kind.publisher());
            assert_eq!(detail["data"]["license"], PUBLIC_LICENSE);
            let version = detail["data"]["current_version"].as_str().unwrap();
            let limit = if expected_rows < 1000 { 100 } else { 1000 };
            let mut page = get(
                &app,
                &format!("{path}/records?limit={limit}"),
                StatusCode::OK,
            )
            .await;
            assert_eq!(
                page,
                get(
                    &app,
                    &format!("{path}/records?limit={limit}&version={version}"),
                    StatusCode::OK
                )
                .await
            );
            assert_eq!(page["data"][0]["date"], first_date);
            let mut previous: Option<Vec<String>> = None;
            let mut seen_negative = false;
            let mut seen_positive = false;
            let mut rows = 0;
            loop {
                assert_eq!(page["metadata"]["version_id"], version);
                let data = page["data"].as_array().unwrap();
                assert!(!data.is_empty() && data.len() <= limit);
                for row in data {
                    let key: Vec<_> = keys
                        .iter()
                        .map(|field| row[*field].as_str().unwrap().to_owned())
                        .collect();
                    assert!(previous.as_ref().is_none_or(|prior| prior < &key));
                    previous = Some(key);
                    let value = row[measure].as_f64().unwrap();
                    assert!(value.is_finite());
                    seen_negative |= value < 0.0;
                    seen_positive |= value > 0.0;
                    rows += 1;
                }
                let Some(cursor) = page["next_cursor"].as_str() else {
                    assert_eq!(data.last().unwrap()["date"], last_date);
                    break;
                };
                assert!(rows < expected_rows);
                assert_eq!(cursor, format!("{version}.{rows}"));
                page = get(
                    &app,
                    &format!("{path}/records?limit={limit}&cursor={cursor}"),
                    StatusCode::OK,
                )
                .await;
            }
            assert_eq!(rows, expected_rows);
            assert_eq!(seen_negative, has_negative);
            assert!(seen_positive);
        }

        paths[2] = paths[0].clone();
        paths[3] = paths[0].clone();
        let wrong = router(Some(pool.clone()), paths);
        for kind in [Dataset::GdpQuarterlyNominal, Dataset::PopulationMalaysia] {
            let path = format!("/v1/datasets/{}/records", kind.id());
            assert_eq!(
                get(&wrong, &path, StatusCode::SERVICE_UNAVAILABLE).await["code"],
                "UNAVAILABLE"
            );
        }
        pool.close().await;
    }

    #[tokio::test]
    #[ignore = "requires a locally generated DOSM catalogue bundle"]
    async fn public_dosm_bundle_serves_every_verified_page() {
        let directory =
            PathBuf::from(std::env::var_os("RAKYATDATA_TEST_PUBLIC_DOSM_BUNDLE").unwrap());
        let manifest: Value =
            serde_json::from_slice(&std::fs::read(directory.join("manifest.json")).unwrap())
                .unwrap();
        let entries = manifest["datasets"].as_array().unwrap();
        assert!(entries.len() >= 96);
        let pool = std::env::var_os("RAKYATDATA_TEST_PUBLIC_TLS_PORT").map(|_| test_pool());
        let app = router_with_bundle(pool.clone(), test_artifacts(), Some(directory));
        for entry in entries {
            let id = entry["id"].as_str().unwrap();
            let version = entry["version_id"].as_str().unwrap();
            let count = entry["row_count"].as_u64().unwrap() as usize;
            let detail_path = format!("/v1/datasets/{id}");
            let detail = get(&app, &detail_path, StatusCode::OK).await;
            assert_eq!(detail["data"]["source"], entry["source"]);
            assert_eq!(detail["data"]["title"], entry["title"]);
            assert_eq!(detail["data"]["row_count"], count);
            assert_eq!(detail["data"]["current_version"], version);
            assert_eq!(detail["data"]["license"], "CC-BY-4.0");
            let records = format!("{detail_path}/records");
            let mut next = format!("{records}?version={version}&limit=1000");
            let mut rows = 0;
            loop {
                let page = get(&app, &next, StatusCode::OK).await;
                assert_eq!(page["metadata"]["version_id"], version);
                assert_eq!(page["metadata"]["source"], entry["source"]);
                let values = page["data"].as_array().unwrap();
                assert!(!values.is_empty() && values.len() <= 1000);
                assert!(values.iter().all(Value::is_object));
                rows += values.len();
                let Some(cursor) = page["next_cursor"].as_str() else {
                    break;
                };
                assert_eq!(cursor, format!("{version}.{rows}"));
                assert!(rows < count);
                next = format!("{records}?cursor={cursor}&limit=1000");
            }
            assert_eq!(rows, count);
        }
        if let Some(pool) = pool {
            let mut next = "/v1/datasets?limit=10".to_owned();
            let mut ids = Vec::new();
            loop {
                let page = get(&app, &next, StatusCode::OK).await;
                ids.extend(
                    page["data"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|entry| entry["id"].as_str().unwrap().to_owned()),
                );
                let Some(cursor) = page["next_cursor"].as_str() else {
                    break;
                };
                next = format!("/v1/datasets?limit=10&cursor={cursor}");
            }
            let mut expected = DATASETS.map(|(kind, _)| kind.id().to_owned()).to_vec();
            let mut bulk_ids: Vec<_> = entries
                .iter()
                .map(|entry| entry["id"].as_str().unwrap().to_owned())
                .collect();
            bulk_ids.sort_unstable();
            expected.extend(bulk_ids);
            assert_eq!(ids, expected);
            pool.close().await;
        }
    }
}

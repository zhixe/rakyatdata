//! Catalogue and snapshot API for local development and synthetic staging.

mod csv_export;
#[cfg(unix)]
mod persisted;
mod representation;
mod synthetic_metadata;

use axum::{
    Extension, Json, Router,
    extract::{
        Path, Query, RawQuery, State,
        rejection::{PathRejection, QueryRejection},
    },
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    response::{IntoResponse, Response},
    routing::get,
};
use csv_export::CsvExport;
use percent_encoding::percent_decode_str;
use rakyatdata_core::{
    catalogue::{
        CatalogueDataset, CatalogueError, CatalogueReader, CatalogueUnavailable, get_dataset,
    },
    domain::{DatasetId, VersionId},
};
use serde::{Deserialize, Serialize};
use std::{
    io,
    net::{Ipv4Addr, SocketAddrV4},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::net::TcpListener;
use url::Url;

const FIXTURE_ID: &str = "synthetic_catalogue";
const FIXTURE_HOST: &str = "example.invalid";
const FIXTURE_AGENCY: PublicAgency = PublicAgency {
    id: "synthetic_agency",
    name: "RakyatData synthetic agency",
};
static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);
const UNKNOWN_FRESHNESS: Freshness = Freshness {
    status: "unknown",
    retrieved_at: None,
    source_published_at: None,
};
const SYNTHETIC_SNAPSHOT: SyntheticSnapshot = SyntheticSnapshot {
    version: "synthetic_records_v1",
    license: "CC0-1.0",
    record: SyntheticRecord {
        id: "fixture_a",
        title_en: "Synthetic A",
    },
};

#[derive(Serialize)]
struct DetailEnvelope<'a, T> {
    data: T,
    request_id: &'a str,
}

#[derive(Serialize)]
struct Freshness {
    status: &'static str,
    retrieved_at: Option<String>,
    source_published_at: Option<String>,
}

#[derive(Clone, Copy)]
struct SyntheticSnapshot {
    version: &'static str,
    license: &'static str,
    record: SyntheticRecord,
}

impl SyntheticSnapshot {
    fn for_dataset(self, dataset: &CatalogueDataset) -> Option<Self> {
        (dataset.enabled && dataset.dataset_id == FIXTURE_ID).then_some(self)
    }

    fn records(
        self,
        dataset: CatalogueDataset,
        version: Option<&str>,
    ) -> Result<RecordPage, ApiError> {
        Ok(RecordPage {
            data: [self.record],
            next_cursor: None,
            metadata: Provenance {
                snapshot: self.resolve(dataset, version)?,
                freshness: UNKNOWN_FRESHNESS,
            },
        })
    }

    fn resolve(
        self,
        dataset: CatalogueDataset,
        version: Option<&str>,
    ) -> Result<SnapshotProvenance, ApiError> {
        if self.for_dataset(&dataset).is_none() {
            return Err(ApiError::Unavailable);
        }
        let dataset = PublicDataset::project(dataset, Some(self))?;
        let license = dataset
            .license
            .filter(|license| !license.trim().is_empty())
            .ok_or(ApiError::Unavailable)?;
        if dataset.publisher.trim().is_empty() {
            return Err(ApiError::Unavailable);
        }
        if version.is_some_and(|version| version != self.version) {
            return Err(ApiError::NotFound);
        }
        Ok(SnapshotProvenance {
            dataset_id: dataset.id,
            version_id: self.version,
            source: dataset.source,
            publisher: dataset.publisher,
            license,
        })
    }
}

#[derive(Clone, Copy, Serialize)]
struct SyntheticRecord {
    id: &'static str,
    title_en: &'static str,
}

#[derive(Serialize)]
struct RecordPage {
    data: [SyntheticRecord; 1],
    next_cursor: Option<String>,
    metadata: Provenance,
}

#[derive(Serialize)]
struct Provenance {
    #[serde(flatten)]
    snapshot: SnapshotProvenance,
    freshness: Freshness,
}

#[derive(Serialize)]
struct SnapshotProvenance {
    dataset_id: String,
    version_id: &'static str,
    source: String,
    publisher: String,
    license: String,
}

#[derive(Serialize)]
struct ListEnvelope<'a, T> {
    data: Vec<T>,
    next_cursor: Option<String>,
    request_id: &'a str,
}

#[derive(Serialize)]
struct PublicAgency {
    id: &'static str,
    name: &'static str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PageQuery {
    #[serde(default = "default_page_limit")]
    limit: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotQuery {
    version: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordQuery {
    version: Option<String>,
    #[serde(default = "default_page_limit")]
    limit: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VersionQuery {
    version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DownloadQuery {
    version: Option<String>,
    #[serde(default)]
    format: DownloadFormat,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum DownloadFormat {
    Csv,
    #[default]
    Parquet,
    Ndjson,
    #[serde(other)]
    Unsupported,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    enabled: Option<bool>,
    agency_id: Option<String>,
    cursor: Option<String>,
    #[serde(default = "default_page_limit")]
    limit: u16,
}

impl ListQuery {
    fn valid_filters(&self) -> bool {
        self.agency_id.as_ref().is_none_or(|id| {
            id.len() <= 128 && !id.trim().is_empty() && !id.chars().any(char::is_control)
        })
    }

    fn matches(&self, dataset: &PublicDataset) -> bool {
        self.enabled
            .is_none_or(|enabled| enabled == dataset.enabled)
            && self
                .agency_id
                .as_ref()
                .is_none_or(|id| dataset.agency_ids.contains(id))
    }
}

#[derive(Serialize)]
struct PublicDataset {
    id: String,
    publisher: String,
    source: String,
    license: Option<String>,
    enabled: bool,
    current_version: Option<String>,
    agency_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    row_count: Option<usize>,
}

impl PublicDataset {
    fn project(
        dataset: CatalogueDataset,
        snapshot: Option<SyntheticSnapshot>,
    ) -> Result<Self, CatalogueError> {
        let source = Url::parse(&dataset.source_url).map_err(|_| CatalogueError::Unavailable)?;
        if dataset.agency_ids.is_empty()
            || source.scheme() != "https"
            || source.host_str() != Some(FIXTURE_HOST)
            || !source.username().is_empty()
            || source.password().is_some()
            || source.port().is_some()
            || source.query().is_some()
            || source.fragment().is_some()
        {
            return Err(CatalogueError::Unavailable);
        }

        let current_version = snapshot
            .and_then(|snapshot| snapshot.for_dataset(&dataset))
            .map(|snapshot| snapshot.version.to_owned());
        Ok(Self {
            id: dataset.dataset_id,
            publisher: dataset.publisher,
            source: source.into(),
            license: dataset.license,
            enabled: dataset.enabled,
            current_version,
            agency_ids: dataset.agency_ids,
            title: None,
            row_count: None,
        })
    }
}

#[derive(Serialize)]
struct Problem<'a> {
    #[serde(rename = "type")]
    problem_type: &'static str,
    title: &'static str,
    status: u16,
    code: &'static str,
    request_id: &'a str,
}

enum ApiError {
    InvalidRequest(&'static str),
    UnsupportedFormat,
    DatasetDisabled,
    NotFound,
    #[cfg(unix)]
    SnapshotConflict,
    #[cfg(all(unix, feature = "staging"))]
    UpstreamInvalid,
    #[cfg(all(unix, feature = "staging"))]
    UpstreamTimeout,
    Unavailable,
}

impl From<CatalogueError> for ApiError {
    fn from(error: CatalogueError) -> Self {
        match error {
            CatalogueError::InvalidIdentifier => Self::InvalidRequest("Invalid dataset identifier"),
            CatalogueError::NotFound => Self::NotFound,
            CatalogueError::Unavailable => Self::Unavailable,
        }
    }
}

fn problem(error: ApiError, request_id: &str) -> Response {
    let (status, problem_type, title, code) = match error {
        ApiError::InvalidRequest(title) => (
            StatusCode::BAD_REQUEST,
            "urn:rakyatdata:problem:invalid-request",
            title,
            "INVALID_REQUEST",
        ),
        ApiError::UnsupportedFormat => (
            StatusCode::BAD_REQUEST,
            "urn:rakyatdata:problem:unsupported-format",
            "Unsupported export format",
            "UNSUPPORTED_FORMAT",
        ),
        ApiError::DatasetDisabled => (
            StatusCode::FORBIDDEN,
            "urn:rakyatdata:problem:dataset-disabled",
            "Dataset disabled",
            "DATASET_DISABLED",
        ),
        ApiError::NotFound => (
            StatusCode::NOT_FOUND,
            "urn:rakyatdata:problem:not-found",
            "Dataset not found",
            "NOT_FOUND",
        ),
        #[cfg(unix)]
        ApiError::SnapshotConflict => (
            StatusCode::CONFLICT,
            "urn:rakyatdata:problem:snapshot-conflict",
            "Snapshot conflict",
            "SNAPSHOT_CONFLICT",
        ),
        #[cfg(all(unix, feature = "staging"))]
        ApiError::UpstreamInvalid => (
            StatusCode::BAD_GATEWAY,
            "urn:rakyatdata:problem:upstream-unavailable",
            "Upstream response unavailable",
            "UPSTREAM_UNAVAILABLE",
        ),
        #[cfg(all(unix, feature = "staging"))]
        ApiError::UpstreamTimeout => (
            StatusCode::GATEWAY_TIMEOUT,
            "urn:rakyatdata:problem:upstream-timeout",
            "Upstream request timed out",
            "UPSTREAM_TIMEOUT",
        ),
        ApiError::Unavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "urn:rakyatdata:problem:unavailable",
            "Catalogue unavailable",
            "UNAVAILABLE",
        ),
    };

    let payload = Problem {
        problem_type,
        title,
        status: status.as_u16(),
        code,
        request_id,
    };
    let mut response = (status, Json(payload)).into_response();
    response.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/problem+json"),
    );
    with_response_headers(response, request_id)
}

fn router<R: CatalogueReader + Send + 'static>(reader: R) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/agencies", get(list_agencies))
        .route("/v1/datasets", get(list_datasets::<R>))
        .route("/v1/datasets/{id}", get(dataset::<R>))
        .route("/v1/datasets/{id}/freshness", get(freshness::<R>))
        .route(
            "/v1/datasets/{id}/versions",
            get(synthetic_metadata::versions::<R>),
        )
        .route(
            "/v1/datasets/{id}/schema",
            get(synthetic_metadata::schema::<R>),
        )
        .route(
            "/v1/datasets/{id}/manifest",
            get(synthetic_metadata::manifest::<R>),
        )
        .route("/v1/datasets/{id}/quality", get(quality::<R>))
        .route("/v1/datasets/{id}/records", get(records::<R>))
        .route("/v1/datasets/{id}/exports", get(exports::<R>))
        .route(
            "/v1/datasets/{id}/exports/{revision}",
            get(export_revision::<R>),
        )
        .route("/v1/datasets/{id}/download", get(download::<R>))
        .with_state(Arc::new(reader))
}

async fn health() -> Response {
    #[derive(Serialize)]
    struct Liveness {
        status: &'static str,
    }

    let request_id = next_request_id();
    respond(Ok(Liveness { status: "ok" }), &request_id)
}

fn default_page_limit() -> u16 {
    100
}

fn valid_page_query(limit: u16, raw: Option<&str>) -> bool {
    (1..=1000).contains(&limit) && raw.is_none_or(valid_query_encoding)
}

fn valid_snapshot_version(version: Option<&str>) -> bool {
    version.is_none_or(|version| VersionId::new(version).is_ok())
}

fn valid_query_encoding(raw: &str) -> bool {
    raw.split('%').skip(1).all(|suffix| {
        suffix
            .as_bytes()
            .get(..2)
            .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
    }) && percent_decode_str(raw).decode_utf8().is_ok()
}

async fn list_agencies(
    RawQuery(raw): RawQuery,
    query: Result<Query<PageQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query)) if valid_page_query(query.limit, raw.as_deref()) => Ok(ListEnvelope {
            data: vec![FIXTURE_AGENCY],
            next_cursor: None,
            request_id: &request_id,
        }),
        _ => Err(ApiError::InvalidRequest("Invalid agency query")),
    };
    respond(result, &request_id)
}

async fn list_datasets<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    RawQuery(raw): RawQuery,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query))
            if query.cursor.is_none()
                && query.valid_filters()
                && valid_page_query(query.limit, raw.as_deref()) =>
        {
            list_fixture(
                reader.as_ref(),
                &query,
                snapshot.map(|Extension(snapshot)| snapshot),
            )
            .await
        }
        _ => Err(ApiError::InvalidRequest("Invalid catalogue query")),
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

async fn list_fixture<R: CatalogueReader>(
    reader: &R,
    query: &ListQuery,
    snapshot: Option<SyntheticSnapshot>,
) -> Result<Vec<PublicDataset>, ApiError> {
    match get_dataset(reader, FIXTURE_ID).await {
        Ok(dataset) => {
            let dataset = PublicDataset::project(dataset, snapshot)?;
            Ok(query
                .matches(&dataset)
                .then_some(dataset)
                .into_iter()
                .collect())
        }
        Err(CatalogueError::NotFound) => Ok(Vec::new()),
        Err(_) => Err(ApiError::Unavailable),
    }
}

async fn dataset<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let request_id = next_request_id();
    let result = read_dataset(reader.as_ref(), path)
        .await
        .and_then(|dataset| {
            PublicDataset::project(dataset, snapshot.map(|Extension(snapshot)| snapshot))
        });
    respond_detail(result, &request_id)
}

async fn freshness<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let request_id = next_request_id();
    let result = read_dataset(reader.as_ref(), path)
        .await
        .and_then(|dataset| {
            if dataset.dataset_id != FIXTURE_ID || (dataset.enabled && snapshot.is_none()) {
                return Err(CatalogueError::Unavailable);
            }

            Ok(UNKNOWN_FRESHNESS)
        });
    respond_detail(result, &request_id)
}

async fn quality<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<SnapshotQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let error = match query {
        Ok(Query(query))
            if raw.as_deref().is_none_or(valid_query_encoding)
                && valid_snapshot_version(query.version.as_deref()) =>
        {
            snapshot_error(reader.as_ref(), path).await
        }
        _ => ApiError::InvalidRequest("Invalid snapshot query"),
    };
    problem(error, &request_id)
}

async fn records<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<RecordQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query))
            if valid_page_query(query.limit, raw.as_deref())
                && valid_snapshot_version(query.version.as_deref()) =>
        {
            read_enabled_dataset(reader.as_ref(), path)
                .await
                .and_then(|dataset| {
                    snapshot
                        .map(|Extension(snapshot)| snapshot)
                        .ok_or(ApiError::Unavailable)?
                        .records(dataset, query.version.as_deref())
                })
        }
        _ => Err(ApiError::InvalidRequest("Invalid record query")),
    };
    respond(result, &request_id)
}

async fn exports<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    artifact: Option<Extension<Arc<CsvExport>>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<VersionQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query))
            if raw.as_deref().is_none_or(valid_query_encoding)
                && VersionId::new(&query.version).is_ok() =>
        {
            read_csv_export(reader.as_ref(), path, artifact, Some(&query.version)).await
        }
        _ => Err(ApiError::InvalidRequest("Invalid export query")),
    };
    match result {
        Ok(artifact) => respond(
            Ok(DetailEnvelope {
                data: [artifact.metadata()],
                request_id: &request_id,
            }),
            &request_id,
        ),
        Err(error) => problem(error, &request_id),
    }
}

async fn download<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    artifact: Option<Extension<Arc<CsvExport>>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<DownloadQuery>, QueryRejection>,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query))
            if raw.as_deref().is_none_or(valid_query_encoding)
                && valid_snapshot_version(query.version.as_deref()) =>
        {
            match query.format {
                DownloadFormat::Unsupported => Err(ApiError::UnsupportedFormat),
                DownloadFormat::Csv | DownloadFormat::Parquet | DownloadFormat::Ndjson => {
                    read_csv_export(reader.as_ref(), path, artifact, query.version.as_deref())
                        .await
                        .and_then(|artifact| match query.format {
                            DownloadFormat::Csv => Ok(artifact),
                            _ => Err(ApiError::NotFound),
                        })
                }
            }
        }
        _ => Err(ApiError::InvalidRequest("Invalid download query")),
    };
    match result {
        Ok(artifact) => with_response_headers(artifact.redirect(), &request_id),
        Err(error) => problem(error, &request_id),
    }
}

async fn export_revision<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    artifact: Option<Extension<Arc<CsvExport>>>,
    path: Result<Path<(String, String)>, PathRejection>,
    headers: HeaderMap,
) -> Response {
    let request_id = next_request_id();
    let result = match path {
        Ok(Path((id, revision)))
            if !revision.is_empty()
                && revision
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')) =>
        {
            read_csv_export(reader.as_ref(), Ok(Path(id)), artifact, None)
                .await
                .and_then(|artifact| {
                    if revision == artifact.revision() {
                        Ok(artifact.response(&headers))
                    } else {
                        Err(ApiError::NotFound)
                    }
                })
        }
        _ => Err(ApiError::InvalidRequest("Invalid export revision")),
    };
    match result {
        Ok(response) => with_response_headers(response, &request_id),
        Err(error) => problem(error, &request_id),
    }
}

async fn read_csv_export<R: CatalogueReader>(
    reader: &R,
    path: Result<Path<String>, PathRejection>,
    artifact: Option<Extension<Arc<CsvExport>>>,
    version: Option<&str>,
) -> Result<Arc<CsvExport>, ApiError> {
    let dataset = read_enabled_dataset(reader, path).await?;
    let Extension(artifact) = artifact.ok_or(ApiError::Unavailable)?;
    artifact.check_access(dataset, version)?;
    Ok(artifact)
}

async fn snapshot_error<R: CatalogueReader>(
    reader: &R,
    path: Result<Path<String>, PathRejection>,
) -> ApiError {
    read_enabled_dataset(reader, path)
        .await
        .err()
        .unwrap_or(ApiError::Unavailable)
}

async fn read_enabled_dataset<R: CatalogueReader>(
    reader: &R,
    path: Result<Path<String>, PathRejection>,
) -> Result<CatalogueDataset, ApiError> {
    let dataset = read_dataset(reader, path).await?;
    if !dataset.enabled {
        return Err(ApiError::DatasetDisabled);
    }
    Ok(dataset)
}

async fn read_dataset<R: CatalogueReader>(
    reader: &R,
    path: Result<Path<String>, PathRejection>,
) -> Result<CatalogueDataset, CatalogueError> {
    let Path(id) = path.map_err(|_| CatalogueError::InvalidIdentifier)?;
    get_dataset(reader, &id).await
}

fn respond_detail<T: Serialize>(result: Result<T, CatalogueError>, request_id: &str) -> Response {
    respond(
        result
            .map(|data| DetailEnvelope { data, request_id })
            .map_err(ApiError::from),
        request_id,
    )
}

fn next_request_id() -> String {
    format!("dev-{}", NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed))
}

fn respond<T: Serialize>(result: Result<T, ApiError>, request_id: &str) -> Response {
    match result {
        Ok(data) => with_response_headers(Json(data).into_response(), request_id),
        Err(error) => problem(error, request_id),
    }
}

fn with_response_headers(mut response: Response, request_id: &str) -> Response {
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        "x-request-id",
        HeaderValue::from_str(request_id).expect("generated request ID contains only ASCII"),
    );
    response
}

#[derive(Default)]
struct SyntheticReader {
    snapshot: Option<SyntheticSnapshot>,
}

impl CatalogueReader for SyntheticReader {
    async fn find_dataset(
        &self,
        id: DatasetId<'_>,
    ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
        Ok((id.as_str() == FIXTURE_ID).then(|| CatalogueDataset {
            dataset_id: FIXTURE_ID.to_owned(),
            publisher: "RakyatData synthetic fixture".to_owned(),
            source_url: format!("https://{FIXTURE_HOST}/catalogue"),
            license: self.snapshot.map(|snapshot| snapshot.license.to_owned()),
            enabled: self.snapshot.is_some(),
            agency_ids: vec![FIXTURE_AGENCY.id.to_owned()],
        }))
    }
}

struct StartupOptions {
    port: u16,
    snapshot: Option<SyntheticSnapshot>,
    persisted: bool,
}

impl StartupOptions {
    fn parse(mut args: impl Iterator<Item = String>) -> io::Result<Self> {
        let mut port = None;
        let mut snapshot = None;
        #[cfg(unix)]
        let mut persisted = false;
        #[cfg(not(unix))]
        let persisted = false;
        while let Some(option) = args.next() {
            match option.as_str() {
                "--port" if port.is_none() => {
                    port = Some(
                        args.next()
                            .and_then(|value| value.parse().ok())
                            .ok_or_else(|| {
                                io::Error::new(
                                    io::ErrorKind::InvalidInput,
                                    "port must be an integer in 0..=65535",
                                )
                            })?,
                    );
                }
                "--synthetic-records" if snapshot.is_none() => snapshot = Some(SYNTHETIC_SNAPSHOT),
                #[cfg(unix)]
                "--persisted-records" if !persisted => persisted = true,
                _ => {
                    #[cfg(unix)]
                    let usage = "usage: rakyatdata-api [--port PORT] [--synthetic-records | --persisted-records]";
                    #[cfg(not(unix))]
                    let usage = "usage: rakyatdata-api [--port PORT] [--synthetic-records]";
                    return Err(io::Error::new(io::ErrorKind::InvalidInput, usage));
                }
            }
        }
        Ok(Self {
            port: port.unwrap_or(3000),
            snapshot,
            persisted,
        })
    }
}

/// Start the explicitly selected local API profile on loopback.
///
/// # Errors
///
/// Returns startup or listener errors.
pub async fn serve_local() -> io::Result<()> {
    let options = StartupOptions::parse(std::env::args().skip(1))?;
    if options.persisted && options.snapshot.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "choose one local profile",
        ));
    }
    #[cfg(unix)]
    if options.persisted {
        return persisted::serve(options.port).await;
    }
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, options.port);
    let listener = TcpListener::bind(address).await?;
    println!("Listening on http://{}", listener.local_addr()?);
    let app = router(SyntheticReader {
        snapshot: options.snapshot,
    });
    let app = match options.snapshot {
        Some(snapshot) => app
            .layer(Extension(snapshot))
            .layer(Extension(Arc::new(CsvExport::new(snapshot)))),
        None => app,
    };
    axum::serve(listener, app).await
}

#[cfg(all(unix, feature = "staging"))]
pub use persisted::public::public_router;
#[cfg(all(unix, feature = "staging"))]
pub use persisted::staging::staging_router;

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{
            Request,
            header::{ETAG, IF_NONE_MATCH, LAST_MODIFIED},
            request::Builder,
            response::Parts,
        },
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;

    async fn request_json(app: Router, uri: &str) -> (Parts, Value) {
        send_json(app, Request::builder().uri(uri)).await
    }

    async fn send_json(app: Router, request: Builder) -> (Parts, Value) {
        let response = app
            .oneshot(
                request
                    .header("x-request-id", "caller-request-id")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let (parts, body) = response.into_parts();
        let data: Value = serde_json::from_slice(&to_bytes(body, 4096).await.unwrap()).unwrap();
        assert_eq!(parts.headers[CACHE_CONTROL], "no-store");
        let request_id = parts.headers["x-request-id"].to_str().unwrap();
        assert!(request_id.starts_with("dev-"));
        (parts, data)
    }

    async fn request(app: Router, uri: &str) -> (StatusCode, String, Value) {
        let (parts, data) = request_json(app, uri).await;
        assert_eq!(
            data["request_id"],
            parts.headers["x-request-id"].to_str().unwrap()
        );
        (
            parts.status,
            parts.headers[CONTENT_TYPE].to_str().unwrap().to_owned(),
            data,
        )
    }

    struct NeverReadCatalogue;

    impl CatalogueReader for NeverReadCatalogue {
        async fn find_dataset(
            &self,
            _: DatasetId<'_>,
        ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
            panic!("request must not read the catalogue");
        }
    }

    #[tokio::test]
    async fn reports_process_liveness_without_reading_the_catalogue() {
        let app = router(NeverReadCatalogue);
        let (parts, body) = request_json(app.clone(), "/health").await;
        assert_eq!(parts.status, StatusCode::OK);
        assert_eq!(parts.headers[CONTENT_TYPE], "application/json");
        assert_eq!(body, json!({"status": "ok"}));
        assert_ne!(parts.headers["x-request-id"], "caller-request-id");
        let (again, _) = request_json(app, "/health").await;
        assert_ne!(parts.headers["x-request-id"], again.headers["x-request-id"]);
    }

    #[tokio::test]
    async fn returns_public_fixture_metadata() {
        let uri = format!("/v1/datasets/{FIXTURE_ID}");
        let (status, content_type, body) = request(router(SyntheticReader::default()), &uri).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type, "application/json");
        assert_eq!(
            body,
            json!({
                "data": {
                    "id": FIXTURE_ID,
                    "publisher": "RakyatData synthetic fixture",
                    "source": "https://example.invalid/catalogue",
                    "license": null,
                    "enabled": false,
                    "current_version": null,
                    "agency_ids": ["synthetic_agency"]
                },
                "request_id": &body["request_id"]
            })
        );
        let (_, _, again) = request(router(SyntheticReader::default()), &uri).await;
        assert_ne!(body["request_id"], again["request_id"]);
    }

    #[tokio::test]
    async fn returns_unknown_freshness_for_the_uningested_fixture() {
        let app = router(SyntheticReader::default());
        let uri = format!("/v1/datasets/{FIXTURE_ID}/freshness");
        let (status, content_type, body) = request(app.clone(), &uri).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type, "application/json");
        assert_eq!(
            body,
            json!({
                "data": {
                    "status": "unknown",
                    "retrieved_at": null,
                    "source_published_at": null
                },
                "request_id": &body["request_id"]
            })
        );
        let (_, _, again) = request(app, &uri).await;
        assert_eq!(body["data"], again["data"]);
        assert_ne!(body["request_id"], again["request_id"]);
    }

    async fn assert_problem(
        app: Router,
        uri: &str,
        expected_status: StatusCode,
        expected_kind: &str,
        expected_code: &str,
        expected_title: &str,
    ) {
        let (status, content_type, body) = request(app, uri).await;
        assert_eq!(status, expected_status);
        assert_eq!(content_type, "application/problem+json");
        assert_eq!(
            body,
            json!({
                "type": format!("urn:rakyatdata:problem:{expected_kind}"),
                "title": expected_title,
                "status": status.as_u16(),
                "code": expected_code,
                "request_id": &body["request_id"]
            })
        );
    }

    #[tokio::test]
    async fn distinguishes_malformed_and_unknown_ids() {
        for id in ["Invalid", "%FF"] {
            assert_problem(
                router(SyntheticReader::default()),
                &format!("/v1/datasets/{id}"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid dataset identifier",
            )
            .await;
        }
        assert_problem(
            router(SyntheticReader::default()),
            "/v1/datasets/missing",
            StatusCode::NOT_FOUND,
            "not-found",
            "NOT_FOUND",
            "Dataset not found",
        )
        .await;
    }

    #[tokio::test]
    async fn freshness_distinguishes_invalid_and_missing_dataset_ids() {
        for id in ["Invalid", "%FF"] {
            assert_problem(
                router(FailingReader),
                &format!("/v1/datasets/{id}/freshness"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid dataset identifier",
            )
            .await;
        }
        assert_problem(
            router(SyntheticReader::default()),
            "/v1/datasets/missing/freshness",
            StatusCode::NOT_FOUND,
            "not-found",
            "NOT_FOUND",
            "Dataset not found",
        )
        .await;
    }

    #[tokio::test]
    async fn lists_the_same_dataset_as_the_detail_route() {
        let app = router(SyntheticReader::default());
        let (_, _, detail) = request(app.clone(), &format!("/v1/datasets/{FIXTURE_ID}")).await;
        for uri in [
            "/v1/datasets",
            "/v1/datasets?limit=1",
            "/v1/datasets?limit=1000&enabled=false&agency_id=synthetic%5Fagency",
        ] {
            let (status, content_type, body) = request(app.clone(), uri).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(content_type, "application/json");
            assert_eq!(
                body,
                json!({
                    "data": [&detail["data"]],
                    "next_cursor": null,
                    "request_id": &body["request_id"]
                })
            );
            assert_ne!(body["request_id"], detail["request_id"]);
        }
    }

    #[tokio::test]
    async fn excludes_the_fixture_using_either_filter() {
        let app = router(SyntheticReader::default());
        for uri in [
            "/v1/datasets?enabled=true",
            "/v1/datasets?agency_id=another_agency",
            "/v1/datasets?agency_id=unknown_%E6%A9%9F%E6%A7%8B",
        ] {
            let (status, content_type, body) = request(app.clone(), uri).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(content_type, "application/json");
            assert_eq!(
                body,
                json!({"data": [], "next_cursor": null, "request_id": &body["request_id"]})
            );
        }
    }

    #[tokio::test]
    async fn rejects_invalid_duplicate_and_unsupported_query_fields_before_reading() {
        let app = router(FailingReader);
        for uri in [
            "/v1/datasets?limit=0",
            "/v1/datasets?limit=1001",
            "/v1/datasets?limit=1.5",
            "/v1/datasets?limit=1&limit=2",
            "/v1/datasets?enabled=1",
            "/v1/datasets?enabled=false&enabled=false",
            "/v1/datasets?agency_id=%20",
            "/v1/datasets?agency_id=%00",
            "/v1/datasets?agency_id=%FF",
            "/v1/datasets?agency_id=invalid%zz",
            "/v1/datasets?agency_id=a&agency_id=b",
            "/v1/datasets?cursor=opaque_token",
            "/v1/datasets?cursor=",
            "/v1/datasets?unknown=private_value",
        ] {
            assert_problem(
                app.clone(),
                uri,
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid catalogue query",
            )
            .await;
        }
    }

    struct MissingReader;

    impl CatalogueReader for MissingReader {
        async fn find_dataset(
            &self,
            _: DatasetId<'_>,
        ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn lists_no_data_when_the_fixture_is_absent() {
        let (status, content_type, body) = request(router(MissingReader), "/v1/datasets").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type, "application/json");
        assert_eq!(
            body,
            json!({"data": [], "next_cursor": null, "request_id": &body["request_id"]})
        );
    }

    #[tokio::test]
    async fn lists_the_synthetic_agency_at_default_and_boundary_limits() {
        let app = router(SyntheticReader::default());
        for uri in [
            "/v1/agencies",
            "/v1/agencies?limit=1",
            "/v1/agencies?limit=1000",
        ] {
            let (status, content_type, body) = request(app.clone(), uri).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(content_type, "application/json");
            assert_eq!(
                body,
                json!({
                    "data": [{"id": "synthetic_agency", "name": "RakyatData synthetic agency"}],
                    "next_cursor": null,
                    "request_id": &body["request_id"]
                })
            );
        }
    }

    #[tokio::test]
    async fn rejects_invalid_duplicate_and_unsupported_agency_query_fields() {
        let app = router(SyntheticReader::default());
        for uri in [
            "/v1/agencies?limit=0",
            "/v1/agencies?limit=1001",
            "/v1/agencies?limit=1.5",
            "/v1/agencies?limit=-1",
            "/v1/agencies?limit=",
            "/v1/agencies?limit=1&limit=2",
            "/v1/agencies?limit=%FF",
            "/v1/agencies?limit=10%zz",
            "/v1/agencies?cursor",
            "/v1/agencies?cursor=",
            "/v1/agencies?cursor=opaque_token",
            "/v1/agencies?enabled=false",
        ] {
            assert_problem(
                app.clone(),
                uri,
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid agency query",
            )
            .await;
        }
    }

    #[tokio::test]
    async fn discovered_agency_id_matches_dataset_detail_and_filter() {
        let app = router(SyntheticReader::default());
        let (_, _, agencies) = request(app.clone(), "/v1/agencies").await;
        let agency_id = agencies["data"][0]["id"].as_str().unwrap();
        let (_, _, detail) = request(app.clone(), &format!("/v1/datasets/{FIXTURE_ID}")).await;
        assert_eq!(detail["data"]["agency_ids"], json!([agency_id]));
        let (status, _, datasets) =
            request(app, &format!("/v1/datasets?agency_id={agency_id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(datasets["data"], json!([&detail["data"]]));
    }

    struct FailingReader;

    impl CatalogueReader for FailingReader {
        async fn find_dataset(
            &self,
            _: DatasetId<'_>,
        ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
            Err(CatalogueUnavailable)
        }
    }

    struct InvalidProjection {
        source_url: &'static str,
        agency_ids: Vec<String>,
    }

    impl CatalogueReader for InvalidProjection {
        async fn find_dataset(
            &self,
            id: DatasetId<'_>,
        ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
            Ok(Some(CatalogueDataset {
                dataset_id: id.as_str().to_owned(),
                publisher: "Synthetic publisher".to_owned(),
                source_url: self.source_url.to_owned(),
                license: None,
                enabled: false,
                agency_ids: self.agency_ids.clone(),
            }))
        }
    }

    async fn assert_unavailable(app: Router, uri: &str) {
        assert_problem(
            app,
            uri,
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "UNAVAILABLE",
            "Catalogue unavailable",
        )
        .await;
    }

    #[tokio::test]
    async fn redacts_storage_failures() {
        assert_unavailable(router(FailingReader), &format!("/v1/datasets/{FIXTURE_ID}")).await;
        assert_unavailable(router(FailingReader), "/v1/datasets").await;
        assert_unavailable(
            router(FailingReader),
            &format!("/v1/datasets/{FIXTURE_ID}/freshness"),
        )
        .await;
    }

    struct FixtureOverrideReader {
        enabled: bool,
    }

    impl CatalogueReader for FixtureOverrideReader {
        async fn find_dataset(
            &self,
            id: DatasetId<'_>,
        ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
            let fixture_id = DatasetId::new(FIXTURE_ID).unwrap();
            Ok(SyntheticReader::default()
                .find_dataset(fixture_id)
                .await?
                .map(|mut dataset| {
                    dataset.dataset_id = id.as_str().to_owned();
                    dataset.enabled = self.enabled;
                    dataset
                }))
        }
    }

    #[tokio::test]
    async fn freshness_does_not_project_enabled_or_other_existing_datasets() {
        assert_unavailable(
            router(FixtureOverrideReader { enabled: true }),
            &format!("/v1/datasets/{FIXTURE_ID}/freshness"),
        )
        .await;
        assert_unavailable(
            router(FixtureOverrideReader { enabled: false }),
            "/v1/datasets/another_dataset/freshness",
        )
        .await;
    }

    async fn assert_conditional_request_is_forbidden(app: Router, uri: &str) {
        let (parts, body) =
            send_json(app, Request::builder().uri(uri).header(IF_NONE_MATCH, "*")).await;
        assert_eq!(parts.status, StatusCode::FORBIDDEN);
        assert_eq!(parts.headers[CONTENT_TYPE], "application/problem+json");
        assert!(!parts.headers.contains_key(ETAG));
        assert!(!parts.headers.contains_key(LAST_MODIFIED));
        assert_eq!(
            body,
            json!({
                "type": "urn:rakyatdata:problem:dataset-disabled",
                "title": "Dataset disabled",
                "status": 403,
                "code": "DATASET_DISABLED",
                "request_id": parts.headers["x-request-id"].to_str().unwrap()
            })
        );
    }

    #[tokio::test]
    async fn disabled_versions_are_forbidden_even_with_conditional_requests() {
        let app = router(SyntheticReader::default());
        for query in ["", "?limit=1", "?limit=1000"] {
            let uri = format!("/v1/datasets/{FIXTURE_ID}/versions{query}");
            assert_conditional_request_is_forbidden(app.clone(), &uri).await;
        }
        assert_problem(
            router(FixtureOverrideReader { enabled: false }),
            "/v1/datasets/another_dataset/versions",
            StatusCode::FORBIDDEN,
            "dataset-disabled",
            "DATASET_DISABLED",
            "Dataset disabled",
        )
        .await;
    }

    #[tokio::test]
    async fn versions_validate_queries_and_ids_before_reading() {
        let app = router(NeverReadCatalogue);
        for query in [
            "limit=0",
            "limit=1001",
            "limit=1.5",
            "limit=1&limit=2",
            "limit=%FF",
            "limit=10%zz",
            "cursor=",
            "cursor=opaque",
            "unknown=private_value",
        ] {
            assert_problem(
                app.clone(),
                &format!("/v1/datasets/{FIXTURE_ID}/versions?{query}"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid version query",
            )
            .await;
        }
        for id in ["Invalid", "%FF"] {
            assert_problem(
                app.clone(),
                &format!("/v1/datasets/{id}/versions"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid dataset identifier",
            )
            .await;
        }
    }

    #[tokio::test]
    async fn versions_distinguish_missing_datasets_and_unavailable_version_storage() {
        assert_problem(
            router(SyntheticReader::default()),
            "/v1/datasets/missing/versions",
            StatusCode::NOT_FOUND,
            "not-found",
            "NOT_FOUND",
            "Dataset not found",
        )
        .await;
        let uri = format!("/v1/datasets/{FIXTURE_ID}/versions");
        assert_unavailable(router(FailingReader), &uri).await;
        assert_unavailable(router(FixtureOverrideReader { enabled: true }), &uri).await;
    }

    #[tokio::test]
    async fn disabled_snapshot_metadata_is_forbidden_even_with_conditional_requests() {
        for route in ["schema", "quality"] {
            let app = router(SyntheticReader::default());
            for query in ["", "?version=opaque%2Bversion"] {
                let uri = format!("/v1/datasets/{FIXTURE_ID}/{route}{query}");
                assert_conditional_request_is_forbidden(app.clone(), &uri).await;
            }
            assert_problem(
                router(FixtureOverrideReader { enabled: false }),
                &format!("/v1/datasets/another_dataset/{route}?version=opaque"),
                StatusCode::FORBIDDEN,
                "dataset-disabled",
                "DATASET_DISABLED",
                "Dataset disabled",
            )
            .await;
        }
    }

    #[tokio::test]
    async fn snapshot_metadata_rejects_invalid_queries_and_ids_before_reading() {
        let app = router(NeverReadCatalogue);
        for route in ["schema", "quality"] {
            let too_long = format!("version={}", "v".repeat(257));
            for query in [
                "version=",
                "version=%20",
                "version=%00",
                "version=%FF",
                "version=%zz",
                "version=%EF%B7%90",
                "version=a&version=b",
                "cursor=",
                "limit=1",
                "unknown=private_value",
                &too_long,
            ] {
                assert_problem(
                    app.clone(),
                    &format!("/v1/datasets/{FIXTURE_ID}/{route}?{query}"),
                    StatusCode::BAD_REQUEST,
                    "invalid-request",
                    "INVALID_REQUEST",
                    "Invalid snapshot query",
                )
                .await;
            }
            for id in ["Invalid", "%FF"] {
                assert_problem(
                    app.clone(),
                    &format!("/v1/datasets/{id}/{route}"),
                    StatusCode::BAD_REQUEST,
                    "invalid-request",
                    "INVALID_REQUEST",
                    "Invalid dataset identifier",
                )
                .await;
            }
        }
    }

    #[tokio::test]
    async fn snapshot_metadata_distinguishes_missing_datasets_and_unavailable_storage() {
        for route in ["schema", "quality"] {
            assert_problem(
                router(SyntheticReader::default()),
                &format!("/v1/datasets/missing/{route}"),
                StatusCode::NOT_FOUND,
                "not-found",
                "NOT_FOUND",
                "Dataset not found",
            )
            .await;
            let uri = format!("/v1/datasets/{FIXTURE_ID}/{route}?version=opaque");
            assert_unavailable(router(FailingReader), &uri).await;
            assert_unavailable(router(FixtureOverrideReader { enabled: true }), &uri).await;
        }
    }

    #[tokio::test]
    async fn manifest_validates_the_version_before_reading_and_fails_closed_without_a_snapshot() {
        let app = router(NeverReadCatalogue);
        for query in [
            "",
            "?version=",
            "?version=private%FF",
            "?version=a&version=b",
        ] {
            assert_problem(
                app.clone(),
                &format!("/v1/datasets/{FIXTURE_ID}/manifest{query}"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid manifest query",
            )
            .await;
        }

        let version = SYNTHETIC_SNAPSHOT.version;
        let uri = format!("/v1/datasets/{FIXTURE_ID}/manifest?version={version}");
        assert_conditional_request_is_forbidden(router(SyntheticReader::default()), &uri).await;
        assert_unavailable(router(FailingReader), &uri).await;
        assert_unavailable(router(FixtureOverrideReader { enabled: true }), &uri).await;
    }

    #[tokio::test]
    async fn disabled_records_are_forbidden_even_with_conditional_requests() {
        let app = router(SyntheticReader::default());
        for query in ["", "?limit=1", "?limit=1000&version=opaque%2Bversion"] {
            let uri = format!("/v1/datasets/{FIXTURE_ID}/records{query}");
            assert_conditional_request_is_forbidden(app.clone(), &uri).await;
        }
        assert_problem(
            router(FixtureOverrideReader { enabled: false }),
            "/v1/datasets/another_dataset/records",
            StatusCode::FORBIDDEN,
            "dataset-disabled",
            "DATASET_DISABLED",
            "Dataset disabled",
        )
        .await;
    }

    #[tokio::test]
    async fn records_validate_queries_and_ids_before_reading() {
        let app = router(NeverReadCatalogue);
        let too_long = format!("version={}", "v".repeat(257));
        for query in [
            "limit=0",
            "limit=1001",
            "limit=1.5",
            "limit=1&limit=2",
            "version=",
            "version=%20",
            "version=%00",
            "version=%FF",
            "version=%zz",
            "version=%EF%B7%90",
            "version=a&version=b",
            "cursor=",
            "cursor=opaque",
            "filters=",
            "filters=private_value",
            "sort=private_value",
            "unknown=private_value",
            &too_long,
        ] {
            assert_problem(
                app.clone(),
                &format!("/v1/datasets/{FIXTURE_ID}/records?{query}"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid record query",
            )
            .await;
        }
        for id in ["Invalid", "%FF"] {
            assert_problem(
                app.clone(),
                &format!("/v1/datasets/{id}/records"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid dataset identifier",
            )
            .await;
        }
    }

    #[tokio::test]
    async fn records_distinguish_missing_datasets_and_unavailable_storage() {
        assert_problem(
            router(SyntheticReader::default()),
            "/v1/datasets/missing/records",
            StatusCode::NOT_FOUND,
            "not-found",
            "NOT_FOUND",
            "Dataset not found",
        )
        .await;
        let uri = format!("/v1/datasets/{FIXTURE_ID}/records?version=opaque");
        assert_unavailable(router(FailingReader), &uri).await;
        assert_unavailable(router(FixtureOverrideReader { enabled: true }), &uri).await;
    }

    #[tokio::test]
    async fn local_snapshot_cannot_override_catalogue_access_or_identity() {
        let artifact = Arc::new(CsvExport::new(SYNTHETIC_SNAPSHOT));
        let disabled = router(FixtureOverrideReader { enabled: false })
            .layer(Extension(SYNTHETIC_SNAPSHOT))
            .layer(Extension(Arc::clone(&artifact)));
        let uri = format!("/v1/datasets/{FIXTURE_ID}/records?version=other_version");
        assert_conditional_request_is_forbidden(disabled.clone(), &uri).await;
        let uri = format!("/v1/datasets/{FIXTURE_ID}/exports/{}", artifact.revision());
        assert_conditional_request_is_forbidden(disabled, &uri).await;

        let unrelated = router(FixtureOverrideReader { enabled: true })
            .layer(Extension(SYNTHETIC_SNAPSHOT))
            .layer(Extension(Arc::clone(&artifact)));
        assert_unavailable(unrelated.clone(), "/v1/datasets/another_dataset/records").await;
        assert_unavailable(unrelated.clone(), "/v1/datasets/another_dataset/freshness").await;
        let uri = format!(
            "/v1/datasets/another_dataset/exports/{}",
            artifact.revision()
        );
        assert_unavailable(unrelated, &uri).await;
    }

    #[test]
    fn startup_options_require_a_single_explicit_snapshot_opt_in() {
        let parse = |args: &[&str]| StartupOptions::parse(args.iter().map(|arg| (*arg).to_owned()));
        let standard = parse(&[]).unwrap();
        assert_eq!(standard.port, 3000);
        assert!(standard.snapshot.is_none());

        for args in [
            ["--synthetic-records", "--port", "0"],
            ["--port", "0", "--synthetic-records"],
        ] {
            let options = parse(&args).unwrap();
            assert_eq!(options.port, 0);
            assert!(options.snapshot.is_some());
        }
        for args in [
            &["--synthetic-records", "--synthetic-records"][..],
            &["--port", "0", "--port", "1"],
            &["--port"],
            &["--port", "65536"],
        ] {
            assert_eq!(
                parse(args).err().unwrap().kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }

    #[tokio::test]
    async fn export_routes_validate_queries_without_reading_the_catalogue() {
        let app = router(NeverReadCatalogue);
        for (suffix, title) in [
            ("exports", "Invalid export query"),
            ("exports?version=", "Invalid export query"),
            ("exports?version=opaque&format=csv", "Invalid export query"),
            ("exports/csv%2Fprivate", "Invalid export revision"),
            ("exports/%FF", "Invalid export revision"),
            ("download?version=%FF", "Invalid download query"),
            ("download?format=%zz", "Invalid download query"),
            (
                "download?format=csv&format=parquet",
                "Invalid download query",
            ),
            ("download?format=unknown&version=", "Invalid download query"),
        ] {
            assert_problem(
                app.clone(),
                &format!("/v1/datasets/{FIXTURE_ID}/{suffix}"),
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                title,
            )
            .await;
        }
        for format in ["", "CSV", "private_value"] {
            assert_problem(
                app.clone(),
                &format!("/v1/datasets/{FIXTURE_ID}/download?format={format}"),
                StatusCode::BAD_REQUEST,
                "unsupported-format",
                "UNSUPPORTED_FORMAT",
                "Unsupported export format",
            )
            .await;
        }
    }

    #[tokio::test]
    async fn export_routes_fail_closed_without_export_storage() {
        for suffix in ["exports?version=opaque", "download", "exports/csv_opaque"] {
            let uri = format!("/v1/datasets/{FIXTURE_ID}/{suffix}");
            assert_unavailable(router(FailingReader), &uri).await;
            assert_unavailable(router(FixtureOverrideReader { enabled: true }), &uri).await;
        }
    }

    #[tokio::test]
    async fn redacts_invalid_public_projection() {
        for (source_url, agency_ids) in [
            ("https://example.invalid/catalogue", vec![]),
            (
                "https://user:password@example.invalid/catalogue",
                vec!["agency".to_owned()],
            ),
            (
                "https://example.invalid/catalogue?private=value",
                vec!["agency".to_owned()],
            ),
            (
                "https://private.invalid/catalogue",
                vec!["agency".to_owned()],
            ),
        ] {
            assert_unavailable(
                router(InvalidProjection {
                    source_url,
                    agency_ids: agency_ids.clone(),
                }),
                &format!("/v1/datasets/{FIXTURE_ID}"),
            )
            .await;
            assert_unavailable(
                router(InvalidProjection {
                    source_url,
                    agency_ids,
                }),
                "/v1/datasets?enabled=true",
            )
            .await;
        }
    }
}

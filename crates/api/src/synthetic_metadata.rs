use axum::{
    Extension,
    body::Bytes,
    extract::{
        Path, Query, RawQuery, State,
        rejection::{PathRejection, QueryRejection},
    },
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{CONTENT_TYPE, ETAG, VARY},
    },
    response::{IntoResponse, Response},
};
use rakyatdata_core::catalogue::CatalogueReader;
use serde::Serialize;
use std::sync::Arc;

use crate::{
    ApiError, FIXTURE_ID, PageQuery, SnapshotProvenance, SnapshotQuery, SyntheticSnapshot,
    VersionQuery, next_request_id, problem, read_enabled_dataset,
    representation::{if_none_match, sha256, strong_etag},
    valid_page_query, valid_query_encoding, valid_snapshot_version, with_response_headers,
};

const FIXTURE_PUBLISHED_AT: &str = "2026-12-10T09:10:54Z";
const SCHEMA_FIELDS: [Field; 2] = [
    Field {
        logical_type: "string",
        name: "id",
        nullable: false,
    },
    Field {
        logical_type: "string",
        name: "title_en",
        nullable: false,
    },
];

#[derive(Serialize)]
struct Field {
    logical_type: &'static str,
    name: &'static str,
    nullable: bool,
}

#[derive(Serialize)]
struct SchemaFields {
    fields: &'static [Field],
}

#[derive(Serialize)]
struct DatasetSchema<'a> {
    dataset_id: &'a str,
    version_id: &'static str,
    schema_fingerprint: &'a str,
    #[serde(flatten)]
    schema: SchemaFields,
}

#[derive(Serialize)]
struct Manifest {
    #[serde(flatten)]
    provenance: SnapshotProvenance,
    schema_fingerprint: String,
    retrieved_at: &'static str,
    source_published_at: Option<&'static str>,
    published_at: &'static str,
    transform_revision: &'static str,
}

impl Manifest {
    fn new(provenance: SnapshotProvenance) -> Result<Self, ApiError> {
        Ok(Self {
            provenance,
            schema_fingerprint: schema_fingerprint()?,
            retrieved_at: FIXTURE_PUBLISHED_AT,
            source_published_at: None,
            published_at: FIXTURE_PUBLISHED_AT,
            transform_revision: "synthetic_identity_v1",
        })
    }
}

#[derive(Serialize)]
struct MetadataEnvelope<T> {
    data: T,
}

#[derive(Serialize)]
struct VersionsPage {
    data: [Manifest; 1],
    next_cursor: Option<String>,
}

pub(super) async fn versions<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<PageQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query)) if valid_page_query(query.limit, raw.as_deref()) => {
            read_snapshot(reader.as_ref(), snapshot, path, None)
                .await
                .and_then(Manifest::new)
                .and_then(|manifest| {
                    metadata_response(
                        VersionsPage {
                            data: [manifest],
                            next_cursor: None,
                        },
                        &headers,
                    )
                })
        }
        _ => Err(ApiError::InvalidRequest("Invalid version query")),
    };
    finish(result, &request_id)
}

pub(super) async fn schema<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<SnapshotQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query))
            if raw.as_deref().is_none_or(valid_query_encoding)
                && valid_snapshot_version(query.version.as_deref()) =>
        {
            read_snapshot(reader.as_ref(), snapshot, path, query.version.as_deref())
                .await
                .and_then(|provenance| {
                    let schema_fingerprint = schema_fingerprint()?;
                    metadata_response(
                        MetadataEnvelope {
                            data: DatasetSchema {
                                dataset_id: &provenance.dataset_id,
                                version_id: provenance.version_id,
                                schema_fingerprint: &schema_fingerprint,
                                schema: SchemaFields {
                                    fields: &SCHEMA_FIELDS,
                                },
                            },
                        },
                        &headers,
                    )
                })
        }
        _ => Err(ApiError::InvalidRequest("Invalid snapshot query")),
    };
    finish(result, &request_id)
}

pub(super) async fn manifest<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    path: Result<Path<String>, PathRejection>,
    RawQuery(raw): RawQuery,
    query: Result<Query<VersionQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let request_id = next_request_id();
    let result = match query {
        Ok(Query(query))
            if raw.as_deref().is_none_or(valid_query_encoding)
                && valid_snapshot_version(Some(&query.version)) =>
        {
            read_snapshot(reader.as_ref(), snapshot, path, Some(&query.version))
                .await
                .and_then(Manifest::new)
                .and_then(|data| metadata_response(MetadataEnvelope { data }, &headers))
        }
        _ => Err(ApiError::InvalidRequest("Invalid manifest query")),
    };
    finish(result, &request_id)
}

async fn read_snapshot<R: CatalogueReader>(
    reader: &R,
    snapshot: Option<Extension<SyntheticSnapshot>>,
    path: Result<Path<String>, PathRejection>,
    version: Option<&str>,
) -> Result<SnapshotProvenance, ApiError> {
    let dataset = read_enabled_dataset(reader, path).await?;
    let Extension(snapshot) = snapshot.ok_or(ApiError::Unavailable)?;
    snapshot.resolve(dataset, version)
}

fn schema_fingerprint() -> Result<String, ApiError> {
    // Field keys are declared in canonical JSON order.
    let schema = serde_json::to_vec(&SchemaFields {
        fields: &SCHEMA_FIELDS,
    })
    .map_err(|_| ApiError::Unavailable)?;
    Ok(sha256(&schema))
}

fn metadata_response<T: Serialize>(
    representation: T,
    headers: &HeaderMap,
) -> Result<Response, ApiError> {
    let body = serde_json::to_vec(&representation).map_err(|_| ApiError::Unavailable)?;
    let digest = sha256(&body);
    let mut response = if if_none_match(headers, &digest) {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        let mut response = Bytes::from(body).into_response();
        response
            .headers_mut()
            .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        response
    };
    let headers = response.headers_mut();
    headers.insert(ETAG, strong_etag(&digest));
    headers.insert(VARY, HeaderValue::from_static("X-API-Key"));
    Ok(response)
}

fn finish(result: Result<Response, ApiError>, request_id: &str) -> Response {
    match result {
        Ok(response) => with_response_headers(response, request_id),
        Err(error) => problem(error, request_id),
    }
}

pub(super) fn manifest_link(version: &str) -> HeaderValue {
    HeaderValue::from_str(&format!(
        "</v1/datasets/{FIXTURE_ID}/manifest?version={version}>; rel=\"describedby\""
    ))
    .expect("fixture manifest link is ASCII")
}

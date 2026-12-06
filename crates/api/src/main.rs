//! Synthetic catalogue metadata server for local development.

use axum::{
    Json, Router,
    extract::{Path, State, rejection::PathRejection},
    http::{
        HeaderValue, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    response::{IntoResponse, Response},
    routing::get,
};
use rakyatdata_core::{
    catalogue::{
        CatalogueDataset, CatalogueError, CatalogueReader, CatalogueUnavailable, get_dataset,
    },
    domain::DatasetId,
};
use serde::Serialize;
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
static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Serialize)]
struct DatasetEnvelope<'a> {
    data: PublicDataset,
    request_id: &'a str,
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
}

impl TryFrom<CatalogueDataset> for PublicDataset {
    type Error = CatalogueError;

    fn try_from(dataset: CatalogueDataset) -> Result<Self, Self::Error> {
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

        Ok(Self {
            id: dataset.dataset_id,
            publisher: dataset.publisher,
            source: source.into(),
            license: dataset.license,
            enabled: dataset.enabled,
            current_version: None,
            agency_ids: dataset.agency_ids,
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

fn problem(error: CatalogueError, request_id: &str) -> Response {
    let (status, problem_type, title, code) = match error {
        CatalogueError::InvalidIdentifier => (
            StatusCode::BAD_REQUEST,
            "urn:rakyatdata:problem:invalid-request",
            "Invalid dataset identifier",
            "INVALID_REQUEST",
        ),
        CatalogueError::NotFound => (
            StatusCode::NOT_FOUND,
            "urn:rakyatdata:problem:not-found",
            "Dataset not found",
            "NOT_FOUND",
        ),
        CatalogueError::Unavailable => (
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
    response
}

fn router<R: CatalogueReader + Send + 'static>(reader: R) -> Router {
    Router::new()
        .route("/v1/datasets/{id}", get(dataset::<R>))
        .with_state(Arc::new(reader))
}

async fn dataset<R: CatalogueReader + Send>(
    State(reader): State<Arc<R>>,
    path: Result<Path<String>, PathRejection>,
) -> Response {
    let request_id = format!("dev-{}", NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed));
    let result = match path {
        Ok(Path(id)) => get_dataset(reader.as_ref(), &id)
            .await
            .and_then(PublicDataset::try_from),
        Err(_) => Err(CatalogueError::InvalidIdentifier),
    };
    let mut response = match result {
        Ok(data) => Json(DatasetEnvelope {
            data,
            request_id: &request_id,
        })
        .into_response(),
        Err(error) => problem(error, &request_id),
    };
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        "x-request-id",
        HeaderValue::from_str(&request_id).expect("generated request ID contains only ASCII"),
    );
    response
}

struct SyntheticReader;

impl CatalogueReader for SyntheticReader {
    async fn find_dataset(
        &self,
        id: DatasetId<'_>,
    ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
        Ok((id.as_str() == FIXTURE_ID).then(|| CatalogueDataset {
            dataset_id: FIXTURE_ID.to_owned(),
            publisher: "RakyatData synthetic fixture".to_owned(),
            source_url: format!("https://{FIXTURE_HOST}/catalogue"),
            license: None,
            enabled: false,
            agency_ids: vec!["synthetic_agency".to_owned()],
        }))
    }
}

fn port(mut args: impl Iterator<Item = String>) -> io::Result<u16> {
    match (args.next(), args.next(), args.next()) {
        (None, None, None) => Ok(3000),
        (Some(option), Some(value), None) if option == "--port" => value.parse().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "port must be an integer in 0..=65535",
            )
        }),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: rakyatdata-api [--port PORT]",
        )),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port(std::env::args().skip(1))?);
    let listener = TcpListener::bind(address).await?;
    println!("Listening on http://{}", listener.local_addr()?);
    axum::serve(listener, router(SyntheticReader)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use serde_json::{Value, json};
    use tower::ServiceExt;

    async fn request(app: Router, id: &str) -> (StatusCode, String, Value) {
        let response = app
            .oneshot(
                Request::builder()
                    .uri(format!("/v1/datasets/{id}"))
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
        assert_eq!(data["request_id"], request_id);
        (
            parts.status,
            parts.headers[CONTENT_TYPE].to_str().unwrap().to_owned(),
            data,
        )
    }

    #[tokio::test]
    async fn returns_public_fixture_metadata() {
        let (status, content_type, body) = request(router(SyntheticReader), FIXTURE_ID).await;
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
        let (_, _, again) = request(router(SyntheticReader), FIXTURE_ID).await;
        assert_ne!(body["request_id"], again["request_id"]);
    }

    async fn assert_problem(
        app: Router,
        id: &str,
        expected_status: StatusCode,
        expected_kind: &str,
        expected_code: &str,
        expected_title: &str,
    ) {
        let (status, content_type, body) = request(app, id).await;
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
                router(SyntheticReader),
                id,
                StatusCode::BAD_REQUEST,
                "invalid-request",
                "INVALID_REQUEST",
                "Invalid dataset identifier",
            )
            .await;
        }
        assert_problem(
            router(SyntheticReader),
            "missing",
            StatusCode::NOT_FOUND,
            "not-found",
            "NOT_FOUND",
            "Dataset not found",
        )
        .await;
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

    async fn assert_unavailable(app: Router) {
        assert_problem(
            app,
            FIXTURE_ID,
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "UNAVAILABLE",
            "Catalogue unavailable",
        )
        .await;
    }

    #[tokio::test]
    async fn redacts_storage_failures() {
        assert_unavailable(router(FailingReader)).await;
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
            assert_unavailable(router(InvalidProjection {
                source_url,
                agency_ids,
            }))
            .await;
        }
    }
}

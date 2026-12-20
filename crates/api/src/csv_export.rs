use axum::{
    body::Bytes,
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_TYPE, ETAG, LINK, LOCATION, VARY},
    },
    response::{IntoResponse, Response},
};
use rakyatdata_core::catalogue::CatalogueDataset;
use serde::Serialize;

use crate::{
    ApiError, FIXTURE_ID, SyntheticSnapshot,
    representation::{if_none_match, sha256, strong_etag},
    synthetic_metadata::manifest_link,
};

pub(super) struct CsvExport {
    snapshot: SyntheticSnapshot,
    bytes: Bytes,
    sha256: String,
    revision: String,
    url: String,
}

#[derive(Serialize)]
pub(super) struct ExportMetadata<'a> {
    dataset_id: &'static str,
    version_id: &'static str,
    export_revision: &'a str,
    format: &'static str,
    sha256: &'a str,
    size_bytes: usize,
    created_at: &'static str,
    download_url: &'a str,
}

impl CsvExport {
    pub(super) fn new(snapshot: SyntheticSnapshot) -> Self {
        let bytes = Bytes::from(format!(
            "id,title_en\r\n\"{}\",\"{}\"\r\n",
            snapshot.record.id.replace('"', "\"\""),
            snapshot.record.title_en.replace('"', "\"\"")
        ));
        let sha256 = sha256(&bytes);
        let revision = format!("csv_{sha256}");
        let url = format!("/v1/datasets/{FIXTURE_ID}/exports/{revision}");

        Self {
            snapshot,
            bytes,
            sha256,
            revision,
            url,
        }
    }

    pub(super) fn revision(&self) -> &str {
        &self.revision
    }

    pub(super) fn check_access(
        &self,
        dataset: CatalogueDataset,
        version: Option<&str>,
    ) -> Result<(), ApiError> {
        self.snapshot.resolve(dataset, version).map(|_| ())
    }

    pub(super) fn metadata(&self) -> ExportMetadata<'_> {
        ExportMetadata {
            dataset_id: FIXTURE_ID,
            version_id: self.snapshot.version,
            export_revision: &self.revision,
            format: "csv",
            sha256: &self.sha256,
            size_bytes: self.bytes.len(),
            created_at: "2026-12-10T00:00:00Z",
            download_url: &self.url,
        }
    }

    pub(super) fn redirect(&self) -> Response {
        let mut response = StatusCode::TEMPORARY_REDIRECT.into_response();
        let headers = response.headers_mut();
        self.set_identity_headers(headers);
        headers.insert(
            LOCATION,
            HeaderValue::from_str(&self.url).expect("fixture revision URL is ASCII"),
        );
        response
    }

    pub(super) fn response(&self, request_headers: &HeaderMap) -> Response {
        let mut response = if if_none_match(request_headers, &self.sha256) {
            StatusCode::NOT_MODIFIED.into_response()
        } else {
            let mut response = self.bytes.clone().into_response();
            let headers = response.headers_mut();
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/csv"));
            headers.insert(ACCEPT_RANGES, HeaderValue::from_static("none"));
            headers.insert(
                CONTENT_DISPOSITION,
                HeaderValue::from_str(&format!(
                    "attachment; filename=\"{FIXTURE_ID}-{}-{}.csv\"",
                    self.snapshot.version, self.revision
                ))
                .expect("fixture attachment filename is ASCII"),
            );
            response
        };

        let headers = response.headers_mut();
        self.set_identity_headers(headers);
        headers.insert(ETAG, strong_etag(&self.sha256));
        headers.insert(LINK, manifest_link(self.snapshot.version));
        response
    }

    fn set_identity_headers(&self, headers: &mut HeaderMap) {
        headers.insert(
            "x-dataset-version",
            HeaderValue::from_static(self.snapshot.version),
        );
        headers.insert(
            "x-export-revision",
            HeaderValue::from_str(&self.revision).expect("fixture revision is ASCII"),
        );
        headers.insert(VARY, HeaderValue::from_static("X-API-Key"));
    }
}

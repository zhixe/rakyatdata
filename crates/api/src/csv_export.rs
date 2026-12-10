use axum::{
    body::Bytes,
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{
            ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_TYPE, ETAG, IF_NONE_MATCH, LINK, LOCATION,
            VARY,
        },
    },
    response::{IntoResponse, Response},
};
use rakyatdata_core::{catalogue::CatalogueDataset, fingerprint::hex_digest};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{ApiError, FIXTURE_ID, PublicDataset, SyntheticSnapshot};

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
        let sha256 = hex_digest(&Sha256::digest(&bytes).into());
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
        if self.snapshot.for_dataset(&dataset).is_none() || dataset.license.is_none() {
            return Err(ApiError::Unavailable);
        }
        PublicDataset::project(dataset, None)?;
        if version.is_some_and(|version| version != self.snapshot.version) {
            return Err(ApiError::NotFound);
        }
        Ok(())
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
        let not_modified = request_headers
            .get_all(IF_NONE_MATCH)
            .iter()
            .any(|value| matches_etag(value.as_bytes(), self.sha256.as_bytes()));
        let mut response = if not_modified {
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
        headers.insert(
            ETAG,
            HeaderValue::from_str(&format!("\"{}\"", self.sha256))
                .expect("quoted hexadecimal digest is ASCII"),
        );
        headers.insert(
            LINK,
            HeaderValue::from_str(&format!("<{}>; rel=\"canonical\"", self.url))
                .expect("fixture canonical link is ASCII"),
        );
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

fn matches_etag(mut value: &[u8], expected_tag: &[u8]) -> bool {
    if value.trim_ascii() == b"*" {
        return true;
    }

    let mut matched = false;
    loop {
        value = value.trim_ascii_start();
        if value.is_empty() {
            return matched;
        }
        if let Some(tail) = value.strip_prefix(b",") {
            value = tail;
            continue;
        }

        let item = value.strip_prefix(b"W/").unwrap_or(value);
        let Some(opaque_and_tail) = item.strip_prefix(b"\"") else {
            return false;
        };
        let Some(end) = opaque_and_tail.iter().position(|&byte| byte == b'"') else {
            return false;
        };
        let (opaque, tail) = opaque_and_tail.split_at(end);
        if !opaque
            .iter()
            .all(|&byte| matches!(byte, b'!' | b'#'..=b'~' | 0x80..=0xff))
        {
            return false;
        }
        matched |= opaque == expected_tag;

        let tail = tail[1..].trim_ascii_start();
        if tail.is_empty() {
            return matched;
        }
        let Some(rest) = tail.strip_prefix(b",") else {
            return false;
        };
        value = rest;
    }
}

#[cfg(test)]
mod tests {
    use super::matches_etag;

    #[test]
    fn if_none_match_uses_weak_comparison_and_preserves_commas_inside_tags() {
        for field in [
            b"*".as_slice(),
            b"W/\"current\"",
            b"\"different,tag\", W/\"current\"",
            b", \t\"current\", ",
            b"\"\x80\",\"current\"",
        ] {
            assert!(matches_etag(field, b"current"));
        }
        for field in [
            b"\"different, current\"".as_slice(),
            b"\"current\" without-a-delimiter",
            b"\"current\", W/current",
            b"\"current\", *",
            b"\"current",
        ] {
            assert!(!matches_etag(field, b"current"));
        }
    }
}

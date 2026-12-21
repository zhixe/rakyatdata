use std::{collections::HashSet, sync::Arc, time::Duration};

use axum::{
    Router,
    body::Body,
    extract::{RawQuery, State},
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{ACCEPT, ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE, RETRY_AFTER},
    },
    response::{IntoResponse, Response},
    routing::get,
};
use percent_encoding::percent_decode_str;
use rakyatdata_core::domain::MAX_DATASET_ID_BYTES;
use reqwest::Client;
use serde_json::value::RawValue;
use tokio::sync::Semaphore;
use url::Url;

use crate::{ApiError, next_request_id, problem, valid_query_encoding, with_response_headers};

const UPSTREAM: &str = "https://api.data.gov.my/data-catalogue/";
const DEADLINE: Duration = Duration::from_secs(10);
const MAX_QUERY_BYTES: usize = 4096;
const MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const MAX_LIMIT: u16 = 1000;
const DEFAULT_LIMIT: &str = "&limit=100";
const ALLOWED_QUERY_FIELDS: [&str; 14] = [
    "id",
    "filter",
    "ifilter",
    "contains",
    "icontains",
    "range",
    "sort",
    "date_start",
    "date_end",
    "timestamp_start",
    "timestamp_end",
    "limit",
    "include",
    "exclude",
];

struct Relay {
    client: Option<Client>,
    upstream: Url,
    permits: Semaphore,
}

pub(super) fn router() -> Router {
    routes(Url::parse(UPSTREAM).expect("fixed catalogue URL"), DEADLINE)
}

fn routes(upstream: Url, deadline: Duration) -> Router {
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .connect_timeout(Duration::from_secs(3))
        .timeout(deadline)
        .build()
        .ok();
    let state = Arc::new(Relay {
        client,
        upstream,
        permits: Semaphore::new(2),
    });
    Router::new()
        .route("/data-catalogue", get(forward).head(reject_head))
        .route("/data-catalogue/", get(forward).head(reject_head))
        .with_state(state)
}

async fn reject_head() -> Response {
    with_response_headers(
        StatusCode::METHOD_NOT_ALLOWED.into_response(),
        &next_request_id(),
    )
}

fn validated_query(query: Option<&str>) -> Result<String, ApiError> {
    let invalid = || ApiError::InvalidRequest("Invalid upstream catalogue query");
    let query = query
        .filter(|query| query.len() <= MAX_QUERY_BYTES)
        .ok_or_else(invalid)?;
    if !valid_query_encoding(query) {
        return Err(invalid());
    }

    let mut fields = HashSet::new();
    for pair in query.split('&') {
        let (name, value) = pair.split_once('=').ok_or_else(invalid)?;
        let name = percent_decode_str(name)
            .decode_utf8()
            .map_err(|_| invalid())?;
        let value = percent_decode_str(value)
            .decode_utf8()
            .map_err(|_| invalid())?;
        if !ALLOWED_QUERY_FIELDS.contains(&name.as_ref())
            || !fields.insert(name.clone())
            || value.chars().any(char::is_control)
        {
            return Err(invalid());
        }
        match name.as_ref() {
            "id" if !valid_id(&value) => return Err(invalid()),
            "limit"
                if value.is_empty()
                    || !value.bytes().all(|byte| byte.is_ascii_digit())
                    || value.parse::<u16>().map_or(true, |limit| limit > MAX_LIMIT) =>
            {
                return Err(invalid());
            }
            _ => {}
        }
    }
    if !fields.contains("id") {
        return Err(invalid());
    }
    let mut forwarded = query.to_owned();
    if !fields.contains("limit") {
        if query.len() + DEFAULT_LIMIT.len() > MAX_QUERY_BYTES {
            return Err(invalid());
        }
        forwarded.push_str(DEFAULT_LIMIT);
    }
    Ok(forwarded)
}

fn valid_id(value: &str) -> bool {
    value.len() <= MAX_DATASET_ID_BYTES
        && value.as_bytes().split_first().is_some_and(|(first, tail)| {
            first.is_ascii_lowercase()
                && tail.iter().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-')
                })
        })
}

async fn forward(State(state): State<Arc<Relay>>, RawQuery(query): RawQuery) -> Response {
    let request_id = next_request_id();
    let query = match validated_query(query.as_deref()) {
        Ok(query) => query,
        Err(error) => return problem(error, &request_id),
    };
    match read_upstream(&state, &query).await {
        Ok(response) => with_response_headers(response, &request_id),
        Err(error) => problem(error, &request_id),
    }
}

async fn read_upstream(state: &Relay, query: &str) -> Result<Response, ApiError> {
    let client = state.client.as_ref().ok_or(ApiError::UpstreamInvalid)?;
    let _permit = state
        .permits
        .try_acquire()
        .map_err(|_| ApiError::Unavailable)?;
    let mut url = state.upstream.clone();
    url.set_query(Some(query));
    let mut response = client
        .get(url)
        .header(ACCEPT, "application/json")
        .header(ACCEPT_ENCODING, "identity")
        .send()
        .await
        .map_err(upstream_error)?;
    let status = response.status();
    if !(status.is_success() || status.is_client_error() || status.is_server_error())
        || response
            .content_length()
            .is_some_and(|size| size > MAX_BODY_BYTES as u64)
    {
        return Err(ApiError::UpstreamInvalid);
    }
    let retry_after = if matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
    ) {
        retry_after(response.headers())
    } else {
        None
    };
    let has_json = response.headers().get(CONTENT_TYPE).is_some_and(is_json)
        && response
            .headers()
            .get_all(CONTENT_ENCODING)
            .iter()
            .all(|value| value.as_bytes().eq_ignore_ascii_case(b"identity"));
    let mut body = Vec::new();
    if has_json {
        while let Some(chunk) = response.chunk().await.map_err(upstream_error)? {
            if chunk.len() > MAX_BODY_BYTES - body.len() {
                return Err(ApiError::UpstreamInvalid);
            }
            body.extend_from_slice(&chunk);
        }
    }
    if !has_json || serde_json::from_slice::<&RawValue>(&body).is_err() {
        if status != StatusCode::TOO_MANY_REQUESTS {
            return Err(ApiError::UpstreamInvalid);
        }
        body = br#"{"code":"UPSTREAM_RATE_LIMITED"}"#.to_vec();
    }
    let mut response = (status, Body::from(body)).into_response();
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Some(value) = retry_after {
        response.headers_mut().insert(RETRY_AFTER, value);
    }
    Ok(response)
}

fn upstream_error(error: reqwest::Error) -> ApiError {
    if error.is_timeout() {
        ApiError::UpstreamTimeout
    } else {
        ApiError::UpstreamInvalid
    }
}

fn is_json(value: &HeaderValue) -> bool {
    value.to_str().is_ok_and(|text| {
        let content_type = text
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        content_type == "application/json"
            || content_type
                .strip_prefix("application/")
                .is_some_and(|subtype| subtype.ends_with("+json"))
    })
}

fn retry_after(headers: &HeaderMap) -> Option<HeaderValue> {
    let all = headers.get_all(RETRY_AFTER);
    let mut values = all.iter();
    let header = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let text = header.to_str().ok()?;
    ((text.bytes().all(|byte| byte.is_ascii_digit()) && text.parse::<u64>().is_ok())
        || (text.len() <= 64 && httpdate::parse_http_date(text).is_ok()))
    .then(|| header.clone())
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        thread,
    };

    use axum::{
        body::to_bytes,
        http::{Method, Request},
    };
    use tower::ServiceExt;

    use super::*;

    fn mock(
        reply: impl FnOnce(&mut TcpStream) + Send + 'static,
    ) -> (Url, thread::JoinHandle<String>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let url = Url::parse(&format!(
            "http://{}/data-catalogue/",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 1024];
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let length = stream.read(&mut buffer).unwrap();
                assert!(length > 0 && request.len() + length <= 8192);
                request.extend_from_slice(&buffer[..length]);
            }
            reply(&mut stream);
            String::from_utf8(request).unwrap()
        });
        (url, server)
    }

    fn reply(stream: &mut TcpStream, status: &str, headers: &str, body: &[u8]) {
        write!(
            stream,
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n{headers}\r\n",
            body.len()
        )
        .unwrap();
        stream.write_all(body).unwrap();
    }

    async fn call(app: Router, path: &str) -> (StatusCode, HeaderMap, bytes::Bytes) {
        let request = Request::builder()
            .uri(path)
            .header("Authorization", "Bearer private-probe")
            .header("Cookie", "private-probe=1")
            .header("X-Private-Probe", "private-probe")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        assert_eq!(parts.headers["cache-control"], "no-store");
        assert!(parts.headers.contains_key("x-request-id"));
        let body = to_bytes(body, MAX_BODY_BYTES).await.unwrap();
        (parts.status, parts.headers, body)
    }

    #[test]
    fn validates_raw_query_without_normalizing_values() {
        let query = "id=lfs_month&filter=x%2By+z%40column&range=rate%5B1%3A2%5D";
        assert_eq!(
            validated_query(Some(query)).ok().unwrap(),
            format!("{query}&limit=100")
        );
        assert_eq!(
            validated_query(Some("id=fuelprice&limit=0")).ok().unwrap(),
            "id=fuelprice&limit=0"
        );
        assert_eq!(
            validated_query(Some("id=fuelprice&limit=1000"))
                .ok()
                .unwrap(),
            "id=fuelprice&limit=1000"
        );
        assert_eq!(
            validated_query(Some("id=sdg_10-c-1")).ok().unwrap(),
            "id=sdg_10-c-1&limit=100"
        );
        let over = format!("id=fuelprice&contains={}", "x".repeat(MAX_QUERY_BYTES));
        for invalid in [
            None,
            Some(""),
            Some("limit=1"),
            Some("id=../private"),
            Some("id=bad%2"),
            Some("id=fuelprice&%69d=datasets"),
            Some("id=fuelprice&limit=1001"),
            Some("id=fuelprice&limit=-1"),
            Some("id=fuelprice&limit=1&limit=2"),
            Some("id=fuelprice&filter=%FF"),
            Some("id=fuelprice&filter=x%0Ay"),
            Some("id=fuelprice&url=https%3A%2F%2Fexample.invalid"),
            Some(&over),
        ] {
            assert!(matches!(
                validated_query(invalid),
                Err(ApiError::InvalidRequest(_))
            ));
        }
    }

    #[tokio::test]
    async fn relay_preserves_raw_query_and_json_without_forwarding_client_headers() {
        const ORIGINAL: &[u8] = b"[\n {\"value\":18446744073709551616}\n]\n";
        let (url, server) = mock(|stream| {
            reply(
                stream,
                "200 OK",
                "Content-Type: application/json; charset=utf-8\r\nSet-Cookie: internal=1\r\nX-Private-Probe: upstream\r\n",
                ORIGINAL,
            );
        });
        let query = "id=lfs_month&ifilter=A%2bB+%40field&include=date%2Cu_rate";
        let (status, headers, body) =
            call(routes(url, DEADLINE), &format!("/data-catalogue?{query}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), ORIGINAL);
        assert!(!headers.contains_key("set-cookie") && !headers.contains_key("x-private-probe"));
        let sent = server.join().unwrap();
        assert_eq!(
            sent.lines().next(),
            Some(format!("GET /data-catalogue/?{query}&limit=100 HTTP/1.1").as_str())
        );
        let sent = sent.to_ascii_lowercase();
        assert!(sent.contains("accept-encoding: identity"));
        for private in [
            "authorization:",
            "cookie:",
            "x-private-probe:",
            "private-probe",
        ] {
            assert!(!sent.contains(private));
        }
    }

    #[tokio::test]
    async fn relay_preserves_json_and_redacts_non_json_rate_limits() {
        for (content_type, body, expected) in [
            (
                "application/json",
                b"{ \"error\": \"slow down\" }".as_slice(),
                b"{ \"error\": \"slow down\" }".as_slice(),
            ),
            (
                "application/json",
                b"".as_slice(),
                br#"{"code":"UPSTREAM_RATE_LIMITED"}"#.as_slice(),
            ),
            (
                "text/html",
                b"<p>private-origin</p>".as_slice(),
                br#"{"code":"UPSTREAM_RATE_LIMITED"}"#.as_slice(),
            ),
        ] {
            let (url, server) = mock(move |stream| {
                reply(
                    stream,
                    "429 Too Many Requests",
                    &format!("Content-Type: {content_type}\r\nRetry-After: 12\r\n"),
                    body,
                )
            });
            let (status, headers, response) = call(
                routes(url, DEADLINE),
                "/data-catalogue/?id=datasets&limit=0",
            )
            .await;
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(response.as_ref(), expected);
            assert_eq!(headers["retry-after"], "12");
            server.join().unwrap();
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            RETRY_AFTER,
            HeaderValue::from_static("Sun, 06 Nov 1994 08:49:37 GMT"),
        );
        assert!(retry_after(&headers).is_some());
        headers.append(RETRY_AFTER, HeaderValue::from_static("1"));
        assert!(retry_after(&headers).is_none());
        headers.insert(RETRY_AFTER, HeaderValue::from_static("private-location"));
        assert!(retry_after(&headers).is_none());
    }

    #[tokio::test]
    async fn rejects_redirects_oversized_streams_and_slow_upstream_responses() {
        let redirect = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        redirect.set_nonblocking(true).unwrap();
        let destination = redirect.local_addr().unwrap();
        let (url, server) = mock(move |stream| {
            reply(
                stream,
                "302 Found",
                &format!("Location: http://{destination}/private\r\n"),
                b"",
            )
        });
        let (status, headers, _) = call(routes(url, DEADLINE), "/data-catalogue?id=datasets").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(
            !headers.contains_key("location")
                && redirect.accept().unwrap_err().kind() == std::io::ErrorKind::WouldBlock
        );
        server.join().unwrap();

        let (url, server) = mock(|stream| {
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n", MAX_BODY_BYTES + 1).unwrap();
            let mut oversized = vec![b' '; MAX_BODY_BYTES + 1];
            oversized[..2].copy_from_slice(b"[]");
            let _ = stream
                .write_all(&oversized)
                .and_then(|()| stream.write_all(b"\r\n0\r\n\r\n"));
        });
        let (status, _, body) = call(routes(url, DEADLINE), "/data-catalogue?id=datasets").await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
            "UPSTREAM_UNAVAILABLE"
        );
        server.join().unwrap();

        let (url, server) = mock(|_| thread::sleep(Duration::from_millis(300)));
        let (status, _, body) = call(
            routes(url, Duration::from_millis(100)),
            "/data-catalogue?id=datasets",
        )
        .await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
            "UPSTREAM_TIMEOUT"
        );
        server.join().unwrap();
    }

    #[tokio::test]
    async fn rejects_head_before_connecting_to_upstream() {
        let url = Url::parse("http://127.0.0.1:1/data-catalogue/").unwrap();
        let response = routes(url, DEADLINE)
            .oneshot(
                Request::builder()
                    .method(Method::HEAD)
                    .uri("/data-catalogue?id=datasets")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    }
}

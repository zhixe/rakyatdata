use axum::http::{HeaderMap, HeaderValue, header::IF_NONE_MATCH};
use rakyatdata_core::fingerprint::hex_digest;
use sha2::{Digest, Sha256};

pub(super) fn sha256(bytes: &[u8]) -> String {
    hex_digest(&Sha256::digest(bytes).into())
}

pub(super) fn strong_etag(digest: &str) -> HeaderValue {
    HeaderValue::from_str(&format!("\"{digest}\"")).expect("quoted hexadecimal digest is ASCII")
}

pub(super) fn if_none_match(headers: &HeaderMap, digest: &str) -> bool {
    headers
        .get_all(IF_NONE_MATCH)
        .iter()
        .any(|value| matches_etag(value.as_bytes(), digest.as_bytes()))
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

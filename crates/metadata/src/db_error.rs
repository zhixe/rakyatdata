//! Shared sanitized database error classification.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum DbClass {
    InvalidRequest,
    Retryable,
    Conflict,
    Unavailable,
}

pub(crate) fn classify(code: Option<&str>) -> DbClass {
    match code {
        Some("23514" | "22P02" | "22023" | "23503") => DbClass::InvalidRequest,
        Some("40001" | "40P01") => DbClass::Retryable,
        Some("23505") => DbClass::Conflict,
        _ => DbClass::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_sqlstate_is_sanitized_and_complete() {
        for code in ["23514", "22P02", "22023", "23503"] {
            assert_eq!(classify(Some(code)), DbClass::InvalidRequest);
        }
        assert_eq!(classify(Some("23505")), DbClass::Conflict);
        for code in ["40001", "40P01"] {
            assert_eq!(classify(Some(code)), DbClass::Retryable);
        }
        assert_eq!(classify(None), DbClass::Unavailable);
        assert_eq!(classify(Some("XX000")), DbClass::Unavailable);
    }
}

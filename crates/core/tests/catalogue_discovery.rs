//! Synthetic catalogue validation and fingerprint acceptance fixtures.

use rakyatdata_core::{
    catalogue_discovery::{CatalogueSourceRow, CatalogueValidationError, profile_catalogue},
    fingerprint::{FingerprintError, PartitionLimits, hex_digest},
};

const LIMITS: PartitionLimits = PartitionLimits {
    max_rows: 4,
    max_row_bytes: 1024,
    max_encoded_bytes: 4096,
};

const A: CatalogueSourceRow<'static> = CatalogueSourceRow {
    id: Some("fixture_a"),
    date_created: Some("2026-01-01"),
    title_en: Some("Synthetic A"),
    category_en: Some("Economy"),
    subcategory_en: Some("Prices"),
    title_bm: Some("Sintetik A"),
    category_bm: Some("Ekonomi"),
    subcategory_bm: Some("Harga"),
    source: Some("Fixture publisher"),
    frequency: Some("daily"),
    geography: Some(""),
    demography: Some(""),
    dataset_begin: Some("2020"),
    dataset_end: Some("2026"),
};

const B: CatalogueSourceRow<'static> = CatalogueSourceRow {
    id: Some("fixture_b"),
    date_created: Some("2024-02-29"),
    title_en: Some("Synthetic B"),
    category_en: Some("Health"),
    subcategory_en: Some("Blood"),
    title_bm: Some("Sintetik B"),
    category_bm: Some("Kesihatan"),
    subcategory_bm: Some("Darah"),
    frequency: Some(""),
    geography: Some("Malaysia"),
    dataset_begin: Some("0200"),
    ..A
};

#[test]
fn catalogue_golden_digest_and_row_order() {
    let profile = profile_catalogue(&[A, B], LIMITS).unwrap();
    assert_eq!(profile.row_count, 2);
    assert_eq!(
        hex_digest(&profile.logical_digest),
        "23516c11183179edc6c3318b58ef3cdf24fb02b0283a88ee40e0a17c02244d70"
    );
    assert_eq!(profile_catalogue(&[B, A], LIMITS).unwrap(), profile);
}

#[test]
fn duplicate_ids_reject_even_when_descriptions_differ() {
    let changed = CatalogueSourceRow {
        title_en: Some("Changed title"),
        ..A
    };
    for rows in [[A, A], [A, changed]] {
        assert_eq!(
            profile_catalogue(&rows, LIMITS),
            Err(CatalogueValidationError::DuplicateIdentifier)
        );
    }
}

#[test]
fn required_nulls_are_not_empty_strings() {
    let missing = CatalogueSourceRow {
        geography: None,
        ..A
    };
    assert_eq!(
        profile_catalogue(&[missing], LIMITS),
        Err(CatalogueValidationError::NullField)
    );
    assert!(profile_catalogue(&[A], LIMITS).is_ok());
}

#[test]
fn period_text_and_unicode_are_not_normalized() {
    let baseline = profile_catalogue(&[B], LIMITS).unwrap();
    let changed_period = CatalogueSourceRow {
        dataset_begin: Some("200"),
        ..B
    };
    let changed_title = CatalogueSourceRow {
        title_en: Some(" Synthetic B"),
        ..B
    };
    for row in [changed_period, changed_title] {
        assert_ne!(profile_catalogue(&[row], LIMITS).unwrap(), baseline);
    }
    let composed = CatalogueSourceRow {
        title_en: Some("é"),
        ..A
    };
    let decomposed = CatalogueSourceRow {
        title_en: Some("e\u{0301}"),
        ..A
    };
    assert_ne!(
        profile_catalogue(&[composed], LIMITS).unwrap(),
        profile_catalogue(&[decomposed], LIMITS).unwrap()
    );
    let invalid = CatalogueSourceRow {
        title_en: Some("\u{fdd0}"),
        ..A
    };
    assert_eq!(
        profile_catalogue(&[invalid], LIMITS),
        Err(CatalogueValidationError::Fingerprint(
            FingerprintError::Noncharacter
        ))
    );
}

#[test]
fn creation_date_requires_real_calendar_day() {
    for date in [
        "0000-01-01",
        "1900-02-29",
        "2026-02-29",
        "2026-04-31",
        "2026-00-01",
        "2026-01-00",
        "2026-1-01",
        "2026-01-0é",
    ] {
        let row = CatalogueSourceRow {
            date_created: Some(date),
            ..A
        };
        assert_eq!(
            profile_catalogue(&[row], LIMITS),
            Err(CatalogueValidationError::InvalidDate)
        );
    }
    for date in ["2000-02-29", "2024-02-29", "9999-12-31"] {
        let row = CatalogueSourceRow {
            date_created: Some(date),
            ..A
        };
        assert!(profile_catalogue(&[row], LIMITS).is_ok());
    }
}

#[test]
fn source_identifiers_are_bounded_and_opaque() {
    let oversized = "a".repeat(129);
    for id in ["", " ", "a\n", oversized.as_str()] {
        let row = CatalogueSourceRow {
            id: Some(id),
            ..A
        };
        assert_eq!(
            profile_catalogue(&[row], LIMITS),
            Err(CatalogueValidationError::InvalidIdentifier)
        );
    }
    let row = CatalogueSourceRow {
        id: Some("External-ID"),
        ..A
    };
    assert!(profile_catalogue(&[row], LIMITS).is_ok());
}

#[test]
fn incomplete_or_over_budget_candidates_fail_closed() {
    assert_eq!(
        profile_catalogue(&[], LIMITS),
        Err(CatalogueValidationError::Empty)
    );
    for limits in [
        PartitionLimits {
            max_rows: 0,
            ..LIMITS
        },
        PartitionLimits {
            max_row_bytes: 1,
            ..LIMITS
        },
        PartitionLimits {
            max_encoded_bytes: 1,
            ..LIMITS
        },
    ] {
        assert_eq!(
            profile_catalogue(&[A], limits),
            Err(CatalogueValidationError::Fingerprint(
                FingerprintError::BudgetExceeded
            ))
        );
    }
}

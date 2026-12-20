//! Synthetic domain and binary64 recovery acceptance cases.

use rakyatdata_core::domain::{
    CentEvidence, DatasetId, DomainError, ItemCode, MAX_DATASET_ID_BYTES, MAX_RECOVERABLE_CENTS,
    MAX_VERSION_ID_BYTES, PartitionPricePolicy, PremiseCode, PriceCents, VersionId,
};
use rakyatdata_core::fingerprint::canonical_row;

const SOURCE_HASH: [u8; 32] = [1; 32];

fn policy(max_cents: i64) -> PartitionPricePolicy {
    PartitionPricePolicy::from_reviewed_evidence(
        SOURCE_HASH,
        PriceCents::new(max_cents).unwrap(),
        CentEvidence::SyntheticFixture,
    )
    .unwrap()
}

// Construct the test oracle from exact integer cents without float division.
fn exact_decimal(cents: i64) -> String {
    format!("{}.{:02}", cents / 100, cents % 100)
}

#[test]
fn dataset_id_grammar_and_length() {
    for value in [
        "a",
        "pricecatcher",
        "lookup_item",
        "a0_",
        "weather_forecast",
    ] {
        assert_eq!(DatasetId::new(value).unwrap().as_str(), value);
    }
    for value in ["", "A", "_x", "1x", "a-b", "a b", "é", "a\n", "a/b"] {
        assert_eq!(DatasetId::new(value), Err(DomainError::InvalidDatasetId));
    }
    let boundary = "a".repeat(MAX_DATASET_ID_BYTES);
    assert!(DatasetId::new(&boundary).is_ok());
    assert_eq!(
        DatasetId::new(&(boundary + "a")),
        Err(DomainError::IdentifierTooLong)
    );
}

#[test]
fn version_id_is_opaque_and_bounded() {
    for value in ["v1", "2026-10/opaque", " é ", "e\u{0301}", "a:b"] {
        assert_eq!(VersionId::new(value).unwrap().as_str(), value);
    }
    for value in ["", " ", "\0", "a\n", "a\u{fdd0}", "a\u{10ffff}"] {
        assert_eq!(VersionId::new(value), Err(DomainError::InvalidVersionId));
    }
    let boundary = "é".repeat(MAX_VERSION_ID_BYTES / 2);
    assert!(VersionId::new(&boundary).is_ok());
    assert_eq!(
        VersionId::new(&(boundary + "x")),
        Err(DomainError::IdentifierTooLong)
    );
    assert_ne!(VersionId::new("é"), VersionId::new("e\u{0301}"));
}

#[test]
fn codes_narrow_without_truncation_or_sentinel_loss() {
    for value in [i32::MIN, -1, 0, 1, i32::MAX] {
        assert_eq!(ItemCode::new(i64::from(value)).unwrap().get(), value);
        assert_eq!(PremiseCode::new(i64::from(value)).unwrap().get(), value);
    }
    for value in [
        i64::MIN,
        i64::from(i32::MIN) - 1,
        i64::from(i32::MAX) + 1,
        i64::MAX,
    ] {
        assert_eq!(ItemCode::new(value), Err(DomainError::CodeOutOfRange));
        assert_eq!(PremiseCode::new(value), Err(DomainError::CodeOutOfRange));
    }
}

#[test]
fn exact_price_canonical_decimal_and_fingerprint() {
    for (cents, expected) in [
        (0, "0"),
        (2, "0.02"),
        (10, "0.1"),
        (100, "1"),
        (350, "3.5"),
        (174_000, "1740"),
        (i64::MAX, "92233720368547758.07"),
    ] {
        let price = PriceCents::new(cents).unwrap();
        assert_eq!(price.get(), cents);
        let encoded = price.to_string();
        assert_eq!(encoded, expected);
        assert_eq!(
            canonical_row(&[Some(&encoded)], 64).unwrap(),
            format!("[\"{expected}\"]")
        );
    }
    assert_eq!(PriceCents::new(-1), Err(DomainError::NegativePrice));
    assert_eq!(PriceCents::new(i64::MIN), Err(DomainError::NegativePrice));
}

#[test]
fn every_cent_in_observed_october_range_recovers() {
    let policy = policy(174_000);
    for cents in 0..=174_000 {
        let input = exact_decimal(cents).parse::<f64>().unwrap();
        assert_eq!(policy.recover(&SOURCE_HASH, input).unwrap().get(), cents);
    }
}

#[test]
fn numerical_cap_and_partition_range_are_independent() {
    let policy = policy(MAX_RECOVERABLE_CENTS);
    for cents in (MAX_RECOVERABLE_CENTS - 1024)..=MAX_RECOVERABLE_CENTS {
        let input = exact_decimal(cents).parse::<f64>().unwrap();
        assert_eq!(policy.recover(&SOURCE_HASH, input).unwrap().get(), cents);
    }
    assert_eq!(
        PartitionPricePolicy::from_reviewed_evidence(
            SOURCE_HASH,
            PriceCents::new(MAX_RECOVERABLE_CENTS + 1).unwrap(),
            CentEvidence::SyntheticFixture
        ),
        Err(DomainError::PriceOutOfRange)
    );
    assert_eq!(
        policy.recover(
            &SOURCE_HASH,
            exact_decimal(MAX_RECOVERABLE_CENTS + 1)
                .parse::<f64>()
                .unwrap()
        ),
        Err(DomainError::PriceOutOfRange)
    );
    assert_eq!(
        self::policy(174_000).recover(&SOURCE_HASH, 1740.01),
        Err(DomainError::PriceOutOfRange)
    );
}

#[test]
fn recovery_rejects_invalid_values_and_mismatched_artifact() {
    let policy = policy(174_000);
    assert_eq!(policy.evidence(), CentEvidence::SyntheticFixture);
    assert_eq!(
        policy.recover(&[2; 32], 0.10),
        Err(DomainError::PrecisionEvidenceMismatch)
    );
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(
            policy.recover(&SOURCE_HASH, value),
            Err(DomainError::NonfinitePrice)
        );
    }
    for value in [-0.0, -0.01] {
        assert_eq!(
            policy.recover(&SOURCE_HASH, value),
            Err(DomainError::NegativePrice)
        );
    }
    for value in [0.001, 0.105, 1.2345, f64::from_bits(0.1_f64.to_bits() + 1)] {
        assert_eq!(
            policy.recover(&SOURCE_HASH, value),
            Err(DomainError::NonCentRepresentation)
        );
    }
    assert_eq!(
        policy.recover(&SOURCE_HASH, f64::MAX),
        Err(DomainError::PriceOutOfRange)
    );
}

#[test]
fn binary64_cannot_establish_hidden_source_scale() {
    let exact = "0.1".parse::<f64>().unwrap();
    let finer = "0.100000000000000001".parse::<f64>().unwrap();
    assert_eq!(exact.to_bits(), finer.to_bits());
    // An attested policy is required; no float-only check can distinguish them.
    assert_eq!(policy(100).recover(&SOURCE_HASH, finer).unwrap().get(), 10);
}

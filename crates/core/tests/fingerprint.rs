//! Golden vectors from the approved logical fingerprint specification.

use rakyatdata_core::domain::{DatasetId, VersionId};
use rakyatdata_core::fingerprint::{
    FingerprintError, InputPin, Partition, PartitionLimits, Snapshot, canonical_row,
    canonical_snapshot, hex_digest, partition_digest, snapshot_digest,
};

const LIMITS: PartitionLimits = PartitionLimits {
    max_rows: 16,
    max_row_bytes: 1024,
    max_encoded_bytes: 4096,
};

const A: &[Option<&str>] = &[Some("2026-01-01"), Some("1"), Some("2"), Some("3.5")];
const B: &[Option<&str>] = &[Some("2026-01-01"), Some("2"), Some("2"), None];
const ZERO: &[Option<&str>] = &[Some("2026-01-01"), Some("2"), Some("2"), Some("0")];

fn digest(rows: &[&[Option<&str>]]) -> String {
    hex_digest(&partition_digest(rows, LIMITS).unwrap())
}

#[test]
fn partition_golden_vectors() {
    for (rows, expected) in [
        (
            &[A, A, B][..],
            "aa43e9725bee041475107b1fea2a7325c1bdb10a55df9b15af666b1d03644e0a",
        ),
        (
            &[B, A, A][..],
            "aa43e9725bee041475107b1fea2a7325c1bdb10a55df9b15af666b1d03644e0a",
        ),
        (
            &[A, B][..],
            "1dd525076289f9d3d7e30f17f7988614236b12e1b8a77490a3465274a992e191",
        ),
        (
            &[A, A, ZERO][..],
            "e9141d1ba42d050f15ebd57423da691b0fadd5a310bab8b537215ea18d82dd40",
        ),
        (
            &[][..],
            "634bc1028f1cbfd5bbeac403c74771e8a4aa1e74750c1f55aad8d4df6363d09d",
        ),
    ] {
        assert_eq!(digest(rows), expected);
    }
}

#[test]
fn unicode_golden_vector() {
    let row = [
        Some("é"),
        Some("e\u{0301}"),
        Some("中"),
        Some("😀"),
        Some("\0\u{0008}\t\n\u{000c}\r\u{001f}"),
        Some("\"\\/"),
        None,
    ];
    let expected = r#"["é","é","中","😀","\u0000\b\t\n\f\r\u001f","\"\\/",null]"#;
    assert_eq!(
        canonical_row(&row, 1024).unwrap().as_bytes(),
        expected.as_bytes()
    );
    assert_eq!(
        digest(&[&row]),
        "57190a791ccac7e30e9e0fb62be7189c4685e6e5e528e50c9ad24f629ecca8b1"
    );
}

fn fixture<'a>(partitions: &'a [Partition<'a>], pins: &'a [InputPin<'a>]) -> Snapshot<'a> {
    Snapshot {
        dataset_id: DatasetId::new("pricecatcher").unwrap(),
        schema_fingerprint: [0xaa; 32],
        transform_revision: "test-v1",
        source_id: "synthetic",
        attribution: "Synthetic fixture",
        license: "CC-BY-4.0",
        partitions,
        input_pins: pins,
    }
}

#[test]
fn snapshot_golden_vectors() {
    for (rows, expected) in [
        (
            &[A, A, B][..],
            "ff3d137c8e5601450bd8436142d36a8446013b59b338d15282c623c2e8fcb6ef",
        ),
        (
            &[A, B][..],
            "612d7993d4457119dc13892b9511f45634c7f61aeee1977e8fa288e976bb5693",
        ),
    ] {
        let partitions = [Partition {
            key: "2026-01",
            logical_digest: partition_digest(rows, LIMITS).unwrap(),
        }];
        let snapshot = fixture(&partitions, &[]);
        assert_eq!(
            hex_digest(&snapshot_digest(&snapshot, 16, 4096).unwrap()),
            expected
        );
    }
}

#[test]
fn snapshot_order_and_semantic_changes() {
    let p = Partition {
        key: "z",
        logical_digest: [1; 32],
    };
    let q = Partition {
        key: "é",
        logical_digest: [2; 32],
    };
    let a = InputPin {
        dataset_id: DatasetId::new("input").unwrap(),
        version_id: VersionId::new("v1").unwrap(),
        role: "z",
    };
    let b = InputPin {
        dataset_id: DatasetId::new("input").unwrap(),
        version_id: VersionId::new("v2").unwrap(),
        role: "é",
    };
    let first = canonical_snapshot(&fixture(&[p, q], &[a, b]), 16, 4096).unwrap();
    let second = canonical_snapshot(&fixture(&[q, p], &[b, a]), 16, 4096).unwrap();
    assert_eq!(first, second);
    assert!(first.find("\"key\":\"z\"").unwrap() < first.find("\"key\":\"é\"").unwrap());
    let changed = InputPin {
        version_id: VersionId::new("v3").unwrap(),
        ..a
    };
    assert_ne!(
        snapshot_digest(&fixture(&[p, q], &[a, b]), 16, 4096).unwrap(),
        snapshot_digest(&fixture(&[p, q], &[changed, b]), 16, 4096).unwrap()
    );
}

#[test]
fn duplicate_identities_rejected() {
    let p = Partition {
        key: "same",
        logical_digest: [1; 32],
    };
    assert_eq!(
        canonical_snapshot(&fixture(&[p, p], &[]), 16, 4096),
        Err(FingerprintError::DuplicatePartition)
    );
    let pin = InputPin {
        dataset_id: DatasetId::new("input").unwrap(),
        version_id: VersionId::new("v1").unwrap(),
        role: "semantic",
    };
    let changed = InputPin {
        version_id: VersionId::new("v2").unwrap(),
        ..pin
    };
    assert_eq!(
        canonical_snapshot(&fixture(&[], &[pin, changed]), 16, 4096),
        Err(FingerprintError::DuplicateInputPin)
    );
}

#[test]
fn validation_and_budgets() {
    for bad in ["\u{fdd0}", "\u{ffff}", "\u{10ffff}"] {
        assert_eq!(
            canonical_row(&[Some(bad)], 100),
            Err(FingerprintError::Noncharacter)
        );
    }
    assert_eq!(canonical_row(&[None], 6).unwrap(), "[null]");
    assert_eq!(
        canonical_row(&[None], 5),
        Err(FingerprintError::BudgetExceeded)
    );
    for limits in [
        PartitionLimits {
            max_rows: 1,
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
            partition_digest(&[A, B], limits),
            Err(FingerprintError::BudgetExceeded)
        );
    }
    assert_eq!(
        canonical_snapshot(&fixture(&[], &[]), 16, 1),
        Err(FingerprintError::BudgetExceeded)
    );
}

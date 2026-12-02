//! Private DEV receipt framing between trusted storage worker and launcher.
//!
//! A receipt is not authentication or proof of durability by itself. Accept
//! it only after a timely successful worker exit, against an independently
//! established expected artifact identity.

use crate::Artifact;

const MAGIC: &[u8; 8] = b"RDAREC01";

/// Exact length of the version-one binary receipt.
pub const RECEIPT_BYTES: usize = 48;

/// Encode a successful storage receipt in the private version-one format.
///
/// Layout: eight magic/version bytes, 32 SHA-256 bytes, eight big-endian
/// length bytes. No platform-dependent fields or textual parsing.
#[must_use]
pub fn encode_receipt(artifact: Artifact) -> [u8; RECEIPT_BYTES] {
    let mut bytes = [0; RECEIPT_BYTES];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..40].copy_from_slice(&artifact.sha256);
    bytes[40..].copy_from_slice(&artifact.size_bytes.to_be_bytes());
    bytes
}

/// Compare the complete worker output with the expected artifact identity.
///
/// Reject missing, truncated, extended, malformed, mismatching and unknown
/// version receipts. The caller must bound output collection and validate
/// supervision outcome separately; this function never reads a stream.
#[must_use]
pub fn matches_expected_receipt(bytes: &[u8], expected: Artifact) -> bool {
    bytes == encode_receipt(expected).as_slice()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_framing_and_identity_validation() {
        let expected = Artifact {
            sha256: [0xab; 32],
            size_bytes: 0x0102_0304_0506_0708,
        };
        let receipt = encode_receipt(expected);
        assert_eq!(&receipt[..8], b"RDAREC01");
        assert_eq!(&receipt[8..40], &[0xab; 32]);
        assert_eq!(&receipt[40..], &[1, 2, 3, 4, 5, 6, 7, 8]);
        assert!(matches_expected_receipt(&receipt, expected));

        for length in 0..RECEIPT_BYTES {
            assert!(!matches_expected_receipt(&receipt[..length], expected));
        }
        let mut extended = receipt.to_vec();
        extended.push(0);
        assert!(!matches_expected_receipt(&extended, expected));
        for index in 0..RECEIPT_BYTES {
            let mut damaged = receipt;
            damaged[index] ^= 1;
            assert!(!matches_expected_receipt(&damaged, expected));
        }
    }
}

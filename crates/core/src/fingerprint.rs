//! Restricted canonical fingerprint v1 for already-normalized scalar rows.
//!
//! The format follows docs/logical-fingerprint.md. It is not a general JSON
//! canonicalizer or a substitute for schema and domain validation.

use crate::domain::{DatasetId, VersionId};
use sha2::{Digest as _, Sha256};
use std::fmt;

const ROW_PREFIX: &[u8] = b"rakyatdata.rows.v1\0";
const HEX: &[u8; 16] = b"0123456789abcdef";

/// A SHA-256 digest in binary form.
pub type Hash = [u8; 32];

/// Limits for the bounded in-memory partition reference implementation.
#[derive(Clone, Copy, Debug)]
pub struct PartitionLimits {
    /// Maximum number of rows, including duplicates.
    pub max_rows: usize,
    /// Maximum canonical UTF-8 bytes in a single row.
    pub max_row_bytes: usize,
    /// Maximum sum of canonical row byte lengths (excluding sort overhead).
    pub max_encoded_bytes: usize,
}

/// A canonicalization failure. No digest is returned for rejected input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FingerprintError {
    /// A Unicode noncharacter was encountered.
    Noncharacter,
    /// A configured count or encoded-byte budget was exceeded.
    BudgetExceeded,
    /// Multiple partitions used the same key.
    DuplicatePartition,
    /// Multiple semantic pins used the same dataset and role.
    DuplicateInputPin,
}

impl fmt::Display for FingerprintError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Noncharacter => "Unicode noncharacter in fingerprint input",
            Self::BudgetExceeded => "fingerprint input exceeds configured budget",
            Self::DuplicatePartition => "duplicate partition key",
            Self::DuplicateInputPin => "duplicate semantic input pin",
        })
    }
}

impl std::error::Error for FingerprintError {}

/// A logical partition entry in a snapshot identity.
#[derive(Clone, Copy, Debug)]
pub struct Partition<'a> {
    /// Stable partition key.
    pub key: &'a str,
    /// Logical multiset digest, not the raw artifact hash.
    pub logical_digest: Hash,
}

/// A semantic dependency that affects normalized output or meaning.
#[derive(Clone, Copy, Debug)]
pub struct InputPin<'a> {
    /// Input dataset identifier.
    pub dataset_id: DatasetId<'a>,
    /// Immutable input version identifier.
    pub version_id: VersionId<'a>,
    /// Semantic role of the input.
    pub role: &'a str,
}

/// Only identity-bearing fields enter the v1 snapshot preimage.
///
/// Values must be validated against domain and schema rules before use.
/// Retrieval timestamps, raw hashes, quality-only pins and export revisions
/// deliberately have no representation in this type.
#[derive(Clone, Copy, Debug)]
pub struct Snapshot<'a> {
    /// Stable dataset identifier.
    pub dataset_id: DatasetId<'a>,
    /// Hash of the canonical approved schema.
    pub schema_fingerprint: Hash,
    /// Approved semantic transform revision.
    pub transform_revision: &'a str,
    /// Stable source identifier.
    pub source_id: &'a str,
    /// Approved attribution text.
    pub attribution: &'a str,
    /// Approved source license identifier.
    pub license: &'a str,
    /// Logical partitions, in any input order.
    pub partitions: &'a [Partition<'a>],
    /// Semantic inputs, in any input order.
    pub input_pins: &'a [InputPin<'a>],
}

struct Encoder {
    text: String,
    limit: usize,
}

impl Encoder {
    fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
        }
    }

    fn push(&mut self, value: &str) -> Result<(), FingerprintError> {
        if value.len() > self.limit.saturating_sub(self.text.len()) {
            return Err(FingerprintError::BudgetExceeded);
        }
        self.text.push_str(value);
        Ok(())
    }

    // JCS strings: escape only control characters, quote and backslash.
    // Rust &str guarantees scalar UTF-8; reject noncharacters explicitly.
    fn string(&mut self, value: &str) -> Result<(), FingerprintError> {
        self.push("\"")?;
        for ch in value.chars() {
            let code = u32::from(ch);
            if crate::is_noncharacter(ch) {
                return Err(FingerprintError::Noncharacter);
            }
            match ch {
                '"' => self.push("\\\"")?,
                '\\' => self.push("\\\\")?,
                '\u{0008}' => self.push("\\b")?,
                '\u{0009}' => self.push("\\t")?,
                '\u{000a}' => self.push("\\n")?,
                '\u{000c}' => self.push("\\f")?,
                '\u{000d}' => self.push("\\r")?,
                '\u{0000}'..='\u{001f}' => {
                    let escaped = [
                        b'\\',
                        b'u',
                        b'0',
                        b'0',
                        HEX[(code >> 4) as usize],
                        HEX[(code & 15) as usize],
                    ];
                    // All six bytes are ASCII by construction.
                    self.push(std::str::from_utf8(&escaped).expect("ASCII escape"))?;
                }
                _ => {
                    let mut buffer = [0; 4];
                    self.push(ch.encode_utf8(&mut buffer))?;
                }
            }
        }
        self.push("\"")
    }
}

/// Render a digest as 64 lowercase hexadecimal characters.
pub fn hex_digest(hash: &Hash) -> String {
    let mut result = String::with_capacity(64);
    for &byte in hash {
        result.push(char::from(HEX[usize::from(byte >> 4)]));
        result.push(char::from(HEX[usize::from(byte & 15)]));
    }
    result
}

fn finish(hasher: Sha256) -> Hash {
    let mut hash = [0; 32];
    hash.copy_from_slice(&hasher.finalize());
    hash
}

/// Encode one validated scalar row in schema field order.
///
/// Every non-null value must already be normalized to its schema-defined
/// string representation. Empty strings and null are distinct.
///
/// # Errors
///
/// Rejects noncharacters or canonical encodings larger than max_bytes.
pub fn canonical_row(row: &[Option<&str>], max_bytes: usize) -> Result<String, FingerprintError> {
    let mut out = Encoder::new(max_bytes);
    out.push("[")?;
    for (index, field) in row.iter().enumerate() {
        if index != 0 {
            out.push(",")?;
        }
        match field {
            Some(value) => out.string(value)?,
            None => out.push("null")?,
        }
    }
    out.push("]")?;
    Ok(out.text)
}

/// Hash a bounded multiset of validated rows, preserving duplicate counts.
///
/// Rows are sorted by their canonical UTF-8 bytes, then framed by an unsigned
/// 64-bit big-endian byte length. The digest includes the v1 domain prefix.
/// Limits bound row count and encoded bytes, not allocator overhead or input
/// memory. Large partitions require a future bounded external merge sort.
///
/// # Errors
///
/// Rejects invalid Unicode, length overflow or configured budget exhaustion.
pub fn partition_digest(
    rows: &[&[Option<&str>]],
    limits: PartitionLimits,
) -> Result<Hash, FingerprintError> {
    if rows.len() > limits.max_rows {
        return Err(FingerprintError::BudgetExceeded);
    }
    let mut encoded = Vec::new();
    let mut remaining = limits.max_encoded_bytes;
    for row in rows {
        let value = canonical_row(row, limits.max_row_bytes.min(remaining))?;
        remaining -= value.len();
        encoded.push(value);
    }
    encoded.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));

    let mut hasher = Sha256::new();
    hasher.update(ROW_PREFIX);
    for row in encoded {
        let size = u64::try_from(row.len()).map_err(|_| FingerprintError::BudgetExceeded)?;
        hasher.update(size.to_be_bytes());
        hasher.update(row.as_bytes());
    }
    Ok(finish(hasher))
}

/// Encode the fixed-schema v1 snapshot identity preimage.
///
/// Fixed ASCII property names are emitted in JCS order. Partition and pin
/// ordering uses UTF-8 byte order as specified by the identity algorithm.
/// The entry cap covers partitions plus semantic pins; the byte cap covers
/// the complete canonical JSON output, not allocator or caller input memory.
///
/// # Errors
///
/// Rejects duplicate identities, Unicode noncharacters or exceeded budgets.
pub fn canonical_snapshot(
    snapshot: &Snapshot<'_>,
    max_entries: usize,
    max_bytes: usize,
) -> Result<String, FingerprintError> {
    let count = snapshot
        .partitions
        .len()
        .checked_add(snapshot.input_pins.len())
        .ok_or(FingerprintError::BudgetExceeded)?;
    if count > max_entries {
        return Err(FingerprintError::BudgetExceeded);
    }

    let mut partitions: Vec<_> = snapshot.partitions.iter().collect();
    partitions.sort_unstable_by(|a, b| a.key.cmp(b.key));
    if partitions.windows(2).any(|pair| pair[0].key == pair[1].key) {
        return Err(FingerprintError::DuplicatePartition);
    }
    let mut pins: Vec<_> = snapshot.input_pins.iter().collect();
    pins.sort_unstable_by(|a, b| {
        (a.dataset_id, a.role, a.version_id).cmp(&(b.dataset_id, b.role, b.version_id))
    });
    if pins
        .windows(2)
        .any(|pair| (pair[0].dataset_id, pair[0].role) == (pair[1].dataset_id, pair[1].role))
    {
        return Err(FingerprintError::DuplicateInputPin);
    }

    let mut out = Encoder::new(max_bytes);
    out.push("{\"attribution\":")?;
    out.string(snapshot.attribution)?;
    out.push(",\"dataset_id\":")?;
    out.string(snapshot.dataset_id.as_str())?;
    out.push(",\"fingerprint_algorithm\":\"rakyatdata.snapshot.v1\",\"input_pins\":[")?;
    for (index, pin) in pins.iter().enumerate() {
        if index != 0 {
            out.push(",")?;
        }
        out.push("{\"dataset_id\":")?;
        out.string(pin.dataset_id.as_str())?;
        out.push(",\"role\":")?;
        out.string(pin.role)?;
        out.push(",\"version_id\":")?;
        out.string(pin.version_id.as_str())?;
        out.push("}")?;
    }
    out.push("],\"license\":")?;
    out.string(snapshot.license)?;
    out.push(",\"partitions\":[")?;
    for (index, partition) in partitions.iter().enumerate() {
        if index != 0 {
            out.push(",")?;
        }
        out.push("{\"key\":")?;
        out.string(partition.key)?;
        out.push(",\"logical_digest\":")?;
        out.string(&hex_digest(&partition.logical_digest))?;
        out.push("}")?;
    }
    out.push("],\"schema_fingerprint\":")?;
    out.string(&hex_digest(&snapshot.schema_fingerprint))?;
    out.push(",\"source_id\":")?;
    out.string(snapshot.source_id)?;
    out.push(",\"transform_revision\":")?;
    out.string(snapshot.transform_revision)?;
    out.push("}")?;
    Ok(out.text)
}

/// Hash the canonical v1 snapshot preimage.
///
/// # Errors
///
/// Returns the same validation and budget errors as [canonical_snapshot].
pub fn snapshot_digest(
    snapshot: &Snapshot<'_>,
    max_entries: usize,
    max_bytes: usize,
) -> Result<Hash, FingerprintError> {
    let encoded = canonical_snapshot(snapshot, max_entries, max_bytes)?;
    let mut hasher = Sha256::new();
    hasher.update(encoded.as_bytes());
    Ok(finish(hasher))
}

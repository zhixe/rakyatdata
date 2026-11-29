//! Validated domain values shared by future adapters and use cases.
//!
//! No source I/O or activation decisions are performed by this module.

use crate::fingerprint::Hash;
use std::fmt;

/// Upper byte bound for internal dataset identifiers.
pub const MAX_DATASET_ID_BYTES: usize = 128;
/// Upper byte bound for internal opaque version identifiers.
pub const MAX_VERSION_ID_BYTES: usize = 256;

/// Maximum cents supported by the binary64 recovery algorithm.
///
/// Below 2^51 cents, input rounding and multiplication by 100 together
/// introduce less than half a cent of error. This is a numerical safety
/// limit, not a universal source price limit.
pub const MAX_RECOVERABLE_CENTS: i64 = (1_i64 << 51) - 1;

/// Invalid domain input; diagnostics do not include untrusted values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DomainError {
    /// Dataset identifier does not match the registry grammar.
    InvalidDatasetId,
    /// Version identifier is empty, blank or contains disallowed characters.
    InvalidVersionId,
    /// Identifier exceeds the internal byte limit.
    IdentifierTooLong,
    /// Code cannot be represented by the signed GraphQL Int type.
    CodeOutOfRange,
    /// Price is negative, including a negative-zero float.
    NegativePrice,
    /// Price is not finite.
    NonfinitePrice,
    /// Price exceeds the reviewed partition range or numerical limit.
    PriceOutOfRange,
    /// Recovered cents cannot reproduce the original binary64 bits.
    NonCentRepresentation,
    /// The policy does not belong to this source artifact.
    PrecisionEvidenceMismatch,
}

impl fmt::Display for DomainError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidDatasetId => "invalid dataset identifier",
            Self::InvalidVersionId => "invalid version identifier",
            Self::IdentifierTooLong => "identifier exceeds byte limit",
            Self::CodeOutOfRange => "code exceeds signed 32-bit range",
            Self::NegativePrice => "negative price",
            Self::NonfinitePrice => "nonfinite price",
            Self::PriceOutOfRange => "price exceeds approved range",
            Self::NonCentRepresentation => "price is not a canonical binary64 cent value",
            Self::PrecisionEvidenceMismatch => "precision evidence belongs to another artifact",
        })
    }
}

impl std::error::Error for DomainError {}

/// Borrowed, validated dataset identifier matching the registry grammar.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DatasetId<'a>(&'a str);

impl<'a> DatasetId<'a> {
    /// Validate an ASCII identifier matching [a-z][a-z0-9_]*.
    ///
    /// # Errors
    /// Rejects invalid grammar or lengths over [MAX_DATASET_ID_BYTES].
    pub fn new(value: &'a str) -> Result<Self, DomainError> {
        if value.len() > MAX_DATASET_ID_BYTES {
            return Err(DomainError::IdentifierTooLong);
        }
        let mut bytes = value.bytes();
        if !bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
            || !bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        {
            return Err(DomainError::InvalidDatasetId);
        }
        Ok(Self(value))
    }

    /// Return the exact validated identifier.
    pub const fn as_str(self) -> &'a str {
        self.0
    }
}

/// Borrowed, opaque version identifier; not a digest or freshness indicator.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct VersionId<'a>(&'a str);

impl<'a> VersionId<'a> {
    /// Validate a nonblank opaque text identifier without altering its bytes.
    ///
    /// # Errors
    /// Rejects control characters, Unicode noncharacters, blank strings or
    /// lengths over [MAX_VERSION_ID_BYTES].
    pub fn new(value: &'a str) -> Result<Self, DomainError> {
        if value.len() > MAX_VERSION_ID_BYTES {
            return Err(DomainError::IdentifierTooLong);
        }
        if value.trim().is_empty()
            || value.chars().any(|ch| {
                let code = u32::from(ch);
                ch.is_control() || (0xfdd0..=0xfdef).contains(&code) || code & 0xffff >= 0xfffe
            })
        {
            return Err(DomainError::InvalidVersionId);
        }
        Ok(Self(value))
    }

    /// Return the original identifier, without normalization or trimming.
    pub const fn as_str(self) -> &'a str {
        self.0
    }
}

/// Signed item code compatible with the frozen typed price API.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ItemCode(i32);

impl ItemCode {
    /// Narrow a source code without truncating it. Preserves sentinel -1.
    ///
    /// # Errors
    /// Returns [DomainError::CodeOutOfRange] on overflow.
    pub fn new(value: i64) -> Result<Self, DomainError> {
        i32::try_from(value)
            .map(Self)
            .map_err(|_| DomainError::CodeOutOfRange)
    }

    /// Return the exact signed code.
    pub const fn get(self) -> i32 {
        self.0
    }
}

/// Signed premise code compatible with the frozen typed price API.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PremiseCode(i32);

impl PremiseCode {
    /// Narrow a source code without truncating it. Preserves sentinel -1.
    ///
    /// # Errors
    /// Returns [DomainError::CodeOutOfRange] on overflow.
    pub fn new(value: i64) -> Result<Self, DomainError> {
        i32::try_from(value)
            .map(Self)
            .map_err(|_| DomainError::CodeOutOfRange)
    }

    /// Return the exact signed code.
    pub const fn get(self) -> i32 {
        self.0
    }
}

/// Exact, nonnegative Malaysian ringgit amount stored as integer cents.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PriceCents(i64);

impl PriceCents {
    /// Construct an exact amount from integer cents.
    ///
    /// # Errors
    /// Returns [DomainError::NegativePrice] for negative amounts.
    pub const fn new(cents: i64) -> Result<Self, DomainError> {
        if cents < 0 {
            return Err(DomainError::NegativePrice);
        }
        Ok(Self(cents))
    }

    /// Return the integer-cent representation.
    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for PriceCents {
    /// Render the canonical decimal without exponent or trailing zeros.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let whole = self.0 / 100;
        let fraction = self.0 % 100;
        if fraction == 0 {
            write!(f, "{whole}")
        } else if fraction % 10 == 0 {
            write!(f, "{whole}.{}", fraction / 10)
        } else {
            write!(f, "{whole}.{fraction:02}")
        }
    }
}

/// Basis of the caller's independently reviewed integral-cent evidence.
///
/// These variants record an attestation, not proof. This core module cannot
/// independently authenticate a publisher or compare a raw source with CSV.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CentEvidence {
    /// Synthetic fixture with known exact cent values; DEV only.
    SyntheticFixture,
    /// Complete matched-release CSV and Parquet evidence.
    MatchedRelease,
    /// Publisher-confirmed precision applicable to the specific artifact.
    PublisherConfirmed,
}

/// Binary64 price recovery policy scoped to one verified source artifact.
///
/// The caller must establish the evidence independently and supply a digest
/// computed from the actual complete artifact. A successful conversion cannot
/// establish the original decimal scale from a float alone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartitionPricePolicy {
    source_hash: Hash,
    max_price: PriceCents,
    evidence: CentEvidence,
}

impl PartitionPricePolicy {
    /// Construct a policy from separately reviewed artifact-specific evidence.
    ///
    /// # Errors
    /// Returns [DomainError::PriceOutOfRange] if the reviewed maximum exceeds
    /// [MAX_RECOVERABLE_CENTS]. No live source is authorized by this constructor.
    pub fn from_reviewed_evidence(
        source_hash: Hash,
        max_price: PriceCents,
        evidence: CentEvidence,
    ) -> Result<Self, DomainError> {
        if max_price.get() > MAX_RECOVERABLE_CENTS {
            return Err(DomainError::PriceOutOfRange);
        }
        Ok(Self {
            source_hash,
            max_price,
            evidence,
        })
    }

    /// Return the recorded evidence basis for quality and audit reporting.
    pub const fn evidence(&self) -> CentEvidence {
        self.evidence
    }

    /// Recover integer cents from a binary64 value under the matching policy.
    ///
    /// Round to the nearest cent, then parse the exact canonical decimal
    /// representation back to binary64 and require identical bits. This
    /// rejects off-cent values visible at binary64 precision; distinct
    /// higher-precision decimals can still share those bits.
    ///
    /// # Errors
    /// Rejects mismatched artifact hashes, nonfinite/negative values,
    /// values outside the reviewed range, and noncanonical cent encodings.
    pub fn recover(&self, source_hash: &Hash, value: f64) -> Result<PriceCents, DomainError> {
        if source_hash != &self.source_hash {
            return Err(DomainError::PrecisionEvidenceMismatch);
        }
        if !value.is_finite() {
            return Err(DomainError::NonfinitePrice);
        }
        if value.is_sign_negative() {
            return Err(DomainError::NegativePrice);
        }
        let scaled = (value * 100.0).round();
        // The approved cap is below 2^51, so the integer cast is exact and
        // cannot overflow. Infinity from multiplication also fails this check.
        if scaled > self.max_price.get() as f64 {
            return Err(DomainError::PriceOutOfRange);
        }
        let price = PriceCents::new(scaled as i64)?;
        let reconstructed = price
            .to_string()
            .parse::<f64>()
            .map_err(|_| DomainError::NonCentRepresentation)?;
        if reconstructed.to_bits() != value.to_bits() {
            return Err(DomainError::NonCentRepresentation);
        }
        Ok(price)
    }
}

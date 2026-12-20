//! Validation of decoded catalogue snapshots before logical fingerprinting.
//!
//! This synthetic DEV mapping performs no network access, physical parsing,
//! registry mutation or publication. The caller owns input memory.

use std::{collections::BTreeSet, fmt};

use crate::fingerprint::{FingerprintError, Hash, PartitionLimits, partition_digest};

/// One decoded catalogue row in the profiled source shape.
///
/// Nulls are represented explicitly so a missing required value cannot be
/// silently replaced by an empty string. Text is preserved without trimming.
#[derive(Clone, Copy, Debug)]
pub struct CatalogueSourceRow<'a> {
    /// Source catalogue identifier (not an approved registry ID).
    pub id: Option<&'a str>,
    /// Calendar creation date, encoded as YYYY-MM-DD.
    pub date_created: Option<&'a str>,
    /// English title.
    pub title_en: Option<&'a str>,
    /// English category.
    pub category_en: Option<&'a str>,
    /// English subcategory.
    pub subcategory_en: Option<&'a str>,
    /// Malay title.
    pub title_bm: Option<&'a str>,
    /// Malay category.
    pub category_bm: Option<&'a str>,
    /// Malay subcategory.
    pub subcategory_bm: Option<&'a str>,
    /// Source attribution exactly as received.
    pub source: Option<&'a str>,
    /// Observation frequency, not a publication schedule.
    pub frequency: Option<&'a str>,
    /// Geographic scope, possibly empty.
    pub geography: Option<&'a str>,
    /// Demographic scope, possibly empty.
    pub demography: Option<&'a str>,
    /// Original beginning-period text.
    pub dataset_begin: Option<&'a str>,
    /// Original ending-period text.
    pub dataset_end: Option<&'a str>,
}

impl<'a> CatalogueSourceRow<'a> {
    // Keep the reviewed schema order independent of physical column ordering.
    fn fields(self) -> [Option<&'a str>; 14] {
        [
            self.id,
            self.date_created,
            self.title_en,
            self.category_en,
            self.subcategory_en,
            self.title_bm,
            self.category_bm,
            self.subcategory_bm,
            self.source,
            self.frequency,
            self.geography,
            self.demography,
            self.dataset_begin,
            self.dataset_end,
        ]
    }
}

/// A validated catalogue partition summary, not a published snapshot identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogueProfile {
    /// Number of validated source rows.
    pub row_count: usize,
    /// Logical multiset digest under the catalogue field order.
    pub logical_digest: Hash,
}

/// Rejection reason for an entire candidate catalogue partition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogueValidationError {
    /// An empty catalogue cannot replace a previously accepted catalogue.
    Empty,
    /// A required field was null.
    NullField,
    /// A source identifier is blank, too long or contains control characters.
    InvalidIdentifier,
    /// The same source identifier occurs more than once in this candidate.
    DuplicateIdentifier,
    /// The creation date is not a valid canonical calendar date.
    InvalidDate,
    /// Canonical encoding failed or exceeded a configured budget.
    Fingerprint(FingerprintError),
}

impl fmt::Display for CatalogueValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("empty catalogue"),
            Self::NullField => f.write_str("null catalogue field"),
            Self::InvalidIdentifier => f.write_str("invalid catalogue source identifier"),
            Self::DuplicateIdentifier => f.write_str("duplicate catalogue source identifier"),
            Self::InvalidDate => f.write_str("invalid catalogue creation date"),
            Self::Fingerprint(error) => write!(f, "catalogue fingerprint: {error}"),
        }
    }
}

impl std::error::Error for CatalogueValidationError {}

impl From<FingerprintError> for CatalogueValidationError {
    fn from(error: FingerprintError) -> Self {
        Self::Fingerprint(error)
    }
}

// Validate canonical dates without normalizing or accepting ambiguous text.
// Gregorian leap-year arithmetic is sufficient for the four-digit year range.
fn valid_date(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    let parse = |part: &[u8]| {
        part.iter().try_fold(0_u32, |n, &byte| {
            byte.is_ascii_digit()
                .then(|| n * 10 + u32::from(byte - b'0'))
        })
    };
    let (Some(year), Some(month), Some(day)) =
        (parse(&bytes[..4]), parse(&bytes[5..7]), parse(&bytes[8..]))
    else {
        return false;
    };
    if year == 0 {
        return false;
    }
    let century = year.is_multiple_of(100);
    let leap = year.is_multiple_of(400) || (year.is_multiple_of(4) && !century);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&day)
}

/// Validate decoded catalogue rows and calculate their logical digest.
///
/// The complete candidate must be nonempty and have unique source IDs. All
/// fourteen fields are required under this proposed mapping of the profiled
/// release. Empty descriptive strings and period text are preserved exactly.
/// Discovery IDs are opaque, not automatically mapped to registry IDs.
/// Limits bound row count and canonical encoded bytes, not caller memory.
///
/// # Errors
///
/// Rejects nulls, invalid IDs/dates, duplicate IDs, Unicode noncharacters
/// or exceeded budgets. No partial result is returned on failure.
///
/// This function cannot establish physical artifact completeness, verify
/// source identity or approve an ingestion connector.
pub fn profile_catalogue(
    rows: &[CatalogueSourceRow<'_>],
    limits: PartitionLimits,
) -> Result<CatalogueProfile, CatalogueValidationError> {
    if rows.is_empty() {
        return Err(CatalogueValidationError::Empty);
    }
    if rows.len() > limits.max_rows {
        return Err(FingerprintError::BudgetExceeded.into());
    }

    let mut ids = BTreeSet::new();
    let mut fields = Vec::with_capacity(rows.len());
    for row in rows {
        let values = row.fields();
        if values.iter().any(Option::is_none) {
            return Err(CatalogueValidationError::NullField);
        }
        let id = row.id.ok_or(CatalogueValidationError::NullField)?;
        if id.len() > 128 || id.trim().is_empty() || id.chars().any(char::is_control) {
            return Err(CatalogueValidationError::InvalidIdentifier);
        }
        if !ids.insert(id) {
            return Err(CatalogueValidationError::DuplicateIdentifier);
        }
        let date = row
            .date_created
            .ok_or(CatalogueValidationError::NullField)?;
        if !valid_date(date) {
            return Err(CatalogueValidationError::InvalidDate);
        }
        fields.push(values);
    }
    let refs: Vec<_> = fields.iter().map(|row| row.as_slice()).collect();
    Ok(CatalogueProfile {
        row_count: rows.len(),
        logical_digest: partition_digest(&refs, limits)?,
    })
}

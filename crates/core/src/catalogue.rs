//! Shared catalogue application boundary and internal read model.
//!
//! No database or transport dependencies enter this module.

use crate::domain::DatasetId;
use std::{fmt, future::Future};

/// Dataset metadata projected without private source configuration.
///
/// Disabled catalogue records may lack an agency or license. Transport
/// adapters must enforce public contract invariants before serialization.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogueDataset {
    /// Stable dataset identifier.
    pub dataset_id: String,
    /// Publisher attribution.
    pub publisher: String,
    /// Public source reference, not the private connector access locator.
    pub source_url: String,
    /// Source data license, if established.
    pub license: Option<String>,
    /// Whether ingestion has been enabled.
    pub enabled: bool,
    /// Related agency identifiers in deterministic ascending order.
    pub agency_ids: Vec<String>,
}

/// A storage read failed. Deliberately contains no backend diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogueUnavailable;

impl fmt::Display for CatalogueUnavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("catalogue unavailable")
    }
}

impl std::error::Error for CatalogueUnavailable {}

/// Read port shared by catalogue application use cases.
///
/// Implementations must use the supplied validated ID and return only the
/// corresponding dataset, or None when absent. Backend errors must be
/// sanitized before crossing this boundary.
pub trait CatalogueReader: Sync {
    /// Read a dataset in one consistent operation.
    ///
    /// # Errors
    ///
    /// Returns [CatalogueUnavailable] when storage or decoding fails.
    fn find_dataset(
        &self,
        id: DatasetId<'_>,
    ) -> impl Future<Output = Result<Option<CatalogueDataset>, CatalogueUnavailable>> + Send;
}

/// Transport-independent result of a failed catalogue lookup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogueError {
    /// The requested identifier failed domain validation.
    InvalidIdentifier,
    /// No dataset exists for the validated identifier.
    NotFound,
    /// Storage failed or returned an inconsistent identity.
    Unavailable,
}

impl fmt::Display for CatalogueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidIdentifier => "invalid dataset identifier",
            Self::NotFound => "dataset not found",
            Self::Unavailable => "catalogue unavailable",
        })
    }
}

impl std::error::Error for CatalogueError {}

/// Resolve a dataset using the shared catalogue read port.
///
/// Validate before storage access and fail closed on an inconsistent returned
/// identity. Disabled datasets remain discoverable; this function neither
/// authorizes ingestion nor projects a public response.
///
/// # Errors
///
/// Returns [CatalogueError] for invalid IDs, absent datasets or unavailable
/// storage. Error messages never include caller input or backend details.
pub async fn get_dataset<R: CatalogueReader>(
    reader: &R,
    requested_id: &str,
) -> Result<CatalogueDataset, CatalogueError> {
    let id = DatasetId::new(requested_id).map_err(|_| CatalogueError::InvalidIdentifier)?;
    let dataset = reader
        .find_dataset(id)
        .await
        .map_err(|_| CatalogueError::Unavailable)?
        .ok_or(CatalogueError::NotFound)?;
    if dataset.dataset_id != id.as_str() {
        return Err(CatalogueError::Unavailable);
    }
    Ok(dataset)
}

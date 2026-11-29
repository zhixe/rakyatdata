//! Internal catalogue read model; not a serialized public API response.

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

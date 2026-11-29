//! PostgreSQL-backed catalogue reads using compile-time checked SQL.
//!
//! Connection creation, authorization and TLS initialization belong to
//! composition roots. This adapter does not start a runtime or fetch data.

use rakyatdata_core::{catalogue::CatalogueDataset, domain::DatasetId};
use sqlx::PgPool;

/// Retrieve one dataset and its agency identifiers in one database statement.
///
/// The query is bound by the validated identifier and reads a consistent
/// statement snapshot. No private connector configuration is selected.
///
/// # Errors
///
/// Propagates database/decoding failures to the adapter caller. Do not expose
/// the underlying SQLx error or database details to a public API.
pub async fn find_dataset(
    pool: &PgPool,
    id: DatasetId<'_>,
) -> Result<Option<CatalogueDataset>, sqlx::Error> {
    let row = sqlx::query!(
        r#"SELECT d.dataset_id, d.publisher, d.source_url, d.license, d.enabled,
                  ARRAY(SELECT da.agency_id
                        FROM rakyatdata.dataset_agency AS da
                        WHERE da.dataset_id = d.dataset_id
                        ORDER BY da.agency_id) AS "agency_ids!"
           FROM rakyatdata.dataset AS d
           WHERE d.dataset_id = $1"#,
        id.as_str()
    )
    .fetch_optional(pool)
    .await?;

    Ok(row.map(|row| CatalogueDataset {
        dataset_id: row.dataset_id,
        publisher: row.publisher,
        source_url: row.source_url,
        license: row.license,
        enabled: row.enabled,
        agency_ids: row.agency_ids,
    }))
}

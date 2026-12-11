//! PostgreSQL-backed catalogue reads using compile-time checked SQL.
//!
//! Connection creation, authorization and TLS initialization belong to
//! composition roots. This adapter does not start a runtime or fetch data.

use rakyatdata_core::{
    catalogue::{CatalogueDataset, CatalogueReader, CatalogueUnavailable},
    domain::DatasetId,
};
use sqlx::PgPool;

mod db_error;
pub mod event_outbox;
pub use event_outbox::PgEventReader;
pub mod job_lease;
pub use job_lease::PgJobLeaser;
pub mod publication;
pub use publication::PgPublisher;
pub mod snapshot_reader;
pub use snapshot_reader::PgSnapshotReader;

/// PostgreSQL implementation of the catalogue read port.
///
/// Uses a caller-provided pool configured for least-privilege read access.
pub struct PgCatalogueReader {
    pool: PgPool,
}

impl PgCatalogueReader {
    /// Wrap an existing pool without opening connections or changing TLS.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

impl CatalogueReader for PgCatalogueReader {
    async fn find_dataset(
        &self,
        id: DatasetId<'_>,
    ) -> Result<Option<CatalogueDataset>, CatalogueUnavailable> {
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
        .fetch_optional(&self.pool)
        .await
        .map_err(|_| CatalogueUnavailable)?;

        Ok(row.map(|row| CatalogueDataset {
            dataset_id: row.dataset_id,
            publisher: row.publisher,
            source_url: row.source_url,
            license: row.license,
            enabled: row.enabled,
            agency_ids: row.agency_ids,
        }))
    }
}

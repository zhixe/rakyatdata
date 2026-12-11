//! Restricted reads of committed normalized artifact receipts.

use rakyatdata_core::domain::{DatasetId, VersionId};
use sqlx::{PgPool, Row};

/// A verified artifact identity. The storage location is derived by the store.
#[derive(Debug, PartialEq, Eq)]
pub struct ArtifactReceipt {
    /// SHA-256 of the exact artifact bytes.
    pub sha256: [u8; 32],
    /// Artifact size in bytes.
    pub size_bytes: u64,
    /// Stable partition identifier.
    pub partition_key: String,
    /// Number of rows in the partition.
    pub row_count: u64,
}

/// One committed current snapshot and its ordered normalized artifacts.
#[derive(Debug, PartialEq, Eq)]
pub struct CurrentSnapshot {
    /// Immutable version identifier.
    pub version_id: String,
    /// Monotonic publication generation.
    pub generation: u64,
    /// Normalized artifacts in ordinal order.
    pub artifacts: Vec<ArtifactReceipt>,
}

/// An unavailable or internally inconsistent snapshot.
#[derive(Debug, PartialEq, Eq)]
pub struct SnapshotUnavailable;

/// Read committed snapshot receipts using a restricted caller-owned pool.
pub struct PgSnapshotReader {
    pool: PgPool,
}

impl PgSnapshotReader {
    /// Use an existing pool with the snapshot-reader capability.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Resolve an enabled dataset's current snapshot in one statement.
    ///
    /// Returns none for an absent, disabled or unpublished dataset.
    /// Returns an error for unavailable or inconsistent metadata.
    pub async fn current(
        &self,
        id: DatasetId<'_>,
    ) -> Result<Option<CurrentSnapshot>, SnapshotUnavailable> {
        let rows = sqlx::query(
            "SELECT d.dataset_id, c.version_id, c.generation, a.ordinal,
                    a.sha256, b.size_bytes, a.partition_key, a.row_count
             FROM rakyatdata.dataset d
             JOIN rakyatdata.current_version c USING (dataset_id)
             LEFT JOIN rakyatdata.version_artifact a
               ON a.dataset_id = c.dataset_id AND a.version_id = c.version_id
               AND a.role = 'normalized'
             LEFT JOIN rakyatdata.artifact_blob b ON b.sha256 = a.sha256
             WHERE d.dataset_id = $1 AND d.enabled
             ORDER BY a.ordinal LIMIT 1001",
        )
        .bind(id.as_str())
        .fetch_all(&self.pool)
        .await
        .map_err(|_| SnapshotUnavailable)?;
        if rows.is_empty() {
            return Ok(None);
        }
        if rows.len() > 1000 {
            return Err(SnapshotUnavailable);
        }
        let first = &rows[0];
        let dataset: String = first
            .try_get("dataset_id")
            .map_err(|_| SnapshotUnavailable)?;
        let version: String = first
            .try_get("version_id")
            .map_err(|_| SnapshotUnavailable)?;
        let generation: i64 = first
            .try_get("generation")
            .map_err(|_| SnapshotUnavailable)?;
        if dataset != id.as_str() || VersionId::new(&version).is_err() || generation <= 0 {
            return Err(SnapshotUnavailable);
        }
        let mut artifacts = Vec::with_capacity(rows.len());
        for row in rows {
            let ordinal: i64 = row.try_get("ordinal").map_err(|_| SnapshotUnavailable)?;
            let hash: Vec<u8> = row.try_get("sha256").map_err(|_| SnapshotUnavailable)?;
            let size: i64 = row.try_get("size_bytes").map_err(|_| SnapshotUnavailable)?;
            let partition_key: String = row
                .try_get("partition_key")
                .map_err(|_| SnapshotUnavailable)?;
            let count: i64 = row.try_get("row_count").map_err(|_| SnapshotUnavailable)?;
            if ordinal < 0 || size < 0 || count < 0 || partition_key.trim().is_empty() {
                return Err(SnapshotUnavailable);
            }
            artifacts.push(ArtifactReceipt {
                sha256: hash.try_into().map_err(|_| SnapshotUnavailable)?,
                size_bytes: size as u64,
                partition_key,
                row_count: count as u64,
            });
        }
        Ok(Some(CurrentSnapshot {
            version_id: version,
            generation: generation as u64,
            artifacts,
        }))
    }
}

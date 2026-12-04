//! PostgreSQL committed event outbox reader.

use rakyatdata_core::event_outbox::{
    EventBatch, EventReader, EventRecord, ReaderError, validate_event_id, validate_read,
};
use sqlx::{PgPool, Postgres, Transaction};

/// Reader using a caller-provided least-privilege pool.
///
/// Every call uses one short repeatable-read, read-only transaction. E2 holds
/// the singleton counter lock through commit, ensuring higher sequences cannot
/// commit before lower ones. Server-held nonnegative cursors are valid at or
/// above the watermark; IDs must exist and meet the same bound. Payloads are
/// passed through as stored `jsonb::text`, including rollback events; private
/// rollback fields are never read.
pub struct PgEventReader {
    pool: PgPool,
}
impl PgEventReader {
    /// Wrap an existing pool.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}
fn map_db(_: sqlx::Error) -> ReaderError {
    // Read-only queries have no request-data conflicts; all database errors
    // indicate an unavailable reader, including classified constraint errors.
    ReaderError::Unavailable
}
async fn snapshot(pool: &PgPool) -> Result<Transaction<'_, Postgres>, ReaderError> {
    let mut tx = pool.begin().await.map_err(map_db)?;
    sqlx::query!("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(map_db)?;
    Ok(tx)
}
impl EventReader for PgEventReader {
    async fn tail(&self) -> Result<i64, ReaderError> {
        let mut tx = snapshot(&self.pool).await?;
        let row = sqlx::query!(
            r#"SELECT last_sequence
               FROM rakyatdata.event_counter
               WHERE singleton_id = 1"#
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db)?;
        tx.commit().await.map_err(map_db)?;
        Ok(row.last_sequence)
    }
    async fn resolve(&self, event_id: &str) -> Result<i64, ReaderError> {
        validate_event_id(event_id)?;
        let mut tx = snapshot(&self.pool).await?;
        let counter = sqlx::query!(
            r#"SELECT pruned_through
               FROM rakyatdata.event_counter
               WHERE singleton_id = 1"#
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db)?;
        let row = sqlx::query!(
            r#"SELECT sequence
               FROM rakyatdata.event_outbox
               WHERE event_id = $1"#,
            event_id
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_db)?;
        let result = row
            .filter(|row| row.sequence >= counter.pruned_through)
            .map(|row| row.sequence)
            .ok_or(ReaderError::ResyncRequired);
        tx.commit().await.map_err(map_db)?;
        result
    }
    async fn read_after(&self, cursor: i64, limit: u32) -> Result<EventBatch, ReaderError> {
        validate_read(cursor, limit)?;
        let mut tx = snapshot(&self.pool).await?;
        let counter = sqlx::query!(
            r#"SELECT last_sequence, pruned_through
               FROM rakyatdata.event_counter
               WHERE singleton_id = 1"#
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(map_db)?;
        if cursor < counter.pruned_through {
            tx.commit().await.map_err(map_db)?;
            return Err(ReaderError::ResyncRequired);
        }
        if cursor > counter.last_sequence {
            tx.commit().await.map_err(map_db)?;
            return Err(ReaderError::InvalidRequest);
        }
        let rows = sqlx::query!(
            r#"SELECT sequence, event_id, payload::text AS "payload_json!"
               FROM rakyatdata.event_outbox
               WHERE sequence > $1
               ORDER BY sequence
               LIMIT $2"#,
            cursor,
            i64::from(limit)
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(map_db)?;
        let events: Vec<_> = rows
            .into_iter()
            .map(|row| EventRecord {
                sequence: row.sequence,
                event_id: row.event_id,
                payload_json: row.payload_json,
            })
            .collect();
        let next_cursor = events.last().map_or(cursor, |event| event.sequence);
        tx.commit().await.map_err(map_db)?;
        Ok(EventBatch {
            events,
            next_cursor,
        })
    }
}

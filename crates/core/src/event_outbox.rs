//! Committed outbox read port.
//!
//! E2 holds the singleton counter lock until commit, so observing sequence `s`
//! implies every committed lower sequence is visible. Ordered reads after a
//! cursor cannot skip a later-committing lower sequence. Each call uses one
//! short repeatable-read, read-only snapshot, including its watermark check.
//! Cursors are nonnegative server-held sequence positions; clients hold event
//! IDs. A cursor is valid at or above `pruned_through`; an ID must also exist
//! and have sequence at or above that watermark. Payloads are stored JSON text,
//! passed through unchanged, including for rollback events; private rollback
//! actor and reason fields are never read.

use crate::publication::bounded_id;
use std::{fmt, future::Future};

/// Proposed DEV maximum number of events in a batch.
pub const MAX_BATCH: u32 = 1000;

/// One committed event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventRecord {
    /// Internal committed sequence.
    pub sequence: i64,
    /// Client-visible event identifier.
    pub event_id: String,
    /// PostgreSQL `jsonb::text` payload, unmodified.
    pub payload_json: String,
}
/// A page and the server-held position after it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EventBatch {
    /// Events in ascending sequence order.
    pub events: Vec<EventRecord>,
    /// Last event sequence, or the input cursor for an empty batch.
    pub next_cursor: i64,
}
/// Sanitized reader failure.
///
/// A future endpoint maps `ResyncRequired` to close 4409 RESYNC_REQUIRED and
/// `Unavailable` to close 4503 UNAVAILABLE.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReaderError {
    /// Invalid ID, cursor or limit.
    InvalidRequest,
    /// Unknown or expired ID, or a cursor below the watermark.
    ResyncRequired,
    /// Backend failure.
    Unavailable,
}
impl fmt::Display for ReaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidRequest => "invalid event reader request",
            Self::ResyncRequired => "event resync required",
            Self::Unavailable => "event reader unavailable",
        })
    }
}
impl std::error::Error for ReaderError {}

/// Reads committed outbox events using a fresh consistent snapshot per call.
pub trait EventReader: Sync {
    /// Return the committed tail for a client without an `after` ID.
    fn tail(&self) -> impl Future<Output = Result<i64, ReaderError>> + Send;
    /// Resolve an existing, unexpired event ID to a server-held cursor.
    fn resolve(&self, event_id: &str) -> impl Future<Output = Result<i64, ReaderError>> + Send;
    /// Read a bounded page after a valid cursor, checking the watermark again.
    /// A cursor beyond the committed tail is invalid.
    fn read_after(
        &self,
        cursor: i64,
        limit: u32,
    ) -> impl Future<Output = Result<EventBatch, ReaderError>> + Send;
}
/// Validate an event ID before opening a transaction.
pub fn validate_event_id(event_id: &str) -> Result<(), ReaderError> {
    if bounded_id(event_id) {
        Ok(())
    } else {
        Err(ReaderError::InvalidRequest)
    }
}
/// Validate the cursor and page size before opening a transaction.
pub fn validate_read(cursor: i64, limit: u32) -> Result<(), ReaderError> {
    if cursor >= 0 && (1..=MAX_BATCH).contains(&limit) {
        Ok(())
    } else {
        Err(ReaderError::InvalidRequest)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn event_id_bounds() {
        for id in ["", " ", &"x".repeat(129)] {
            assert_eq!(validate_event_id(id), Err(ReaderError::InvalidRequest));
        }
        for id in ["x", &"x".repeat(128)] {
            assert_eq!(validate_event_id(id), Ok(()));
        }
    }
    #[test]
    fn read_bounds() {
        for (cursor, limit) in [(-1, 1), (0, 0), (0, MAX_BATCH + 1)] {
            assert_eq!(
                validate_read(cursor, limit),
                Err(ReaderError::InvalidRequest)
            );
        }
        for (cursor, limit) in [(0, 1), (i64::MAX, MAX_BATCH)] {
            assert_eq!(validate_read(cursor, limit), Ok(()));
        }
    }
}

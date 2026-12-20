//! RakyatData domain and application foundation.
//!
//! Synthetic-only DEV. No live-source, database, storage or transport capability.

pub mod catalogue;
pub mod catalogue_discovery;
pub mod domain;
pub mod event_outbox;
pub mod fingerprint;
pub use event_outbox::{EventBatch, EventReader, EventRecord, MAX_BATCH, ReaderError};
pub mod job_lease;
pub use job_lease::{ClaimRequest, ClaimedJob, JobLeaser, LeaseError, RenewRequest, RetryRequest};
pub mod publication;

// I-JSON excludes Unicode noncharacters; keep validation consistent.
fn is_noncharacter(ch: char) -> bool {
    let code = u32::from(ch);
    (0xfdd0..=0xfdef).contains(&code) || code & 0xffff >= 0xfffe
}

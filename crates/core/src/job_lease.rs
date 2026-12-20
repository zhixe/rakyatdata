//! Fenced job lease port and request validation.

use crate::{
    domain::{DatasetId, DomainError},
    publication::{RunIdentity, bounded_id},
};
use std::{fmt, future::Future};

/// Minimum lease duration, in microseconds.
pub const MIN_LEASE_MICROS: i64 = 1_000_000;
/// Maximum lease duration, in microseconds.
pub const MAX_LEASE_MICROS: i64 = 86_400_000_000;
/// Maximum caller-selected retry delay, in microseconds.
pub const MAX_RETRY_DELAY_MICROS: i64 = 30 * MAX_LEASE_MICROS;

/// Claim parameters. Run identifiers must be globally unique across datasets.
#[derive(Clone, Copy, Debug)]
pub struct ClaimRequest<'a> {
    /// Worker owning the lease.
    pub lease_owner: &'a str,
    /// Globally unique identifier for this invocation.
    pub run_id: &'a str,
    /// Requested duration in microseconds.
    pub lease_micros: i64,
}

/// An owned job and its fenced running attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClaimedJob {
    /// Dataset identifier.
    pub dataset_id: String,
    /// Job identifier.
    pub job_id: String,
    /// Source identifier.
    pub source_id: String,
    /// Source partition.
    pub partition_key: String,
    /// Scheduled time as Unix microseconds.
    pub scheduled_at_micros: i64,
    /// Run identifier.
    pub run_id: String,
    /// Attempt number.
    pub attempt: i64,
    /// Monotonically increasing fence.
    pub fence: i64,
    /// Lease expiry as Unix microseconds.
    pub lease_until_micros: i64,
    /// Configuration revision captured by the run.
    pub source_config_revision: String,
    /// Whether this claim took an expired lease; replay reports false.
    pub reclaimed: bool,
}
impl ClaimedJob {
    /// Construct the borrowed identity used by the publication port.
    ///
    /// # Errors
    /// Returns a domain error if the stored dataset identifier is invalid.
    pub fn run_identity<'a>(
        &'a self,
        lease_owner: &'a str,
    ) -> Result<RunIdentity<'a>, DomainError> {
        Ok(RunIdentity {
            dataset_id: DatasetId::new(&self.dataset_id)?,
            job_id: &self.job_id,
            run_id: &self.run_id,
            attempt: self.attempt,
            fence: self.fence,
            lease_owner,
        })
    }
}

/// Lease renewal parameters.
#[derive(Clone, Copy, Debug)]
pub struct RenewRequest<'a> {
    /// Current fenced attempt.
    pub run: RunIdentity<'a>,
    /// Duration from database time; renewal can shorten a lease.
    pub lease_micros: i64,
}
/// Transient failure and caller-selected retry delay.
#[derive(Clone, Copy, Debug)]
pub struct RetryRequest<'a> {
    /// Current fenced attempt.
    pub run: RunIdentity<'a>,
    /// Sanitized, non-blank failure code.
    pub error_code: &'a str,
    /// Delay before another attempt, in microseconds.
    pub delay_micros: i64,
}
/// Sanitized lease operation failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeaseError {
    /// Request failed validation.
    InvalidRequest,
    /// The run no longer owns a live matching lease.
    LeaseLost,
    /// The run has an incompatible terminal result.
    AlreadyFinalized,
    /// The globally unique run identifier is already used.
    Conflict,
    /// Retry the same call with the same request.
    Retryable,
    /// Commit may have succeeded. Retry the same request; for claim never
    /// blindly use a new run identifier because the original may have committed.
    CommitUnknown,
    /// Backend failure with no more specific classification.
    Unavailable,
}
impl fmt::Display for LeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidRequest => "invalid lease request",
            Self::LeaseLost => "lease lost",
            Self::AlreadyFinalized => "run already finalized",
            Self::Conflict => "run identifier conflict",
            Self::Retryable => "lease operation retryable",
            Self::CommitUnknown => "lease commit unknown",
            Self::Unavailable => "lease service unavailable",
        })
    }
}
impl std::error::Error for LeaseError {}

/// Storage port for claims, renewal and transient retry release.
pub trait JobLeaser: Sync {
    /// Claim one eligible job, or return none when no job is due.
    /// A replay returns the recorded claim even after expiry; a subsequent
    /// renewal or publication with that expired lease returns `LeaseLost`.
    fn claim(
        &self,
        request: &ClaimRequest<'_>,
    ) -> impl Future<Output = Result<Option<ClaimedJob>, LeaseError>> + Send;
    /// Set the lease expiry relative to database time and return Unix microseconds.
    fn renew(
        &self,
        request: &RenewRequest<'_>,
    ) -> impl Future<Output = Result<i64, LeaseError>> + Send;
    /// Release a transiently failed run for a later attempt.
    fn release_for_retry(
        &self,
        request: &RetryRequest<'_>,
    ) -> impl Future<Output = Result<(), LeaseError>> + Send;
}
fn run_valid(run: RunIdentity<'_>) -> bool {
    bounded_id(run.job_id)
        && bounded_id(run.run_id)
        && bounded_id(run.lease_owner)
        && run.attempt >= 1
        && run.fence >= 1
}
fn duration(value: i64) -> bool {
    (MIN_LEASE_MICROS..=MAX_LEASE_MICROS).contains(&value)
}
/// Validate a claim before opening a transaction.
pub fn validate_claim(request: &ClaimRequest<'_>) -> Result<(), LeaseError> {
    if bounded_id(request.lease_owner)
        && bounded_id(request.run_id)
        && duration(request.lease_micros)
    {
        Ok(())
    } else {
        Err(LeaseError::InvalidRequest)
    }
}
/// Validate a renewal before opening a transaction.
pub fn validate_renew(request: &RenewRequest<'_>) -> Result<(), LeaseError> {
    if run_valid(request.run) && duration(request.lease_micros) {
        Ok(())
    } else {
        Err(LeaseError::InvalidRequest)
    }
}
/// Validate a retry release before opening a transaction.
pub fn validate_retry(request: &RetryRequest<'_>) -> Result<(), LeaseError> {
    if run_valid(request.run)
        && !request.error_code.trim().is_empty()
        && (0..=MAX_RETRY_DELAY_MICROS).contains(&request.delay_micros)
    {
        Ok(())
    } else {
        Err(LeaseError::InvalidRequest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn run() -> RunIdentity<'static> {
        RunIdentity {
            dataset_id: DatasetId::new("test").unwrap(),
            job_id: "job",
            run_id: "run",
            attempt: 1,
            fence: 1,
            lease_owner: "worker",
        }
    }
    #[test]
    fn claim_validation() {
        let long = "x".repeat(129);
        for (owner, run_id, micros) in [
            ("", "run", MIN_LEASE_MICROS),
            (" ", "run", MIN_LEASE_MICROS),
            (&long, "run", MIN_LEASE_MICROS),
            ("w", "", MIN_LEASE_MICROS),
            ("w", &long, MIN_LEASE_MICROS),
            ("w", "r", MIN_LEASE_MICROS - 1),
            ("w", "r", MAX_LEASE_MICROS + 1),
        ] {
            assert_eq!(
                validate_claim(&ClaimRequest {
                    lease_owner: owner,
                    run_id,
                    lease_micros: micros
                }),
                Err(LeaseError::InvalidRequest)
            );
        }
        assert!(
            validate_claim(&ClaimRequest {
                lease_owner: "w",
                run_id: "r",
                lease_micros: MAX_LEASE_MICROS
            })
            .is_ok()
        );
    }
    #[test]
    fn renew_and_retry_validation() {
        let long = "x".repeat(129);
        let mut bad = Vec::new();
        let mut r = run();
        r.job_id = "";
        bad.push(r);
        let mut r = run();
        r.job_id = &long;
        bad.push(r);
        let mut r = run();
        r.run_id = "";
        bad.push(r);
        let mut r = run();
        r.run_id = &long;
        bad.push(r);
        let mut r = run();
        r.lease_owner = " ";
        bad.push(r);
        let mut r = run();
        r.lease_owner = &long;
        bad.push(r);
        let mut r = run();
        r.attempt = 0;
        bad.push(r);
        let mut r = run();
        r.fence = 0;
        bad.push(r);
        for r in bad {
            assert_eq!(
                validate_renew(&RenewRequest {
                    run: r,
                    lease_micros: MIN_LEASE_MICROS
                }),
                Err(LeaseError::InvalidRequest)
            );
            assert_eq!(
                validate_retry(&RetryRequest {
                    run: r,
                    error_code: "e",
                    delay_micros: 0
                }),
                Err(LeaseError::InvalidRequest)
            );
        }
        for micros in [MIN_LEASE_MICROS - 1, MAX_LEASE_MICROS + 1] {
            assert_eq!(
                validate_renew(&RenewRequest {
                    run: run(),
                    lease_micros: micros
                }),
                Err(LeaseError::InvalidRequest)
            );
        }
        for (code, delay) in [(" ", 0), ("e", -1), ("e", MAX_RETRY_DELAY_MICROS + 1)] {
            assert_eq!(
                validate_retry(&RetryRequest {
                    run: run(),
                    error_code: code,
                    delay_micros: delay
                }),
                Err(LeaseError::InvalidRequest)
            );
        }
        assert!(
            validate_renew(&RenewRequest {
                run: run(),
                lease_micros: MIN_LEASE_MICROS
            })
            .is_ok()
        );
        assert!(
            validate_retry(&RetryRequest {
                run: run(),
                error_code: "e",
                delay_micros: MAX_RETRY_DELAY_MICROS
            })
            .is_ok()
        );
    }
}

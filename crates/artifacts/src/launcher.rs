//! Deadline-supervised invocation of the trusted childless artifact worker.
//!
//! Only the reviewed artifact-worker binary may be configured. It never
//! spawns subprocesses and emits at most one fixed-length receipt. This is
//! not an arbitrary command runner or an adversarial process sandbox.

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::Path,
    process::{Child, Command, Stdio},
    time::Instant,
};

use crate::{
    Artifact, StoreError, StoreLimits,
    receipt::{RECEIPT_BYTES, matches_expected_receipt},
    supervision::{SupervisionOutcome, supervise_until},
};

/// Stable redacted exit classes for the private worker protocol.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerFailure {
    /// Storage admission or byte budget exceeded.
    Budget,
    /// Worker cooperative deadline expired.
    Deadline,
    /// Storage integrity or configuration violation.
    Integrity,
    /// Invalid invocation, I/O failure or unexpected process exit.
    Other,
}

impl WorkerFailure {
    /// Encode a failure as a nonzero worker exit code.
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::Budget => 2,
            Self::Deadline => 3,
            Self::Integrity => 4,
            Self::Other => 1,
        }
    }

    fn from_code(code: Option<i32>) -> Self {
        match code {
            Some(2) => Self::Budget,
            Some(3) => Self::Deadline,
            Some(4) => Self::Integrity,
            _ => Self::Other,
        }
    }
}

impl From<StoreError> for WorkerFailure {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Budget => Self::Budget,
            StoreError::Deadline => Self::Deadline,
            StoreError::Integrity | StoreError::InvalidRoot | StoreError::InvalidExpected => {
                Self::Integrity
            }
            StoreError::Io(_) => Self::Other,
        }
    }
}

/// Failure to obtain a timely verified worker receipt.
#[derive(Debug)]
pub enum LaunchError {
    /// Invalid trusted path or input file/length.
    InvalidInput,
    /// Parent execution deadline expired; no receipt accepted.
    Deadline,
    /// Child exited unsuccessfully with a redacted classification.
    Worker(WorkerFailure),
    /// Output did not exactly match the expected receipt.
    Receipt,
    /// Parent-side I/O or spawn failed.
    Io(io::Error),
    /// Child exit is not confirmed; quarantine this operation.
    ///
    /// Do not retry, publish or discard the handle until termination and
    /// retained storage reconciliation are confirmed.
    Unreaped {
        /// Direct child still owned by the caller.
        child: Child,
        /// OS error, if any, from supervision.
        cause: Option<io::Error>,
    },
}

impl From<io::Error> for LaunchError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Configuration for the trusted private storage worker.
///
/// The executable must be the reviewed, childless artifact-worker at a
/// trusted absolute path. Both paths and ancestors must remain controlled.
/// Every cooperating writer must use identical admission limits.
pub struct WorkerLauncher<'a> {
    /// Absolute path of the trusted artifact-worker executable.
    pub executable: &'a Path,
    /// Absolute path of the private store root.
    pub root: &'a Path,
    /// Shared storage admission limits.
    pub limits: StoreLimits,
}

impl WorkerLauncher<'_> {
    /// Store a complete regular-file spool under a parent deadline.
    ///
    /// The caller transfers an exclusively owned file handle for immutable
    /// input bytes and independently establishes the expected identity.
    /// The handle is rewound before launch. A relative millisecond budget
    /// is passed to the worker; startup delay means its local deadline is
    /// advisory relative to the authoritative parent deadline.
    ///
    /// The trusted worker never spawns subprocesses or transfers its stdout
    /// writer to another process, and emits at most 48 bytes. Receipt output
    /// fits the pipe buffer, so the worker can exit before the parent reads.
    /// Only after confirmed timely successful exit is stdout read, at most
    /// 49 bytes. This read has no independent I/O deadline: it relies on the
    /// childless-worker invariant and all pipe writers being closed at exit.
    /// The byte cap is not a time bound. If the invariant changes, bounded
    /// deadline-aware output collection is required before using that worker.
    /// No blocking process wait, output-drain thread or shell is used.
    /// Spawn and filesystem/syscall latency are not hard bounded.
    ///
    /// # Errors
    /// Returns an explicit failure on invalid input, deadline, child failure,
    /// receipt mismatch, I/O or an unreaped child. No failure is a deletion
    /// authorization; even a rejected receipt may leave finalized bytes.
    pub fn store_until(
        &self,
        mut input: File,
        expected: Artifact,
        deadline: Instant,
        cleanup_deadline: Instant,
    ) -> Result<Artifact, LaunchError> {
        if Instant::now() >= deadline {
            return Err(LaunchError::Deadline);
        }
        let metadata = input.metadata()?;
        if !self.executable.is_absolute()
            || !self.root.is_absolute()
            || !metadata.is_file()
            || metadata.len() != expected.size_bytes
        {
            return Err(LaunchError::InvalidInput);
        }
        input.seek(SeekFrom::Start(0))?;

        let remaining = deadline.saturating_duration_since(Instant::now());
        let millis = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
        if millis == 0 {
            return Err(LaunchError::Deadline);
        }
        let mut child = Command::new(self.executable)
            .arg(self.root)
            .arg(self.limits.max_artifact_bytes.to_string())
            .arg(self.limits.max_store_bytes.to_string())
            .arg(self.limits.max_entries.to_string())
            .arg(millis.to_string())
            .env_clear()
            .stdin(Stdio::from(input))
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;

        match supervise_until(&mut child, deadline, cleanup_deadline) {
            SupervisionOutcome::Exited(status) if status.success() => {}
            SupervisionOutcome::Exited(status) => {
                return Err(LaunchError::Worker(WorkerFailure::from_code(status.code())));
            }
            SupervisionOutcome::Deadline(_) => return Err(LaunchError::Deadline),
            SupervisionOutcome::Unreaped { cause } => {
                return Err(LaunchError::Unreaped { child, cause });
            }
        }

        let output = child.stdout.take().ok_or(LaunchError::Receipt)?;
        let mut bytes = Vec::with_capacity(RECEIPT_BYTES + 1);
        output
            .take((RECEIPT_BYTES + 1) as u64)
            .read_to_end(&mut bytes)?;
        if Instant::now() >= deadline {
            return Err(LaunchError::Deadline);
        }
        if !matches_expected_receipt(&bytes, expected) {
            return Err(LaunchError::Receipt);
        }
        Ok(expected)
    }
}

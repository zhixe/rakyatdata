//! Read-only classification of retained transfer-spool entries.
//!
//! Classification uses only evidence the filesystem and the shared writer lock
//! can supply: entry name, type, link count and permission bits. A process id,
//! a file name or a modification time is never treated as proof of abandonment.
//! No retained entry is opened, hashed, moved or removed. Like every spool
//! operation, the call may create the private capacity lock file.

use std::{
    ffi::OsString,
    fs::Metadata,
    os::unix::fs::{MetadataExt, PermissionsExt},
    time::Instant,
};

use super::TransferSpool;
use crate::{LOCK_NAME, StoreError, check_deadline, is_stage_name};

/// What the inventory can establish about one retained spool entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SpoolEntryClass {
    /// A single-link regular file sealed read-only (mode 0400).
    ///
    /// The writer sets 0400 before it syncs, so this does not prove the
    /// bytes are durable or complete. Its owner is unknown: a live
    /// `PreparedSpool` or `CompletedSpool` may still own it, so it is
    /// potentially active. Content is not verified here.
    Sealed,
    /// A single-link regular file still writable (mode 0600).
    ///
    /// Observed while this call holds the writer lock, so no cooperating
    /// writer is mid-write: the write failed, was interrupted or crashed
    /// before sealing. Its content is a partial or unsealed transfer.
    Incomplete,
    /// A spool-shaped name whose type, mode or link count matches no state
    /// the spool produces (symlink, directory, FIFO, extra hard link, other
    /// permission bits).
    Malformed,
    /// A name the spool never creates, such as a foreign file or directory.
    Unexpected,
}

/// One inspected entry. Sizes count regular files only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpoolEntry {
    /// Raw directory entry name; use `to_string_lossy` only for display, as
    /// distinct non-UTF-8 names can render identically.
    pub name: OsString,
    /// Evidence-based classification.
    pub class: SpoolEntryClass,
    /// Logical length of a regular file, otherwise zero.
    pub size_bytes: u64,
}

/// Bounded read-only snapshot of a spool directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SpoolReconciliation {
    /// Inspected entries sorted by name; the capacity lock file is excluded.
    pub entries: Vec<SpoolEntry>,
    /// False when the directory held more entries than the visit limit.
    ///
    /// The inspected subset is then unspecified and must not be read as the
    /// whole inventory. Resumable scanning is a separate, later capability.
    pub complete: bool,
}

impl SpoolReconciliation {
    /// Number of inspected entries in one class.
    #[must_use]
    pub fn count(&self, class: SpoolEntryClass) -> usize {
        self.entries.iter().filter(|e| e.class == class).count()
    }
}

// Mode bits beyond permissions (setuid, sticky) are part of the evidence.
fn classify(name: &str, metadata: &Metadata) -> SpoolEntryClass {
    if !is_stage_name(name) {
        return SpoolEntryClass::Unexpected;
    }
    if !metadata.is_file() || metadata.nlink() != 1 {
        return SpoolEntryClass::Malformed;
    }
    match metadata.permissions().mode() & 0o7777 {
        0o400 => SpoolEntryClass::Sealed,
        0o600 => SpoolEntryClass::Incomplete,
        _ => SpoolEntryClass::Malformed,
    }
}

impl TransferSpool {
    /// Classify retained entries without modifying or opening any of them.
    ///
    /// Holds the writer lock for the scan, which blocks cooperating writers
    /// for its duration, bounded by `max_visit` and the deadline. Sorting
    /// happens after the lock is released. Only
    /// `lstat` is used, so a FIFO or symlink cannot stall or redirect it.
    /// Unlike [`TransferSpool::usage_until`], unknown entries are reported,
    /// not rejected. The result is never a deletion authorization.
    ///
    /// # Errors
    /// Returns deadline or I/O failure; no partial report is returned.
    /// Reaching `max_visit` is not an error: see [`SpoolReconciliation::complete`].
    pub fn reconcile_until(
        &self,
        max_visit: usize,
        deadline: Instant,
    ) -> Result<SpoolReconciliation, StoreError> {
        let lock = self.store.writer_lock(deadline)?;
        let mut entries = Vec::new();
        let mut complete = true;
        for entry in std::fs::read_dir(&self.store.root)? {
            check_deadline(deadline)?;
            let entry = entry?;
            let raw = entry.file_name();
            if raw == LOCK_NAME {
                continue;
            }
            if entries.len() >= max_visit {
                complete = false;
                break;
            }
            let metadata = std::fs::symlink_metadata(entry.path())?;
            let class = raw.to_str().map_or(SpoolEntryClass::Unexpected, |name| {
                classify(name, &metadata)
            });
            let size_bytes = if metadata.is_file() {
                metadata.len()
            } else {
                0
            };
            entries.push(SpoolEntry {
                name: raw,
                class,
                size_bytes,
            });
        }
        // Release the lock before sorting so writers wait only for the scan,
        // then re-check the deadline: a report that arrives late is an error.
        drop(lock);
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        check_deadline(deadline)?;
        Ok(SpoolReconciliation { entries, complete })
    }
}

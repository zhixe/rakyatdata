//! Read-only reconciliation against a caller-supplied expected inventory.

use std::time::Instant;

use rakyatdata_core::fingerprint::Hash;

use super::{Artifact, InventoryEntry, LocalArtifactStore, StoreError, StoreUsage, check_deadline};

/// Complete reconciliation of one stable local inventory.
///
/// Counts describe the caller's expected list, not database reachability.
/// Unlisted blobs and stages are retained; none are deletion candidates.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReconciliationReport {
    /// Complete logical usage, including staging aliases and directories.
    pub usage: StoreUsage,
    /// Expected hashes that have no finalized entry.
    pub missing_expected: usize,
    /// Finalized hashes not present in the expected list.
    pub unlisted_blobs: usize,
    /// Finalized blobs whose bytes match their filename hash.
    pub verified_blobs: usize,
    /// Finalized blobs failing integrity verification.
    pub corrupt_blobs: usize,
    /// Present expected hashes with a different observed length.
    ///
    /// This may overlap with either verified or corrupt blobs.
    pub size_mismatches: usize,
    /// Retained staging entries, including aliases.
    pub stage_files: usize,
    /// Logical bytes in retained staging entries.
    pub stage_bytes: u64,
    /// Sum of observed blob lengths charged to the verification budget.
    pub verification_bytes: u64,
}

// The inventory walk has already checked the exact lowercase hex shape.
fn parse_hash(name: &str) -> Result<Hash, StoreError> {
    let mut hash = [0; 32];
    for (index, byte) in hash.iter_mut().enumerate() {
        let pair = name
            .get(index * 2..index * 2 + 2)
            .ok_or(StoreError::Integrity)?;
        *byte = u8::from_str_radix(pair, 16).map_err(|_| StoreError::Integrity)?;
    }
    Ok(hash)
}

impl LocalArtifactStore {
    /// Reconcile finalized files with a sorted, unique expected hash list.
    ///
    /// Hold the writer lock for the complete scan and hash verification.
    /// The caller must supply a consistent expected snapshot; this method
    /// cannot establish database reachability or identify deletable orphans.
    /// No payload is written or removed. The lock file may be created.
    ///
    /// # Errors
    ///
    /// Rejects duplicate or unsorted expected hashes, invalid inventory,
    /// deadline expiry, I/O failures and exhausted verification budgets.
    /// Existing per-artifact read limits also apply. No partial report is
    /// returned. Content hash mismatches are counted rather than repaired.
    pub fn reconcile_until(
        &self,
        expected: &[Artifact],
        max_verify_bytes: u64,
        deadline: Instant,
    ) -> Result<ReconciliationReport, StoreError> {
        check_deadline(deadline)?;
        for pair in expected.windows(2) {
            check_deadline(deadline)?;
            if pair[0].sha256 >= pair[1].sha256 {
                return Err(StoreError::InvalidExpected);
            }
        }
        let _lock = self.writer_lock(deadline)?;
        let mut report = ReconciliationReport {
            missing_expected: expected.len(),
            ..ReconciliationReport::default()
        };
        let usage = self.scan_with(false, deadline, |entry| {
            match entry {
                InventoryEntry::Stage(size) => {
                    report.stage_files += 1;
                    report.stage_bytes += size;
                }
                InventoryEntry::Blob(name, size) => {
                    let hash = parse_hash(name)?;
                    match expected.binary_search_by_key(&hash, |item| item.sha256) {
                        Ok(index) => {
                            report.missing_expected -= 1;
                            if expected[index].size_bytes != size {
                                report.size_mismatches += 1;
                            }
                        }
                        Err(_) => report.unlisted_blobs += 1,
                    }
                    report.verification_bytes = report
                        .verification_bytes
                        .checked_add(size)
                        .ok_or(StoreError::Budget)?;
                    if report.verification_bytes > max_verify_bytes {
                        return Err(StoreError::Budget);
                    }
                    let observed = Artifact {
                        sha256: hash,
                        size_bytes: size,
                    };
                    match self.open_verified_until(observed, deadline) {
                        Ok(_) => report.verified_blobs += 1,
                        Err(StoreError::Integrity) => report.corrupt_blobs += 1,
                        Err(error) => return Err(error),
                    }
                }
            }
            Ok(())
        })?;
        report.usage = usage;
        Ok(report)
    }
}

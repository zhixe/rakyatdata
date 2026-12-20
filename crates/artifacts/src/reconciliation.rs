//! Read-only reconciliation against a caller-supplied expected inventory.

use std::{
    fs::{self, OpenOptions},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    time::Instant,
};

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
    /// Usage measured while the immutable verification snapshot was taken.
    ///
    /// Blobs created after that snapshot are intentionally absent from this
    /// report.
    pub snapshot: StoreUsage,
    /// Expected hashes that have no finalized entry.
    pub missing_expected: usize,
    /// Finalized hashes not present in the expected list.
    pub unlisted_blobs: usize,
    /// Finalized blobs whose bytes match their filename hash.
    pub verified_blobs: usize,
    /// Finalized blobs failing integrity verification.
    pub corrupt_blobs: usize,
    /// Snapshot blobs that disappeared before they could be opened.
    pub vanished_blobs: usize,
    /// Snapshot blobs whose opened or post-hash identity changed.
    pub replaced_blobs: usize,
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

/// Position of the first shard not yet reconciled in a resumable pass.
///
/// Values always identify one of the 256 lowercase two-hex-character shard
/// directories. Constructing an out-of-range cursor is impossible through the
/// public API; callers resume exclusively with a value returned in
/// [`ReconcileShardsReport::next`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct ReconcileCursor(u8);

impl ReconcileCursor {
    /// Start a new pass at shard `00`.
    #[must_use]
    pub const fn start() -> Self {
        Self(0)
    }

    /// Return the next shard's numeric index, from `0` through `255`.
    #[must_use]
    pub const fn next_shard(self) -> u8 {
        self.0
    }
}

/// Result of one resumable shard-reconciliation call.
///
/// [`Self::report`] covers only the selected consecutive shards. Stage files
/// are root-level entries, so they are counted only by the call starting at
/// [`ReconcileCursor::start`]. Sum report counters over calls to obtain a full
/// pass total. A `next` value means that the pass is incomplete.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReconcileShardsReport {
    /// Counters for the shards processed by this call.
    pub report: ReconciliationReport,
    /// The first shard not processed by this call, or `None` after shard `ff`.
    pub next: Option<ReconcileCursor>,
}

// This is deliberately an owned, bounded list: it is the only inventory-sized
// allocation in reconcile_snapshot_until, and it outlives the writer lock.
struct SnapshotEntry {
    name: String,
    size: u64,
    device: u64,
    inode: u64,
}

enum SnapshotVerification {
    Verified,
    Corrupt,
    Vanished,
    Replaced,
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
    /// Reconcile consecutive hash shards under a per-call verification budget.
    ///
    /// The caller supplies the complete, sorted, unique expected list on every
    /// call and resumes with the preceding result's [`ReconcileShardsReport::next`].
    /// A call validates all root-level entries, but snapshots and verifies only
    /// its selected shards in ascending order. It includes whole shards until
    /// the next shard would exceed either bound; if the first shard alone
    /// exceeds a bound, it returns [StoreError::Budget].
    ///
    /// The writer lock protects each call's inventory snapshot only. A full
    /// multi-call pass is not an atomic snapshot: changes to shards already
    /// processed are not revalidated. Stage counters are root-level and occur
    /// only in the call whose cursor is `None` or [`ReconcileCursor::start`].
    /// All other counters are per call and must be summed by the caller.
    ///
    /// # Errors
    ///
    /// Returns no partial result for invalid expected input, invalid root or
    /// shard entries, deadline expiry, I/O failure, or a first shard that
    /// cannot fit either budget.
    pub fn reconcile_shards_until(
        &self,
        expected: &[Artifact],
        cursor: Option<ReconcileCursor>,
        max_verify_bytes: u64,
        max_snapshot_entries: usize,
        deadline: Instant,
    ) -> Result<ReconcileShardsReport, StoreError> {
        check_deadline(deadline)?;
        for pair in expected.windows(2) {
            check_deadline(deadline)?;
            if pair[0].sha256 >= pair[1].sha256 {
                return Err(StoreError::InvalidExpected);
            }
        }

        let start = cursor.unwrap_or_else(ReconcileCursor::start).0;
        let (mut report, snapshot, next) = {
            let _lock = self.writer_lock(deadline)?;
            let mut report = ReconciliationReport::default();
            let mut root_usage = StoreUsage::default();

            // Validate every root entry without descending into non-selected
            // shards. Count root-level stages only at the beginning of a pass.
            for entry in fs::read_dir(&self.root)? {
                check_deadline(deadline)?;
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_str().ok_or(StoreError::Integrity)?;
                if name == super::LOCK_NAME {
                    continue;
                }
                if super::is_stage_name(name) {
                    let size = self.shard_entry_size(&entry.path())?;
                    if start == 0 {
                        root_usage.entries = root_usage
                            .entries
                            .checked_add(1)
                            .ok_or(StoreError::Budget)?;
                        root_usage.payload_bytes = root_usage
                            .payload_bytes
                            .checked_add(size)
                            .ok_or(StoreError::Budget)?;
                        report.stage_files = report
                            .stage_files
                            .checked_add(1)
                            .ok_or(StoreError::Budget)?;
                        report.stage_bytes = report
                            .stage_bytes
                            .checked_add(size)
                            .ok_or(StoreError::Budget)?;
                    }
                } else if super::is_lower_hex(name, 2) {
                    let _directory = Self::open_shard(&entry.path())?;
                } else {
                    return Err(StoreError::Integrity);
                }
            }

            let mut snapshot = Vec::new();
            let mut usage = root_usage;
            let mut shard = start;
            let next = loop {
                check_deadline(deadline)?;
                // Snapshot one candidate shard at a time. A candidate that
                // cannot fit is discarded, so the writer lock performs at
                // most one extra shard's work and no shard is enumerated
                // twice.
                let candidate = self.snapshot_shard(expected, shard, deadline)?;
                let verification_bytes = report
                    .verification_bytes
                    .checked_add(candidate.report.verification_bytes)
                    .ok_or(StoreError::Budget)?;
                let snapshot_entries = snapshot
                    .len()
                    .checked_add(candidate.snapshot.len())
                    .ok_or(StoreError::Budget)?;
                if verification_bytes > max_verify_bytes || snapshot_entries > max_snapshot_entries
                {
                    if shard == start {
                        return Err(StoreError::Budget);
                    }
                    break Some(ReconcileCursor(shard));
                }
                Self::add_report(&mut report, candidate.report)?;
                Self::add_usage(&mut usage, candidate.usage)?;
                snapshot.extend(candidate.snapshot);
                if shard == u8::MAX {
                    break None;
                }
                shard = shard.checked_add(1).ok_or(StoreError::Budget)?;
            };
            report.usage = usage;
            report.snapshot = usage;
            (report, snapshot, next)
        };

        for entry in &snapshot {
            check_deadline(deadline)?;
            Self::record_snapshot_verification(
                &mut report,
                self.verify_snapshot_entry(entry, deadline)?,
            )?;
        }
        Ok(ReconcileShardsReport { report, next })
    }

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

    /// Reconcile a bounded inventory snapshot without holding the writer lock
    /// while hashing blob contents.
    ///
    /// The snapshot contains only blobs finalized when the writer lock was
    /// held. Blobs added later are intentionally not reported. Cooperating
    /// writers must never modify a finalized blob in place; entries that are
    /// removed or substituted after the snapshot are reported separately from
    /// corruption. The same deadline covers expected-list validation, lock
    /// acquisition, snapshotting and verification.
    ///
    /// # Errors
    ///
    /// Returns [StoreError::Budget] when either bound is exceeded, and returns
    /// no partial report on inventory, I/O, deadline or budget failure.
    pub fn reconcile_snapshot_until(
        &self,
        expected: &[Artifact],
        max_snapshot_entries: usize,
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

        let (mut report, snapshot) = {
            let _lock = self.writer_lock(deadline)?;
            let mut report = ReconciliationReport {
                missing_expected: expected.len(),
                ..ReconciliationReport::default()
            };
            let mut snapshot = Vec::new();
            let usage = self.scan_with(false, deadline, |entry| {
                match entry {
                    InventoryEntry::Stage(size) => {
                        report.stage_files = report
                            .stage_files
                            .checked_add(1)
                            .ok_or(StoreError::Budget)?;
                        report.stage_bytes = report
                            .stage_bytes
                            .checked_add(size)
                            .ok_or(StoreError::Budget)?;
                    }
                    InventoryEntry::Blob(name, size) => {
                        let hash = parse_hash(name)?;
                        match expected.binary_search_by_key(&hash, |item| item.sha256) {
                            Ok(index) => {
                                report.missing_expected -= 1;
                                if expected[index].size_bytes != size {
                                    report.size_mismatches = report
                                        .size_mismatches
                                        .checked_add(1)
                                        .ok_or(StoreError::Budget)?;
                                }
                            }
                            Err(_) => {
                                report.unlisted_blobs = report
                                    .unlisted_blobs
                                    .checked_add(1)
                                    .ok_or(StoreError::Budget)?;
                            }
                        }
                        report.verification_bytes = report
                            .verification_bytes
                            .checked_add(size)
                            .ok_or(StoreError::Budget)?;
                        if report.verification_bytes > max_verify_bytes {
                            return Err(StoreError::Budget);
                        }
                        if snapshot.len() >= max_snapshot_entries {
                            return Err(StoreError::Budget);
                        }
                        let (_, path) = self.blob_location(&hash)?;
                        let metadata = fs::symlink_metadata(path)?;
                        snapshot.push(SnapshotEntry {
                            name: name.to_owned(),
                            size,
                            device: metadata.dev(),
                            inode: metadata.ino(),
                        });
                    }
                }
                Ok(())
            })?;
            report.usage = usage;
            report.snapshot = usage;
            (report, snapshot)
        };

        for entry in &snapshot {
            check_deadline(deadline)?;
            match self.verify_snapshot_entry(entry, deadline)? {
                SnapshotVerification::Verified => {
                    report.verified_blobs = report
                        .verified_blobs
                        .checked_add(1)
                        .ok_or(StoreError::Budget)?;
                }
                SnapshotVerification::Corrupt => {
                    report.corrupt_blobs = report
                        .corrupt_blobs
                        .checked_add(1)
                        .ok_or(StoreError::Budget)?;
                }
                SnapshotVerification::Vanished => {
                    report.vanished_blobs = report
                        .vanished_blobs
                        .checked_add(1)
                        .ok_or(StoreError::Budget)?;
                }
                SnapshotVerification::Replaced => {
                    report.replaced_blobs = report
                        .replaced_blobs
                        .checked_add(1)
                        .ok_or(StoreError::Budget)?;
                }
            }
        }
        Ok(report)
    }

    fn verify_snapshot_entry(
        &self,
        snapshot: &SnapshotEntry,
        deadline: Instant,
    ) -> Result<SnapshotVerification, StoreError> {
        check_deadline(deadline)?;
        let hash = parse_hash(&snapshot.name)?;
        let (_, path) = self.blob_location(&hash)?;
        #[cfg(test)]
        test_gate::pause();
        let mut file = match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(SnapshotVerification::Vanished);
            }
            Err(error) if matches!(error.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) => {
                return Ok(SnapshotVerification::Replaced);
            }
            Err(error) => return Err(error.into()),
        };
        let metadata = file.metadata()?;
        if !metadata.is_file() || !same_identity(&metadata, snapshot) {
            return Ok(SnapshotVerification::Replaced);
        }
        let expected = Artifact {
            sha256: hash,
            size_bytes: snapshot.size,
        };
        let actual = match super::copy_hash(&mut file, &mut io::sink(), snapshot.size, deadline) {
            Ok(actual) => actual,
            Err(StoreError::Budget) if !same_identity(&file.metadata()?, snapshot) => {
                return Ok(SnapshotVerification::Replaced);
            }
            Err(error) => return Err(error),
        };
        if !same_identity(&file.metadata()?, snapshot) {
            return Ok(SnapshotVerification::Replaced);
        }
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                Ok(SnapshotVerification::Vanished)
            }
            Err(error) => Err(error.into()),
            Ok(metadata) if !metadata.is_file() || !same_identity(&metadata, snapshot) => {
                Ok(SnapshotVerification::Replaced)
            }
            Ok(_) if actual == expected => Ok(SnapshotVerification::Verified),
            Ok(_) => Ok(SnapshotVerification::Corrupt),
        }
    }

    fn shard_entry_size(&self, path: &std::path::Path) -> Result<u64, StoreError> {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(StoreError::Integrity);
        }
        Ok(metadata.len())
    }

    fn snapshot_shard(
        &self,
        expected: &[Artifact],
        shard: u8,
        deadline: Instant,
    ) -> Result<ShardSnapshot, StoreError> {
        let name = format!("{shard:02x}");
        let path = self.root.join(&name);
        let expected_start = expected.partition_point(|item| item.sha256[0] < shard);
        let expected_end = expected.partition_point(|item| item.sha256[0] <= shard);
        let expected = &expected[expected_start..expected_end];
        let directory = match Self::open_shard(&path) {
            Ok(directory) => directory,
            Err(StoreError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(ShardSnapshot {
                    report: ReconciliationReport {
                        missing_expected: expected.len(),
                        ..ReconciliationReport::default()
                    },
                    ..ShardSnapshot::default()
                });
            }
            Err(error) => return Err(error),
        };
        let mut result = ShardSnapshot {
            report: ReconciliationReport {
                missing_expected: expected.len(),
                ..ReconciliationReport::default()
            },
            usage: StoreUsage {
                entries: 1,
                ..StoreUsage::default()
            },
            snapshot: Vec::new(),
        };
        for blob in fs::read_dir(path)? {
            check_deadline(deadline)?;
            let blob = blob?;
            result.usage.entries = result
                .usage
                .entries
                .checked_add(1)
                .ok_or(StoreError::Budget)?;
            let blob_name = blob.file_name();
            let blob_name = blob_name.to_str().ok_or(StoreError::Integrity)?;
            if !super::is_lower_hex(blob_name, 64) || !blob_name.starts_with(&name) {
                return Err(StoreError::Integrity);
            }
            let size = self.shard_entry_size(&blob.path())?;
            result.usage.payload_bytes = result
                .usage
                .payload_bytes
                .checked_add(size)
                .ok_or(StoreError::Budget)?;
            let hash = parse_hash(blob_name)?;
            match expected.binary_search_by_key(&hash, |item| item.sha256) {
                Ok(index) => {
                    result.report.missing_expected = result
                        .report
                        .missing_expected
                        .checked_sub(1)
                        .ok_or(StoreError::Budget)?;
                    if expected[index].size_bytes != size {
                        result.report.size_mismatches = result
                            .report
                            .size_mismatches
                            .checked_add(1)
                            .ok_or(StoreError::Budget)?;
                    }
                }
                Err(_) => {
                    result.report.unlisted_blobs = result
                        .report
                        .unlisted_blobs
                        .checked_add(1)
                        .ok_or(StoreError::Budget)?;
                }
            }
            result.report.verification_bytes = result
                .report
                .verification_bytes
                .checked_add(size)
                .ok_or(StoreError::Budget)?;
            let metadata = fs::symlink_metadata(blob.path())?;
            result.snapshot.push(SnapshotEntry {
                name: blob_name.to_owned(),
                size,
                device: metadata.dev(),
                inode: metadata.ino(),
            });
        }
        drop(directory);
        Ok(result)
    }

    fn add_usage(target: &mut StoreUsage, added: StoreUsage) -> Result<(), StoreError> {
        target.payload_bytes = target
            .payload_bytes
            .checked_add(added.payload_bytes)
            .ok_or(StoreError::Budget)?;
        target.entries = target
            .entries
            .checked_add(added.entries)
            .ok_or(StoreError::Budget)?;
        Ok(())
    }

    fn add_report(
        target: &mut ReconciliationReport,
        added: ReconciliationReport,
    ) -> Result<(), StoreError> {
        target.missing_expected = target
            .missing_expected
            .checked_add(added.missing_expected)
            .ok_or(StoreError::Budget)?;
        target.unlisted_blobs = target
            .unlisted_blobs
            .checked_add(added.unlisted_blobs)
            .ok_or(StoreError::Budget)?;
        target.size_mismatches = target
            .size_mismatches
            .checked_add(added.size_mismatches)
            .ok_or(StoreError::Budget)?;
        target.verification_bytes = target
            .verification_bytes
            .checked_add(added.verification_bytes)
            .ok_or(StoreError::Budget)?;
        Ok(())
    }

    fn record_snapshot_verification(
        report: &mut ReconciliationReport,
        verification: SnapshotVerification,
    ) -> Result<(), StoreError> {
        let counter = match verification {
            SnapshotVerification::Verified => &mut report.verified_blobs,
            SnapshotVerification::Corrupt => &mut report.corrupt_blobs,
            SnapshotVerification::Vanished => &mut report.vanished_blobs,
            SnapshotVerification::Replaced => &mut report.replaced_blobs,
        };
        *counter = counter.checked_add(1).ok_or(StoreError::Budget)?;
        Ok(())
    }
}

#[derive(Default)]
struct ShardSnapshot {
    report: ReconciliationReport,
    usage: StoreUsage,
    snapshot: Vec<SnapshotEntry>,
}

/// Inodes can be reused after unlink, so this is sound only while the original
/// immutable blob remains linked or held open.
fn same_identity(metadata: &fs::Metadata, snapshot: &SnapshotEntry) -> bool {
    metadata.dev() == snapshot.device
        && metadata.ino() == snapshot.inode
        && metadata.len() == snapshot.size
}

#[cfg(test)]
mod test_gate {
    use std::sync::{Condvar, Mutex, OnceLock};

    struct State {
        enabled: bool,
        entered: bool,
        released: bool,
    }

    fn state() -> &'static (Mutex<State>, Condvar) {
        static STATE: OnceLock<(Mutex<State>, Condvar)> = OnceLock::new();
        STATE.get_or_init(|| {
            (
                Mutex::new(State {
                    enabled: false,
                    entered: false,
                    released: false,
                }),
                Condvar::new(),
            )
        })
    }

    pub(super) fn serialize() -> std::sync::MutexGuard<'static, ()> {
        static SERIALIZER: OnceLock<Mutex<()>> = OnceLock::new();
        SERIALIZER
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn enable() {
        let (lock, _) = state();
        let mut state = lock.lock().unwrap();
        state.enabled = true;
        state.entered = false;
        state.released = false;
    }

    pub(super) fn wait_until_entered() {
        let (lock, changed) = state();
        let mut state = lock.lock().unwrap();
        while !state.entered {
            state = changed.wait(state).unwrap();
        }
    }

    pub(super) fn release() {
        let (lock, changed) = state();
        let mut state = lock.lock().unwrap();
        state.released = true;
        state.enabled = false;
        changed.notify_all();
    }

    pub(super) fn pause() {
        let (lock, changed) = state();
        let mut state = lock.lock().unwrap();
        if !state.enabled {
            return;
        }
        state.entered = true;
        changed.notify_all();
        while !state.released {
            state = changed.wait(state).unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        os::unix::fs::PermissionsExt,
        sync::mpsc,
        thread,
        time::{Duration, Instant},
    };

    use sha2::{Digest as _, Sha256};

    use super::{super::StoreLimits, *};

    fn store(root: &std::path::Path) -> LocalArtifactStore {
        LocalArtifactStore::new(
            root,
            StoreLimits {
                max_artifact_bytes: 2 * 1024 * 1024,
                max_store_bytes: 4 * 1024 * 1024,
                max_entries: 128,
            },
        )
        .unwrap()
    }

    fn put_in_shard(store: &LocalArtifactStore, shard: u8) -> Artifact {
        put_in_shard_with_tag(store, shard, "")
    }

    fn put_in_shard_with_tag(store: &LocalArtifactStore, shard: u8, tag: &str) -> Artifact {
        for attempt in 0_u64..100_000 {
            let bytes = format!("resumable-{tag}-{shard:02x}-{attempt}").into_bytes();
            let digest: [u8; 32] = Sha256::digest(&bytes).into();
            if digest[0] == shard {
                return store.put(bytes.as_slice()).unwrap();
            }
        }
        panic!("could not create test artifact for shard");
    }

    fn add_reports(total: &mut ReconciliationReport, report: ReconciliationReport) {
        total.missing_expected += report.missing_expected;
        total.unlisted_blobs += report.unlisted_blobs;
        total.verified_blobs += report.verified_blobs;
        total.corrupt_blobs += report.corrupt_blobs;
        total.vanished_blobs += report.vanished_blobs;
        total.replaced_blobs += report.replaced_blobs;
        total.size_mismatches += report.size_mismatches;
        total.stage_files += report.stage_files;
        total.stage_bytes += report.stage_bytes;
        total.verification_bytes += report.verification_bytes;
        total.usage.payload_bytes += report.usage.payload_bytes;
        total.usage.entries += report.usage.entries;
        total.snapshot.payload_bytes += report.snapshot.payload_bytes;
        total.snapshot.entries += report.snapshot.entries;
    }

    #[test]
    fn resumable_shards_are_deterministic_and_sum_to_a_snapshot_pass() {
        let _gate = test_gate::serialize();
        let fixture = super::super::test_support::Fixture::new();
        let writer = store(&fixture.0);
        let mut expected = [0x10, 0x40, 0x80, 0xc0]
            .into_iter()
            .map(|shard| put_in_shard(&writer, shard))
            .collect::<Vec<_>>();
        expected.sort_by_key(|artifact| artifact.sha256);
        let budget = expected
            .iter()
            .map(|artifact| artifact.size_bytes)
            .max()
            .unwrap();
        let full = writer
            .reconcile_snapshot_until(
                &expected,
                expected.len(),
                u64::MAX,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();

        let mut total = ReconciliationReport::default();
        let mut cursor = None;
        let mut cursors = Vec::new();
        let mut calls = 0;
        loop {
            let result = writer
                .reconcile_shards_until(
                    &expected,
                    cursor,
                    budget,
                    expected.len(),
                    Instant::now() + Duration::from_secs(5),
                )
                .unwrap();
            calls += 1;
            add_reports(&mut total, result.report);
            match result.next {
                Some(next) => {
                    cursors.push(next.next_shard());
                    cursor = Some(next);
                }
                None => break,
            }
        }
        assert!(calls >= 3);
        assert!(cursors.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(total, full);
    }

    #[test]
    fn resumable_shards_count_expected_in_absent_shards_across_calls() {
        let _gate = test_gate::serialize();
        let fixture = super::super::test_support::Fixture::new();
        let writer = store(&fixture.0);
        let first = put_in_shard(&writer, 0x20);
        let second = put_in_shard(&writer, 0x80);
        let mut expected = vec![
            first,
            second,
            Artifact {
                sha256: [0x00; 32],
                size_bytes: 1,
            },
            Artifact {
                sha256: [0x40; 32],
                size_bytes: 1,
            },
            Artifact {
                sha256: [0xff; 32],
                size_bytes: 1,
            },
        ];
        expected.sort_by_key(|artifact| artifact.sha256);
        let full = writer
            .reconcile_snapshot_until(
                &expected,
                expected.len(),
                u64::MAX,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();

        let mut total = ReconciliationReport::default();
        let mut cursor = None;
        let mut calls = 0;
        let budget = first.size_bytes.max(second.size_bytes);
        loop {
            let result = writer
                .reconcile_shards_until(
                    &expected,
                    cursor,
                    budget,
                    expected.len(),
                    Instant::now() + Duration::from_secs(5),
                )
                .unwrap();
            calls += 1;
            add_reports(&mut total, result.report);
            match result.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert!(calls >= 2);
        assert_eq!(total.missing_expected, full.missing_expected);
        assert_eq!(total, full);
    }

    #[test]
    fn resumable_shards_apply_budgets_to_first_and_later_shards() {
        let _gate = test_gate::serialize();
        let fixture = super::super::test_support::Fixture::new();
        let writer = store(&fixture.0);
        let receipt = put_in_shard(&writer, 0);
        assert!(matches!(
            writer.reconcile_shards_until(
                &[receipt],
                None,
                receipt.size_bytes - 1,
                1,
                Instant::now() + Duration::from_secs(5),
            ),
            Err(StoreError::Budget)
        ));
        assert!(matches!(
            writer.reconcile_shards_until(
                &[receipt],
                None,
                receipt.size_bytes,
                0,
                Instant::now() + Duration::from_secs(5),
            ),
            Err(StoreError::Budget)
        ));
        assert_eq!(
            writer
                .reconcile_shards_until(
                    &[receipt],
                    None,
                    receipt.size_bytes,
                    1,
                    Instant::now() + Duration::from_secs(5),
                )
                .unwrap()
                .next,
            None
        );

        let later_fixture = super::super::test_support::Fixture::new();
        let later = store(&later_fixture.0);
        let first = put_in_shard(&later, 0x20);
        let second = put_in_shard(&later, 0x80);
        let mut expected = vec![first, second];
        expected.sort_by_key(|artifact| artifact.sha256);
        let byte_limited = later
            .reconcile_shards_until(
                &expected,
                None,
                first.size_bytes + second.size_bytes - 1,
                2,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(byte_limited.next.unwrap().next_shard(), second.sha256[0]);
        let entry_limited = later
            .reconcile_shards_until(
                &expected,
                None,
                u64::MAX,
                1,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(entry_limited.next.unwrap().next_shard(), second.sha256[0]);

        let empty = super::super::test_support::Fixture::new();
        assert_eq!(
            store(&empty.0)
                .reconcile_shards_until(&[], None, 0, 0, Instant::now() + Duration::from_secs(5))
                .unwrap()
                .next,
            None
        );
    }

    #[test]
    fn resumable_shards_observe_deadlines_and_processed_shards_are_not_revisited() {
        let _gate = test_gate::serialize();
        let fixture = super::super::test_support::Fixture::new();
        let writer = store(&fixture.0);
        let first = put_in_shard(&writer, 0x20);
        let second = put_in_shard(&writer, 0x80);
        let mut expected = vec![first, second];
        expected.sort_by_key(|artifact| artifact.sha256);
        assert!(matches!(
            writer.reconcile_shards_until(&expected, None, u64::MAX, 2, Instant::now()),
            Err(StoreError::Deadline)
        ));

        let first_call = writer
            .reconcile_shards_until(
                &expected,
                None,
                first.size_bytes,
                2,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        let next = first_call.next.unwrap();
        let added_to_processed_shard = put_in_shard_with_tag(&writer, first.sha256[0], "added");
        let resumed = writer
            .reconcile_shards_until(
                &expected,
                Some(next),
                u64::MAX,
                2,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(resumed.next, None);
        assert_eq!(resumed.report.unlisted_blobs, 0);
        assert_ne!(added_to_processed_shard.sha256, first.sha256);

        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(fixture.0.join(".capacity-lock"))
            .unwrap();
        lock.lock().unwrap();
        assert!(matches!(
            writer.reconcile_shards_until(
                &expected,
                None,
                u64::MAX,
                2,
                Instant::now() + Duration::from_millis(30),
            ),
            Err(StoreError::Deadline)
        ));
    }

    #[test]
    fn snapshot_reconciliation_releases_writer_lock_before_hashing() {
        let _gate = test_gate::serialize();
        let fixture = super::super::test_support::Fixture::new();
        let writer = store(&fixture.0);
        let receipt = writer.put(vec![7_u8; 512 * 1024].as_slice()).unwrap();
        let verifier = store(&fixture.0);
        test_gate::enable();
        let (sender, receiver) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(|| {
                sender
                    .send(verifier.reconcile_snapshot_until(
                        &[receipt],
                        1,
                        receipt.size_bytes,
                        Instant::now() + Duration::from_secs(5),
                    ))
                    .unwrap();
            });
            test_gate::wait_until_entered();
            assert!(writer.put(&b"new"[..]).is_ok());
            test_gate::release();
        });
        assert_eq!(receiver.recv().unwrap().unwrap().verified_blobs, 1);
    }

    #[test]
    fn snapshot_reconciliation_classifies_mutations_and_bounds() {
        let _gate = test_gate::serialize();
        let fixture = super::super::test_support::Fixture::new();
        let writer = store(&fixture.0);
        let receipt = writer.put(&b"abc"[..]).unwrap();
        let verifier = store(&fixture.0);
        let path = verifier.blob_location(&receipt.sha256).unwrap().1;

        for action in [0_u8, 1, 2] {
            test_gate::enable();
            let (sender, receiver) = mpsc::channel();
            thread::scope(|scope| {
                scope.spawn(|| {
                    sender
                        .send(verifier.reconcile_snapshot_until(
                            &[receipt],
                            1,
                            3,
                            Instant::now() + Duration::from_secs(5),
                        ))
                        .unwrap();
                });
                test_gate::wait_until_entered();
                match action {
                    0 => fs::remove_file(&path).unwrap(),
                    1 => {
                        // Retain the original inode so the replacement cannot
                        // reuse it after unlink.
                        let original = fixture.0.join("original-blob");
                        fs::hard_link(&path, &original).unwrap();
                        fs::remove_file(&path).unwrap();
                        fs::write(&path, b"xyz").unwrap();
                        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
                    }
                    _ => {
                        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
                        fs::write(&path, b"xxx").unwrap();
                        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
                    }
                }
                test_gate::release();
            });
            let report = receiver.recv().unwrap().unwrap();
            match action {
                0 => assert_eq!(report.vanished_blobs, 1),
                1 => assert_eq!(report.replaced_blobs, 1),
                _ => assert_eq!(report.corrupt_blobs, 1),
            }
            if action < 2 {
                if path.exists() {
                    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
                }
                fs::write(&path, b"abc").unwrap();
                fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
                if action == 1 {
                    fs::remove_file(fixture.0.join("original-blob")).unwrap();
                }
            }
        }
        assert!(matches!(
            verifier.reconcile_snapshot_until(
                &[receipt],
                0,
                3,
                Instant::now() + Duration::from_secs(5)
            ),
            Err(StoreError::Budget)
        ));
        assert!(matches!(
            verifier.reconcile_snapshot_until(
                &[receipt],
                1,
                2,
                Instant::now() + Duration::from_secs(5)
            ),
            Err(StoreError::Budget)
        ));
        let legacy = verifier
            .reconcile_until(&[receipt], 3, Instant::now() + Duration::from_secs(5))
            .unwrap();
        let snapshot = verifier
            .reconcile_snapshot_until(&[receipt], 1, 3, Instant::now() + Duration::from_secs(5))
            .unwrap();
        assert_eq!(snapshot.usage, legacy.usage);
        assert_eq!(snapshot.snapshot, legacy.usage);
        assert_eq!(snapshot.missing_expected, legacy.missing_expected);
        assert_eq!(snapshot.unlisted_blobs, legacy.unlisted_blobs);
        assert_eq!(snapshot.verified_blobs, legacy.verified_blobs);
        assert_eq!(snapshot.corrupt_blobs, legacy.corrupt_blobs);
        assert_eq!(snapshot.size_mismatches, legacy.size_mismatches);
        assert_eq!(snapshot.stage_files, legacy.stage_files);
        assert_eq!(snapshot.stage_bytes, legacy.stage_bytes);
        assert_eq!(snapshot.verification_bytes, legacy.verification_bytes);

        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(fixture.0.join(".capacity-lock"))
            .unwrap();
        lock.lock().unwrap();
        assert!(matches!(
            verifier.reconcile_snapshot_until(
                &[receipt],
                1,
                3,
                Instant::now() + Duration::from_millis(30)
            ),
            Err(StoreError::Deadline)
        ));
    }
}

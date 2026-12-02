//! Read-only reconciliation against a caller-supplied expected inventory.

use std::{
    fs::{self, OpenOptions},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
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

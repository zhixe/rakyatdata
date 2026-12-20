//! Bounded private transfer spools for supervised artifact ingestion.
//!
//! Use a dedicated trusted directory, separate from the artifact store.
//! Cooperating processes use identical limits and the same advisory lock.
//! Retained partial and complete transfers are charged until safely removed;
//! no automatic recovery or deletion of unknown files is performed.

use std::{
    fmt,
    fs::{self, File, Metadata, OpenOptions},
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Instant,
};

mod reconciliation;
pub use reconciliation::{SpoolEntry, SpoolEntryClass, SpoolReconciliation};

use crate::{
    Artifact, LOCK_NAME, LocalArtifactStore, StoreError, StoreLimits, StoreUsage, check_deadline,
    classify_open_error, copy_hash, is_stage_name,
    launcher::{LaunchError, WorkerLauncher},
};

/// A private, flat transfer inventory with explicit admission limits.
///
/// The root must be pre-created, private and stable, with trusted ancestors.
/// Limits count each retained file entry and its logical bytes, including
/// partial transfers. They do not measure allocated disk blocks.
pub struct TransferSpool {
    store: LocalArtifactStore,
}

impl TransferSpool {
    /// Open a dedicated private spool directory.
    ///
    /// # Errors
    /// Returns the same root and filesystem errors as the artifact store.
    /// The caller must never use this root as a finalized artifact store.
    pub fn new(root: &Path, limits: StoreLimits) -> Result<Self, StoreError> {
        Ok(Self {
            store: LocalArtifactStore::new(root, limits)?,
        })
    }

    // Caller holds the common advisory lock; reject all non-spool entries.
    fn scan(&self, enforce: bool, deadline: Instant) -> Result<StoreUsage, StoreError> {
        let mut usage = StoreUsage::default();
        for entry in fs::read_dir(&self.store.root)? {
            check_deadline(deadline)?;
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or(StoreError::Integrity)?;
            if name == LOCK_NAME {
                continue;
            }
            if !is_stage_name(name) {
                return Err(StoreError::Integrity);
            }
            self.store.count_entry(&mut usage, enforce)?;
            self.store
                .count_payload(&mut usage, &entry.path(), enforce)?;
        }
        check_deadline(deadline)?;
        Ok(usage)
    }

    /// Report complete retained usage, even above configured admission limits.
    ///
    /// # Errors
    /// Rejects malformed inventory, overflow, I/O errors and elapsed deadlines.
    pub fn usage_until(&self, deadline: Instant) -> Result<StoreUsage, StoreError> {
        let _lock = self.store.writer_lock(deadline)?;
        self.scan(false, deadline)
    }

    /// Stream a bounded input to a new private file and compute its identity.
    ///
    /// The writer lock serializes admission and writing. The completed file
    /// is made read-only, synced, reopened read-only and checked against the
    /// original inode before handoff. All files remain charged, including
    /// failures, dropped handles and files left by crashed writers.
    /// The input must already have bounded blocking I/O; checks are cooperative.
    ///
    /// # Errors
    /// Returns budget, deadline, integrity or I/O failure without a handoff
    /// token. A retained partial or complete file may remain on any failure.
    pub fn prepare_until(
        &self,
        mut input: impl Read,
        deadline: Instant,
    ) -> Result<PreparedSpool<'_>, StoreError> {
        let _lock = self.store.writer_lock(deadline)?;
        let usage = self.scan(true, deadline)?;
        let mut admitted = usage;
        self.store.count_entry(&mut admitted, true)?;
        let remaining = self.store.limits.max_store_bytes - usage.payload_bytes;
        let limit = self.store.limits.max_artifact_bytes.min(remaining);

        let (path, mut file) = self.store.create_stage_file(deadline)?;
        let artifact = copy_hash(&mut input, &mut file, limit, deadline)?;
        check_deadline(deadline)?;
        file.set_permissions(fs::Permissions::from_mode(0o400))?;
        check_deadline(deadline)?;
        file.sync_all()?;
        let metadata = file.metadata()?;
        drop(file);
        check_deadline(deadline)?;
        let input = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
            .map_err(classify_open_error)?;
        let opened = input.metadata()?;
        if !is_sealed_transfer(&opened, metadata.dev(), metadata.ino(), artifact.size_bytes) {
            return Err(StoreError::Integrity);
        }
        check_deadline(deadline)?;
        let directory = File::open(&self.store.root)?;
        check_deadline(deadline)?;
        directory.sync_all()?;
        check_deadline(deadline)?;
        Ok(PreparedSpool {
            spool: self,
            path,
            input,
            artifact,
            device: opened.dev(),
            inode: opened.ino(),
        })
    }
}

/// Completed input with an exclusive read-only handle and computed identity.
///
/// Dropping this token retains the named file and its capacity charge.
#[must_use = "an unused spool remains retained and charged"]
pub struct PreparedSpool<'a> {
    spool: &'a TransferSpool,
    path: PathBuf,
    input: File,
    artifact: Artifact,
    device: u64,
    inode: u64,
}

impl<'a> PreparedSpool<'a> {
    /// SHA-256 and length of the complete spooled input.
    #[must_use]
    pub fn artifact(&self) -> Artifact {
        self.artifact
    }

    /// Transfer the exclusive input handle to the supervised worker.
    ///
    /// # Errors
    /// Returns the launcher failure, retaining the spool in every failure
    /// case, including an unreaped child. Overlapping spool and store roots
    /// are rejected. A success token proves a timely matching worker receipt;
    /// it does not authorize metadata publication.
    pub fn launch_until(
        self,
        launcher: &WorkerLauncher<'_>,
        deadline: Instant,
        cleanup_deadline: Instant,
    ) -> Result<CompletedSpool<'a>, LaunchError> {
        if Instant::now() >= deadline {
            return Err(LaunchError::Deadline);
        }
        if !launcher.root.is_absolute() {
            return Err(LaunchError::InvalidInput);
        }
        // Apply the store's own root rules (no symlink, private) to the
        // destination before resolving it, then use its canonical path.
        let root = match LocalArtifactStore::new(launcher.root, launcher.limits) {
            Ok(destination) => destination.root,
            Err(StoreError::Io(error)) => return Err(error.into()),
            Err(_) => return Err(LaunchError::InvalidInput),
        };
        let spool_root = &self.spool.store.root;
        if root.starts_with(spool_root) || spool_root.starts_with(&root) {
            return Err(LaunchError::InvalidInput);
        }
        // Distinct canonical paths may still name one directory (bind mount).
        let (store_dir, spool_dir) = (fs::metadata(&root)?, fs::metadata(spool_root)?);
        if store_dir.dev() == spool_dir.dev() && store_dir.ino() == spool_dir.ino() {
            return Err(LaunchError::InvalidInput);
        }
        // Hold a duplicate descriptor so the inode cannot be recycled before
        // cleanup; the worker receives the original handle.
        let identity = self.input.try_clone()?;
        // Spawn with the checked canonical path, so a symlink retargeted after
        // the overlap check cannot redirect the worker into the spool.
        let checked = WorkerLauncher {
            executable: launcher.executable,
            root: &root,
            limits: launcher.limits,
        };
        let artifact =
            checked.store_until(self.input, self.artifact, deadline, cleanup_deadline)?;
        Ok(CompletedSpool {
            spool: self.spool,
            identity,
            path: self.path,
            artifact,
            device: self.device,
            inode: self.inode,
        })
    }
}

/// Exclusive cleanup token obtained only after a timely matching worker receipt.
///
/// Dropping the token does not remove the file. No path-based cleanup API
/// is provided for abandoned or unknown transfers.
#[must_use = "release the completed spool explicitly or retain its capacity charge"]
pub struct CompletedSpool<'a> {
    spool: &'a TransferSpool,
    // Keeps the inode allocated, so a matching device/inode cannot be a
    // recycled number for a different file.
    identity: File,
    path: PathBuf,
    artifact: Artifact,
    device: u64,
    inode: u64,
}

impl<'a> CompletedSpool<'a> {
    /// Return the worker-confirmed artifact identity.
    #[must_use]
    pub fn artifact(&self) -> Artifact {
        self.artifact
    }

    /// Release only this completed transfer after the worker has been reaped.
    ///
    /// The original file identity (device, inode, length, regular type, a
    /// single link and read-only mode) must match under the spool lock.
    /// The directory is synced after unlinking.
    ///
    /// # Errors
    /// Returns deadline, integrity or I/O failure. When no unlink was
    /// attempted or the unlink itself failed, [`ReleaseError::into_retry`]
    /// returns this token for another attempt. A failure after unlink may
    /// leave the directory update unconfirmed and yields no token; the
    /// artifact itself is already stored. Never infer cleanup success from
    /// an error.
    pub fn release_until(self, deadline: Instant) -> Result<Artifact, ReleaseError<'a>> {
        let _lock = match self.verify_until(deadline) {
            Ok(lock) => lock,
            Err(error) => return Err(ReleaseError::retry(error, self)),
        };
        if let Err(error) = fs::remove_file(&self.path) {
            return Err(ReleaseError::retry(error.into(), self));
        }
        File::open(&self.spool.store.root)?.sync_all()?;
        check_deadline(deadline)?;
        Ok(self.artifact)
    }

    // Take the lock and confirm the file is still exactly the sealed transfer.
    fn verify_until(&self, deadline: Instant) -> Result<File, StoreError> {
        let lock = self.spool.store.writer_lock(deadline)?;
        let held = self.identity.metadata()?;
        let metadata = fs::symlink_metadata(&self.path)?;
        if !is_sealed_transfer(&held, self.device, self.inode, self.artifact.size_bytes)
            || !is_sealed_transfer(&metadata, self.device, self.inode, self.artifact.size_bytes)
        {
            return Err(StoreError::Integrity);
        }
        check_deadline(deadline)?;
        Ok(lock)
    }
}

/// Failed release, optionally returning the token when retry is still valid.
pub struct ReleaseError<'a> {
    error: StoreError,
    spool: Option<CompletedSpool<'a>>,
}

impl<'a> ReleaseError<'a> {
    fn retry(error: StoreError, spool: CompletedSpool<'a>) -> Self {
        Self {
            error,
            spool: Some(spool),
        }
    }

    /// The underlying storage failure.
    #[must_use]
    pub fn error(&self) -> &StoreError {
        &self.error
    }

    /// The unconsumed token, present only when the unlink did not happen.
    #[must_use]
    pub fn into_retry(self) -> Option<CompletedSpool<'a>> {
        self.spool
    }
}

impl From<io::Error> for ReleaseError<'_> {
    // Only reachable after the unlink: no token remains to retry.
    fn from(error: io::Error) -> Self {
        Self {
            error: error.into(),
            spool: None,
        }
    }
}

impl From<StoreError> for ReleaseError<'_> {
    fn from(error: StoreError) -> Self {
        Self { error, spool: None }
    }
}

impl fmt::Debug for ReleaseError<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReleaseError")
            .field("error", &self.error)
            .field("retryable", &self.spool.is_some())
            .finish()
    }
}

impl fmt::Display for ReleaseError<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl std::error::Error for ReleaseError<'_> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

// A sealed transfer is a single-link regular file with the recorded identity.
fn is_sealed_transfer(metadata: &Metadata, device: u64, inode: u64, length: u64) -> bool {
    metadata.is_file()
        && metadata.dev() == device
        && metadata.ino() == inode
        && metadata.len() == length
        && metadata.nlink() == 1
        && metadata.permissions().mode() & 0o777 == 0o400
}

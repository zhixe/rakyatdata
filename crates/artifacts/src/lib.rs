//! Local content-addressed artifact storage on Unix.
//!
//! This DEV adapter assumes an exclusively controlled private directory on a
//! filesystem supporting hard links and directory fsync. It is not a sandbox
//! against a process that can mutate the directory or its ancestors.

#![cfg(unix)]

use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

use rakyatdata_core::fingerprint::{Hash, hex_digest};
use sha2::{Digest as _, Sha256};

#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod deadline_tests;
#[cfg(test)]
#[path = "../tests/support/mod.rs"]
mod test_support;

pub mod launcher;
pub mod receipt;
pub mod reconciliation;
pub mod spool;
pub mod supervision;

static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);
const BUFFER_BYTES: usize = 16 * 1024;
const LOCK_NAME: &str = ".capacity-lock";
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const LOCK_POLL: Duration = Duration::from_millis(10);
// Stage, possible new shard, and finalized name may coexist during put.
const WRITE_ENTRY_HEADROOM: usize = 3;

/// Exact identity of finalized bytes, independent of logical dataset identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Artifact {
    /// SHA-256 of the exact stored bytes.
    pub sha256: Hash,
    /// Exact stored length in bytes.
    pub size_bytes: u64,
}

/// Admission limits shared by all cooperating writers to one store root.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoreLimits {
    /// Maximum bytes in one artifact.
    pub max_artifact_bytes: u64,
    /// Maximum retained logical payload bytes, including abandoned stages.
    pub max_store_bytes: u64,
    /// Maximum inventory entries excluding the dedicated capacity lock file.
    pub max_entries: usize,
}

/// Inventory measured while holding the writer lock.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StoreUsage {
    /// Sum of regular-file lengths, counting each directory entry separately.
    pub payload_bytes: u64,
    /// Number of shard, finalized blob and staging entries.
    pub entries: usize,
}

/// Storage operation failure.
#[derive(Debug)]
pub enum StoreError {
    /// The configured root is not a private real directory.
    InvalidRoot,
    /// An artifact, aggregate byte limit or inventory entry limit was exceeded.
    Budget,
    /// A blob or shard violates the expected identity, layout or file type.
    Integrity,
    /// Expected artifact identities are not strictly ordered and unique.
    InvalidExpected,
    /// The cooperative operation deadline elapsed.
    Deadline,
    /// A filesystem or reader operation failed.
    Io(io::Error),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidRoot => "invalid private artifact directory",
            Self::Budget => "artifact storage budget exceeded",
            Self::Integrity => "artifact integrity mismatch",
            Self::InvalidExpected => "invalid expected artifact inventory",
            Self::Deadline => "artifact operation deadline exceeded",
            Self::Io(_) => "artifact I/O failed",
        })
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for StoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

// Stage names are internal and never derived from dataset IDs or user paths.
// create_new is the collision guard, including stale files after a crash.
struct Stage {
    path: PathBuf,
}

impl Drop for Stage {
    fn drop(&mut self) {
        // Best effort only. A crash or cleanup error may leave a stage file;
        // recovery must account for it rather than delete unknown files.
        let _ = fs::remove_file(&self.path);
    }
}

/// Content-addressed store using a pre-existing, private Unix directory.
///
/// Concurrent cooperating writers may share it. No actor may rename the
/// directory, replace its ancestors, or modify finalized blobs in place.
/// All cooperating writers must use the same limits and locking protocol.
/// Deadlines are cooperative, not cancellation of blocking system calls.
/// The caller must enforce hard I/O deadlines and physical disk headroom separately.
pub struct LocalArtifactStore {
    root: PathBuf,
    limits: StoreLimits,
}

impl LocalArtifactStore {
    /// Open an existing private directory, without creating it.
    ///
    /// # Errors
    ///
    /// Rejects symlink roots, non-directories, group/other permissions and
    /// filesystem errors. The caller is responsible for ownership and trusted
    /// ancestor paths; these checks alone do not establish exclusive control.
    pub fn new(root: &Path, limits: StoreLimits) -> Result<Self, StoreError> {
        // Normalize first: lstat on "link/" would otherwise follow the link.
        let root: PathBuf = root.components().collect();
        let root = root.as_path();
        let metadata = fs::symlink_metadata(root)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(StoreError::InvalidRoot);
        }
        Ok(Self {
            root: root.canonicalize()?,
            limits,
        })
    }

    // Never unlink or replace this lock file, even when the store is empty.
    // A separate handle per operation lets flock serialize cooperating writers
    // across store instances and processes. Closing the handle releases it.
    fn writer_lock(&self, deadline: Instant) -> Result<File, StoreError> {
        check_deadline(deadline)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(self.root.join(LOCK_NAME))
            .map_err(classify_open_error)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != 0 || metadata.permissions().mode() & 0o077 != 0
        {
            return Err(StoreError::Integrity);
        }
        loop {
            check_deadline(deadline)?;
            match file.try_lock() {
                Ok(()) => {
                    check_deadline(deadline)?;
                    return Ok(file);
                }
                Err(fs::TryLockError::WouldBlock) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    thread::sleep(LOCK_POLL.min(remaining));
                }
                Err(fs::TryLockError::Error(error)) => return Err(error.into()),
            }
        }
    }

    fn count_entry(&self, usage: &mut StoreUsage, enforce: bool) -> Result<(), StoreError> {
        usage.entries = usage.entries.checked_add(1).ok_or(StoreError::Budget)?;
        if enforce && usage.entries > self.limits.max_entries {
            return Err(StoreError::Budget);
        }
        Ok(())
    }

    fn count_payload(
        &self,
        usage: &mut StoreUsage,
        path: &Path,
        enforce: bool,
    ) -> Result<u64, StoreError> {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(StoreError::Integrity);
        }
        usage.payload_bytes = usage
            .payload_bytes
            .checked_add(metadata.len())
            .ok_or(StoreError::Budget)?;
        if enforce && usage.payload_bytes > self.limits.max_store_bytes {
            return Err(StoreError::Budget);
        }
        Ok(metadata.len())
    }

    // Caller holds the writer lock. Fail closed on unknown entries, malformed
    // shards, and arithmetic overflow. Admission may additionally stop at
    // configured limits; reporting scans the complete inventory.
    fn scan(&self, enforce: bool, deadline: Instant) -> Result<StoreUsage, StoreError> {
        self.scan_with(enforce, deadline, |_| Ok(()))
    }

    fn scan_with(
        &self,
        enforce: bool,
        deadline: Instant,
        mut visit: impl FnMut(InventoryEntry<'_>) -> Result<(), StoreError>,
    ) -> Result<StoreUsage, StoreError> {
        check_deadline(deadline)?;
        let mut usage = StoreUsage::default();
        for entry in fs::read_dir(&self.root)? {
            check_deadline(deadline)?;
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_str().ok_or(StoreError::Integrity)?;
            if name == LOCK_NAME {
                continue;
            }
            self.count_entry(&mut usage, enforce)?;
            if is_stage_name(name) {
                let size = self.count_payload(&mut usage, &entry.path(), enforce)?;
                visit(InventoryEntry::Stage(size))?;
            } else if is_lower_hex(name, 2) {
                let _directory = Self::open_shard(&entry.path())?;
                for blob in fs::read_dir(entry.path())? {
                    check_deadline(deadline)?;
                    let blob = blob?;
                    self.count_entry(&mut usage, enforce)?;
                    let blob_name = blob.file_name();
                    let blob_name = blob_name.to_str().ok_or(StoreError::Integrity)?;
                    if !is_lower_hex(blob_name, 64) || !blob_name.starts_with(name) {
                        return Err(StoreError::Integrity);
                    }
                    let size = self.count_payload(&mut usage, &blob.path(), enforce)?;
                    visit(InventoryEntry::Blob(blob_name, size))?;
                }
            } else {
                return Err(StoreError::Integrity);
            }
        }
        check_deadline(deadline)?;
        Ok(usage)
    }

    /// Measure retained payload and inventory entries under the writer lock.
    ///
    /// Stale stages and unreferenced finalized blobs are included. Hard-linked
    /// entries are charged separately, conservatively. This is not allocated
    /// filesystem block usage or a hash verification of every blob. Reports
    /// actual usage even above admission limits; scan time grows with inventory.
    ///
    /// # Errors
    ///
    /// Fails on invalid inventory, counter overflow, filesystem errors or
    /// expiry of the default 30-second cooperative deadline.
    pub fn usage(&self) -> Result<StoreUsage, StoreError> {
        self.usage_until(Instant::now() + DEFAULT_TIMEOUT)
    }

    /// Report complete usage under a caller-supplied monotonic deadline.
    ///
    /// The same deadline covers lock contention and inventory scanning.
    /// No partial totals are returned. Individual filesystem calls may block.
    ///
    /// # Errors
    ///
    /// Returns [StoreError::Deadline] when the deadline is observed elapsed,
    /// or the same inventory and I/O errors as [Self::usage].
    pub fn usage_until(&self, deadline: Instant) -> Result<StoreUsage, StoreError> {
        let _lock = self.writer_lock(deadline)?;
        self.scan(false, deadline)
    }

    fn create_stage(&self, deadline: Instant) -> Result<(Stage, File), StoreError> {
        let (path, file) = self.create_stage_file(deadline)?;
        Ok((Stage { path }, file))
    }

    // Create a unique private file; the caller chooses retention or cleanup.
    fn create_stage_file(&self, deadline: Instant) -> Result<(PathBuf, File), StoreError> {
        for _ in 0..128 {
            check_deadline(deadline)?;
            let id = NEXT_STAGE.fetch_add(1, Ordering::Relaxed);
            let path = self
                .root
                .join(format!(".stage-{}-{id}", std::process::id()));
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(file) => return Ok((path, file)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err(io::Error::new(io::ErrorKind::AlreadyExists, "stage name limit").into())
    }

    // v1 layout: a two-character shard and the full lowercase SHA-256 name.
    // Never silently mix the earlier flat DEV layout with this layout.
    fn blob_location(&self, sha256: &Hash) -> Result<(PathBuf, PathBuf), StoreError> {
        let name = hex_digest(sha256);
        match fs::symlink_metadata(self.root.join(&name)) {
            Ok(_) => return Err(StoreError::Integrity),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let shard = self.root.join(&name[..2]);
        let path = shard.join(name);
        Ok((shard, path))
    }

    fn open_shard(path: &Path) -> Result<File, StoreError> {
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
            .open(path)
            .map_err(classify_open_error)?;
        let metadata = directory.metadata()?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(StoreError::Integrity);
        }
        Ok(directory)
    }

    fn ensure_shard(path: &Path) -> Result<File, StoreError> {
        match DirBuilder::new().mode(0o700).create(path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        Self::open_shard(path)
    }

    /// Stream bytes into an immutable, hash-addressed blob.
    ///
    /// Write and sync a private stage, atomically hard-link it without
    /// overwriting, verify any existing blob, then sync shard and root directories.
    /// A failed operation may leave an unreferenced finalized blob. Retrying
    /// the same bytes is safe under the trusted-directory assumption.
    ///
    /// # Errors
    ///
    /// Rejects oversized inputs, exhausted aggregate capacity, invalid inventory,
    /// mismatching existing bytes and I/O errors. Uses a 30-second cooperative deadline.
    /// Deduplication requires temporary byte and entry headroom as well.
    /// The caller receives no artifact receipt until finalization succeeds.
    pub fn put(&self, input: impl Read) -> Result<Artifact, StoreError> {
        self.put_until(input, Instant::now() + DEFAULT_TIMEOUT)
    }

    /// Store an artifact using one monotonic deadline across all phases.
    ///
    /// The deadline is checked between operations and after reads. A blocking
    /// reader or filesystem syscall cannot be forcibly interrupted here.
    /// Never pass unbounded network I/O to this synchronous adapter.
    ///
    /// # Errors
    ///
    /// Returns [StoreError::Deadline] on observed expiry, or the same
    /// integrity, budget and I/O failures as [Self::put]. A timeout after
    /// installation may leave an unreferenced finalized blob.
    pub fn put_until(
        &self,
        mut input: impl Read,
        deadline: Instant,
    ) -> Result<Artifact, StoreError> {
        let _lock = self.writer_lock(deadline)?;
        let usage = self.scan(true, deadline)?;
        let entries = usage
            .entries
            .checked_add(WRITE_ENTRY_HEADROOM)
            .ok_or(StoreError::Budget)?;
        if entries > self.limits.max_entries {
            return Err(StoreError::Budget);
        }
        let remaining = self.limits.max_store_bytes - usage.payload_bytes;
        let limit = self.limits.max_artifact_bytes.min(remaining);
        let (stage, mut file) = self.create_stage(deadline)?;
        let artifact = copy_hash(&mut input, &mut file, limit, deadline)?;
        check_deadline(deadline)?;
        file.set_permissions(fs::Permissions::from_mode(0o400))?;
        check_deadline(deadline)?;
        file.sync_all()?;
        drop(file);
        #[cfg(test)]
        crash_tests::pause_at(crash_tests::Boundary::StageSynced);
        check_deadline(deadline)?;
        let (shard, path) = self.blob_location(&artifact.sha256)?;
        check_deadline(deadline)?;
        let shard_directory = Self::ensure_shard(&shard)?;
        check_deadline(deadline)?;
        match fs::hard_link(&stage.path, path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                self.open_verified_until(artifact, deadline)?.sync_all()?;
            }
            Err(error) => return Err(error.into()),
        }
        #[cfg(test)]
        crash_tests::pause_at(crash_tests::Boundary::LinkInstalled);
        // Persist the blob entry first. Then remove the stage and persist
        // both the shard directory entry and stage removal in the root.
        check_deadline(deadline)?;
        shard_directory.sync_all()?;
        #[cfg(test)]
        crash_tests::pause_at(crash_tests::Boundary::ShardSynced);
        check_deadline(deadline)?;
        fs::remove_file(&stage.path)?;
        #[cfg(test)]
        crash_tests::pause_at(crash_tests::Boundary::StageRemoved);
        check_deadline(deadline)?;
        File::open(&self.root)?.sync_all()?;
        #[cfg(test)]
        crash_tests::pause_at(crash_tests::Boundary::RootSynced);
        check_deadline(deadline)?;
        Ok(artifact)
    }

    /// Open and verify a finalized blob, returning a handle positioned at zero.
    ///
    /// Full SHA-256 verification is intentionally performed before returning
    /// bytes. The directory's trusted-writer assumption must continue to hold
    /// while the returned file is read.
    ///
    /// # Errors
    ///
    /// Rejects nonregular entries, incorrect length/hash, budget violations
    /// and I/O failures. Symlinks are never accepted as blob entries.
    /// Uses a default 30-second cooperative deadline.
    pub fn open_verified(&self, expected: Artifact) -> Result<File, StoreError> {
        self.open_verified_until(expected, Instant::now() + DEFAULT_TIMEOUT)
    }

    /// Verify a finalized blob under a caller-supplied monotonic deadline.
    ///
    /// # Errors
    ///
    /// Returns [StoreError::Deadline] on observed expiry, or the same errors
    /// as [Self::open_verified]. Does not bound subsequent reads by the caller.
    pub fn open_verified_until(
        &self,
        expected: Artifact,
        deadline: Instant,
    ) -> Result<File, StoreError> {
        check_deadline(deadline)?;
        if expected.size_bytes > self.limits.max_artifact_bytes {
            return Err(StoreError::Budget);
        }
        let (shard, path) = self.blob_location(&expected.sha256)?;
        check_deadline(deadline)?;
        let _shard_directory = Self::open_shard(&shard)?;
        check_deadline(deadline)?;
        // Preliminary check avoids opening special files in the normal case.
        // O_NOFOLLOW closes the final-component symlink check/open window;
        // O_NONBLOCK avoids waiting on a substituted FIFO.
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(StoreError::Integrity);
        }
        check_deadline(deadline)?;
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(classify_open_error)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != expected.size_bytes {
            return Err(StoreError::Integrity);
        }
        let actual = copy_hash(&mut file, &mut io::sink(), expected.size_bytes, deadline)?;
        if actual != expected {
            return Err(StoreError::Integrity);
        }
        file.seek(SeekFrom::Start(0))?;
        check_deadline(deadline)?;
        Ok(file)
    }
}

// The shared inventory walk validates names and metadata before visiting.
enum InventoryEntry<'a> {
    Stage(u64),
    Blob(&'a str, u64),
}

fn is_lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_stage_name(value: &str) -> bool {
    value
        .strip_prefix(".stage-")
        .and_then(|name| name.split_once('-'))
        .is_some_and(|(pid, sequence)| {
            !pid.is_empty()
                && pid.bytes().all(|byte| byte.is_ascii_digit())
                && pid.parse::<u32>().is_ok()
                && !sequence.is_empty()
                && sequence.bytes().all(|byte| byte.is_ascii_digit())
                && sequence.parse::<u64>().is_ok()
        })
}

// Preserve the integrity error for a symlink or a non-directory shard.
fn classify_open_error(error: io::Error) -> StoreError {
    match error.raw_os_error() {
        Some(libc::ELOOP | libc::ENOTDIR) => StoreError::Integrity,
        _ => StoreError::Io(error),
    }
}

fn check_deadline(deadline: Instant) -> Result<(), StoreError> {
    if Instant::now() >= deadline {
        return Err(StoreError::Deadline);
    }
    Ok(())
}

// Stream with a fixed-size buffer. Check the byte budget before writing any
// chunk; at most one extra buffer is read to detect an oversized input.
fn copy_hash(
    input: &mut impl Read,
    output: &mut impl Write,
    max_bytes: u64,
    deadline: Instant,
) -> Result<Artifact, StoreError> {
    let mut buffer = [0_u8; BUFFER_BYTES];
    let mut hasher = Sha256::new();
    let mut size = 0_u64;
    loop {
        check_deadline(deadline)?;
        let result = input.read(&mut buffer);
        check_deadline(deadline)?;
        let count = match result {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        // A custom Read implementation may violate its contract. Do not
        // panic on an invalid count or expose unrelated buffer contents.
        if count > buffer.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid read count").into());
        }
        size = size.checked_add(count as u64).ok_or(StoreError::Budget)?;
        if size > max_bytes {
            return Err(StoreError::Budget);
        }
        let mut pending = &buffer[..count];
        while !pending.is_empty() {
            check_deadline(deadline)?;
            match output.write(pending) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                Ok(written) if written <= pending.len() => pending = &pending[written..],
                Ok(_) => return Err(io::Error::from(io::ErrorKind::InvalidData).into()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        check_deadline(deadline)?;
        hasher.update(&buffer[..count]);
    }
    let mut sha256 = [0; 32];
    sha256.copy_from_slice(&hasher.finalize());
    check_deadline(deadline)?;
    Ok(Artifact {
        sha256,
        size_bytes: size,
    })
}

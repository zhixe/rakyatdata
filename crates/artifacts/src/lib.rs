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
};

use rakyatdata_core::fingerprint::{Hash, hex_digest};
use sha2::{Digest as _, Sha256};

static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);
const BUFFER_BYTES: usize = 16 * 1024;

/// Exact identity of finalized bytes, independent of logical dataset identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Artifact {
    /// SHA-256 of the exact stored bytes.
    pub sha256: Hash,
    /// Exact stored length in bytes.
    pub size_bytes: u64,
}

/// Storage operation failure.
#[derive(Debug)]
pub enum StoreError {
    /// The configured root is not a private real directory.
    InvalidRoot,
    /// The input or existing blob exceeds the configured size budget.
    Budget,
    /// A blob or shard violates the expected identity, layout or file type.
    Integrity,
    /// A filesystem or reader operation failed.
    Io(io::Error),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidRoot => "invalid private artifact directory",
            Self::Budget => "artifact byte budget exceeded",
            Self::Integrity => "artifact integrity mismatch",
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
/// The caller must enforce aggregate capacity and I/O deadlines separately.
pub struct LocalArtifactStore {
    root: PathBuf,
    max_artifact_bytes: u64,
}

impl LocalArtifactStore {
    /// Open an existing private directory, without creating it.
    ///
    /// # Errors
    ///
    /// Rejects symlink roots, non-directories, group/other permissions and
    /// filesystem errors. The caller is responsible for ownership and trusted
    /// ancestor paths; these checks alone do not establish exclusive control.
    pub fn new(root: &Path, max_artifact_bytes: u64) -> Result<Self, StoreError> {
        let metadata = fs::symlink_metadata(root)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(StoreError::InvalidRoot);
        }
        Ok(Self {
            root: root.canonicalize()?,
            max_artifact_bytes,
        })
    }

    fn create_stage(&self) -> Result<(Stage, File), StoreError> {
        for _ in 0..128 {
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
                Ok(file) => return Ok((Stage { path }, file)),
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
    /// Rejects oversized inputs, mismatching existing bytes, and I/O errors.
    /// The caller receives no artifact receipt until finalization succeeds.
    pub fn put(&self, mut input: impl Read) -> Result<Artifact, StoreError> {
        let (stage, mut file) = self.create_stage()?;
        let artifact = copy_hash(&mut input, &mut file, self.max_artifact_bytes)?;
        file.set_permissions(fs::Permissions::from_mode(0o400))?;
        file.sync_all()?;
        drop(file);
        let (shard, path) = self.blob_location(&artifact.sha256)?;
        let shard_directory = Self::ensure_shard(&shard)?;
        match fs::hard_link(&stage.path, path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                self.open_verified(artifact)?.sync_all()?;
            }
            Err(error) => return Err(error.into()),
        }
        // Persist the blob entry first. Then remove the stage and persist
        // both the shard directory entry and stage removal in the root.
        shard_directory.sync_all()?;
        fs::remove_file(&stage.path)?;
        File::open(&self.root)?.sync_all()?;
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
    pub fn open_verified(&self, expected: Artifact) -> Result<File, StoreError> {
        if expected.size_bytes > self.max_artifact_bytes {
            return Err(StoreError::Budget);
        }
        let (shard, path) = self.blob_location(&expected.sha256)?;
        let _shard_directory = Self::open_shard(&shard)?;
        // Preliminary check avoids opening special files in the normal case.
        // O_NOFOLLOW closes the final-component symlink check/open window;
        // O_NONBLOCK avoids waiting on a substituted FIFO.
        if !fs::symlink_metadata(&path)?.is_file() {
            return Err(StoreError::Integrity);
        }
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(classify_open_error)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != expected.size_bytes {
            return Err(StoreError::Integrity);
        }
        let actual = copy_hash(&mut file, &mut io::sink(), expected.size_bytes)?;
        if actual != expected {
            return Err(StoreError::Integrity);
        }
        file.seek(SeekFrom::Start(0))?;
        Ok(file)
    }
}

// Preserve the integrity error for a symlink or a non-directory shard.
fn classify_open_error(error: io::Error) -> StoreError {
    match error.raw_os_error() {
        Some(libc::ELOOP | libc::ENOTDIR) => StoreError::Integrity,
        _ => StoreError::Io(error),
    }
}

// Stream with a fixed-size buffer. Check the byte budget before writing any
// chunk; at most one extra buffer is read to detect an oversized input.
fn copy_hash(
    input: &mut impl Read,
    output: &mut impl Write,
    max_bytes: u64,
) -> Result<Artifact, StoreError> {
    let mut buffer = [0_u8; BUFFER_BYTES];
    let mut hasher = Sha256::new();
    let mut size = 0_u64;
    loop {
        let count = match input.read(&mut buffer) {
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
        output.write_all(&buffer[..count])?;
        hasher.update(&buffer[..count]);
    }
    let mut sha256 = [0; 32];
    sha256.copy_from_slice(&hasher.finalize());
    Ok(Artifact {
        sha256,
        size_bytes: size,
    })
}

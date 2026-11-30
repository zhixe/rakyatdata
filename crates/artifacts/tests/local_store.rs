//! Real filesystem tests in private, disposable Unix directories.

#![cfg(unix)]

use std::{
    fs::{self, DirBuilder},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    thread,
};

use rakyatdata_artifacts::{Artifact, LocalArtifactStore, StoreError};
use rakyatdata_core::fingerprint::hex_digest;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        loop {
            let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("rakyatdata-test-{}-{id}", std::process::id()));
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create fixture: {error}"),
            }
        }
    }

    fn store(&self, limit: u64) -> LocalArtifactStore {
        LocalArtifactStore::new(&self.0, limit).unwrap()
    }

    fn count(&self) -> usize {
        fs::read_dir(&self.0).unwrap().count()
    }

    fn blob_path(&self, artifact: Artifact) -> PathBuf {
        let hash = hex_digest(&artifact.sha256);
        self.0.join(&hash[..2]).join(hash)
    }

    fn assert_single_blob(&self, artifact: Artifact) {
        let path = self.blob_path(artifact);
        let shard = path.parent().unwrap();
        assert_eq!(self.count(), 1);
        assert_eq!(fs::read_dir(shard).unwrap().count(), 1);
        assert_eq!(
            fs::metadata(shard).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn roundtrip_and_deduplication() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b"abc"[..]).unwrap();
    assert_eq!(receipt.size_bytes, 3);
    assert_eq!(
        hex_digest(&receipt.sha256),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(store.put(&b"abc"[..]).unwrap(), receipt);
    let mut result = Vec::new();
    store
        .open_verified(receipt)
        .unwrap()
        .read_to_end(&mut result)
        .unwrap();
    assert_eq!(result, b"abc");
    fixture.assert_single_blob(receipt);
    let mode = fs::metadata(fixture.blob_path(receipt))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o400);
}

#[test]
fn streaming_budget_and_reader_failure_leave_no_final_blob() {
    struct FailingReader;

    impl Read for FailingReader {
        fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("synthetic reader failure"))
        }
    }

    struct InvalidCount;

    impl Read for InvalidCount {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            Ok(buffer.len() + 1)
        }
    }

    let fixture = Fixture::new();
    let store = fixture.store(3);
    assert!(matches!(store.put(&b"abcd"[..]), Err(StoreError::Budget)));
    assert!(matches!(store.put(FailingReader), Err(StoreError::Io(_))));
    assert!(matches!(store.put(InvalidCount), Err(StoreError::Io(_))));
    assert_eq!(fixture.count(), 0);
    let empty = fixture.store(0).put(&b""[..]).unwrap();
    assert_eq!(empty.size_bytes, 0);
    fixture.assert_single_blob(empty);
}

#[test]
fn corrupted_existing_blob_is_never_overwritten() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b"abc"[..]).unwrap();
    let path = fixture.blob_path(receipt);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, b"xyz").unwrap();
    assert!(matches!(
        store.open_verified(receipt),
        Err(StoreError::Integrity)
    ));
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Integrity)));
    assert_eq!(fs::read(path).unwrap(), b"xyz");
    fixture.assert_single_blob(receipt);
}

#[test]
fn symlink_blob_is_rejected_without_touching_target() {
    let fixture = Fixture::new();
    let target = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b"abc"[..]).unwrap();
    let path = fixture.blob_path(receipt);
    fs::remove_file(&path).unwrap();
    let target_path = target.0.join("target");
    fs::write(&target_path, b"abc").unwrap();
    symlink(&target_path, &path).unwrap();
    assert!(matches!(
        store.open_verified(receipt),
        Err(StoreError::Integrity)
    ));
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Integrity)));
    assert_eq!(fs::read(target_path).unwrap(), b"abc");
    assert!(fs::symlink_metadata(path).unwrap().is_symlink());
}

#[test]
fn concurrent_writers_converge_without_overwrite() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| store.put(&b"abc"[..]).unwrap()))
            .collect();
        for worker in workers {
            assert_eq!(worker.join().unwrap(), store.put(&b"abc"[..]).unwrap());
        }
    });
    fixture.assert_single_blob(store.put(&b"abc"[..]).unwrap());
}

#[test]
fn shard_layout_and_reopen_preserve_identity() {
    let fixture = Fixture::new();
    let first = fixture.store(3);
    let abc = first.put(&b"abc"[..]).unwrap();
    let empty = first.put(&b""[..]).unwrap();
    assert_eq!(
        fixture.blob_path(abc),
        fixture.0.join("ba").join(hex_digest(&abc.sha256))
    );
    assert_eq!(
        fixture.blob_path(empty),
        fixture.0.join("e3").join(hex_digest(&empty.sha256))
    );
    assert_eq!(fixture.count(), 2);
    let reopened = fixture.store(3);
    assert_eq!(reopened.put(&b"abc"[..]).unwrap(), abc);
    assert_eq!(reopened.put(&b""[..]).unwrap(), empty);
    assert_eq!(fixture.count(), 2);
    for receipt in [abc, empty] {
        assert!(reopened.open_verified(receipt).is_ok());
        let path = fixture.blob_path(receipt);
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
    }
}

#[test]
fn symlink_and_nonprivate_shards_are_rejected() {
    let fixture = Fixture::new();
    let target = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b"abc"[..]).unwrap();
    let path = fixture.blob_path(receipt);
    let shard = path.parent().unwrap();
    fs::remove_file(&path).unwrap();
    fs::remove_dir(shard).unwrap();
    let target_path = target.0.join(hex_digest(&receipt.sha256));
    fs::write(&target_path, b"abc").unwrap();
    symlink(&target.0, shard).unwrap();
    assert!(matches!(
        store.open_verified(receipt),
        Err(StoreError::Integrity)
    ));
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Integrity)));
    assert_eq!(fs::read(target_path).unwrap(), b"abc");
    assert_eq!(target.count(), 1);
    fs::remove_file(shard).unwrap();
    DirBuilder::new().mode(0o755).create(shard).unwrap();
    fs::set_permissions(shard, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Integrity)));
    assert_eq!(fs::read_dir(shard).unwrap().count(), 0);
}

#[test]
fn flat_layout_is_not_silently_migrated_or_reused() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b"abc"[..]).unwrap();
    let path = fixture.blob_path(receipt);
    let flat = fixture.0.join(hex_digest(&receipt.sha256));
    fs::rename(&path, &flat).unwrap();
    assert!(matches!(
        store.open_verified(receipt),
        Err(StoreError::Integrity)
    ));
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Integrity)));
    assert_eq!(fs::read(flat).unwrap(), b"abc");
    assert!(!path.exists());
    assert_eq!(fixture.count(), 2);
}

#[test]
fn public_or_symlink_roots_are_rejected() {
    let fixture = Fixture::new();
    let other = Fixture::new();
    let link = other.0.join("link");
    symlink(&fixture.0, &link).unwrap();
    assert!(matches!(
        LocalArtifactStore::new(&link, 3),
        Err(StoreError::InvalidRoot)
    ));
    fs::set_permissions(&fixture.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(
        LocalArtifactStore::new(&fixture.0, 3),
        Err(StoreError::InvalidRoot)
    ));
}

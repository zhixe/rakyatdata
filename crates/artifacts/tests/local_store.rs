//! Real filesystem tests in private, disposable Unix directories.

#![cfg(unix)]

use std::{
    fs::{self, DirBuilder},
    io::{self, Read},
    os::unix::{
        fs::{DirBuilderExt, PermissionsExt, symlink},
        process::ExitStatusExt,
    },
    path::PathBuf,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use rakyatdata_artifacts::{Artifact, LocalArtifactStore, StoreError, StoreLimits, StoreUsage};
use rakyatdata_core::fingerprint::hex_digest;

mod support;

use support::{Fixture, TestChild};

impl Fixture {
    fn store(&self, limit: u64) -> LocalArtifactStore {
        self.bounded_store(limit, 1024, 128)
    }

    fn bounded_store(&self, artifact: u64, total: u64, entries: usize) -> LocalArtifactStore {
        LocalArtifactStore::new(
            &self.0,
            StoreLimits {
                max_artifact_bytes: artifact,
                max_store_bytes: total,
                max_entries: entries,
            },
        )
        .unwrap()
    }

    fn count(&self) -> usize {
        fs::read_dir(&self.0)
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().file_name() != ".capacity-lock")
            .count()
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
    let limits = StoreLimits {
        max_artifact_bytes: 3,
        max_store_bytes: 1024,
        max_entries: 128,
    };
    assert!(matches!(
        LocalArtifactStore::new(&link, limits),
        Err(StoreError::InvalidRoot)
    ));
    // A trailing separator must not make lstat follow the final symlink.
    let suffixed = std::path::PathBuf::from(format!("{}/", link.display()));
    assert!(matches!(
        LocalArtifactStore::new(&suffixed, limits),
        Err(StoreError::InvalidRoot)
    ));
    fs::set_permissions(&fixture.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(
        LocalArtifactStore::new(&fixture.0, limits),
        Err(StoreError::InvalidRoot)
    ));
}

#[test]
fn aggregate_limit_includes_retained_blobs_and_staging_headroom() {
    let fixture = Fixture::new();
    let store = fixture.bounded_store(4, 6, 128);
    let first = store.put(&b"abc"[..]).unwrap();
    assert_eq!(
        store.usage().unwrap(),
        StoreUsage {
            payload_bytes: 3,
            entries: 2,
        }
    );
    assert_eq!(store.put(&b"abc"[..]).unwrap(), first);
    let second = store.put(&b"xyz"[..]).unwrap();
    assert_eq!(store.usage().unwrap().payload_bytes, 6);
    assert!(matches!(store.put(&b"x"[..]), Err(StoreError::Budget)));
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Budget)));
    assert!(store.open_verified(first).is_ok());
    assert!(store.open_verified(second).is_ok());
    assert_eq!(store.usage().unwrap().payload_bytes, 6);
}

#[test]
fn abandoned_stages_are_counted_and_never_deleted() {
    let fixture = Fixture::new();
    let stage = fixture.0.join(".stage-123-0");
    fs::write(&stage, b"old").unwrap();
    fs::set_permissions(&stage, fs::Permissions::from_mode(0o600)).unwrap();
    let store = fixture.bounded_store(4, 5, 128);
    assert_eq!(
        store.usage().unwrap(),
        StoreUsage {
            payload_bytes: 3,
            entries: 1,
        }
    );
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Budget)));
    assert!(store.put(&b"xy"[..]).is_ok());
    assert_eq!(store.usage().unwrap().payload_bytes, 5);
    assert_eq!(fs::read(stage).unwrap(), b"old");
}

#[test]
fn concurrent_independent_writers_cannot_oversubscribe() {
    let fixture = Fixture::new();
    let stores: Vec<_> = (0..8).map(|_| fixture.bounded_store(3, 6, 128)).collect();
    let accepted = thread::scope(|scope| {
        let workers: Vec<_> = stores
            .iter()
            .enumerate()
            .map(|(index, store)| scope.spawn(move || store.put(&[b'a' + index as u8; 3][..])))
            .collect();
        workers
            .into_iter()
            .map(|worker| match worker.join().unwrap() {
                Ok(_) => 1,
                Err(StoreError::Budget) => 0,
                Err(error) => panic!("unexpected write failure: {error}"),
            })
            .sum::<usize>()
    });
    assert_eq!(accepted, 2);
    assert_eq!(stores[0].usage().unwrap().payload_bytes, 6);
}

#[test]
fn entry_limit_reserves_space_before_staging() {
    let fixture = Fixture::new();
    let store = fixture.bounded_store(3, 1024, 4);
    let receipt = store.put(&b"abc"[..]).unwrap();
    assert_eq!(store.usage().unwrap().entries, 2);
    assert!(matches!(store.put(&b""[..]), Err(StoreError::Budget)));
    assert!(store.open_verified(receipt).is_ok());
    let tighter = fixture.bounded_store(3, 1024, 1);
    assert_eq!(
        tighter.usage().unwrap(),
        StoreUsage {
            payload_bytes: 3,
            entries: 2,
        }
    );
    assert!(matches!(tighter.put(&b""[..]), Err(StoreError::Budget)));
}

#[test]
fn unknown_entries_and_symlink_lock_fail_closed() {
    let fixture = Fixture::new();
    let target = Fixture::new();
    let unknown = fixture.0.join("unexpected");
    fs::write(&unknown, b"retain").unwrap();
    let store = fixture.store(3);
    assert!(matches!(store.usage(), Err(StoreError::Integrity)));
    assert!(matches!(store.put(&b"abc"[..]), Err(StoreError::Integrity)));
    assert_eq!(fs::read(&unknown).unwrap(), b"retain");

    // Separate fixture: never replace a live capacity lock.
    let other = Fixture::new();
    let target_path = target.0.join("target");
    fs::write(&target_path, b"retain").unwrap();
    symlink(&target_path, other.0.join(".capacity-lock")).unwrap();
    assert!(matches!(
        other.store(3).put(&b"abc"[..]),
        Err(StoreError::Integrity)
    ));
    assert_eq!(fs::read(target_path).unwrap(), b"retain");
}

#[test]
fn crash_alias_is_conservatively_charged_twice() {
    let fixture = Fixture::new();
    let store = fixture.bounded_store(3, 6, 128);
    let receipt = store.put(&b"abc"[..]).unwrap();
    let stage = fixture.0.join(".stage-123-9");
    fs::hard_link(fixture.blob_path(receipt), &stage).unwrap();
    assert_eq!(
        store.usage().unwrap(),
        StoreUsage {
            payload_bytes: 6,
            entries: 3,
        }
    );
    assert!(matches!(store.put(&b"x"[..]), Err(StoreError::Budget)));
    assert!(stage.exists());
    assert!(store.open_verified(receipt).is_ok());
}

#[test]
fn over_budget_usage_reports_totals_without_admitting_writes() {
    let fixture = Fixture::new();
    let original = fixture.bounded_store(3, 6, 128);
    let first = original.put(&b"abc"[..]).unwrap();
    let second = original.put(&b"xyz"[..]).unwrap();

    let tighter = fixture.bounded_store(3, 1, 1);
    assert_eq!(
        tighter.usage().unwrap(),
        StoreUsage {
            payload_bytes: 6,
            entries: 4,
        }
    );
    assert!(matches!(tighter.put(&b""[..]), Err(StoreError::Budget)));
    assert!(tighter.open_verified(first).is_ok());
    assert!(tighter.open_verified(second).is_ok());

    // A byte-only limit breach must also stop admission without underflow.
    let byte_only = fixture.bounded_store(3, 1, 128);
    assert_eq!(byte_only.usage().unwrap().payload_bytes, 6);
    assert!(matches!(byte_only.put(&b""[..]), Err(StoreError::Budget)));
}

#[test]
#[ignore = "subprocess helper invoked only by interrupted_writer_retains_stage"]
fn interrupted_writer_child() {
    struct PausedReader {
        sent: bool,
    }

    impl Read for PausedReader {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if !self.sent {
                buffer[..3].copy_from_slice(b"abc");
                self.sent = true;
                return Ok(3);
            }
            // Parent holds stdin open without sending anything. The real
            // adapter has written the first chunk before requesting another.
            let mut signal = [0];
            io::stdin().read_exact(&mut signal)?;
            Err(io::Error::other("unexpected child release"))
        }
    }

    let Some(root) = std::env::var_os("RAKYATDATA_CRASH_FIXTURE") else {
        return;
    };
    let root = PathBuf::from(root);
    let store = LocalArtifactStore::new(
        &root,
        StoreLimits {
            max_artifact_bytes: 3,
            max_store_bytes: 9,
            max_entries: 128,
        },
    )
    .unwrap();
    let result = store.put(PausedReader { sent: false });
    panic!("crash fixture must be killed before put returns: {result:?}");
}

#[test]
fn interrupted_writer_retains_stage() {
    let fixture = Fixture::new();
    let store = fixture.bounded_store(3, 9, 128);
    let old = store.put(&b"old"[..]).unwrap();
    let mut child = TestChild(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "interrupted_writer_child"])
            .env("RAKYATDATA_CRASH_FIXTURE", &fixture.0)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap(),
    );

    // Wait for evidence of a real staged write, not an arbitrary sleep.
    let prefix = format!(".stage-{}-", child.0.id());
    let deadline = Instant::now() + Duration::from_secs(10);
    let stage = loop {
        assert!(child.0.try_wait().unwrap().is_none(), "child exited early");
        if let Some(path) = fs::read_dir(&fixture.0)
            .unwrap()
            .map(|entry| entry.unwrap())
            .find(|entry| {
                entry.file_name().to_string_lossy().starts_with(&prefix)
                    && entry.metadata().unwrap().len() == 3
            })
            .map(|entry| entry.path())
        {
            break path;
        }
        assert!(Instant::now() < deadline, "staged write deadline exceeded");
        thread::sleep(Duration::from_millis(10));
    };

    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.0.join(".capacity-lock"))
        .unwrap();
    assert!(matches!(
        lock.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));

    child.0.kill().unwrap();
    let status = child.0.wait().unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    lock.try_lock()
        .expect("dead child must release writer lock");
    drop(lock);

    // Reopen without recovery deletion. The partial candidate is not a blob.
    let reopened = fixture.bounded_store(3, 9, 128);
    assert_eq!(fs::read(&stage).unwrap(), b"abc");
    assert_eq!(
        reopened.usage().unwrap(),
        StoreUsage {
            payload_bytes: 6,
            entries: 3,
        }
    );
    assert!(reopened.open_verified(old).is_ok());
    assert!(!fixture.0.join("ba").exists());
    let receipt = reopened.put(&b"abc"[..]).unwrap();
    assert_eq!(reopened.usage().unwrap().payload_bytes, 9);
    assert!(reopened.open_verified(receipt).is_ok());
    assert_eq!(fs::read(stage).unwrap(), b"abc");
    assert!(matches!(reopened.put(&b"x"[..]), Err(StoreError::Budget)));
}

#[test]
fn expired_deadline_does_not_create_stage_or_return_receipt() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let old = store.put(&b"old"[..]).unwrap();
    let expired = Instant::now();
    assert!(matches!(
        store.usage_until(expired),
        Err(StoreError::Deadline)
    ));
    assert!(matches!(
        store.put_until(&b"abc"[..], expired),
        Err(StoreError::Deadline)
    ));
    assert!(matches!(
        store.open_verified_until(old, expired),
        Err(StoreError::Deadline)
    ));
    assert_eq!(store.usage().unwrap().payload_bytes, 3);
    assert!(store.open_verified(old).is_ok());
}

#[test]
fn contended_writer_lock_obeys_shared_deadline() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    assert_eq!(store.usage().unwrap(), StoreUsage::default());
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.0.join(".capacity-lock"))
        .unwrap();
    lock.lock().unwrap();

    for report in [false, true] {
        let deadline = Instant::now() + Duration::from_millis(30);
        let error = if report {
            store.usage_until(deadline).unwrap_err()
        } else {
            store.put_until(&b"abc"[..], deadline).unwrap_err()
        };
        assert!(matches!(error, StoreError::Deadline));
        assert!(Instant::now() >= deadline);
    }
    assert_eq!(fixture.count(), 0);
    drop(lock);
    let receipt = store.put(&b"abc"[..]).unwrap();
    assert!(store.open_verified(receipt).is_ok());
}

#[test]
fn interrupted_reads_cannot_reset_the_deadline() {
    struct InterruptedReader(bool);

    impl Read for InterruptedReader {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            self.0 = true;
            Err(io::ErrorKind::Interrupted.into())
        }
    }

    let fixture = Fixture::new();
    let store = fixture.store(3);
    let mut reader = InterruptedReader(false);
    let deadline = Instant::now() + Duration::from_millis(250);
    assert!(matches!(
        store.put_until(&mut reader, deadline),
        Err(StoreError::Deadline)
    ));
    assert!(reader.0, "reader was never entered");
    assert_eq!(store.usage().unwrap(), StoreUsage::default());
    assert!(store.put(&b"abc"[..]).is_ok());
}

#[test]
fn reader_returning_after_deadline_cannot_finalize() {
    struct SlowReader {
        deadline: Instant,
        entered: bool,
    }

    impl Read for SlowReader {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            self.entered = true;
            while Instant::now() < self.deadline {
                thread::sleep(Duration::from_millis(1));
            }
            buffer[..3].copy_from_slice(b"abc");
            Ok(3)
        }
    }

    let fixture = Fixture::new();
    let store = fixture.store(3);
    let deadline = Instant::now() + Duration::from_millis(250);
    let mut reader = SlowReader {
        deadline,
        entered: false,
    };
    assert!(matches!(
        store.put_until(&mut reader, deadline),
        Err(StoreError::Deadline)
    ));
    assert!(reader.entered, "reader was never entered");
    assert_eq!(store.usage().unwrap(), StoreUsage::default());
    assert!(store.put(&b"abc"[..]).is_ok());
}

#[test]
fn reconciliation_reports_missing_corrupt_unlisted_and_staged_data() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let listed = store.put(&b"abc"[..]).unwrap();
    let corrupt = store.put(&b"bad"[..]).unwrap();
    let unlisted = store.put(&b"xyz"[..]).unwrap();
    let missing = Artifact {
        sha256: [0; 32],
        size_bytes: 1,
    };
    let path = fixture.blob_path(corrupt);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, b"xxx").unwrap();
    let stage = fixture.0.join(".stage-123-0");
    fs::hard_link(fixture.blob_path(listed), &stage).unwrap();
    let mut expected = [
        Artifact {
            size_bytes: 2,
            ..listed
        },
        corrupt,
        missing,
    ];
    expected.sort_by_key(|item| item.sha256);
    let report = store
        .reconcile_until(&expected, 9, Instant::now() + Duration::from_secs(5))
        .unwrap();

    assert_eq!(report.usage, store.usage().unwrap());
    assert_eq!(report.usage.payload_bytes, 12);
    assert_eq!(report.missing_expected, 1);
    assert_eq!(report.unlisted_blobs, 1);
    assert_eq!(report.verified_blobs, 2);
    assert_eq!(report.corrupt_blobs, 1);
    assert_eq!(report.size_mismatches, 1);
    assert_eq!(report.stage_files, 1);
    assert_eq!(report.stage_bytes, 3);
    assert_eq!(report.verification_bytes, 9);
    assert_eq!(fs::read(path).unwrap(), b"xxx");
    assert_eq!(fs::read(stage).unwrap(), b"abc");
    assert!(store.open_verified(unlisted).is_ok());
}

#[test]
fn reconciliation_fails_without_partial_report_on_budget_or_deadline() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b"abc"[..]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    assert!(matches!(
        store.reconcile_until(&[receipt], 2, deadline),
        Err(StoreError::Budget)
    ));
    assert!(matches!(
        store.reconcile_until(&[receipt], 3, Instant::now()),
        Err(StoreError::Deadline)
    ));
    let smaller = fixture.bounded_store(2, 1024, 128);
    assert!(matches!(
        smaller.reconcile_until(&[receipt], 3, deadline),
        Err(StoreError::Budget)
    ));
    assert!(store.open_verified(receipt).is_ok());
}

#[test]
fn reconciliation_rejects_duplicate_and_unsorted_expected_hashes() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let first = Artifact {
        sha256: [1; 32],
        size_bytes: 1,
    };
    let second = Artifact {
        sha256: [2; 32],
        size_bytes: 1,
    };
    for expected in [[first, first], [second, first]] {
        assert!(matches!(
            store.reconcile_until(&expected, 3, Instant::now() + Duration::from_secs(5)),
            Err(StoreError::InvalidExpected)
        ));
    }
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
    let report = store
        .reconcile_until(&[first, second], 0, Instant::now() + Duration::from_secs(5))
        .unwrap();
    assert_eq!(report.missing_expected, 2);
    assert_eq!(report.usage, StoreUsage::default());
}

#[test]
fn reconciliation_reports_above_admission_limits_but_rejects_unknown_entries() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b"abc"[..]).unwrap();
    let tighter = fixture.bounded_store(3, 1, 1);
    let deadline = Instant::now() + Duration::from_secs(5);
    let report = tighter.reconcile_until(&[], 3, deadline).unwrap();
    assert_eq!(report.unlisted_blobs, 1);
    assert_eq!(report.verified_blobs, 1);
    assert_eq!(report.usage.payload_bytes, 3);
    assert!(matches!(tighter.put(&b""[..]), Err(StoreError::Budget)));

    let unknown = fixture.0.join("unexpected");
    fs::write(&unknown, b"retain").unwrap();
    assert!(matches!(
        store.reconcile_until(&[receipt], 3, deadline),
        Err(StoreError::Integrity)
    ));
    assert_eq!(fs::read(unknown).unwrap(), b"retain");
    assert!(store.open_verified(receipt).is_ok());
}

#[test]
fn reconciliation_obeys_writer_lock_deadline_and_verifies_empty_blob() {
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let receipt = store.put(&b""[..]).unwrap();
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.0.join(".capacity-lock"))
        .unwrap();
    lock.lock().unwrap();
    let deadline = Instant::now() + Duration::from_millis(30);
    assert!(matches!(
        store.reconcile_until(&[receipt], 0, deadline),
        Err(StoreError::Deadline)
    ));
    drop(lock);

    let report = store
        .reconcile_until(&[receipt], 0, Instant::now() + Duration::from_secs(5))
        .unwrap();
    assert_eq!(report.missing_expected, 0);
    assert_eq!(report.unlisted_blobs, 0);
    assert_eq!(report.verified_blobs, 1);
    assert_eq!(report.corrupt_blobs, 0);
    assert_eq!(report.verification_bytes, 0);
}

// Controlled regular-file input and fixed worker output only. The production
// launcher must not use unbounded output collection or a blocking wait.
fn run_artifact_worker(
    root: &std::path::Path,
    source: &std::path::Path,
    limit: &str,
) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_artifact-worker"))
        .arg(root)
        .args([limit, "1024", "128", "10000"])
        .stdin(fs::File::open(source).unwrap())
        .output()
        .unwrap()
}

#[test]
fn artifact_worker_commits_and_returns_exact_receipt() {
    use rakyatdata_artifacts::receipt::{RECEIPT_BYTES, matches_expected_receipt};
    use sha2::{Digest as _, Sha256};

    let input = Fixture::new();
    let source = input.0.join("input");
    fs::write(&source, b"abc").unwrap();
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let mut sha256 = [0; 32];
    sha256.copy_from_slice(&Sha256::digest(b"abc"));
    let expected = Artifact {
        sha256,
        size_bytes: 3,
    };

    for _ in 0..2 {
        let output = run_artifact_worker(&fixture.0, &source, "3");
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout.len(), RECEIPT_BYTES);
        assert!(matches_expected_receipt(&output.stdout, expected));
        let mut verified = Vec::new();
        store
            .open_verified(expected)
            .unwrap()
            .read_to_end(&mut verified)
            .unwrap();
        assert_eq!(verified, b"abc");
        fixture.assert_single_blob(expected);
    }
}

#[test]
fn artifact_worker_rejects_bad_limits_and_oversized_input_without_receipt() {
    let input = Fixture::new();
    let source = input.0.join("input");
    fs::write(&source, b"abc").unwrap();
    let fixture = Fixture::new();
    let store = fixture.store(2);

    for limit in ["+2", "-1", "18446744073709551616", "", "2"] {
        let output = run_artifact_worker(&fixture.0, &source, limit);
        assert_eq!(output.status.code(), Some(if limit == "2" { 2 } else { 1 }));
        assert!(output.stdout.is_empty());
        assert_eq!(output.stderr, b"artifact worker failed\n");
        assert_eq!(fixture.count(), 0);
    }
    assert_eq!(store.usage().unwrap(), StoreUsage::default());
    assert_eq!(fs::read(source).unwrap(), b"abc");
}

fn worker_expected() -> Artifact {
    use sha2::{Digest as _, Sha256};

    let mut sha256 = [0; 32];
    sha256.copy_from_slice(&Sha256::digest(b"abc"));
    Artifact {
        sha256,
        size_bytes: 3,
    }
}

fn worker_launcher(
    root: &std::path::Path,
    limit: u64,
) -> rakyatdata_artifacts::launcher::WorkerLauncher<'_> {
    rakyatdata_artifacts::launcher::WorkerLauncher {
        executable: std::path::Path::new(env!("CARGO_BIN_EXE_artifact-worker")),
        root,
        limits: StoreLimits {
            max_artifact_bytes: limit,
            max_store_bytes: 1024,
            max_entries: 128,
        },
    }
}

#[test]
fn launcher_accepts_only_expected_receipt_and_preserves_finalized_bytes() {
    use rakyatdata_artifacts::launcher::LaunchError;

    let input = Fixture::new();
    let source = input.0.join("input");
    fs::write(&source, b"abc").unwrap();
    let fixture = Fixture::new();
    let expected = worker_expected();
    let launcher = worker_launcher(&fixture.0, 3);
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);

    let wrong = Artifact {
        sha256: [0; 32],
        ..expected
    };
    assert!(matches!(
        launcher.store_until(fs::File::open(&source).unwrap(), wrong, deadline, cleanup),
        Err(LaunchError::Receipt)
    ));
    let store = fixture.store(3);
    assert!(store.open_verified(expected).is_ok());
    assert_eq!(
        launcher
            .store_until(
                fs::File::open(&source).unwrap(),
                expected,
                deadline,
                cleanup
            )
            .unwrap(),
        expected
    );
    fixture.assert_single_blob(expected);
}

#[test]
fn launcher_classifies_budget_integrity_and_invalid_input() {
    use rakyatdata_artifacts::launcher::{LaunchError, WorkerFailure};

    let input = Fixture::new();
    let source = input.0.join("input");
    fs::write(&source, b"abc").unwrap();
    let fixture = Fixture::new();
    let expected = worker_expected();
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let launcher = worker_launcher(&fixture.0, 2);

    assert!(matches!(
        launcher.store_until(
            fs::File::open(&source).unwrap(),
            expected,
            deadline,
            cleanup
        ),
        Err(LaunchError::Worker(WorkerFailure::Budget))
    ));
    assert_eq!(fixture.count(), 0);
    let wrong_length = Artifact {
        size_bytes: 2,
        ..expected
    };
    assert!(matches!(
        launcher.store_until(
            fs::File::open(&source).unwrap(),
            wrong_length,
            deadline,
            cleanup
        ),
        Err(LaunchError::InvalidInput)
    ));

    fs::write(fixture.0.join("unexpected"), b"retain").unwrap();
    assert!(matches!(
        launcher.store_until(
            fs::File::open(&source).unwrap(),
            expected,
            deadline,
            cleanup
        ),
        Err(LaunchError::Worker(WorkerFailure::Integrity))
    ));
    assert_eq!(fs::read(fixture.0.join("unexpected")).unwrap(), b"retain");
}

#[test]
fn launcher_rejects_expired_and_lock_blocked_operations() {
    use rakyatdata_artifacts::launcher::{LaunchError, WorkerFailure};

    let input = Fixture::new();
    let source = input.0.join("input");
    fs::write(&source, b"abc").unwrap();
    let fixture = Fixture::new();
    let store = fixture.store(3);
    let expected = worker_expected();
    let launcher = worker_launcher(&fixture.0, 3);
    let expired = Instant::now();
    assert!(matches!(
        launcher.store_until(fs::File::open(&source).unwrap(), expected, expired, expired),
        Err(LaunchError::Deadline)
    ));
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);

    let _ = store.usage().unwrap();
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.0.join(".capacity-lock"))
        .unwrap();
    lock.lock().unwrap();
    let deadline = Instant::now() + Duration::from_millis(200);
    let result = launcher.store_until(
        fs::File::open(&source).unwrap(),
        expected,
        deadline,
        deadline + Duration::from_secs(5),
    );
    drop(lock);
    assert!(matches!(
        result,
        Err(LaunchError::Deadline | LaunchError::Worker(WorkerFailure::Deadline))
    ));
    assert_eq!(store.usage().unwrap(), StoreUsage::default());
}

#[test]
fn worker_zero_budget_returns_deadline_exit_without_storage_changes() {
    let fixture = Fixture::new();
    let output = Command::new(env!("CARGO_BIN_EXE_artifact-worker"))
        .arg(&fixture.0)
        .args(["3", "1024", "128", "0"])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(3));
    assert!(output.stdout.is_empty());
    assert_eq!(output.stderr, b"artifact worker failed\n");
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
}

fn transfer_spool(
    root: &std::path::Path,
    max_bytes: u64,
    max_entries: usize,
) -> rakyatdata_artifacts::spool::TransferSpool {
    rakyatdata_artifacts::spool::TransferSpool::new(
        root,
        StoreLimits {
            max_artifact_bytes: 3,
            max_store_bytes: max_bytes,
            max_entries,
        },
    )
    .unwrap()
}

#[test]
fn spool_admission_counts_retained_transfers_and_entry_budget() {
    let fixture = Fixture::new();
    let spool = transfer_spool(&fixture.0, 5, 2);
    let deadline = Instant::now() + Duration::from_secs(10);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    assert_eq!(prepared.artifact(), worker_expected());
    drop(prepared);
    assert!(matches!(
        spool.prepare_until(&b"abc"[..], deadline),
        Err(StoreError::Budget)
    ));
    assert_eq!(
        spool.usage_until(deadline).unwrap(),
        StoreUsage {
            payload_bytes: 3,
            entries: 2,
        }
    );
    assert!(matches!(
        spool.prepare_until(&b""[..], deadline),
        Err(StoreError::Budget)
    ));
    let reduced = transfer_spool(&fixture.0, 1, 1);
    assert_eq!(
        reduced.usage_until(deadline).unwrap(),
        spool.usage_until(deadline).unwrap()
    );
    assert!(matches!(
        reduced.prepare_until(&b""[..], deadline),
        Err(StoreError::Budget)
    ));
}

#[test]
fn spool_retains_interrupted_input_and_rejects_invalid_inventory() {
    let fixture = Fixture::new();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let deadline = Instant::now() + Duration::from_secs(10);
    struct InterruptedInput;

    impl Read for InterruptedInput {
        fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("simulated transfer failure"))
        }
    }

    let failure = io::repeat(0).take(2).chain(InterruptedInput);
    assert!(matches!(
        spool.prepare_until(failure, deadline),
        Err(StoreError::Io(_))
    ));
    assert_eq!(
        spool.usage_until(deadline).unwrap(),
        StoreUsage {
            payload_bytes: 2,
            entries: 1,
        }
    );
    fs::write(fixture.0.join("unexpected"), b"retain").unwrap();
    assert!(matches!(
        spool.usage_until(deadline),
        Err(StoreError::Integrity)
    ));
    assert_eq!(fs::read(fixture.0.join("unexpected")).unwrap(), b"retain");
}

#[test]
fn spool_deadline_and_symlink_inventory_fail_closed() {
    let fixture = Fixture::new();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let expired = Instant::now();
    assert!(matches!(
        spool.prepare_until(&b"abc"[..], expired),
        Err(StoreError::Deadline)
    ));
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
    let outside = Fixture::new();
    let target = outside.0.join("outside");
    fs::write(&target, b"retain").unwrap();
    symlink(&target, fixture.0.join(".stage-1-0")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    assert!(matches!(
        spool.prepare_until(&b"abc"[..], deadline),
        Err(StoreError::Integrity)
    ));
    assert_eq!(fs::read(target).unwrap(), b"retain");
}

#[test]
fn spool_worker_handoff_and_explicit_release_preserve_artifact() {
    let fixture = Fixture::new();
    let destination = Fixture::new();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let launcher = worker_launcher(&destination.0, 3);
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    let completed = prepared.launch_until(&launcher, deadline, cleanup).unwrap();
    assert_eq!(completed.artifact(), worker_expected());
    assert_eq!(
        spool.usage_until(deadline).unwrap(),
        StoreUsage {
            payload_bytes: 3,
            entries: 1,
        }
    );
    assert_eq!(
        completed.release_until(deadline).unwrap(),
        worker_expected()
    );
    assert_eq!(spool.usage_until(deadline).unwrap(), StoreUsage::default());
    assert!(
        destination
            .store(3)
            .open_verified(worker_expected())
            .is_ok()
    );
}

#[test]
fn spool_failed_launch_and_overlapping_roots_retain_capacity() {
    use rakyatdata_artifacts::launcher::{LaunchError, WorkerFailure};

    let fixture = Fixture::new();
    let destination = Fixture::new();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let launcher = worker_launcher(&destination.0, 2);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    assert!(matches!(
        prepared.launch_until(&launcher, deadline, cleanup),
        Err(LaunchError::Worker(WorkerFailure::Budget))
    ));
    let launcher = worker_launcher(&fixture.0, 3);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    assert!(matches!(
        prepared.launch_until(&launcher, deadline, cleanup),
        Err(LaunchError::InvalidInput)
    ));
    assert_eq!(
        spool.usage_until(deadline).unwrap(),
        StoreUsage {
            payload_bytes: 6,
            entries: 2,
        }
    );
}

#[test]
fn spool_serializes_concurrent_admission() {
    let fixture = Fixture::new();
    let spool = transfer_spool(&fixture.0, 3, 2);
    let deadline = Instant::now() + Duration::from_secs(10);
    let (first, second) = thread::scope(|scope| {
        let first = scope.spawn(|| spool.prepare_until(&b"abc"[..], deadline));
        let second = scope.spawn(|| spool.prepare_until(&b"abc"[..], deadline));
        (first.join().unwrap(), second.join().unwrap())
    });
    assert!(matches!(
        (&first, &second),
        (Ok(_), Err(StoreError::Budget)) | (Err(StoreError::Budget), Ok(_))
    ));
    drop((first, second));
    assert_eq!(
        spool.usage_until(deadline).unwrap(),
        StoreUsage {
            payload_bytes: 3,
            entries: 2,
        }
    );
}

#[test]
fn spool_cleanup_rejects_replaced_file() {
    let fixture = Fixture::new();
    let destination = Fixture::new();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let launcher = worker_launcher(&destination.0, 3);
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    let completed = prepared.launch_until(&launcher, deadline, cleanup).unwrap();
    let path = fs::read_dir(&fixture.0)
        .unwrap()
        .map(|entry| entry.unwrap())
        .find(|entry| entry.file_name().to_string_lossy().starts_with(".stage-"))
        .unwrap()
        .path();
    let outside = Fixture::new();
    let moved = outside.0.join("original");
    fs::rename(&path, &moved).unwrap();
    symlink(&moved, &path).unwrap();
    let failure = completed.release_until(deadline).unwrap_err();
    assert!(matches!(failure.error(), StoreError::Integrity));
    assert!(failure.into_retry().is_some());
    assert!(
        fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read(moved).unwrap(), b"abc");
    assert!(
        destination
            .store(3)
            .open_verified(worker_expected())
            .is_ok()
    );
}

#[test]
fn spool_release_failure_before_unlink_returns_retry_token() {
    let fixture = Fixture::new();
    let destination = Fixture::new();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let launcher = worker_launcher(&destination.0, 3);
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    let completed = prepared.launch_until(&launcher, deadline, cleanup).unwrap();
    let failure = completed.release_until(Instant::now()).unwrap_err();
    assert!(matches!(failure.error(), StoreError::Deadline));
    let completed = failure.into_retry().expect("no unlink was attempted");
    assert_eq!(spool.usage_until(deadline).unwrap().entries, 1);
    assert_eq!(
        completed.release_until(deadline).unwrap(),
        worker_expected()
    );
    assert_eq!(spool.usage_until(deadline).unwrap(), StoreUsage::default());
}

#[test]
fn spool_release_rejects_extra_hard_link_and_changed_mode() {
    let fixture = Fixture::new();
    let destination = Fixture::new();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let launcher = worker_launcher(&destination.0, 3);
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    let completed = prepared.launch_until(&launcher, deadline, cleanup).unwrap();
    let path = fs::read_dir(&fixture.0)
        .unwrap()
        .map(|entry| entry.unwrap())
        .find(|entry| entry.file_name().to_string_lossy().starts_with(".stage-"))
        .unwrap()
        .path();
    let outside = Fixture::new();
    let link = outside.0.join("alias");
    fs::hard_link(&path, &link).unwrap();
    let failure = completed.release_until(deadline).unwrap_err();
    assert!(matches!(failure.error(), StoreError::Integrity));
    let completed = failure.into_retry().unwrap();
    assert!(path.exists());
    fs::remove_file(&link).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let failure = completed.release_until(deadline).unwrap_err();
    assert!(matches!(failure.error(), StoreError::Integrity));
    assert!(path.exists());
}

#[test]
fn spool_launch_rejects_nested_roots_in_both_directions() {
    use rakyatdata_artifacts::launcher::LaunchError;

    let fixture = Fixture::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let spool = transfer_spool(&fixture.0, 12, 4);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    // Created afterwards: the spool rejects any non-transfer entry.
    let inner = fixture.0.join("inner");
    fs::create_dir(&inner).unwrap();
    fs::set_permissions(&inner, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(matches!(
        prepared.launch_until(&worker_launcher(&inner, 3), deadline, cleanup),
        Err(LaunchError::InvalidInput)
    ));
    let nested = transfer_spool(&inner, 12, 4);
    let prepared = nested.prepare_until(&b"abc"[..], deadline).unwrap();
    assert!(matches!(
        prepared.launch_until(&worker_launcher(&fixture.0, 3), deadline, cleanup),
        Err(LaunchError::InvalidInput)
    ));
}

#[test]
fn spool_launch_rejects_symlink_destination_root() {
    use rakyatdata_artifacts::launcher::LaunchError;

    let fixture = Fixture::new();
    let destination = Fixture::new();
    let outside = Fixture::new();
    let link = outside.0.join("link");
    symlink(&destination.0, &link).unwrap();
    let spool = transfer_spool(&fixture.0, 12, 4);
    let deadline = Instant::now() + Duration::from_secs(10);
    let cleanup = deadline + Duration::from_secs(5);
    let prepared = spool.prepare_until(&b"abc"[..], deadline).unwrap();
    assert!(matches!(
        prepared.launch_until(&worker_launcher(&link, 3), deadline, cleanup),
        Err(LaunchError::InvalidInput)
    ));
    assert_eq!(fs::read_dir(&destination.0).unwrap().count(), 0);
}

fn spool_names(root: &std::path::Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

#[test]
fn spool_reconciliation_classifies_by_evidence_and_changes_nothing() {
    use rakyatdata_artifacts::spool::SpoolEntryClass::{Incomplete, Malformed, Sealed, Unexpected};

    let fixture = Fixture::new();
    let spool = transfer_spool(&fixture.0, 64, 16);
    let deadline = Instant::now() + Duration::from_secs(10);
    assert!(spool.reconcile_until(8, deadline).unwrap().complete);

    drop(spool.prepare_until(&b"abc"[..], deadline).unwrap());
    let sealed_name = spool_names(&fixture.0)
        .into_iter()
        .find(|name| name.starts_with(".stage-"))
        .unwrap();
    struct Failing;
    impl Read for Failing {
        fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("simulated transfer failure"))
        }
    }
    assert!(
        spool
            .prepare_until(io::repeat(1).take(2).chain(Failing), deadline)
            .is_err()
    );
    let root = &fixture.0;
    let incomplete_name = spool_names(root)
        .into_iter()
        .find(|name| name.starts_with(".stage-") && *name != sealed_name)
        .unwrap();
    symlink("/nonexistent", root.join(".stage-1-1")).unwrap();
    fs::create_dir(root.join(".stage-1-2")).unwrap();
    fs::write(root.join(".stage-1-3"), b"xyz").unwrap();
    fs::set_permissions(root.join(".stage-1-3"), fs::Permissions::from_mode(0o644)).unwrap();
    fs::write(root.join(".stage-1-4"), b"hl").unwrap();
    fs::hard_link(root.join(".stage-1-4"), root.join(".stage-1-5")).unwrap();
    // The workspace forbids unsafe code, so create the FIFO with mkfifo(1).
    assert!(
        Command::new("mkfifo")
            .arg(root.join(".stage-1-6"))
            .status()
            .unwrap()
            .success()
    );
    fs::write(root.join("foreign.txt"), b"keep").unwrap();
    fs::create_dir(root.join("foreign-dir")).unwrap();

    let before = spool_names(root);
    let report = spool.reconcile_until(64, deadline).unwrap();
    assert!(report.complete);
    assert_eq!(spool_names(root), before);
    let expected = [
        (sealed_name.as_str(), Sealed, 3),
        (incomplete_name.as_str(), Incomplete, 2),
        (".stage-1-1", Malformed, 0),
        (".stage-1-2", Malformed, 0),
        (".stage-1-3", Malformed, 3),
        (".stage-1-4", Malformed, 2),
        (".stage-1-5", Malformed, 2),
        (".stage-1-6", Malformed, 0),
        ("foreign-dir", Unexpected, 0),
        ("foreign.txt", Unexpected, 4),
    ];
    for (name, class, size) in expected {
        let entry = report
            .entries
            .iter()
            .find(|entry| entry.name == name)
            .unwrap();
        assert_eq!((entry.class, entry.size_bytes), (class, size), "{name}");
    }

    assert_eq!(report.count(Incomplete), 1);
    assert_eq!(report.count(Malformed), 6);
    assert_eq!(report.count(Unexpected), 2);
    let sealed = report.entries.iter().find(|e| e.class == Sealed).unwrap();
    assert_eq!(sealed.size_bytes, 3);
    let incomplete = report
        .entries
        .iter()
        .find(|e| e.class == Incomplete)
        .unwrap();
    assert_eq!(incomplete.size_bytes, 2);
    assert!(report.entries.windows(2).all(|w| w[0].name < w[1].name));
    assert_eq!(fs::read(root.join("foreign.txt")).unwrap(), b"keep");

    // Distinct non-UTF-8 names stay distinct and are never stage names.
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};
    for bytes in [
        &b"bad-\xff"[..],
        &b"bad-\xfe"[..],
        "bad-\u{fffd}".as_bytes(),
    ] {
        fs::write(root.join(OsStr::from_bytes(bytes)), b"x").unwrap();
    }
    let report = spool.reconcile_until(64, deadline).unwrap();
    let raw: Vec<_> = report
        .entries
        .iter()
        .filter(|entry| entry.name.as_bytes().starts_with(b"bad-"))
        .collect();
    assert_eq!(raw.len(), 3);
    assert!(raw.iter().all(|entry| entry.class == Unexpected));
    assert!(raw.windows(2).all(|w| w[0].name < w[1].name));
}

#[test]
fn spool_reconciliation_reports_incomplete_scan_at_visit_limit() {
    let fixture = Fixture::new();
    let spool = transfer_spool(&fixture.0, 64, 16);
    let deadline = Instant::now() + Duration::from_secs(10);
    for _ in 0..3 {
        drop(spool.prepare_until(&b"a"[..], deadline).unwrap());
    }
    let exact = spool.reconcile_until(3, deadline).unwrap();
    assert!(exact.complete);
    assert_eq!(exact.entries.len(), 3);
    let limited = spool.reconcile_until(2, deadline).unwrap();
    assert!(!limited.complete);
    assert_eq!(limited.entries.len(), 2);
    assert!(!spool.reconcile_until(0, deadline).unwrap().complete);
}

#[test]
fn spool_reconciliation_honors_deadline_and_lock_contention() {
    let fixture = Fixture::new();
    let spool = transfer_spool(&fixture.0, 64, 16);
    assert!(matches!(
        spool.reconcile_until(8, Instant::now()),
        Err(StoreError::Deadline)
    ));
    // The first successful call creates the private lock file.
    assert!(
        spool
            .reconcile_until(8, Instant::now() + Duration::from_secs(5))
            .unwrap()
            .complete
    );
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(fixture.0.join(".capacity-lock"))
        .unwrap();
    lock.lock().unwrap();
    assert!(matches!(
        spool.reconcile_until(8, Instant::now() + Duration::from_millis(100)),
        Err(StoreError::Deadline)
    ));
    drop(lock);
    assert!(
        spool
            .reconcile_until(8, Instant::now() + Duration::from_secs(5))
            .is_ok()
    );
}

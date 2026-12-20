//! Process-crash tests at actual artifact finalization boundaries.
//!
//! This module and every checkpoint call are excluded from non-test builds.

use std::{
    cell::Cell,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Read},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt},
        process::ExitStatusExt,
    },
    path::PathBuf,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use sha2::{Digest as _, Sha256};

use super::{Artifact, LOCK_NAME, LocalArtifactStore, StoreError, StoreLimits, StoreUsage};
use crate::test_support::{Fixture, TestChild};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Boundary {
    StageSynced,
    LinkInstalled,
    ShardSynced,
    StageRemoved,
    RootSynced,
}

const BOUNDARIES: [Boundary; 5] = [
    Boundary::StageSynced,
    Boundary::LinkInstalled,
    Boundary::ShardSynced,
    Boundary::StageRemoved,
    Boundary::RootSynced,
];

const LIMITS: StoreLimits = StoreLimits {
    max_artifact_bytes: 3,
    max_store_bytes: 12,
    max_entries: 128,
};

thread_local! {
    static TARGET: Cell<Option<Boundary>> = const { Cell::new(None) };
}

impl Boundary {
    fn name(self) -> &'static str {
        match self {
            Self::StageSynced => "stage-synced",
            Self::LinkInstalled => "link-installed",
            Self::ShardSynced => "shard-synced",
            Self::StageRemoved => "stage-removed",
            Self::RootSynced => "root-synced",
        }
    }

    fn expected_usage(self) -> StoreUsage {
        match self {
            Self::StageSynced => StoreUsage {
                payload_bytes: 6,
                entries: 3,
            },
            Self::LinkInstalled | Self::ShardSynced => StoreUsage {
                payload_bytes: 9,
                entries: 5,
            },
            Self::StageRemoved | Self::RootSynced => StoreUsage {
                payload_bytes: 6,
                entries: 4,
            },
        }
    }

    fn has_stage(self) -> bool {
        matches!(
            self,
            Self::StageSynced | Self::LinkInstalled | Self::ShardSynced
        )
    }
}

// Only the explicitly invoked child arms a checkpoint, on its own thread.
// Create the signal outside the artifact inventory, then block before put
// can proceed to the next filesystem operation or return a receipt.
pub(super) fn pause_at(boundary: Boundary) {
    if TARGET.get() != Some(boundary) {
        return;
    }
    let fixture = PathBuf::from(std::env::var_os("RAKYATDATA_FINALIZATION_FIXTURE").unwrap());
    File::create(fixture.join("checkpoint")).unwrap();
    let mut signal = [0];
    io::stdin().read_exact(&mut signal).unwrap();
    panic!("finalization fixture unexpectedly released");
}

#[test]
#[ignore = "subprocess helper invoked by finalization_crash_boundaries"]
fn finalization_child() {
    let Some(fixture) = std::env::var_os("RAKYATDATA_FINALIZATION_FIXTURE") else {
        return;
    };
    let name = std::env::var("RAKYATDATA_FINALIZATION_BOUNDARY").unwrap();
    let boundary = BOUNDARIES
        .into_iter()
        .find(|boundary| boundary.name() == name)
        .expect("valid finalization boundary");
    let root = PathBuf::from(fixture).join("store");
    let store = LocalArtifactStore::new(&root, LIMITS).unwrap();
    TARGET.set(Some(boundary));
    let result = store.put(&b"abc"[..]);
    panic!("child returned a receipt before termination: {result:?}");
}

#[test]
fn finalization_crash_boundaries() {
    let mut digest = [0; 32];
    digest.copy_from_slice(&Sha256::digest(b"abc"));
    let candidate = Artifact {
        sha256: digest,
        size_bytes: 3,
    };
    for boundary in BOUNDARIES {
        let fixture = Fixture::new();
        let root = fixture.0.join("store");
        DirBuilder::new().mode(0o700).create(&root).unwrap();
        let store = LocalArtifactStore::new(&root, LIMITS).unwrap();
        let old = store.put(&b"old"[..]).unwrap();

        let mut child = TestChild(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "crash_tests::finalization_child"])
                .env("RAKYATDATA_FINALIZATION_FIXTURE", &fixture.0)
                .env("RAKYATDATA_FINALIZATION_BOUNDARY", boundary.name())
                .stdin(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let pid = child.0.id();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !fixture.0.join("checkpoint").exists() {
            assert!(child.0.try_wait().unwrap().is_none(), "{boundary:?}");
            assert!(
                Instant::now() < deadline,
                "checkpoint deadline: {boundary:?}"
            );
            thread::sleep(Duration::from_millis(10));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(LOCK_NAME))
            .unwrap();
        assert!(matches!(
            lock.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(libc::SIGKILL));
        lock.try_lock().expect("writer lock released after SIGKILL");
        drop(lock);

        let reopened = LocalArtifactStore::new(&root, LIMITS).unwrap();
        let before = reopened.usage().unwrap();
        assert_eq!(before, boundary.expected_usage(), "{boundary:?}");
        assert!(reopened.open_verified(old).is_ok());
        let prefix = format!(".stage-{pid}-");
        let stages: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .map(|entry| entry.unwrap())
            .filter(|entry| entry.file_name().to_string_lossy().starts_with(&prefix))
            .map(|entry| entry.path())
            .collect();
        assert_eq!(stages.len(), if boundary.has_stage() { 1 } else { 0 });
        for stage in &stages {
            assert_eq!(fs::read(stage).unwrap(), b"abc");
        }
        if boundary == Boundary::StageSynced {
            assert!(matches!(
                reopened.open_verified(candidate),
                Err(StoreError::Io(error)) if error.kind() == io::ErrorKind::NotFound
            ));
        } else {
            let blob = reopened.open_verified(candidate).unwrap();
            let blob_metadata = blob.metadata().unwrap();
            for stage in &stages {
                let stage_metadata = fs::metadata(stage).unwrap();
                assert_eq!(stage_metadata.dev(), blob_metadata.dev());
                assert_eq!(stage_metadata.ino(), blob_metadata.ino());
            }
        }

        assert_eq!(reopened.put(&b"abc"[..]).unwrap(), candidate);
        assert!(reopened.open_verified(candidate).is_ok());
        assert!(reopened.open_verified(old).is_ok());
        let after = reopened.usage().unwrap();
        let expected = if boundary == Boundary::StageSynced {
            StoreUsage {
                payload_bytes: 9,
                entries: 5,
            }
        } else {
            before
        };
        assert_eq!(after, expected, "{boundary:?}");
        for stage in stages {
            assert_eq!(fs::read(stage).unwrap(), b"abc");
        }
    }
}

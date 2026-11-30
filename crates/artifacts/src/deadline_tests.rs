//! Direct deadline and streaming regressions for the private storage helpers.

use std::{
    io::{self, Write},
    time::{Duration, Instant},
};

use super::{LocalArtifactStore, StoreError, StoreLimits, copy_hash};
use crate::test_support::Fixture;

#[test]
fn expired_inventory_scan_never_returns_partial_usage() {
    let fixture = Fixture::new();
    let store = LocalArtifactStore::new(
        &fixture.0,
        StoreLimits {
            max_artifact_bytes: 3,
            max_store_bytes: 9,
            max_entries: 128,
        },
    )
    .unwrap();
    store.put(&b"abc"[..]).unwrap();
    let _lock = store
        .writer_lock(Instant::now() + Duration::from_secs(5))
        .unwrap();
    let expired = Instant::now();
    for enforce in [true, false] {
        assert!(matches!(
            store.scan(enforce, expired),
            Err(StoreError::Deadline)
        ));
    }
}

#[test]
fn partial_and_interrupted_writes_preserve_exact_bytes() {
    struct PartialWriter {
        bytes: Vec<u8>,
        interrupted: bool,
    }

    impl Write for PartialWriter {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            if !self.interrupted {
                self.interrupted = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            self.bytes.push(input[0]);
            Ok(1)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut output = PartialWriter {
        bytes: Vec::new(),
        interrupted: false,
    };
    let artifact = copy_hash(
        &mut &b"abc"[..],
        &mut output,
        3,
        Instant::now() + Duration::from_secs(5),
    )
    .unwrap();
    assert!(output.interrupted);
    assert_eq!(output.bytes, b"abc");
    assert_eq!(artifact.size_bytes, 3);
    assert_eq!(
        rakyatdata_core::fingerprint::hex_digest(&artifact.sha256),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn interrupted_writes_cannot_retry_forever() {
    struct InterruptedWriter;

    impl Write for InterruptedWriter {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::Interrupted.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    assert!(matches!(
        copy_hash(
            &mut &b"abc"[..],
            &mut InterruptedWriter,
            3,
            Instant::now() + Duration::from_millis(30),
        ),
        Err(StoreError::Deadline)
    ));
}

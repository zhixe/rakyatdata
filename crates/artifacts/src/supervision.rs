//! Bounded polling and termination of a single, directly owned worker process.
//!
//! This is a DEV supervision primitive, not a process sandbox or storage
//! receipt protocol. No descendant processes or undrained output pipes are
//! permitted. The caller owns the child and is responsible for quarantining
//! an operation until termination is confirmed.

use std::{
    io,
    process::{Child, ExitStatus},
    thread,
    time::{Duration, Instant},
};

const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Result of supervising one directly owned worker.
#[derive(Debug)]
#[must_use = "inspect the worker outcome before retrying or publishing"]
pub enum SupervisionOutcome {
    /// Exit observed before the execution deadline; check the exit status.
    Exited(ExitStatus),
    /// The execution deadline elapsed, and the child was reaped.
    ///
    /// Even a successful exit in this state must not authorize publication.
    Deadline(ExitStatus),
    /// Exit could not be confirmed within the cleanup budget or due to an OS error.
    ///
    /// The caller retains the child handle and must not retry or publish until
    /// the worker has been reaped and retained storage reconciled.
    Unreaped {
        /// OS error if observation or termination failed.
        cause: Option<io::Error>,
    },
}

fn poll_delay(deadline: Instant) {
    let remaining = deadline.saturating_duration_since(Instant::now());
    thread::sleep(POLL_INTERVAL.min(remaining));
}

/// Poll a directly owned child until exit or an absolute monotonic deadline.
///
/// On expiry request termination and poll for reaping until a separate
/// absolute cleanup deadline. Always attempt termination and one exit
/// observation, even if the cleanup deadline has already elapsed.
/// Never call blocking `Child::wait` here. The caller retains the handle on
/// every outcome; no other thread or process may reap or signal the child.
/// Launch must be separately bounded and trusted; this does not supervise
/// descendants, drain pipes, validate a receipt or bound kernel syscalls.
/// An uninterruptible kernel wait can delay termination indefinitely.
pub fn supervise_until(
    child: &mut Child,
    deadline: Instant,
    cleanup_deadline: Instant,
) -> SupervisionOutcome {
    loop {
        if Instant::now() >= deadline {
            break;
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                return if Instant::now() < deadline {
                    SupervisionOutcome::Exited(status)
                } else {
                    SupervisionOutcome::Deadline(status)
                };
            }
            Ok(None) => poll_delay(deadline),
            Err(error) => return SupervisionOutcome::Unreaped { cause: Some(error) },
        }
    }

    // Avoid signaling an already reaped child. A child may also exit between
    // this observation and kill; in that case a subsequent poll can reap it.
    match child.try_wait() {
        Ok(Some(status)) => return SupervisionOutcome::Deadline(status),
        Ok(None) => {}
        Err(error) => return SupervisionOutcome::Unreaped { cause: Some(error) },
    }
    let kill_error = child.kill().err();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return SupervisionOutcome::Deadline(status),
            Err(error) => return SupervisionOutcome::Unreaped { cause: Some(error) },
            Ok(None) if kill_error.is_some() || Instant::now() >= cleanup_deadline => {
                return SupervisionOutcome::Unreaped { cause: kill_error };
            }
            Ok(None) => poll_delay(cleanup_deadline),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, OpenOptions},
        io::{self, Write},
        os::unix::process::ExitStatusExt,
        path::PathBuf,
        process::{Command, Stdio},
    };

    use super::*;
    use crate::{
        LOCK_NAME, LocalArtifactStore, StoreLimits, StoreUsage,
        test_support::{Fixture, TestChild},
    };

    const LIMITS: StoreLimits = StoreLimits {
        max_artifact_bytes: 3,
        max_store_bytes: 12,
        max_entries: 128,
    };

    #[test]
    #[ignore = "subprocess helper invoked by supervision tests"]
    fn worker_child() {
        let Ok(mode) = std::env::var("RAKYATDATA_SUPERVISION_MODE") else {
            return;
        };
        match mode.as_str() {
            "success" => {}
            "failure" => std::process::exit(7),
            "storage" => {
                let root = PathBuf::from(std::env::var_os("RAKYATDATA_SUPERVISION_ROOT").unwrap());
                let store = LocalArtifactStore::new(&root, LIMITS).unwrap();
                let result = store.put(io::stdin().lock());
                panic!("blocked storage worker unexpectedly returned: {result:?}");
            }
            _ => panic!("invalid synthetic worker mode"),
        }
    }

    fn spawn_worker(mode: &str, fixture: &Fixture) -> TestChild {
        TestChild(
            Command::new(std::env::current_exe().unwrap())
                .args(["--ignored", "--exact", "supervision::tests::worker_child"])
                .env("RAKYATDATA_SUPERVISION_MODE", mode)
                .env("RAKYATDATA_SUPERVISION_ROOT", &fixture.0)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    #[test]
    fn observes_success_and_nonzero_exit() {
        let fixture = Fixture::new();
        for (mode, code) in [("success", 0), ("failure", 7)] {
            let mut child = spawn_worker(mode, &fixture);
            let deadline = Instant::now() + Duration::from_secs(10);
            let result = supervise_until(&mut child.0, deadline, deadline + Duration::from_secs(5));
            assert!(
                matches!(result, SupervisionOutcome::Exited(status) if status.code() == Some(code))
            );
            assert!(child.0.try_wait().unwrap().is_some());
        }
    }

    #[test]
    fn expired_deadline_rejects_even_a_successful_exit() {
        let fixture = Fixture::new();
        let mut child = spawn_worker("success", &fixture);
        assert!(child.0.wait().unwrap().success());
        let deadline = Instant::now();
        let result = supervise_until(&mut child.0, deadline, deadline);
        assert!(matches!(result, SupervisionOutcome::Deadline(status) if status.success()));
    }

    #[test]
    fn terminates_blocked_storage_writer_and_preserves_stage() {
        let fixture = Fixture::new();
        let store = LocalArtifactStore::new(&fixture.0, LIMITS).unwrap();
        let previous = store.put(&b"old"[..]).unwrap();
        let mut child = spawn_worker("storage", &fixture);
        child.0.stdin.as_mut().unwrap().write_all(b"abc").unwrap();
        let prefix = format!(".stage-{}-", child.0.id());
        let ready_deadline = Instant::now() + Duration::from_secs(10);
        let stage = loop {
            let found = fs::read_dir(&fixture.0)
                .unwrap()
                .map(|entry| entry.unwrap())
                .find(|entry| {
                    entry.file_name().to_string_lossy().starts_with(&prefix)
                        && entry.metadata().unwrap().len() == 3
                });
            if let Some(entry) = found {
                break entry.path();
            }
            assert!(child.0.try_wait().unwrap().is_none());
            assert!(Instant::now() < ready_deadline);
            thread::sleep(POLL_INTERVAL);
        };

        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .open(fixture.0.join(LOCK_NAME))
            .unwrap();
        assert!(matches!(
            lock.try_lock(),
            Err(fs::TryLockError::WouldBlock)
        ));
        // Keep stdin open so the worker remains blocked in the next read.
        let deadline = Instant::now() + Duration::from_millis(30);
        let result = supervise_until(&mut child.0, deadline, deadline + Duration::from_secs(5));
        assert!(
            matches!(result, SupervisionOutcome::Deadline(status) if status.signal() == Some(libc::SIGKILL))
        );
        assert!(child.0.try_wait().unwrap().is_some());
        lock.try_lock().expect("writer lock released after termination");
        drop(lock);

        assert_eq!(fs::read(&stage).unwrap(), b"abc");
        assert_eq!(
            store.usage().unwrap(),
            StoreUsage {
                payload_bytes: 6,
                entries: 3,
            }
        );
        assert!(store.open_verified(previous).is_ok());
        let candidate = store.put(&b"abc"[..]).unwrap();
        assert!(store.open_verified(candidate).is_ok());
        assert_eq!(fs::read(stage).unwrap(), b"abc");
    }
}

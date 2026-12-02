//! Synthetic DEV worker for storing a complete, privately spooled input.
//!
//! The trusted launcher supplies root, admission limits and remaining
//! milliseconds as arguments, input on stdin and receipt output on stdout.
//! This worker never spawns subprocesses. Direct-child supervision depends
//! on that invariant. It is not a public CLI or independent service.

#[cfg(unix)]
use std::{
    ffi::OsString,
    io::{self, Write},
    path::PathBuf,
    str::FromStr,
    time::{Duration, Instant},
};

#[cfg(unix)]
use rakyatdata_artifacts::{
    LocalArtifactStore, StoreLimits, launcher::WorkerFailure, receipt::encode_receipt,
};

#[cfg(unix)]
fn parse_limit<T: FromStr>(value: Option<OsString>) -> Result<T, WorkerFailure> {
    let value = value.ok_or(WorkerFailure::Other)?;
    let text = value.to_str().ok_or(WorkerFailure::Other)?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(WorkerFailure::Other);
    }
    text.parse().map_err(|_| WorkerFailure::Other)
}

#[cfg(unix)]
fn run() -> Result<(), WorkerFailure> {
    let started = Instant::now();
    let mut args = std::env::args_os().skip(1);
    let root = PathBuf::from(args.next().ok_or(WorkerFailure::Other)?);
    let limits = StoreLimits {
        max_artifact_bytes: parse_limit(args.next())?,
        max_store_bytes: parse_limit(args.next())?,
        max_entries: parse_limit(args.next())?,
    };
    let millis: u64 = parse_limit(args.next())?;
    if args.next().is_some() || !root.is_absolute() {
        return Err(WorkerFailure::Other);
    }
    let deadline = started
        .checked_add(Duration::from_millis(millis))
        .ok_or(WorkerFailure::Other)?;
    if Instant::now() >= deadline {
        return Err(WorkerFailure::Deadline);
    }

    let store = LocalArtifactStore::new(&root, limits)?;
    let receipt = store.put_until(io::stdin().lock(), deadline)?;
    let mut output = io::stdout().lock();
    output
        .write_all(&encode_receipt(receipt))
        .map_err(|_| WorkerFailure::Other)?;
    output.flush().map_err(|_| WorkerFailure::Other)
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            // Never expose input data, paths or raw OS diagnostics.
            eprintln!("artifact worker failed");
            std::process::ExitCode::from(error.code())
        }
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("artifact worker requires Unix");
    std::process::ExitCode::FAILURE
}

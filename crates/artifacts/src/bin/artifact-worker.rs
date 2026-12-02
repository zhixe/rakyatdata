//! Synthetic DEV worker for storing a complete, privately spooled input.
//!
//! The trusted launcher supplies root and admission limits as arguments,
//! input bytes on stdin and a bounded receipt channel on stdout. This
//! executable is not a public CLI or an independently supervised service.

#[cfg(unix)]
use std::{
    ffi::OsString,
    io::{self, Write},
    path::PathBuf,
    str::FromStr,
};

#[cfg(unix)]
use rakyatdata_artifacts::{LocalArtifactStore, StoreLimits, receipt::encode_receipt};

#[cfg(unix)]
fn parse_limit<T: FromStr>(value: Option<OsString>) -> Result<T, ()> {
    let value = value.ok_or(())?;
    let text = value.to_str().ok_or(())?;
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(());
    }
    text.parse().map_err(|_| ())
}

#[cfg(unix)]
fn run() -> Result<(), ()> {
    let mut args = std::env::args_os().skip(1);
    let root = PathBuf::from(args.next().ok_or(())?);
    let limits = StoreLimits {
        max_artifact_bytes: parse_limit(args.next())?,
        max_store_bytes: parse_limit(args.next())?,
        max_entries: parse_limit(args.next())?,
    };
    if args.next().is_some() || !root.is_absolute() {
        return Err(());
    }

    let store = LocalArtifactStore::new(&root, limits).map_err(|_| ())?;
    let receipt = store.put(io::stdin().lock()).map_err(|_| ())?;
    let mut output = io::stdout().lock();
    output.write_all(&encode_receipt(receipt)).map_err(|_| ())?;
    output.flush().map_err(|_| ())
}

#[cfg(unix)]
fn main() -> std::process::ExitCode {
    if run().is_ok() {
        std::process::ExitCode::SUCCESS
    } else {
        // Never expose input data, paths or raw OS diagnostics to the channel.
        eprintln!("artifact worker failed");
        std::process::ExitCode::FAILURE
    }
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("artifact worker requires Unix");
    std::process::ExitCode::FAILURE
}

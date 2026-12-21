use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    process::{self, ExitCode},
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use rakyatdata_sources::{
    blood_donations::DecodeLimits, blood_donations_snapshot::PreparedSnapshot,
};

use super::support::{LIMITS, read_file};

pub(super) fn run<E: std::error::Error + 'static>(
    command: &str,
    label: &str,
    prepare: impl FnOnce(Bytes, DecodeLimits) -> Result<PreparedSnapshot, E>,
) -> ExitCode {
    let result = (|| -> Result<String, Box<dyn std::error::Error>> {
        let mut args = env::args_os().skip(1);
        let (Some(input), Some(output), None) = (args.next(), args.next(), args.next()) else {
            return Err(format!("usage: {command} <input.parquet> <new-output.parquet>").into());
        };
        let candidate = prepare(read_file(Path::new(&input))?, LIMITS)?;
        let receipt =
            serde_json::to_string(&candidate.receipt).map_err(|_| "could not encode receipt")?;
        write_new_output(Path::new(&output), &candidate.normalized_parquet)?;
        Ok(receipt)
    })();
    match result {
        Ok(receipt) => {
            println!("{receipt}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{label} snapshot preparation: {error}");
            ExitCode::FAILURE
        }
    }
}

struct StagedFile(PathBuf);

impl Drop for StagedFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn write_new_output(path: &Path, bytes: &[u8]) -> Result<(), &'static str> {
    let directory = path.parent().ok_or("invalid output path")?;
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "could not name temporary output")?
        .as_nanos();
    let staging = directory.join(format!(".rakyatdata-prep-{}-{unique}.tmp", process::id()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&staging)
        .map_err(|_| "could not create temporary output")?;
    let staged = StagedFile(staging);
    let written = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);
    written.map_err(|_| "could not finish temporary output")?;
    fs::hard_link(&staged.0, path).map_err(|error| match error.kind() {
        io::ErrorKind::AlreadyExists => "output already exists",
        _ => "could not create new output file",
    })
}

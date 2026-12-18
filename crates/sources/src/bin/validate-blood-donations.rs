//! Validate an explicitly supplied local blood-donations Parquet file.

use std::{
    collections::BTreeSet,
    env,
    fs::{self, File, Metadata},
    io::Read,
    path::Path,
    process::ExitCode,
};

use bytes::Bytes;
use rakyatdata_sources::blood_donations::{DecodeError, DecodeLimits, decode_blood_donations};

const LIMITS: DecodeLimits = DecodeLimits {
    max_file_bytes: 8 * 1024 * 1024,
    max_footer_bytes: 1024 * 1024,
    max_uncompressed_bytes: 32 * 1024 * 1024,
    max_row_groups: 256,
    max_rows: 200_000,
};

fn check_file(metadata: Metadata) -> Result<(), &'static str> {
    if !metadata.is_file() {
        return Err("input must be a regular file");
    }
    if metadata.len() > LIMITS.max_file_bytes as u64 {
        return Err("input file exceeds the byte limit");
    }
    Ok(())
}

fn read_file(path: &Path) -> Result<Bytes, &'static str> {
    check_file(fs::metadata(path).map_err(|_| "could not inspect input file")?)?;
    let file = File::open(path).map_err(|_| "could not open input file")?;
    check_file(file.metadata().map_err(|_| "could not inspect open file")?)?;
    let mut bytes = Vec::new();
    file.take(LIMITS.max_file_bytes as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "could not read input file")?;
    if bytes.len() > LIMITS.max_file_bytes {
        return Err("input file exceeds the byte limit");
    }
    Ok(Bytes::from(bytes))
}

fn summary() -> Result<String, Box<dyn std::error::Error>> {
    let mut args = env::args_os().skip(1);
    let path = args
        .next()
        .filter(|_| args.next().is_none())
        .ok_or("usage: validate-blood-donations <local-parquet-file>")?;
    let rows = decode_blood_donations(read_file(Path::new(&path))?, LIMITS)?;
    let first_date = rows
        .iter()
        .map(|row| row.date)
        .min()
        .ok_or(DecodeError::Empty)?;
    let last_date = rows
        .iter()
        .map(|row| row.date)
        .max()
        .ok_or(DecodeError::Empty)?;
    let blood_types = rows
        .iter()
        .map(|row| row.blood_type)
        .collect::<BTreeSet<_>>();
    let labels: Vec<_> = blood_types
        .into_iter()
        .map(|blood_type| blood_type.as_str())
        .collect();
    Ok(format!(
        "rows={}\nfirst_date={first_date}\nlast_date={last_date}\nblood_types={}",
        rows.len(),
        labels.join(","),
    ))
}

fn main() -> ExitCode {
    match summary() {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("blood donations preflight: {error}");
            ExitCode::FAILURE
        }
    }
}

//! Validate an explicitly supplied local blood-donations Parquet file.

use std::{collections::BTreeSet, env, path::Path, process::ExitCode};

use rakyatdata_sources::blood_donations::{DecodeError, decode_blood_donations};

mod support;
use support::{LIMITS, read_file};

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

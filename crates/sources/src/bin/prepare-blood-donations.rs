//! Prepare one normalized local blood donations snapshot artifact.

use std::{env, path::Path, process::ExitCode};

use rakyatdata_sources::blood_donations_snapshot::prepare_blood_donations;

mod support;
use support::{LIMITS, read_file};
#[path = "support/output.rs"]
mod output;
use output::write_new_output;

fn prepare() -> Result<String, Box<dyn std::error::Error>> {
    let mut args = env::args_os().skip(1);
    let (Some(input), Some(output), None) = (args.next(), args.next(), args.next()) else {
        return Err("usage: prepare-blood-donations <input.parquet> <new-output.parquet>".into());
    };
    let candidate = prepare_blood_donations(read_file(Path::new(&input))?, LIMITS)?;
    let receipt =
        serde_json::to_string(&candidate.receipt).map_err(|_| "could not encode receipt")?;
    write_new_output(Path::new(&output), &candidate.normalized_parquet)?;
    Ok(receipt)
}

fn main() -> ExitCode {
    match prepare() {
        Ok(receipt) => {
            println!("{receipt}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("blood donations snapshot preparation: {error}");
            ExitCode::FAILURE
        }
    }
}

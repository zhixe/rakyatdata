//! Prepare one normalized local OpenDOSM headline CPI snapshot artifact.

use std::{env, path::Path, process::ExitCode};

use rakyatdata_sources::cpi::prepare_cpi;

#[path = "support/output.rs"]
mod output;
mod support;
use output::write_new_output;
use support::{LIMITS, read_file};

fn prepare() -> Result<String, Box<dyn std::error::Error>> {
    let mut args = env::args_os().skip(1);
    let (Some(input), Some(output), None) = (args.next(), args.next(), args.next()) else {
        return Err("usage: prepare-cpi <input.parquet> <new-output.parquet>".into());
    };
    let candidate = prepare_cpi(read_file(Path::new(&input))?, LIMITS)?;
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
            eprintln!("CPI snapshot preparation: {error}");
            ExitCode::FAILURE
        }
    }
}

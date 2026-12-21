//! Prepare one normalized local blood donations snapshot artifact.

use rakyatdata_sources::blood_donations_snapshot::prepare_blood_donations;
use std::process::ExitCode;

#[path = "support/output.rs"]
mod output;
mod support;

fn main() -> ExitCode {
    output::run(
        "prepare-blood-donations",
        "blood donations",
        prepare_blood_donations,
    )
}

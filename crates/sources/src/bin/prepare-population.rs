//! Prepare one normalized local national population snapshot artifact.

use rakyatdata_sources::dosm::prepare_population;
use std::process::ExitCode;

#[path = "support/output.rs"]
mod output;
mod support;

fn main() -> ExitCode {
    output::run("prepare-population", "population", prepare_population)
}

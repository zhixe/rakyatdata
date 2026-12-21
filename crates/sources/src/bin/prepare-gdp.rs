//! Prepare one normalized local nominal GDP snapshot artifact.

use rakyatdata_sources::dosm::prepare_gdp;
use std::process::ExitCode;

#[path = "support/output.rs"]
mod output;
mod support;

fn main() -> ExitCode {
    output::run("prepare-gdp", "GDP", prepare_gdp)
}

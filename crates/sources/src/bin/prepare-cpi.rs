//! Prepare one normalized local OpenDOSM headline CPI snapshot artifact.

use rakyatdata_sources::cpi::prepare_cpi;
use std::process::ExitCode;

#[path = "support/output.rs"]
mod output;
mod support;

fn main() -> ExitCode {
    output::run("prepare-cpi", "CPI", prepare_cpi)
}

//! `normad`: the `NormaDB` server entry point.
//!
//! This binary only parses arguments and dispatches; all behaviour lives in
//! the `normad` library so it can be tested in-process.

fn main() -> anyhow::Result<std::process::ExitCode> {
    normad::run()
}

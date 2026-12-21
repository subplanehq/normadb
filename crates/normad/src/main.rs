//! `normad`: the `NormaDB` server entry point.
//!
//! This binary only applies its glibc `malloc` settings
//! ([`normad::malloc`]), parses arguments and dispatches; all behaviour
//! lives in the `normad` library so it can be tested in-process.

fn main() -> anyhow::Result<std::process::ExitCode> {
    normad::malloc::reexec_with_tunables();
    normad::run()
}

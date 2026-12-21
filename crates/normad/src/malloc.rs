//! The glibc `malloc` settings the `normad` binary runs with.
//!
//! With its defaults glibc keeps what a burst frees: one arena per thread
//! that ever allocated, a heap trimmed only from its top, and an `mmap`
//! threshold that rises after each large free, so later large buffers land
//! in the heaps and stay there. A server that opens, writes and evicts many
//! databases then holds its peak resident set long after the memory was
//! freed. Fewer arenas, fixed thresholds and top trimming hand freed memory
//! back to the kernel instead.
//!
//! The tunables only apply at `exec`, so [`reexec_with_tunables`] replaces
//! the process with itself once, unless the environment already sets a
//! `glibc.malloc` tunable (the operator's choice wins).

use std::ffi::{OsStr, OsString};

/// The glibc tunables `normad` runs with.
pub const MALLOC_TUNABLES: &str = "glibc.malloc.arena_max=4:\
                                   glibc.malloc.trim_threshold=131072:\
                                   glibc.malloc.mmap_threshold=131072";

/// The environment variable glibc reads its tunables from.
pub const TUNABLES_ENV: &str = "GLIBC_TUNABLES";

/// The `GLIBC_TUNABLES` value to run with given the `current` one, or
/// `None` when `current` already sets a `glibc.malloc` tunable.
#[must_use]
pub fn tunables_for(current: Option<&OsStr>) -> Option<OsString> {
    let Some(current) = current.filter(|c| !c.is_empty()) else {
        return Some(OsString::from(MALLOC_TUNABLES));
    };
    if current.to_string_lossy().contains("glibc.malloc.") {
        return None;
    }
    let mut value = current.to_os_string();
    value.push(":");
    value.push(MALLOC_TUNABLES);
    Some(value)
}

/// Replaces this process with itself under [`MALLOC_TUNABLES`], keeping
/// its arguments, environment, standard streams and PID. Returns when the
/// tunables are already set or the process cannot be replaced (it then
/// runs on with glibc's defaults).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub fn reexec_with_tunables() {
    use std::os::unix::process::CommandExt as _;

    let Some(value) = tunables_for(std::env::var_os(TUNABLES_ENV).as_deref()) else {
        return;
    };
    let Ok(exe) = std::env::current_exe() else {
        return;
    };
    let mut args = std::env::args_os();
    let mut command = std::process::Command::new(exe);
    if let Some(arg0) = args.next() {
        command.arg0(arg0);
    }
    let _failed = command.args(args).env(TUNABLES_ENV, value).exec();
}

/// Nothing to tune outside glibc.
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
pub fn reexec_with_tunables() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adds_the_malloc_tunables_unless_one_is_set() {
        assert_eq!(tunables_for(None), Some(OsString::from(MALLOC_TUNABLES)));
        assert_eq!(
            tunables_for(Some(OsStr::new(""))),
            Some(OsString::from(MALLOC_TUNABLES))
        );
        assert_eq!(
            tunables_for(Some(OsStr::new("glibc.rtld.nns=8"))),
            Some(OsString::from(format!(
                "glibc.rtld.nns=8:{MALLOC_TUNABLES}"
            )))
        );
        assert_eq!(
            tunables_for(Some(OsStr::new("glibc.malloc.arena_max=8"))),
            None
        );
        assert_eq!(tunables_for(Some(OsStr::new(MALLOC_TUNABLES))), None);
    }
}

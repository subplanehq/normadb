//! The assertion-cutoff test shared by every read-context rule.

use normadb_types::{Assertion, Day};

/// Whether an assertion day passes a cutoff: always when unbounded, else
/// known and at or before it.
pub(crate) fn passes_cutoff(a: Assertion, cutoff: Option<Day>) -> bool {
    match cutoff {
        None => true,
        Some(c) => a.as_day().is_some_and(|d| d <= c),
    }
}

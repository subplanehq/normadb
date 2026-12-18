//! Kani bounded proofs for NormaDB's byte-level decoders and canonical encoders.

#[cfg(kani)]
mod arith;
#[cfg(kani)]
mod jcs;
#[cfg(kani)]
mod nrmx;
#[cfg(kani)]
mod roaring_canon;
#[cfg(kani)]
mod varint;

/// Replaces `std::fmt::format` in harnesses whose properties ignore error
/// text: formatting a message is irrelevant to them and costly for CBMC.
#[cfg(kani)]
fn format_without_text(_args: std::fmt::Arguments<'_>) -> String {
    String::new()
}

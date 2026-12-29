//! Master-side building blocks for Swarmit.

pub mod process;
pub mod schedule;
pub mod store;
pub mod writer;

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(out, "{byte:02x}").expect("writing to a String is infallible");
    }
    out
}

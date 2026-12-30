//! Scheduling, durable state and agent execution for Swarmit.

pub mod access;
pub mod agent;
pub mod artifact;
mod json;
pub mod process;
pub mod runtime;
pub mod schedule;
pub mod service;
pub mod slave;
pub mod ssh;
pub mod store;
pub mod web;
pub mod writer;

pub use json::{
    Object as ConfigObject,
    input::{Fields as JsonFields, InputError},
};

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(out, "{byte:02x}").expect("writing to a String is infallible");
    }
    out
}

/// Versioned gRPC messages, client and server generated from the shared contract.
pub mod rpc {
    tonic::include_proto!("swarmit.v1");
}

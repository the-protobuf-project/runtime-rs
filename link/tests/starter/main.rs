//! The starter in Rust (examples/starter): the host against the device over the memory
//! transport, the command line, the payload types against the descriptor set of the proto, and
//! the generated service code against the golden files of the plugin.
#![cfg(all(
    feature = "program",
    feature = "memory",
    feature = "udp",
    feature = "protobuf"
))]
#![forbid(unsafe_code)]

#[path = "../../examples/starter/acme.rs"]
mod acme;
#[allow(dead_code)]
#[path = "../../examples/starter/mod.rs"]
mod starter;

mod bounds;
mod cli;
mod golden;
mod limits;
mod memory;
mod mqtt;
mod payload;
mod repo;
mod rig;

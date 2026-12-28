//! The tests of the call tracing (feature `trace`; docs/tracing-tests.md in the Link repository):
//! the order and the fields of every scenario, the mask, the numbering, no allocation, the same
//! packets with tracing on and off.
#![cfg(feature = "trace")]

#[path = "../common/mod.rs"]
mod common;

mod hook;
mod publish;
mod rig;
mod scenarios;
mod streams;

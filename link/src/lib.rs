//! Link, a message link between devices and anything else.
//!
//! The Rust runtime of Link, written from the specification and passing the same
//! test vectors as the C, Kotlin and Go runtimes. This first package holds the two
//! layers that need no operating system:
//!
//! - [`wire`] is the byte layer: the CRC-32 trailer, COBS framing, the stream
//!   splitter, varints, the packets HELLO, DATA and ACK, and the message headers.
//!   Every parser reports the drop reason of spec section 3.6 instead of an error.
//!
//! Both layers are `no_std` with `alloc`, so they build for a device as for a
//! host. The state machine (`core`), the transports and the program layer that
//! owns a core follow.
//!
//! # Design
//!
//! See `DESIGN.md` in the crate folder for the layout, the decisions and the open
//! questions, and `docs/vector-status.md` for the state of the shared vectors.

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

extern crate alloc;

pub mod core;
pub mod error;
pub mod wire;

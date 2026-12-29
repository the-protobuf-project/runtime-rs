//! Link, a message link between devices and anything else.
//!
//! The Rust runtime of Link, written from the specification and passing the same
//! test vectors as the C, Kotlin and Go runtimes. This package holds the layers
//! that need no operating system:
//!
//! - [`wire`] is the byte layer: the CRC-32 trailer, COBS framing, the stream
//!   splitter, varints, the packets HELLO, DATA and ACK, and the message headers.
//!   Every parser reports the drop reason of spec section 3.6 instead of an error.
//! - [`core`] is the state machine of spec sections 3 to 8 and 14: no clock, no
//!   thread, no I/O. The caller drives it with `receive`, `tick` and `poll_send`, each
//!   with the time in milliseconds, and the core reports to a `Listener`.
//! - [`error`] holds the local results of the C contract and the status of a call.
//! - [`codec`] holds the `Codec` trait and the raw codec (the protobuf codec is behind `protobuf`).
//! - with the feature `trace`, the trace sites of the core (the hosted recorder, `trace`, needs `std`).
//!
//! These four build with `--no-default-features`: the crate is then `no_std` and uses `alloc`. The feature
//! `std` is on by default, and `tools/check_no_std.sh` builds both ways. The layers above need std and, but for
//! `provider`, tokio; each sits behind a cargo feature:
//!
//! - `tokio` ([`transport`]): the `Transport` trait, its facts and events.
//! - `memory` ([`memory`]): a wire of two ends with the bad link profiles of the other runtimes.
//! - `udp` ([`udp`]): UDP datagrams, connected, borrowed, or from a listener.
//! - `mqtt` ([`mqtt`]): MQTT 5 through a broker, one PUBLISH for each unit, as a device or as a host.
//! - `serial` ([`serial`]): a serial port as a byte stream, macOS, Linux and Windows.
//! - `program` ([`program`]): `connect` and `using`, the `Link` contract on a task, and
//!   the typed functions over a [`codec::Codec`].
//! - `protobuf` ([`codec::Prost`]): the protobuf codec, on the `prost` crate.
//! - `provider`: the crypto interface of security on published crates (`ring`, `curve25519-dalek`).
//! - `test-hooks`: `Core::set_send_counter`, for the vector runner; a product never enables it.
//!
//! Security (spec section 10) is in [`core`]: a core is made required with
//! [`core::Core::enable_security`], and every primitive goes through the [`core::Crypto`] trait that
//! the application supplies. The feature `provider` ([`provider`]) is one on `ring`, `curve25519-dalek`,
//! `subtle` and `zeroize`. **This design needs an independent review before a product relies on it**
//! (spec section 10); nothing here is called secure or reviewed. The other transports (CAN, MQTT,
//! Bluetooth) are not built.
//!
//! # Design
//!
//! See `DESIGN.md` in the crate folder for the layout, the decisions and the open
//! questions, and `docs/vector-status.md` for the state of the shared vectors.

#![cfg_attr(not(feature = "std"), no_std)]
// The one module with unsafe code is serial/comm_windows.rs: no other build of the crate can have any.
#![cfg_attr(not(all(windows, feature = "serial")), forbid(unsafe_code))]
#![cfg_attr(all(windows, feature = "serial"), deny(unsafe_code))]
#![warn(missing_docs)]

extern crate alloc;

pub mod codec;
pub mod core;
pub mod error;
#[cfg(feature = "memory")]
pub mod memory;
#[cfg(feature = "mqtt")]
pub mod mqtt;
#[cfg(feature = "program")]
pub mod program;
#[cfg(feature = "provider")]
pub mod provider;
#[cfg(all(feature = "serial", unix))]
pub mod serial;
#[cfg(all(feature = "trace", feature = "std"))]
pub mod trace;
#[cfg(feature = "tokio")]
pub mod transport;
#[cfg(feature = "udp")]
pub mod udp;
pub mod wire;

/// The README's Rust snippets, compiled as doctests so the guide cannot drift from the API.
#[cfg(all(
    doctest,
    feature = "program",
    feature = "udp",
    feature = "memory",
    feature = "protobuf"
))]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// The snippet of `docs/tracing.md`, compiled as a doctest.
#[cfg(all(doctest, feature = "trace", feature = "program"))]
#[doc = include_str!("../docs/tracing.md")]
pub struct TracingDoctests;

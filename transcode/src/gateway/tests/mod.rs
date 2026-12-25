//! Gateway tests: the whole pipeline, driven through `Gateway::handle`.

// Tests assert by panicking, so `unwrap` is the correct idiom here and the
// workspace lints that forbid it in library code do not apply.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    unreachable_pub
)]

#[cfg(feature = "websocket")]
mod channels;
mod fixtures;
mod pipeline;
mod query;
mod status;
mod streaming;
mod upgrade;
#[cfg(feature = "websocket")]
mod websocket;
mod wsfix;
#[cfg(feature = "websocket")]
mod wsrig;

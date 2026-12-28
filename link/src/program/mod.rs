//! The program layer: a link that a program uses with a few calls (api.md section 3).
//!
//! [`connect`] takes a transport and owns it; [`using`] takes a transport made over
//! a resource the program keeps (`Udp::using`, `Serial::using`) and never calls its
//! `close`. Both return the same type, `Arc<dyn Link>`, as in runtime-go. A task drives
//! one core and its transport; the handle only sends it commands, so every method may
//! be called from any task and a dropped future is a cancelled call.
//!
//! Payloads are bytes: the codec and the schema digest are the caller's. Streaming calls
//! (server stream, client stream, bidi) are [`Link::open_stream`] and [`Link::serve_stream`].
//! Where a Go call takes a context, a Rust call takes none: wrap the future in
//! `tokio::time::timeout`, or drop it.
//!
//! The sends that the core refuses for now wait in a queue that follows spec 7.7, "Queued
//! sends and credit": a send that waits for stream credit holds only the later sends of its
//! own call, never a send of another call; a send refused for the channel or a slot holds
//! the later sends of its channel.

mod actor;
mod cmd;
mod commands;
pub mod current;
mod exec;
mod handler;
mod hub;
mod lanes;
#[cfg(test)]
mod lanes_tests;
mod link;
mod op;
mod options;
mod registry;
mod reply;
mod route;
mod served;
mod session;
mod start;
mod stream;
#[cfg(feature = "trace")]
mod trace;
pub mod typed;

use core::fmt;
use core::time::Duration;

pub use handler::{Handler, from_fn};
pub use link::Link;
pub use options::Options;
pub use registry::{Stop, Subscription};
pub use served::{Served, StreamHandler, stream_fn};
pub use session::Session;
pub use start::{connect, connect_with, using, using_with};
pub use stream::Stream;
#[cfg(feature = "trace")]
pub use trace::TraceSink;

use crate::core::{ConfigError, SecurityError};
use crate::error::{Error, Status};

/// The deadline of a call whose method states none.
pub const DEFAULT_DEADLINE: Duration = Duration::from_secs(30);
/// The stream window of a link whose `stream_window` is 0: items a side accepts beyond
/// those it has consumed.
pub const DEFAULT_STREAM_WINDOW: usize = 4;
/// A `stream_window` that turns streaming off (0 means [`DEFAULT_STREAM_WINDOW`]).
pub const STREAM_WINDOW_OFF: usize = usize::MAX;
/// The longest deadline a call carries.
pub const MAX_DEADLINE: Duration = Duration::from_millis(2_097_151);

/// A topic: one message id on one channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Topic {
    /// The id, 32 and above and below the agreed count of names.
    pub id: u32,
    /// The channel, 1 to channels - 1.
    pub channel: usize,
    /// Publish with an acknowledgement: at most once, and exactly once if it returns `Ok`.
    pub acknowledged: bool,
}

/// A method: one request id on one channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Method {
    /// The id, 32 and above and below the agreed count of names.
    pub id: u32,
    /// The channel, 1 to channels - 1.
    pub channel: usize,
    /// The deadline of a call; zero means [`DEFAULT_DEADLINE`].
    pub deadline: Duration,
}

/// A message that came in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivery {
    /// The channel it came on.
    pub channel: usize,
    /// The topic id.
    pub id: u32,
    /// Whether the sender asked for an acknowledgement.
    pub acknowledged: bool,
    /// The payload, as sent.
    pub payload: Vec<u8>,
}

/// Why a call of the program layer failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkError {
    /// The core refused it, and sent nothing (spec section 6.7).
    Core(Error),
    /// The call ended with a status other than OK: the peer's, or the deadline's.
    Status(Status),
    /// The link is closed, or its transport ended.
    Closed,
    /// The method already has a handler.
    AlreadyServed,
    /// The settings are not usable.
    Config(ConfigError),
    /// The protection of the link was refused (spec section 10.2).
    Security(SecurityError),
    /// A value did not encode, or a payload did not decode (see `typed`).
    Codec(String),
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Core(e) => write!(f, "link: {}", e.name()),
            Self::Status(s) => write!(f, "link: call ended with status {}", s.0),
            Self::Closed => f.write_str("link: closed"),
            Self::AlreadyServed => f.write_str("link: the method already has a handler"),
            Self::Config(e) => write!(f, "link: {}", e.0),
            Self::Security(e) => e.fmt(f),
            Self::Codec(e) => write!(f, "link: codec: {e}"),
        }
    }
}

impl core::error::Error for LinkError {}

impl From<Error> for LinkError {
    fn from(e: Error) -> Self {
        Self::Core(e)
    }
}

/// What the handle sees of the link: its state and whether it has ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub(crate) state: crate::core::State,
    pub(crate) ended: bool,
}

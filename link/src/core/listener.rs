//! The application side of one link: what the core reports and what it asks.

use alloc::vec::Vec;

use super::events::{Completion, Event, Item, Message, Request};
#[cfg(feature = "trace")]
use super::trace::TraceEvent;
use crate::error::Error;

/// A call a handler wants run on the core. The core runs it as soon as the handler
/// returns, in the order queued, and tells [`Listener::on_later`] the result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// [`Core::reply`](super::Core::reply).
    Reply {
        /// The call to answer.
        call_id: u32,
        /// The status, 0 to 16.
        status: u32,
        /// The response.
        payload: Vec<u8>,
    },
    /// [`Core::publish`](super::Core::publish).
    Publish {
        /// The channel, 1 to channels - 1.
        channel: usize,
        /// The topic id.
        id: u32,
        /// An acknowledged publish.
        acknowledged: bool,
        /// The payload.
        payload: Vec<u8>,
    },
    /// [`Core::cancel`](super::Core::cancel).
    Cancel {
        /// The call to cancel.
        call_id: u32,
    },
    /// [`Core::ping`](super::Core::ping).
    Ping,
}

/// What a handler may ask of the core while it runs. A handler cannot call the
/// core, which is borrowed by the call that runs it; it queues here instead.
#[derive(Debug, Default)]
pub struct Later {
    pub(super) cmds: Vec<Command>,
}

impl Later {
    /// Queues a reply to a served call.
    pub fn reply(&mut self, call_id: u32, status: u32, payload: &[u8]) {
        self.cmds.push(Command::Reply {
            call_id,
            status,
            payload: payload.to_vec(),
        });
    }

    /// Queues a publish.
    pub fn publish(&mut self, channel: usize, id: u32, acknowledged: bool, payload: &[u8]) {
        self.cmds.push(Command::Publish {
            channel,
            id,
            acknowledged,
            payload: payload.to_vec(),
        });
    }

    /// Queues the cancel of an issued call.
    pub fn cancel(&mut self, call_id: u32) {
        self.cmds.push(Command::Cancel { call_id });
    }

    /// Queues a PING.
    pub fn ping(&mut self) {
        self.cmds.push(Command::Ping);
    }
}

/// The application side of one link. Its methods run inside the entry point that
/// caused them.
///
/// A handler returns `Ok(())`, [`Error::Busy`], [`Error::NoHandler`],
/// [`Error::UnknownId`], [`Error::Unsupported`] or [`Error::InvalidArgument`]
/// (answered MALFORMED); any other error is counted as HANDLER_BAD_RESULT and
/// answered MALFORMED (spec section 7.3).
pub trait Listener {
    /// A publish arrived.
    fn on_message(&mut self, m: &Message<'_>, later: &mut Later) -> Result<(), Error>;

    /// A call arrived; reply now (through `later`) or later (through the core).
    fn on_request(&mut self, r: &Request<'_>, later: &mut Later) -> Result<(), Error>;

    /// An ITEM or an RITEM of a streaming call arrived.
    fn on_item(&mut self, i: &Item<'_>, later: &mut Later) -> Result<(), Error>;

    /// A call, an acknowledged publish or a ping ended.
    fn on_result(&mut self, c: &Completion<'_>);

    /// A session or flow event.
    fn on_event(&mut self, e: Event);

    /// The result of a [`Command`] a handler queued.
    fn on_later(&mut self, _command: &Command, _result: Result<(), Error>) {}

    /// The nonce of the next handshake restart (spec section 8.1). The core takes
    /// care that it is not 0 and not the previous one.
    fn nonce(&mut self) -> u32;

    /// A trace event (feature `trace`, tracing-events.md). It runs inside the entry point that
    /// caused the event, with no lock of the crate held, and must not block: copy the event and
    /// return. It cannot call the core, which is borrowed by the entry point. A panic in it
    /// unwinds out of the entry point, as a panic in any other callback does.
    #[cfg(feature = "trace")]
    fn on_trace(&mut self, _e: &TraceEvent) {}

    /// The groups of events wanted, as bits of [`TraceMask`](super::TraceMask); 0, the default,
    /// means none, and then no event is built. It is read at each site.
    #[cfg(feature = "trace")]
    fn trace_mask(&self) -> u8 {
        0
    }

    /// True when a layer above the core runs the handler of a REQUEST elsewhere and reports
    /// HANDLER_BEGIN and HANDLER_END itself with [`Core::trace_handler`](super::Core::trace_handler);
    /// the core then does not bracket `on_request`. The default, false, makes the core bracket it.
    #[cfg(feature = "trace")]
    fn trace_requests_above(&self) -> bool {
        false
    }
}

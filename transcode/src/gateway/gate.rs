//! What a channel adds to the handles of a call (protocol 6.5.4).
//!
//! A call on a socket of its own writes straight into the connection's queue.
//! A call on a channel shares that queue with others and may only send while
//! the client has granted credit, so its handles go through a [`Flow`] that the
//! connection layer implements. The trait is here, and not with the channels,
//! so the handles stay free of the runtime that implements it.
#![cfg_attr(not(feature = "websocket"), allow(dead_code))]

use super::duplex::Outgoing;
use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::future::BoxFuture;
use std::fmt::Debug;

/// Whether a message may be sent now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Credit {
    /// One unit was taken.
    Granted,
    /// None is left: [`Flow::wait`] waits for the client to grant more.
    Wait,
    /// The channel has ended: nothing more may be sent.
    Ended,
}

/// The flow control of one channel.
pub(crate) trait Flow: Send + Sync + Debug {
    /// The number of the channel, which its frames carry.
    fn channel(&self) -> u32;

    /// Takes one unit of credit if there is one. The fast path of a send.
    fn credit(&self) -> Credit;

    /// Waits for credit and takes it, first come first served; `false` when the
    /// channel ended while waiting.
    fn wait(&self) -> BoxFuture<'_, bool>;

    /// Queues a frame the caller already has a place for, unless the channel
    /// ended. A frame is never queued after the status, however late a handle
    /// that outlived the call is used; `false` says it was not queued.
    fn commit(&self, queue: &mut mpsc::Sender<Outgoing>, frame: Outgoing) -> bool;

    /// The frame that tells the client what has become of the channel: `open`
    /// or `half_closed` (protocol 6.5.5). It needs no credit.
    fn state(&self, name: &str) -> Outgoing {
        let text = format!(r#"{{"channel":{},"state":"{name}"}}"#, self.channel());
        Outgoing::Text(Bytes::from(text))
    }

    /// A handler took a request message of `bytes`. Frees them, and returns the
    /// `credit` frame to write when enough were taken to grant more.
    fn taken(&self, bytes: usize) -> Option<Outgoing>;
}

//! One send of the program, from the moment it is posted until it ends.

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

use super::LinkError;
use super::cmd::Done;
use super::lanes::Queued;

/// How the end of a call reaches whoever waits for it.
pub(super) enum Fin {
    /// A call with one reply.
    Unary(oneshot::Sender<Done>),
    /// A streaming call: the RITEMs go to `items`, then the final result to `fin`.
    Stream {
        items: mpsc::Sender<Vec<u8>>,
        fin: watch::Sender<Option<Done>>,
    },
}

/// What kind of send it is, with what its caller waits on.
pub(super) enum Body {
    Publish {
        ack: bool,
        done: oneshot::Sender<Result<(), LinkError>>,
    },
    Call {
        until: Instant,
        started: oneshot::Sender<Result<u32, LinkError>>,
        fin: Fin,
    },
    Reply {
        status: u32,
    },
    Item {
        done: oneshot::Sender<Result<(), LinkError>>,
    },
    End {
        done: oneshot::Sender<Result<(), LinkError>>,
    },
    RItem {
        done: oneshot::Sender<Result<(), LinkError>>,
    },
}

/// A send. `id` is the topic or method id; for a reply, an item, an END and an RITEM it is
/// the call id.
pub(super) struct Op {
    pub(super) channel: usize,
    pub(super) id: u32,
    pub(super) payload: Vec<u8>,
    pub(super) body: Body,
    pub(super) parked: bool,
    /// For a reply: when its handler ran, to be given to the core once (feature `trace`).
    #[cfg(feature = "trace")]
    pub(super) handler: std::cell::Cell<Option<super::trace::HandlerTimes>>,
}

impl Op {
    pub(super) fn new(channel: usize, id: u32, payload: Vec<u8>, body: Body) -> Self {
        Self {
            channel,
            id,
            payload,
            body,
            parked: false,
            #[cfg(feature = "trace")]
            handler: std::cell::Cell::new(None),
        }
    }

    /// Ends the send with an error, for whoever waits for it.
    pub(super) fn fail(self, e: LinkError) {
        match self.body {
            Body::Publish { done, .. }
            | Body::Item { done }
            | Body::End { done }
            | Body::RItem { done } => drop(done.send(Err(e))),
            Body::Call { started, .. } => drop(started.send(Err(e))),
            Body::Reply { .. } => {}
        }
    }
}

impl Queued for Op {
    fn lane(&self) -> usize {
        self.channel
    }

    fn stream(&self) -> Option<(bool, u32)> {
        match self.body {
            Body::Item { .. } | Body::End { .. } => Some((false, self.id)),
            Body::RItem { .. } | Body::Reply { .. } => Some((true, self.id)),
            _ => None,
        }
    }

    fn is_reply(&self) -> bool {
        matches!(self.body, Body::Reply { .. })
    }

    fn is_call(&self) -> bool {
        matches!(self.body, Body::Call { .. })
    }

    fn gone(&self) -> bool {
        match &self.body {
            Body::Publish { done, .. }
            | Body::Item { done }
            | Body::End { done }
            | Body::RItem { done } => done.is_closed(),
            Body::Call { started, .. } => started.is_closed(),
            Body::Reply { .. } => false,
        }
    }

    fn parked(&self) -> bool {
        self.parked
    }

    fn set_parked(&mut self, on: bool) {
        self.parked = on;
    }
}

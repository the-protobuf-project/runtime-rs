//! The listener of the core in the program layer: it routes what the core reports.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::{broadcast, mpsc};

use super::Delivery;
use super::registry::{Registry, Route, lock};
#[cfg(feature = "trace")]
use super::trace::{TraceHook, stamp};
use crate::core::{Command, Completion, Event, Item, Later, Listener, Message, Request};
use crate::error::{Error, Status};

/// A call or an acknowledged publish that ended.
pub(super) struct Ready {
    pub(super) call_id: u32,
    pub(super) channel: usize,
    pub(super) status: Status,
    pub(super) payload: Vec<u8>,
}

/// A request that has a handler, to be run on a task of its own.
pub(super) struct Pending {
    pub(super) call_id: u32,
    pub(super) channel: usize,
    #[cfg(feature = "trace")]
    pub(super) id: u32,
    pub(super) deadline_ms: u32,
    pub(super) route: Route,
    pub(super) payload: Vec<u8>,
    /// The items of a streaming call, bounded by the window.
    pub(super) items: Option<mpsc::Receiver<Vec<u8>>>,
}

/// Collects what the core reports during a step; the task routes it afterwards. The
/// queues of the items of the streams are here because the core delivers an item inside
/// its own entry point.
pub(super) struct Hub {
    pub(super) reg: Arc<Mutex<Registry>>,
    pub(super) ready: Vec<Ready>,
    pub(super) pending: Vec<Pending>,
    /// The flow events of the step, for the task.
    pub(super) seen: Vec<Event>,
    pub(super) events: broadcast::Sender<Event>,
    /// The RITEMs of the streams this side issued, by call id.
    pub(super) items: HashMap<u32, mpsc::Sender<Vec<u8>>>,
    /// The ITEMs of the streams this side serves, by call id.
    pub(super) served_items: HashMap<u32, mpsc::Sender<Vec<u8>>>,
    pub(super) window: usize,
    pub(super) nonce: u32,
    /// Where the trace events go.
    #[cfg(feature = "trace")]
    pub(super) trace: Option<TraceHook>,
    /// The time a handler's task took for the edge being given to the core.
    #[cfg(feature = "trace")]
    pub(super) at: Option<std::time::Instant>,
}

impl Hub {
    /// True when the last step left something for the task to route.
    pub(super) fn dirty(&self) -> bool {
        !(self.ready.is_empty() && self.pending.is_empty() && self.seen.is_empty())
    }

    /// The next nonce: a linear congruential step from a seed taken from the clock.
    pub(super) fn nonce_value(&mut self) -> u32 {
        self.nonce = self
            .nonce
            .wrapping_mul(1_664_525)
            .wrapping_add(1_013_904_223);
        self.nonce.max(1)
    }

    /// True when the link is traced and its mask asks for the group of calls, whose events
    /// include the handler's two.
    #[cfg(feature = "trace")]
    pub(super) fn traces_calls(&self) -> bool {
        let calls = crate::core::TraceMask::CALLS;
        self.trace.as_ref().is_some_and(|h| h.mask & calls != 0)
    }
}

impl Listener for Hub {
    fn on_message(&mut self, m: &Message<'_>, _: &mut Later) -> Result<(), Error> {
        let d = Delivery {
            channel: m.channel,
            id: m.id,
            acknowledged: m.acknowledged,
            payload: m.payload.to_vec(),
        };
        lock(&self.reg).deliver(&d)
    }

    fn on_request(&mut self, r: &Request<'_>, _: &mut Later) -> Result<(), Error> {
        let route = lock(&self.reg)
            .route((r.channel, r.id))
            .ok_or(Error::NoHandler)?;
        let items = matches!(route, Route::Stream(_)).then(|| {
            let (tx, rx) = mpsc::channel(self.window.max(1));
            self.served_items.insert(r.call_id, tx);
            rx
        });
        self.pending.push(Pending {
            call_id: r.call_id,
            channel: r.channel,
            #[cfg(feature = "trace")]
            id: r.id,
            deadline_ms: r.deadline_ms,
            route,
            payload: r.payload.to_vec(),
            items,
        });
        Ok(())
    }

    /// Queues an ITEM of a served call or an RITEM of a call of this side. The window of
    /// the core bounds the queue, so a full one is a peer that broke it; a queue whose
    /// reader is gone takes the item and drops it, the call is ending.
    fn on_item(&mut self, i: &Item<'_>, _: &mut Later) -> Result<(), Error> {
        let q = if i.reply {
            self.items.get(&i.call_id)
        } else {
            self.served_items.get(&i.call_id)
        };
        match q.ok_or(Error::NoHandler)?.try_send(i.payload.to_vec()) {
            Err(mpsc::error::TrySendError::Full(_)) => Err(Error::Busy),
            _ => Ok(()),
        }
    }

    fn on_result(&mut self, c: &Completion<'_>) {
        self.ready.push(Ready {
            call_id: c.call_id,
            channel: c.channel,
            status: c.status,
            payload: c.payload.to_vec(),
        });
    }

    fn on_event(&mut self, e: Event) {
        self.seen.push(e);
        let _ = self.events.send(e);
    }

    fn on_later(&mut self, _: &Command, _: Result<(), Error>) {}

    fn nonce(&mut self) -> u32 {
        self.nonce_value()
    }

    #[cfg(feature = "trace")]
    fn on_trace(&mut self, e: &crate::core::TraceEvent) {
        if let Some(h) = &self.trace {
            let at = self.at.take().unwrap_or_else(std::time::Instant::now);
            let e = crate::core::TraceEvent {
                at_ns: stamp(at),
                ..*e
            };
            h.sink.on_trace(&e, at);
        }
    }

    #[cfg(feature = "trace")]
    fn trace_mask(&self) -> u8 {
        self.trace.as_ref().map_or(0, |h| h.mask)
    }

    #[cfg(feature = "trace")]
    fn trace_requests_above(&self) -> bool {
        true
    }
}

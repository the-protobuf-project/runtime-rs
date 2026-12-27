//! The listener of the core in the program layer: it routes what the core reports.

use std::sync::{Arc, Mutex};

use tokio::sync::broadcast;

use super::Delivery;
use super::handler::Handler;
use super::registry::{Registry, lock};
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
    pub(super) handler: Arc<dyn Handler>,
    pub(super) payload: Vec<u8>,
}

/// Collects what the core reports during a step; the task routes it afterwards.
pub(super) struct Hub {
    pub(super) reg: Arc<Mutex<Registry>>,
    pub(super) ready: Vec<Ready>,
    pub(super) pending: Vec<Pending>,
    pub(super) events: broadcast::Sender<Event>,
    pub(super) nonce: u32,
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
        let handler = lock(&self.reg)
            .handler((r.channel, r.id))
            .ok_or(Error::NoHandler)?;
        self.pending.push(Pending {
            call_id: r.call_id,
            handler,
            payload: r.payload.to_vec(),
        });
        Ok(())
    }

    fn on_item(&mut self, _: &Item<'_>, _: &mut Later) -> Result<(), Error> {
        Err(Error::Unsupported)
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
        let _ = self.events.send(e);
    }

    fn on_later(&mut self, _: &Command, _: Result<(), Error>) {}

    fn nonce(&mut self) -> u32 {
        self.nonce_value()
    }
}

impl Hub {
    /// The next nonce: a linear congruential step from a seed taken from the clock.
    pub(super) fn nonce_value(&mut self) -> u32 {
        self.nonce = self
            .nonce
            .wrapping_mul(1_664_525)
            .wrapping_add(1_013_904_223);
        self.nonce.max(1)
    }
}

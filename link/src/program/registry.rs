//! Who listens and who serves: shared between the handle and the task.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::mpsc;

use super::handler::Handler;
use super::{Delivery, LinkError};
use crate::error::Error;

/// How many messages a subscription holds before the core refuses more (BUSY).
const BACKLOG: usize = 256;

type Key = (usize, u32);

/// The subscriptions and the handlers of one link.
#[derive(Default)]
pub(super) struct Registry {
    subs: HashMap<Key, Vec<mpsc::Sender<Delivery>>>,
    handlers: HashMap<Key, Arc<dyn Handler>>,
    closed: bool,
}

/// Locks a registry; a holder that panicked leaves it usable.
pub(super) fn lock(r: &Mutex<Registry>) -> MutexGuard<'_, Registry> {
    r.lock().unwrap_or_else(|e| e.into_inner())
}

impl Registry {
    pub(super) fn subscribe(&mut self, key: Key) -> Result<Subscription, LinkError> {
        if self.closed {
            return Err(LinkError::Closed);
        }
        let (tx, rx) = mpsc::channel(BACKLOG);
        self.subs.entry(key).or_default().push(tx);
        Ok(Subscription { rx })
    }

    pub(super) fn serve(&mut self, key: Key, h: Arc<dyn Handler>) -> Result<(), LinkError> {
        if self.closed {
            return Err(LinkError::Closed);
        }
        if self.handlers.contains_key(&key) {
            return Err(LinkError::AlreadyServed);
        }
        self.handlers.insert(key, h);
        Ok(())
    }

    pub(super) fn handler(&self, key: Key) -> Option<Arc<dyn Handler>> {
        self.handlers.get(&key).cloned()
    }

    /// Gives a message to every live subscription of its topic; BUSY if one is full.
    pub(super) fn deliver(&mut self, d: &Delivery) -> Result<(), Error> {
        let Some(list) = self.subs.get_mut(&(d.channel, d.id)) else {
            return Ok(());
        };
        list.retain(|s| !s.is_closed());
        let mut busy = false;
        for s in list.iter() {
            busy |= s.try_send(d.clone()).is_err();
        }
        if busy { Err(Error::Busy) } else { Ok(()) }
    }

    /// Ends every subscription and handler; later ones are refused.
    pub(super) fn close(&mut self) {
        self.subs.clear();
        self.handlers.clear();
        self.closed = true;
    }
}

/// The messages of one topic. It ends when the link closes; dropping it unsubscribes.
pub struct Subscription {
    rx: mpsc::Receiver<Delivery>,
}

impl Subscription {
    /// The next message, or `None` when the link is closed.
    pub async fn next(&mut self) -> Option<Delivery> {
        self.rx.recv().await
    }
}

/// A method being served. Dropping it, or calling [`Stop::stop`], ends the service.
pub struct Stop {
    reg: Arc<Mutex<Registry>>,
    key: Key,
}

impl Stop {
    pub(super) fn new(reg: Arc<Mutex<Registry>>, key: Key) -> Self {
        Self { reg, key }
    }

    /// Stops serving: later requests for the method get NO_HANDLER.
    pub fn stop(self) {}
}

impl Drop for Stop {
    fn drop(&mut self) {
        lock(&self.reg).handlers.remove(&self.key);
    }
}

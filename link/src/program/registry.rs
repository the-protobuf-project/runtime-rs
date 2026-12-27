//! Who listens and who serves: shared between the handle and the task.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::mpsc;

use super::handler::Handler;
use super::served::StreamHandler;
use super::{Delivery, LinkError};
use crate::error::Error;

/// How many messages a subscription holds before the core refuses more (BUSY).
const BACKLOG: usize = 16;

type Key = (usize, u32);

/// What serves a method.
#[derive(Clone)]
pub(super) enum Route {
    Unary(Arc<dyn Handler>),
    Stream(Arc<dyn StreamHandler>),
}

/// The subscriptions and the handlers of one link.
#[derive(Default)]
pub(super) struct Registry {
    subs: HashMap<Key, Vec<mpsc::Sender<Delivery>>>,
    routes: HashMap<Key, Route>,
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

    pub(super) fn serve(&mut self, key: Key, r: Route) -> Result<(), LinkError> {
        if self.closed {
            return Err(LinkError::Closed);
        }
        if self.routes.contains_key(&key) {
            return Err(LinkError::AlreadyServed);
        }
        self.routes.insert(key, r);
        Ok(())
    }

    pub(super) fn route(&self, key: Key) -> Option<Route> {
        self.routes.get(&key).cloned()
    }

    /// Gives a message to the live subscriptions of its topic. Any number may listen and
    /// each gets every message. An acknowledged message goes to all or to none: when
    /// any subscription is full nobody gets it and the answer is BUSY, so the publisher
    /// sends it again to all, and none loses it or gets it twice (the slowest subscriber
    /// delays the acknowledgement for all). A best-effort message goes to each
    /// subscription that has room; one that is full loses its copy. The answer is OK when
    /// one took the message, BUSY when none did, NO_HANDLER when nobody listens.
    pub(super) fn deliver(&mut self, d: &Delivery) -> Result<(), Error> {
        let key = (d.channel, d.id);
        let Some(list) = self.subs.get_mut(&key) else {
            return Err(Error::NoHandler);
        };
        list.retain(|s| !s.is_closed());
        if list.is_empty() {
            self.subs.remove(&key);
            return Err(Error::NoHandler);
        }
        if d.acknowledged && list.iter().any(|s| s.capacity() == 0) {
            return Err(Error::Busy);
        }
        let mut taken = false;
        for s in list.iter() {
            taken |= s.try_send(d.clone()).is_ok();
        }
        if taken { Ok(()) } else { Err(Error::Busy) }
    }

    /// Ends every subscription and handler; later ones are refused.
    pub(super) fn close(&mut self) {
        self.subs.clear();
        self.routes.clear();
        self.closed = true;
    }
}

/// The messages of one topic. It ends when the link closes; dropping it unsubscribes, so keep
/// it as long as the messages are wanted.
#[must_use = "dropping a subscription unsubscribes: keep it and read it"]
pub struct Subscription {
    rx: mpsc::Receiver<Delivery>,
}

impl Subscription {
    /// The next message, or `None` when the link is closed.
    pub async fn next(&mut self) -> Option<Delivery> {
        self.rx.recv().await
    }
}

/// A method being served. Dropping it, or calling [`Stop::stop`], ends the service, so keep
/// it as long as the method is to be served: `let _ = link.serve(..)` drops it on the spot and
/// serves nothing, while `let _stop = ..` keeps it. The compiler warns of an unused one
/// (`link.serve(..)?;`) but not of one bound to `_`.
///
/// ```compile_fail
/// # #![deny(unused_must_use)]
/// # use link::program::{Link, LinkError, Method, from_fn};
/// # fn serve(link: &dyn Link, method: Method) -> Result<(), LinkError> {
/// link.serve(method, from_fn(|r| async move { Ok(r) }))?; // the guard is dropped at once
/// # Ok(())
/// # }
/// ```
#[must_use = "the method is served only while this guard is kept: bind it to a name (let _stop = ..), not to _ and not to nothing"]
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
        lock(&self.reg).routes.remove(&self.key);
    }
}

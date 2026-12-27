//! One end of a wire, a transport.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use super::shared::Shared;
use super::wire::PEER_CLOSED;
use crate::transport::{Event, Facts, Transport, TransportError};

/// One end of a [`Wire`](super::Wire): the target of a link, and what a test uses to
/// drive a transport by hand. Events are in order; units wait in an unbounded queue,
/// so a slow reader never loses one. An end serves one reader at a time.
pub struct End {
    shared: Arc<Shared>,
    i: usize,
}

/// What the next look at the queue of an end finds.
enum Look {
    Closed,
    Event(Event),
    Wait(Option<Duration>),
}

impl End {
    pub(super) fn new(shared: Arc<Shared>, i: usize) -> Self {
        Self { shared, i }
    }

    fn look(&self) -> Look {
        let mut g = self.shared.lock();
        if g.ends[self.i].closed {
            return Look::Closed;
        }
        g.flush(1 - self.i);
        if let Some(ev) = g.ends[self.i].q.pop_front() {
            return Look::Event(ev);
        }
        let now = g.now();
        let due = g.lanes[1 - self.i].next_due();
        let wait = due
            .filter(|_| !g.manual)
            .map(|d| d.saturating_sub(now).max(1));
        Look::Wait(wait.map(Duration::from_millis))
    }

    /// The next event if there is one now, without waiting.
    pub fn try_recv(&mut self) -> Option<Event> {
        match self.look() {
            Look::Event(e) => Some(e),
            _ => None,
        }
    }

    /// Whether this end was closed.
    pub fn is_closed(&self) -> bool {
        self.shared.lock().ends[self.i].closed
    }
}

#[async_trait]
impl Transport for End {
    fn facts(&self) -> Facts {
        let g = self.shared.lock();
        Facts {
            mtu: g.size,
            ..g.facts
        }
    }

    async fn recv(&mut self) -> Option<Event> {
        loop {
            let wait = match self.look() {
                Look::Closed => return None,
                Look::Event(e) => return Some(e),
                Look::Wait(w) => w,
            };
            let notified = self.shared.notify[self.i].notified();
            match wait {
                Some(d) => drop(tokio::time::timeout(d, notified).await),
                None => notified.await,
            }
        }
    }

    /// Hands the unit to the wire, which copies it. A unit sent while the wire is
    /// down is lost, as one in the air is.
    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        let mut g = self.shared.lock();
        let (closed, up) = (g.ends[self.i].closed, g.ends[self.i].up);
        if closed {
            return Err(TransportError::Closed);
        }
        if g.facts.boundaries && unit.len() > g.size {
            return Err(TransportError::UnitTooLarge);
        }
        if !up {
            g.lanes[self.i].lose();
            return Ok(());
        }
        let now = g.now();
        for d in g.lanes[self.i].send(unit, now) {
            g.deliver(1 - self.i, d);
        }
        drop(g);
        self.shared.notify[1 - self.i].notify_one();
        Ok(())
    }

    /// Closes this end and takes the wire down: the other end gets a Down event
    /// with the reason [`PEER_CLOSED`].
    async fn close(&mut self) -> Result<(), TransportError> {
        {
            let mut g = self.shared.lock();
            let e = &mut g.ends[self.i];
            if e.closed {
                return Ok(());
            }
            (e.closed, e.up) = (true, false);
            e.q.clear();
            g.lanes.iter_mut().for_each(|l| l.reset());
            g.set_down(1 - self.i, PEER_CLOSED);
        }
        self.shared.notify.iter().for_each(|n| n.notify_one());
        Ok(())
    }
}

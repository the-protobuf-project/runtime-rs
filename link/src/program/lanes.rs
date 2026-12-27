//! The queue of the sends that the core refused for now.
//!
//! The core queues no refused send (spec 6.7). A layer above it that does must follow
//! spec 7.7, "Queued sends and credit": it MUST NOT hold a send of another call behind
//! a send that waits for stream credit. Only the later sends of the same call wait for
//! it. A send refused for the channel or for a slot may hold the channel, so that the
//! sends of a channel go out in the order they were made.

use std::collections::HashSet;

/// What the queue needs to know about a send.
pub(super) trait Queued {
    /// The channel: the lane whose order the send keeps.
    fn lane(&self) -> usize;
    /// The call whose stream orders the send: `(callee side, call id)`.
    fn stream(&self) -> Option<(bool, u32)>;
    /// A reply may pass a call that waits (a call may wait for an entry that only a
    /// reply of the peer frees, and the peer's reply may wait behind its own call).
    fn is_reply(&self) -> bool;
    /// A call that waits holds the later sends of its lane, but not the replies.
    fn is_call(&self) -> bool;
    /// Its caller gave up: it leaves the queue.
    fn gone(&self) -> bool;
    /// A reply the core refused as NOT_OPEN, kept until the session is open.
    fn parked(&self) -> bool;
    /// Sets or clears [`Queued::parked`].
    fn set_parked(&mut self, on: bool);
}

/// Why the core refused a send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Why {
    /// For the channel or for a slot: it holds the later sends of its lane.
    Blocked,
    /// For want of stream credit: it holds only the later sends of its own call.
    NoCredit,
    /// A reply before the session is open.
    Parked,
}

/// What one attempt came to.
pub(super) enum Try<O> {
    /// The send left the queue: accepted, or ended with an error.
    Taken,
    /// The core refused it for now.
    Back(O, Why),
}

/// The sends that wait, in the order they were made.
pub(super) struct Lanes<O> {
    waiting: Vec<O>,
}

impl<O> Default for Lanes<O> {
    fn default() -> Self {
        Self {
            waiting: Vec::new(),
        }
    }
}

impl<O: Queued> Lanes<O> {
    /// The number of sends that wait.
    pub(super) fn len(&self) -> usize {
        self.waiting.len()
    }

    /// Queues a send behind the ones that wait.
    pub(super) fn push(&mut self, o: O) {
        self.waiting.push(o);
    }

    /// Offers the queued sends in order, lane by lane. A send refused for now holds the
    /// later ones of its lane, whatever they would wait for; a send refused for credit
    /// holds the later sends of its call only; other lanes are not held up.
    pub(super) fn retry(&mut self, mut attempt: impl FnMut(O) -> Try<O>) {
        let (mut held, mut by_call) = (HashSet::new(), HashSet::new());
        let mut no_credit = HashSet::new();
        let mut kept = Vec::with_capacity(self.waiting.len());
        for o in std::mem::take(&mut self.waiting) {
            let (lane, key) = (o.lane(), o.stream());
            let behind = held.contains(&lane)
                || (!o.is_reply() && by_call.contains(&lane))
                || key.is_some_and(|k| no_credit.contains(&k));
            if o.gone() {
                continue;
            }
            if behind || o.parked() {
                if !behind {
                    held.insert(lane);
                }
                kept.push(o);
                continue;
            }
            match attempt(o) {
                Try::Taken => {}
                Try::Back(mut o, why) => {
                    match (why, key) {
                        (Why::NoCredit, Some(k)) => drop(no_credit.insert(k)),
                        (Why::Blocked, _) if o.is_call() => drop(by_call.insert(lane)),
                        (Why::Parked, _) => {
                            o.set_parked(true);
                            held.insert(lane);
                        }
                        _ => drop(held.insert(lane)),
                    }
                    kept.push(o);
                }
            }
        }
        self.waiting = kept;
    }

    /// Lets the parked replies try again.
    pub(super) fn unpark(&mut self) {
        self.waiting.iter_mut().for_each(|o| o.set_parked(false));
    }

    /// Removes and returns the sends for which `f` is true, keeping the order of the rest.
    pub(super) fn take_where(&mut self, f: impl Fn(&O) -> bool) -> Vec<O> {
        let (out, kept) = std::mem::take(&mut self.waiting)
            .into_iter()
            .partition(|o| f(o));
        self.waiting = kept;
        out
    }
}

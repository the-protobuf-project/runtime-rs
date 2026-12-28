//! A bounded queue between the link's task and a thread that consumes the events.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use crate::core::TraceEvent;

/// What the ring keeps for each event: the event and the moment it reached the program layer.
pub type Entry = (TraceEvent, Instant);

/// A bounded queue for a sink: `push` takes a lock for a few instructions, never allocates (the
/// room is reserved when the ring is made) and never wakes a thread, so it costs the link's task
/// next to nothing; a consumer calls `take` now and then and gets everything that is waiting. A full
/// ring drops the new event and counts it.
pub struct Ring {
    q: Mutex<Vec<Entry>>,
    cap: usize,
    dropped: AtomicU64,
    closed: AtomicBool,
}

impl Ring {
    /// A ring of `capacity` events (at least 1).
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            q: Mutex::new(Vec::with_capacity(cap)),
            cap,
            dropped: AtomicU64::new(0),
            closed: AtomicBool::new(false),
        }
    }

    /// Keeps an event; false when the ring is full or closed, and the event is counted as dropped.
    pub fn push(&self, e: &TraceEvent, at: Instant) -> bool {
        let mut q = self.q.lock().expect("ring lock");
        if q.len() < self.cap && !self.closed.load(Ordering::Relaxed) {
            q.push((*e, at));
            return true;
        }
        drop(q);
        self.dropped.fetch_add(1, Ordering::Relaxed);
        false
    }

    /// Moves everything that waits into `into`, which must be empty, and gives the ring
    /// `into`'s room in exchange: make it with `Vec::with_capacity` of the ring's capacity.
    pub fn take(&self, into: &mut Vec<Entry>) {
        debug_assert!(into.is_empty());
        std::mem::swap(&mut *self.q.lock().expect("ring lock"), into);
    }

    /// The number of the ring's capacity, for making the consumer's vector.
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// How many events were dropped, because the ring was full or closed.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Refuses new events from now on; what waits can still be taken.
    pub fn close(&self) {
        // Under the lock, so that no push is between its test and its store when the flag is set.
        let _q = self.q.lock().expect("ring lock");
        self.closed.store(true, Ordering::Relaxed);
    }

    /// Whether `close` was called.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Relaxed)
    }
}

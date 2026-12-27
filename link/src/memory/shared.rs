//! The state both ends and the wire share, under one lock.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};
use std::time::Instant;

use tokio::sync::Notify;

use super::lane::Lane;
use crate::transport::{Event, Facts};

#[derive(Default)]
pub(super) struct EndState {
    pub q: VecDeque<Event>,
    pub up: bool,
    pub closed: bool,
}

pub(super) struct Inner {
    pub facts: Facts,
    pub size: usize,
    pub manual: bool,
    pub start: Instant,
    pub vnow: u64,
    /// `lanes[i]` carries what end `i` sends to end `1 - i`.
    pub lanes: [Lane; 2],
    pub ends: [EndState; 2],
}

/// State shared by the wire and its ends.
pub(super) struct Shared {
    pub inner: Mutex<Inner>,
    pub notify: [Notify; 2],
}

impl Shared {
    pub fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl Inner {
    /// The time of the wire in milliseconds.
    pub fn now(&self) -> u64 {
        if self.manual {
            self.vnow
        } else {
            self.start.elapsed().as_millis() as u64
        }
    }

    /// Queues an event for end `i` if it is up.
    pub fn deliver(&mut self, i: usize, data: Vec<u8>) {
        if self.ends[i].up {
            self.ends[i].q.push_back(Event::Received(data));
        }
    }

    /// Delivers what the lane of end `from` has due.
    pub fn flush(&mut self, from: usize) {
        let now = self.now();
        for d in self.lanes[from].flush(now) {
            self.deliver(1 - from, d);
        }
    }

    pub fn set_up(&mut self, i: usize) {
        let e = &mut self.ends[i];
        if !e.up && !e.closed {
            e.up = true;
            e.q.push_back(Event::Up { size: self.size });
        }
    }

    pub fn set_down(&mut self, i: usize, why: &str) {
        let e = &mut self.ends[i];
        if e.up {
            e.up = false;
            e.q.push_back(Event::Down(Some(why.to_string())));
        }
    }
}

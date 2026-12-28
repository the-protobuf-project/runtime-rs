//! The two tables of calls (spec sections 7.4, 14.4 and 14.5).

use alloc::vec::Vec;

use super::Core;
use super::limits::MAX_CALL_ID;
use super::listener::Listener;
use super::stream::Stream;
use super::times::NEVER;

/// The state of an issued call (spec 14.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CallState {
    Free,
    /// The REQUEST is queued or in flight.
    Issued,
    /// The REQUEST is acknowledged; no REPLY yet.
    Waiting,
    /// A REPLY came while a message of the call is in flight.
    Replied,
    /// Cancelled; the CANCEL or the last message is pending.
    Cancelling,
}

/// The state of a served call (spec 14.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ServedState {
    Free,
    Reserved,
    Handling,
    Replying,
}

/// An entry of the table of issued calls.
pub(super) struct Issued {
    pub state: CallState,
    pub call_id: u32,
    pub channel: usize,
    pub request: Option<usize>,
    pub cancel: Option<usize>,
    pub deadline_at: u64,
    pub timer_at: u64,
    pub stream: Stream,
    /// The retransmissions of the REQUEST once it ended, for the trace.
    #[cfg(feature = "trace")]
    pub retx: u32,
}

impl Issued {
    fn new() -> Self {
        Self {
            state: CallState::Free,
            call_id: 0,
            channel: 0,
            request: None,
            cancel: None,
            deadline_at: NEVER,
            timer_at: NEVER,
            stream: Stream::default(),
            #[cfg(feature = "trace")]
            retx: 0,
        }
    }

    pub fn is_open(&self) -> bool {
        matches!(self.state, CallState::Issued | CallState::Waiting)
    }

    pub fn free(&mut self) {
        self.state = CallState::Free;
        self.request = None;
        self.cancel = None;
        self.timer_at = NEVER;
        self.stream = Stream::default();
        #[cfg(feature = "trace")]
        {
            self.retx = 0;
        }
    }
}

/// An entry of the table of served calls.
pub(super) struct Served {
    pub state: ServedState,
    pub call_id: u32,
    pub channel: usize,
    pub reply: Option<usize>,
    pub timer_at: u64,
    pub stream: Stream,
}

impl Served {
    fn new() -> Self {
        Self {
            state: ServedState::Free,
            call_id: 0,
            channel: 0,
            reply: None,
            timer_at: NEVER,
            stream: Stream::default(),
        }
    }

    pub fn free(&mut self) {
        self.state = ServedState::Free;
        self.reply = None;
        self.timer_at = NEVER;
        self.stream = Stream::default();
    }
}

/// Both tables and the CANCELs that wait for a position.
pub(super) struct CallLayer {
    pub issued: Vec<Issued>,
    pub served: Vec<Served>,
    pub counter: u32,
    /// Indexes of issued entries whose CANCEL waits, oldest first.
    pub cancel_q: Vec<usize>,
}

impl CallLayer {
    pub fn new(n: usize) -> Self {
        Self {
            issued: (0..n).map(|_| Issued::new()).collect(),
            served: (0..n).map(|_| Served::new()).collect(),
            counter: 1,
            cancel_q: Vec::with_capacity(n),
        }
    }
}

impl<L: Listener> Core<L> {
    pub(super) fn find_issued(&self, id: u32) -> Option<usize> {
        self.calls
            .issued
            .iter()
            .position(|e| e.state != CallState::Free && e.call_id == id)
    }

    pub(super) fn open_issued(&self, id: u32) -> Option<usize> {
        self.find_issued(id)
            .filter(|&i| self.calls.issued[i].is_open())
    }

    pub(super) fn find_served(&self, id: u32) -> Option<usize> {
        self.calls
            .served
            .iter()
            .position(|e| e.state != ServedState::Free && e.call_id == id)
    }

    pub(super) fn handling(&self, id: u32) -> Option<usize> {
        self.find_served(id)
            .filter(|&i| self.calls.served[i].state == ServedState::Handling)
    }

    /// Numbers calls from 1, skipping 0 and every id still in the table.
    pub(super) fn next_call_id(&mut self) -> u32 {
        let next = |id: u32| if id >= MAX_CALL_ID { 1 } else { id + 1 };
        let mut id = self.calls.counter;
        while self.find_issued(id).is_some() {
            id = next(id);
        }
        self.calls.counter = next(id);
        id
    }
}

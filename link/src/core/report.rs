//! Running the callbacks of the listener, and keeping some back while a session ends.

use alloc::vec::Vec;

use super::Core;
use super::counter::Counter;
use super::events::{Completion, Event, EventCode, Item, Message, Request};
use super::listener::{Later, Listener};
use super::status::*;
use crate::error::{Error, Status};

/// A callback kept back while a session ends, so that the completions come after
/// every table is cleared and before SESSION_LOST (spec section 8.7).
enum Held {
    Event(Event),
    Result {
        call_id: u32,
        channel: usize,
        status: Status,
    },
}

/// Owns the listener and runs its callbacks.
pub(super) struct Reporter<L> {
    pub l: L,
    pub later: Later,
    holding: bool,
    queue: Vec<Held>,
}

impl<L: Listener> Reporter<L> {
    pub fn new(l: L) -> Self {
        Self {
            l,
            later: Later::default(),
            holding: false,
            queue: Vec::new(),
        }
    }

    pub fn event(&mut self, code: EventCode, arg: i32, arg2: i32) {
        let e = Event { code, arg, arg2 };
        if self.holding {
            self.queue.push(Held::Event(e));
        } else {
            self.l.on_event(e);
        }
    }

    pub fn result(&mut self, c: Completion<'_>) {
        if self.holding {
            let (call_id, channel, status) = (c.call_id, c.channel, c.status);
            self.queue.push(Held::Result {
                call_id,
                channel,
                status,
            });
        } else {
            self.l.on_result(&c);
        }
    }

    pub fn message(&mut self, m: &Message<'_>) -> Result<(), Error> {
        self.l.on_message(m, &mut self.later)
    }

    pub fn request(&mut self, r: &Request<'_>) -> Result<(), Error> {
        self.l.on_request(r, &mut self.later)
    }

    pub fn item(&mut self, i: &Item<'_>) -> Result<(), Error> {
        self.l.on_item(i, &mut self.later)
    }

    /// Starts to keep callbacks back.
    pub fn hold(&mut self) {
        self.holding = true;
        self.queue.clear();
    }

    /// Runs the callbacks kept back, in order.
    pub fn release(&mut self) {
        self.holding = false;
        let mut queue = core::mem::take(&mut self.queue);
        for h in queue.drain(..) {
            match h {
                Held::Event(e) => self.l.on_event(e),
                Held::Result {
                    call_id,
                    channel,
                    status,
                } => {
                    let c = Completion {
                        call_id,
                        channel,
                        status,
                        payload: &[],
                    };
                    self.l.on_result(&c);
                }
            }
        }
        self.queue = queue;
    }
}

impl<L: Listener> Core<L> {
    /// Maps the result of a handler to the ACK status and counts the results that
    /// Link cannot use (spec section 7.3).
    pub(super) fn handler_status(&mut self, r: Result<(), Error>) -> u8 {
        match r {
            Ok(()) => ACK_OK,
            Err(Error::Busy) => ACK_BUSY,
            Err(Error::NoHandler) => ACK_NO_HANDLER,
            Err(Error::UnknownId) => ACK_UNKNOWN_ID,
            Err(Error::Unsupported) => ACK_UNSUPPORTED,
            Err(Error::InvalidArgument) => ACK_MALFORMED,
            Err(_) => {
                self.ctr.bump(Counter::HandlerBadResult);
                ACK_MALFORMED
            }
        }
    }
}

//! The end of the call tables, and the delivery of a call message.

#[cfg(feature = "trace")]
use super::calls::ServedState;
use super::engine::Core;
use super::events::Completion;
use super::listener::Listener;
use super::status::ACK_UNSUPPORTED;
use crate::error::Status;
use crate::wire::{Header, kind};

impl<L: Listener> Core<L> {
    /// Clears both tables; the open calls fail with UNAVAILABLE.
    pub(super) fn calls_ended(&mut self) {
        for i in 0..self.calls.issued.len() {
            let e = &self.calls.issued[i];
            if e.is_open() {
                let c = Completion {
                    call_id: e.call_id,
                    channel: e.channel,
                    status: Status::UNAVAILABLE,
                    payload: &[],
                };
                #[cfg(feature = "trace")]
                self.trace_done_issued(i, Status::UNAVAILABLE.0);
                self.rep.result(c);
            }
        }
        #[cfg(feature = "trace")]
        for i in 0..self.calls.served.len() {
            if matches!(
                self.calls.served[i].state,
                ServedState::Handling | ServedState::Replying
            ) {
                self.trace_done_served(i, Status::UNAVAILABLE.0, 0);
            }
        }
        self.calls.issued.iter_mut().for_each(|e| e.free());
        self.calls.served.iter_mut().for_each(|e| e.free());
        self.calls.counter = 1;
        self.calls.cancel_q.clear();
    }

    /// Hands a complete call message to its table (spec section 7.3).
    pub(super) fn call_deliver(
        &mut self,
        ch: u8,
        k: u8,
        h: &Header,
        payload: &[u8],
        now: u64,
    ) -> u8 {
        let ch = usize::from(ch);
        match k {
            kind::REQUEST => self.deliver_request(ch, h, payload, now),
            kind::REPLY => self.on_reply(h, payload),
            kind::CANCEL => self.on_cancel(u32::from(h.call_id)),
            kind::ITEM | kind::END | kind::RITEM | kind::GRANT | kind::RGRANT => {
                self.deliver_stream(ch, k, h, payload)
            }
            _ => ACK_UNSUPPORTED,
        }
    }
}

//! How an issued call ends: a REPLY, an expiry, a termination, a CANCEL.

use super::calls::CallState;
use super::engine::Core;
use super::events::Completion;
use super::listener::Listener;
use super::status::ACK_OK;
use super::times::NEVER;
use super::txmsg::Owner;
use crate::error::Status;
use crate::wire::{Header, kind};
impl<L: Listener> Core<L> {
    /// The delivery of a REPLY at the caller.
    pub(super) fn on_reply(&mut self, h: &Header, payload: &[u8]) -> u8 {
        let Some(i) = self.open_issued(u32::from(h.call_id)) else {
            return ACK_OK;
        };
        let status = if h.status > Status::UNAUTHENTICATED.0 {
            Status::UNKNOWN
        } else {
            Status(h.status)
        };
        trace!(self, In, self.tr.cur.status(status.0).size(payload.len()));
        self.hold_can();
        let in_flight = self.stop_streams(i);
        let e = &mut self.calls.issued[i];
        if e.state == CallState::Issued || in_flight {
            e.state = CallState::Replied;
            e.timer_at = NEVER;
            let c = Completion {
                call_id: e.call_id,
                channel: e.channel,
                status,
                payload,
            };
            #[cfg(feature = "trace")]
            self.trace_done_issued(i, status.0);
            self.rep.result(c);
        } else {
            self.finish_call(i, status, payload);
        }
        self.release_can();
        ACK_OK
    }

    /// Frees the entry, reports the completion and CAN_SEND.
    pub(super) fn finish_call(&mut self, i: usize, status: Status, payload: &[u8]) {
        #[cfg(feature = "trace")]
        self.trace_done_issued(i, status.0);
        let e = &mut self.calls.issued[i];
        let c = Completion {
            call_id: e.call_id,
            channel: e.channel,
            status,
            payload,
        };
        e.free();
        self.rep.result(c);
        self.freed();
    }

    /// The deadline of an issued call.
    pub(super) fn issued_expired(&mut self, i: usize) {
        self.calls.issued[i].timer_at = NEVER;
        if self.calls.issued[i].state != CallState::Free {
            self.ctr.bump(super::counter::Counter::CallsExpired);
            self.terminate(i, Status::DEADLINE_EXCEEDED);
        }
    }

    /// Ends a call locally and cancels it as spec section 7.4 says.
    pub(super) fn terminate(&mut self, i: usize, status: Status) {
        let e = &mut self.calls.issued[i];
        let (was_waiting, request) = (e.state == CallState::Waiting, e.request);
        e.state = CallState::Cancelling;
        e.timer_at = NEVER;
        let comp = Completion {
            call_id: e.call_id,
            channel: e.channel,
            status,
            payload: &[],
        };
        #[cfg(feature = "trace")]
        self.trace_done_issued(i, status.0);
        self.hold_can();
        if was_waiting {
            self.enqueue_cancel(i);
            self.stop_streams(i);
            self.rep.result(comp);
        } else {
            self.stop_streams(i);
            self.rep.result(comp);
            if let Some(r) = request.filter(|&r| self.is_untaken(r)) {
                self.calls.issued[i].free();
                self.drop_untaken(r);
            }
        }
        self.release_can();
    }

    /// Builds the CANCEL of an entry: it takes the position when it is free, else
    /// it waits for it (spec section 7.4).
    pub(super) fn enqueue_cancel(&mut self, i: usize) {
        let id = self.cancel_id(i);
        let (call_id, channel) = (self.calls.issued[i].call_id, self.calls.issued[i].channel);
        let m = &mut self.msgs[id];
        m.reset();
        m.channel = channel as u8;
        m.kind = kind::CANCEL;
        m.acked = true;
        m.has_hdr = true;
        m.hdr = Header {
            call_id: call_id as u16,
            ..Header::default()
        };
        m.owner = Owner::Cancel;
        m.entry = i;
        self.calls.issued[i].cancel = Some(id);
        if self.ch.ack[channel].m.is_none() && !self.cancel_waiting(channel) {
            self.accept(id);
        } else {
            self.calls.cancel_q.push(i);
        }
    }

    fn cancel_waiting(&self, ch: usize) -> bool {
        self.calls
            .cancel_q
            .iter()
            .any(|&i| self.calls.issued[i].channel == ch)
    }
}

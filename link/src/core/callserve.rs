//! Serving a call: admission, delivery, reply and the deadline (spec section 7.4).

use super::Core;
use super::calls::ServedState;
use super::counter::Counter;
use super::events::{EventCode, Request};
use super::listener::Listener;
use super::status::*;
use super::stream::Stream;
use super::times::{NEVER, plus};
#[cfg(feature = "trace")]
use super::trfields::Tr;
use super::txmsg::Owner;
use crate::error::Error;
use crate::wire::{Header, kind};

impl<L: Listener> Core<L> {
    /// Admission step 8 for a REQUEST: reserves an entry. Returns -1 to go on,
    /// else the status that answers the message.
    pub(super) fn call_admit_request(&mut self, h: &Header) -> i32 {
        let free = self
            .calls
            .served
            .iter()
            .position(|e| e.state == ServedState::Free);
        if self.find_served(u32::from(h.call_id)).is_some() {
            return i32::from(ACK_MALFORMED);
        }
        let Some(idx) = free else {
            return i32::from(ACK_BUSY);
        };
        let (pw, ow) = (self.s.peer.stream_window, self.lim.stream_window);
        let e = &mut self.calls.served[idx];
        e.state = ServedState::Reserved;
        e.call_id = u32::from(h.call_id);
        e.stream = Stream::start(pw, ow);
        -1
    }

    /// Frees the entry that a REQUEST had reserved.
    pub(super) fn call_abandoned(&mut self, h: &Header) {
        if let Some(i) = self.find_served(u32::from(h.call_id))
            && self.calls.served[i].state != ServedState::Replying
        {
            self.calls.served[i].free();
        }
    }

    /// Hands a REQUEST to the handler (spec section 7.3).
    pub(super) fn deliver_request(
        &mut self,
        ch: usize,
        h: &Header,
        payload: &[u8],
        now: u64,
    ) -> u8 {
        let call_id = u32::from(h.call_id);
        let Some(i) = self
            .find_served(call_id)
            .filter(|&i| self.calls.served[i].state == ServedState::Reserved)
        else {
            return ACK_BUSY;
        };
        let e = &mut self.calls.served[i];
        e.state = ServedState::Handling;
        e.channel = ch;
        e.timer_at = plus(now, u64::from(h.deadline_ms));
        trace!(self, In, self.tr.cur.size(payload.len()));
        let r = Request {
            channel: ch,
            id: u32::from(h.id),
            call_id,
            deadline_ms: h.deadline_ms,
            payload,
        };
        let res = self.run_request(&r);
        if self.calls.served[i].state == ServedState::Replying {
            if res.is_err() {
                self.ctr.bump(Counter::HandlerBadResult);
            }
            return ACK_OK;
        }
        self.handler_status(res)
    }

    /// The delivery of a CANCEL at the callee.
    pub(super) fn on_cancel(&mut self, call_id: u32) -> u8 {
        if let Some(i) = self.handling(call_id) {
            self.stop_served_stream(i);
            #[cfg(feature = "trace")]
            self.trace_done_served(i, crate::error::Status::CANCELLED.0, 0);
            self.calls.served[i].free();
            self.rep.event(EventCode::CallCancelled, call_id as i32, 0);
        }
        ACK_OK
    }

    /// Answers a served call (spec section 7.4).
    pub(super) fn reply_call(
        &mut self,
        call_id: u32,
        status: u32,
        payload: &[u8],
    ) -> Result<(), Error> {
        let found = self.find_served(call_id);
        if status > 16 {
            return Err(Error::InvalidArgument);
        }
        let Some(i) = found.filter(|&i| self.calls.served[i].state == ServedState::Handling) else {
            return Err(Error::NotFound);
        };
        self.reject(None, payload)?;
        let channel = self.calls.served[i].channel;
        if self.position_taken(channel) || !self.has_free_tx() {
            self.blocked();
            return Err(Error::WouldBlock);
        }
        let m = self.take_tx().ok_or(Error::WouldBlock)?;
        let msg = &mut self.msgs[m];
        msg.channel = channel as u8;
        msg.kind = kind::REPLY;
        msg.acked = true;
        msg.has_hdr = true;
        msg.hdr = Header {
            call_id: call_id as u16,
            status: status as u8,
            ..Header::default()
        };
        msg.owner = Owner::Reply;
        msg.entry = i;
        msg.load(payload);
        let e = &mut self.calls.served[i];
        e.reply = Some(m);
        e.state = ServedState::Replying;
        e.stream.grant_wait = false;
        e.timer_at = NEVER;
        trace!(
            self,
            ReplyQueued,
            Tr::call(true, channel, kind::REPLY, 0, call_id)
                .status(status as u8)
                .size(payload.len())
        );
        self.accept(m);
        Ok(())
    }

    /// The deadline of a served call.
    pub(super) fn served_expired(&mut self, i: usize) {
        self.calls.served[i].timer_at = NEVER;
        if self.calls.served[i].state == ServedState::Free {
            return;
        }
        let id = self.calls.served[i].call_id;
        self.ctr.bump(Counter::CallsExpired);
        self.stop_served_stream(i);
        #[cfg(feature = "trace")]
        self.trace_done_served(i, crate::error::Status::DEADLINE_EXCEEDED.0, 0);
        self.calls.served[i].free();
        self.rep.event(EventCode::CallExpired, id as i32, 0);
    }
}

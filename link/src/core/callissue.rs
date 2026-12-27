//! Issuing a call, cancelling it and what ends it (spec section 7.4).

use super::Core;
use super::calls::CallState;
use super::limits::{FIRST_ID, MAX_DEADLINE_MS};
use super::listener::Listener;
use super::times::plus;
use super::txmsg::Owner;
use super::types::State;
use crate::error::{Error, Status};
use crate::wire::{Header, kind};

impl<L: Listener> Core<L> {
    /// The local rejection of a send (spec 6.7): NOT_OPEN, UNKNOWN_ID, TOO_LARGE,
    /// NO_CODEC, in this order. `None` says that the message names no id.
    pub(super) fn reject(&self, id: Option<u32>, payload: &[u8]) -> Result<(), Error> {
        let limit = self.s.peer.max_message.min(self.lim.max_message);
        let agreed = FIRST_ID + self.s.agreed_names;
        if self.s.state != State::Open {
            return Err(Error::NotOpen);
        }
        if id.is_some_and(|id| (id as usize) < FIRST_ID || (id as usize) >= agreed) {
            return Err(Error::UnknownId);
        }
        if payload.len() > limit {
            return Err(Error::TooLarge);
        }
        if !payload.is_empty() && self.s.tx_codec.is_none() {
            return Err(Error::NoCodec);
        }
        Ok(())
    }

    /// Starts a call (spec section 7.4).
    pub(super) fn issue_call(
        &mut self,
        channel: usize,
        id: u32,
        deadline_ms: u32,
        payload: &[u8],
        now: u64,
    ) -> Result<u32, Error> {
        if channel < 1
            || channel >= self.lim.channels
            || !(1..=MAX_DEADLINE_MS).contains(&deadline_ms)
        {
            return Err(Error::InvalidArgument);
        }
        self.reject(Some(id), payload)?;
        let free = self
            .calls
            .issued
            .iter()
            .position(|e| e.state == CallState::Free);
        let Some(idx) = free.filter(|_| !self.position_taken(channel) && self.has_free_tx()) else {
            self.blocked();
            return Err(Error::WouldBlock);
        };
        let call_id = self.next_call_id();
        let m = self.take_tx().ok_or(Error::WouldBlock)?;
        let msg = &mut self.msgs[m];
        msg.channel = channel as u8;
        msg.kind = kind::REQUEST;
        msg.acked = true;
        msg.has_hdr = true;
        msg.hdr = Header {
            id: id as u16,
            call_id: call_id as u16,
            deadline_ms,
            ..Header::default()
        };
        msg.owner = Owner::Request;
        msg.entry = idx;
        msg.load(payload);
        let (pw, ow) = (self.s.peer.stream_window, self.lim.stream_window);
        let e = &mut self.calls.issued[idx];
        e.stream = super::stream::Stream::start(pw, ow);
        e.state = CallState::Issued;
        e.call_id = call_id;
        e.channel = channel;
        e.request = Some(m);
        e.deadline_at = plus(now, u64::from(deadline_ms));
        e.timer_at = e.deadline_at;
        self.accept(m);
        Ok(call_id)
    }

    /// Completes a call with CANCELLED (spec section 7.4).
    pub(super) fn cancel_call(&mut self, call_id: u32) -> Result<(), Error> {
        match self.find_issued(call_id) {
            None => Err(Error::NotFound),
            Some(i) if self.calls.issued[i].state == CallState::Replied => Err(Error::NotFound),
            Some(i) if self.calls.issued[i].state == CallState::Cancelling => Ok(()),
            Some(i) => {
                self.terminate(i, Status::CANCELLED);
                Ok(())
            }
        }
    }
}

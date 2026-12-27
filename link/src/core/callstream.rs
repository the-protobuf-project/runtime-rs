//! The sends of a streaming call: ITEM, END, RITEM and the credit (spec 7.7).

use super::Core;
use super::calls::CallState;
use super::listener::Listener;
use super::stream::Stream;
use super::txmsg::Owner;
use super::types::{Side, State};
use crate::error::Error;
use crate::wire::{Header, kind};

impl<L: Listener> Core<L> {
    pub(super) fn stream_mut(&mut self, side: Side, i: usize) -> &mut Stream {
        match side {
            Side::Caller => &mut self.calls.issued[i].stream,
            Side::Callee => &mut self.calls.served[i].stream,
        }
    }

    /// The local rejection of a send of an item, END or RITEM.
    fn reject_stream(&self, payload: &[u8]) -> Result<(), Error> {
        let limit = self.s.peer.max_message.min(self.lim.max_message);
        if self.s.state != State::Open {
            Err(Error::NotOpen)
        } else if self.lim.stream_window == 0 || self.s.peer.stream_window == 0 {
            Err(Error::Unsupported)
        } else if payload.len() > limit {
            Err(Error::TooLarge)
        } else if !payload.is_empty() && self.s.tx_codec.is_none() {
            Err(Error::NoCodec)
        } else {
            Ok(())
        }
    }

    /// Queues an ITEM (caller) or RITEM (callee) of a stream.
    fn send_item(
        &mut self,
        side: Side,
        i: usize,
        k: u8,
        owner: Owner,
        payload: &[u8],
    ) -> Result<(), Error> {
        let (channel, call_id) = match side {
            Side::Caller => (self.calls.issued[i].channel, self.calls.issued[i].call_id),
            Side::Callee => (self.calls.served[i].channel, self.calls.served[i].call_id),
        };
        if !self.stream_mut(side, i).has_credit()
            || self.position_taken(channel)
            || !self.has_free_tx()
        {
            self.blocked();
            return Err(Error::WouldBlock);
        }
        let m = self.take_tx().ok_or(Error::WouldBlock)?;
        let st = self.stream_mut(side, i);
        st.sent = st.sent.wrapping_add(1);
        st.out = Some(m);
        let msg = &mut self.msgs[m];
        msg.channel = channel as u8;
        msg.kind = k;
        msg.acked = true;
        msg.has_hdr = true;
        msg.hdr = Header {
            call_id: call_id as u16,
            ..Header::default()
        };
        msg.owner = owner;
        msg.entry = i;
        msg.load(payload);
        self.accept(m);
        Ok(())
    }

    /// Sends the next ITEM of the request stream of an issued call.
    pub(super) fn item_impl(&mut self, call_id: u32, payload: &[u8]) -> Result<(), Error> {
        let i = self.open_issued(call_id).ok_or(Error::NotFound)?;
        if self.calls.issued[i].stream.ended {
            return Err(Error::InvalidArgument);
        }
        self.reject_stream(payload)?;
        self.send_item(Side::Caller, i, kind::ITEM, Owner::Item, payload)
    }

    /// Closes the request stream with one END behind the last ITEM.
    pub(super) fn end_stream(&mut self, call_id: u32) -> Result<(), Error> {
        let i = self.open_issued(call_id).ok_or(Error::NotFound)?;
        if self.calls.issued[i].stream.ended {
            return Err(Error::InvalidArgument);
        }
        self.reject_stream(&[])?;
        if self.calls.issued[i].state == CallState::Issued {
            self.blocked(); // the REQUEST holds the position (spec 14.4)
            return Err(Error::WouldBlock);
        }
        let e = &mut self.calls.issued[i];
        e.stream.ended = true;
        e.stream.end_wait = true;
        let ch = e.channel;
        self.offer_position(ch);
        Ok(())
    }

    /// Sends the next RITEM of the reply stream of a served call.
    pub(super) fn ritem_impl(&mut self, call_id: u32, payload: &[u8]) -> Result<(), Error> {
        let i = self.handling(call_id).ok_or(Error::NotFound)?;
        self.reject_stream(payload)?;
        self.send_item(Side::Callee, i, kind::RITEM, Owner::RItem, payload)
    }

    /// Says the application took `n` items of an incoming stream.
    pub(super) fn consume_items(&mut self, side: Side, call_id: u32, n: u32) -> Result<(), Error> {
        let found = match side {
            Side::Caller => self
                .open_issued(call_id)
                .map(|i| (i, self.calls.issued[i].channel)),
            Side::Callee => self
                .handling(call_id)
                .map(|i| (i, self.calls.served[i].channel)),
        };
        if n == 0 {
            return Err(Error::InvalidArgument);
        }
        let (i, channel) = found.ok_or(Error::NotFound)?;
        let window = self.lim.stream_window;
        let st = self.stream_mut(side, i);
        if n as usize > st.unconsumed() {
            return Err(Error::InvalidArgument);
        }
        if st.consume(n as usize, window) {
            self.offer_position(channel);
        }
        Ok(())
    }

    /// Drops the messages of a call that have no packet taken; says whether one is
    /// still in flight (spec section 7.7).
    pub(super) fn stop_streams(&mut self, i: usize) -> bool {
        let st = &mut self.calls.issued[i].stream;
        st.end_wait = false;
        st.grant_wait = false;
        let Some(out) = st.out else { return false };
        if self.is_untaken(out) {
            self.calls.issued[i].stream.out = None;
            self.drop_untaken(out);
            return false;
        }
        true
    }

    pub(super) fn stop_served_stream(&mut self, i: usize) {
        self.calls.served[i].stream.grant_wait = false;
        if let Some(out) = self.calls.served[i]
            .stream
            .out
            .filter(|&o| self.is_untaken(o))
        {
            self.calls.served[i].stream.out = None;
            self.drop_untaken(out);
        }
    }
}

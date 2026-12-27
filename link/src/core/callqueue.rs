//! The messages built from a call entry that wait for the in-flight position of
//! their channel: CANCEL, then the grants, then END (spec section 5.5).

use super::Core;
use super::calls::ServedState;
use super::listener::Listener;
use super::txmsg::Owner;
use crate::wire::{Header, kind};

impl<L: Listener> Core<L> {
    /// A message built from an entry waits for the channel.
    pub(super) fn waiting_for_position(&self, ch: usize) -> bool {
        self.calls
            .cancel_q
            .iter()
            .any(|&i| self.calls.issued[i].channel == ch)
            || self.calls.issued.iter().any(|e| {
                e.is_open() && e.channel == ch && (e.stream.end_wait || e.stream.grant_wait)
            })
            || self
                .calls
                .served
                .iter()
                .any(|e| e.state == ServedState::Handling && e.channel == ch && e.stream.grant_wait)
    }

    /// The message that takes a free position: a CANCEL, then the grants, then an END.
    pub(super) fn next_for_position(&mut self, ch: usize) -> Option<usize> {
        let q = self
            .calls
            .cancel_q
            .iter()
            .position(|&i| self.calls.issued[i].channel == ch);
        if let Some(q) = q {
            let i = self.calls.cancel_q.remove(q);
            return self.calls.issued[i].cancel;
        }
        let open = |e: &super::calls::Issued| e.is_open() && e.channel == ch;
        if let Some(i) = self
            .calls
            .issued
            .iter()
            .position(|e| open(e) && e.stream.grant_wait)
        {
            self.calls.issued[i].stream.grant_wait = false;
            return Some(self.built_out(i, kind::RGRANT, Owner::RGrant));
        }
        let handling =
            |e: &super::calls::Served| e.state == ServedState::Handling && e.channel == ch;
        if let Some(i) = self
            .calls
            .served
            .iter()
            .position(|e| handling(e) && e.stream.grant_wait)
        {
            let id = self.out_served_id(i);
            let e = &mut self.calls.served[i];
            e.stream.grant_wait = false;
            e.stream.out = Some(id);
            let m = &mut self.msgs[id];
            m.reset();
            m.channel = ch as u8;
            m.kind = kind::GRANT;
            m.acked = true;
            m.has_hdr = true;
            m.hdr = Header {
                call_id: e.call_id as u16,
                ..Header::default()
            };
            m.owner = Owner::Grant;
            m.entry = i;
            return Some(id);
        }
        if let Some(i) = self
            .calls
            .issued
            .iter()
            .position(|e| open(e) && e.stream.end_wait)
        {
            self.calls.issued[i].stream.end_wait = false;
            return Some(self.built_out(i, kind::END, Owner::End));
        }
        None
    }

    /// Builds the END or RGRANT of an issued entry.
    fn built_out(&mut self, i: usize, k: u8, owner: Owner) -> usize {
        let id = self.out_issued_id(i);
        let e = &mut self.calls.issued[i];
        e.stream.out = Some(id);
        let m = &mut self.msgs[id];
        m.reset();
        m.channel = e.channel as u8;
        m.kind = k;
        m.acked = true;
        m.has_hdr = true;
        m.hdr = Header {
            call_id: e.call_id as u16,
            ..Header::default()
        };
        m.owner = owner;
        m.entry = i;
        id
    }
}

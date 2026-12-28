//! The best-effort messages of one channel and the CLOSE (spec 5.2 and 8.5).

use super::Core;
use super::cut::cut;
use super::listener::Listener;
#[cfg(feature = "trace")]
use super::trfields::Tr;
use super::txmsg::TxMsg;
use crate::wire::{self, Data};

/// Queues the best-effort messages of one channel; its packets are taken one
/// message at a time, in order.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct BeSender {
    pub head: Option<usize>,
    tail: Option<usize>,
    next_seq: u8,
}

impl BeSender {
    pub fn take_seq(&mut self) -> u8 {
        let s = self.next_seq;
        self.next_seq = s.wrapping_add(1);
        s
    }

    pub fn kept_size(&self, msgs: &[TxMsg]) -> usize {
        self.head.map_or(0, |h| msgs[h].be_packet)
    }

    pub fn end(&mut self) {
        *self = Self::default();
    }
}

impl<L: Listener> Core<L> {
    /// Queues a best-effort message on its channel.
    pub(super) fn be_accept(&mut self, ch: usize, id: usize) {
        let seq = self.ch.be[ch].take_seq();
        let m = &mut self.msgs[id];
        m.be_seq = seq;
        m.be_offset = 0;
        m.be_packet = 0;
        m.next = None;
        let b = &mut self.ch.be[ch];
        match b.tail {
            None => b.head = Some(id),
            Some(t) => self.msgs[t].next = Some(id),
        }
        self.ch.be[ch].tail = Some(id);
    }

    /// Builds the next packet of the best-effort message of `ch` into `pkt`.
    pub(super) fn take_be(&mut self, ch: usize) -> bool {
        let Some(m) = self.ch.be[ch].head else {
            return false;
        };
        if self.msgs[m].be_packet == 0 {
            self.msgs[m].be_packet = self.packet_size();
        }
        let (seq, offset, size) = (
            self.msgs[m].be_seq,
            self.msgs[m].be_offset,
            self.msgs[m].be_packet,
        );
        let size = self.sealed_room(&self.msgs[m], size);
        let (end, _) = cut(
            &self.msgs[m],
            seq,
            offset,
            size,
            &mut self.pkt,
            &mut self.body,
        );
        self.msgs[m].be_offset = end;
        if offset == 0 {
            trace!(
                self,
                FirstOut,
                Tr::of_msg(&self.msgs[m]).seq(seq).size(self.pkt.len())
            );
        }
        if end >= self.msgs[m].payload.len() {
            trace!(self, Done, Tr::of_msg(&self.msgs[m]).seq(seq));
            let b = &mut self.ch.be[ch];
            b.head = self.msgs[m].next;
            if b.head.is_none() {
                b.tail = None;
            }
            self.release(m);
            self.freed();
        }
        true
    }

    /// Queues the CLOSE of a local close (spec section 8.5).
    pub(super) fn queue_close(&mut self, reason: u8) {
        self.ch.close_queued = true;
        self.ch.close_reason = reason;
        self.ch.close_seq = self.ch.be[0].take_seq();
    }

    pub(super) fn discard_close(&mut self) {
        self.ch.close_queued = false;
        self.sec_drop_close();
    }

    /// Builds the queued CLOSE into `pkt`.
    pub(super) fn take_close(&mut self) -> bool {
        if !self.ch.close_queued {
            return false;
        }
        self.ch.close_queued = false;
        self.body.clear();
        self.body.push(self.ch.close_reason);
        let d = Data {
            kind: 2,
            seq: self.ch.close_seq,
            body: &self.body,
            ..Data::default()
        };
        self.pkt.clear();
        wire::append_data(&mut self.pkt, &d);
        true
    }
}

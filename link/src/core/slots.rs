//! Reassembly slots (spec section 6.2).

use alloc::vec;
use alloc::vec::Vec;

use super::Core;
use super::listener::Listener;
use super::times::{NEVER, plus};
use crate::wire::{Data, Header, kind};

/// What a fragment did to a slot (spec section 6.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SlotResult {
    Copied,
    Complete,
    BadFragment,
    Duplicate,
    Gap,
}

/// Reassembles one fragmented message, keyed by (channel, ACKREQ).
pub(super) struct RxSlot {
    pub used: bool,
    pub channel: u8,
    pub seq: u8,
    pub kind: u8,
    pub ack_req: bool,
    pub has_hdr: bool,
    pub hdr: Header,
    pub total_len: usize,
    pub next_offset: usize,
    pub count: usize,
    pub buf: Vec<u8>,
    pub deadline: u64,
}

impl RxSlot {
    pub fn new(size: usize) -> Self {
        Self {
            used: false,
            channel: 0,
            seq: 0,
            kind: 0,
            ack_req: false,
            has_hdr: false,
            hdr: Header::default(),
            total_len: 0,
            next_offset: 0,
            count: 0,
            buf: vec![0; size],
            deadline: NEVER,
        }
    }

    fn matches(&self, ch: u8, ack_req: bool, seq: u8) -> bool {
        self.used && self.channel == ch && self.ack_req == ack_req && self.seq == seq
    }

    fn holds(&self, ch: u8, ack_req: bool) -> bool {
        self.used && self.channel == ch && self.ack_req == ack_req
    }

    /// Releases the slot without telling anybody.
    pub fn free(&mut self) {
        self.used = false;
        self.has_hdr = false;
        self.deadline = NEVER;
    }
}

impl<L: Listener> Core<L> {
    /// Finds the slot of a packet: channel, ACKREQ and seq all equal.
    pub(super) fn match_slot(&self, ch: u8, ack_req: bool, seq: u8) -> Option<usize> {
        self.ch
            .slots
            .iter()
            .position(|s| s.matches(ch, ack_req, seq))
    }

    /// Takes a free slot: channel 0 has its own, the others share the pool.
    pub(super) fn take_slot(&self, ch: u8) -> Option<usize> {
        let last = self.ch.slots.len() - 1;
        let range = if ch == 0 { last..last + 1 } else { 0..last };
        range.into_iter().find(|&i| !self.ch.slots[i].used)
    }

    /// Starts the reassembly of a message with its first fragment.
    pub(super) fn open_slot(
        &mut self,
        si: usize,
        d: &Data<'_>,
        a: &super::admit::Accepted,
        first: &[u8],
        now: u64,
    ) {
        let deadline = plus(now, self.lim.reassembly_ms);
        let s = &mut self.ch.slots[si];
        s.used = true;
        s.channel = d.channel;
        s.ack_req = d.ack_req;
        s.seq = d.seq;
        s.kind = a.kind;
        s.hdr = a.hdr;
        s.has_hdr = a.has_hdr;
        s.total_len = a.total;
        s.next_offset = first.len();
        s.count = 1;
        s.deadline = deadline;
        s.buf[..first.len()].copy_from_slice(first);
    }

    /// Frees a slot and releases the call entry its REQUEST had reserved.
    pub(super) fn abandon(&mut self, si: usize) {
        let s = &mut self.ch.slots[si];
        let (req, hdr) = (s.has_hdr && s.kind == kind::REQUEST, s.hdr);
        s.free();
        if req {
            self.call_abandoned(&hdr);
        }
    }

    /// Frees the slot of a key (a whole message of the key arrived).
    pub(super) fn drop_key(&mut self, ch: u8, ack_req: bool) {
        for i in 0..self.ch.slots.len() {
            if self.ch.slots[i].holds(ch, ack_req) {
                self.abandon(i);
            }
        }
    }

    pub(super) fn clear_slots(&mut self) {
        for i in 0..self.ch.slots.len() {
            if self.ch.slots[i].used {
                self.abandon(i);
            }
        }
    }

    /// Frees a slot that no fragment reached in time.
    pub(super) fn slot_timeout(&mut self, si: usize) {
        self.ch.slots[si].deadline = NEVER;
        if self.ch.slots[si].used {
            self.abandon(si);
        }
    }

    /// Gives a continuation fragment to its slot.
    pub(super) fn feed(&mut self, si: usize, offset: usize, data: &[u8], now: u64) -> SlotResult {
        let deadline = plus(now, self.lim.reassembly_ms);
        let s = &mut self.ch.slots[si];
        let r = if offset < s.next_offset {
            SlotResult::Duplicate
        } else if offset > s.next_offset {
            SlotResult::Gap
        } else if offset + data.len() > s.total_len {
            SlotResult::BadFragment
        } else {
            s.buf[s.next_offset..s.next_offset + data.len()].copy_from_slice(data);
            s.next_offset += data.len();
            s.count += 1;
            if s.next_offset == s.total_len {
                SlotResult::Complete
            } else {
                SlotResult::Copied
            }
        };
        if r != SlotResult::BadFragment {
            s.deadline = deadline;
        }
        r
    }
}

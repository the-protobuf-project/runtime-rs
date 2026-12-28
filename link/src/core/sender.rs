//! The sender of the acknowledged messages of one channel (sections 6.1 to 6.6).

use alloc::vec::Vec;

use super::Core;
use super::counter::Counter;
use super::cut::cut;
use super::listener::Listener;
use super::times::{NEVER, plus};
use super::types::LostCause;

/// The state of the acknowledged message in flight (spec 14.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    /// Packets are still to be taken.
    Sending,
    /// All taken; the final ACK is awaited.
    Waiting,
    /// BUSY came: a resend is due.
    BusyWait,
}

pub(super) const MAX_SENDS: usize = 9;

/// Window 1: at most one message is in flight on a channel (section 6.1).
pub(super) struct AckSender {
    pub m: Option<usize>,
    pub next_seq: u8,
    pub seq: u8,
    pub phase: Phase,
    pub acked_offset: usize,
    pub next_offset: usize,
    /// The end of the furthest packet taken; -1 when none was.
    pub sent_end: isize,
    pub retries: usize,
    pub sends: usize,
    pub packet_size: usize,
    pub timeout: u64,
    pub fragmented: bool,
    pub repeating: bool,
    /// End offsets of the fragments outstanding.
    pub outst: Vec<u16>,
    pub retransmit_at: u64,
    pub resend_at: u64,
}

impl AckSender {
    pub fn new() -> Self {
        Self {
            m: None,
            next_seq: 0,
            seq: 0,
            phase: Phase::Sending,
            acked_offset: 0,
            next_offset: 0,
            sent_end: -1,
            retries: 0,
            sends: 0,
            packet_size: 0,
            timeout: 0,
            fragmented: false,
            repeating: false,
            outst: Vec::with_capacity(256),
            retransmit_at: NEVER,
            resend_at: NEVER,
        }
    }

    fn restart(&mut self, seq: u8, first: u64) {
        self.seq = seq;
        self.phase = Phase::Sending;
        self.acked_offset = 0;
        self.next_offset = 0;
        self.sent_end = -1;
        self.retries = 0;
        self.timeout = first;
        self.packet_size = 0;
        self.fragmented = false;
        self.repeating = false;
        self.outst.clear();
    }

    /// The packet size kept for the message in flight.
    pub fn kept_size(&self) -> usize {
        if self.m.is_some() && self.phase != Phase::BusyWait {
            self.packet_size
        } else {
            0
        }
    }
}

impl<L: Listener> Core<L> {
    pub(super) fn accept_acked(&mut self, ch: usize, id: usize) {
        let first = self.lim.ack_initial(self.both_reliable());
        let a = &mut self.ch.ack[ch];
        a.m = Some(id);
        a.sends = 1;
        let seq = a.next_seq;
        a.restart(seq, first);
        a.next_seq = a.next_seq.wrapping_add(1);
    }

    /// A packet of the message in flight may be taken now (section 6.1).
    pub(super) fn ack_ready(&self, ch: usize) -> bool {
        let a = &self.ch.ack[ch];
        a.m.is_some()
            && a.phase == Phase::Sending
            && (self.both_reliable() || a.outst.len() < self.s.peer.frag_window)
    }

    /// Builds the next packet of the message in flight into `pkt`.
    pub(super) fn take_acked(&mut self, ch: usize, now: u64) -> bool {
        let Some(m) = self.ch.ack[ch].m else {
            return false;
        };
        if self.ch.ack[ch].packet_size == 0 {
            self.ch.ack[ch].packet_size = self.packet_size();
            self.before_first(m, now);
        }
        let reliable = self.both_reliable();
        let a = &self.ch.ack[ch];
        let (seq, offset, size) = (a.seq, a.next_offset, a.packet_size);
        let size = self.sealed_room(&self.msgs[m], size);
        let (end, frag) = cut(
            &self.msgs[m],
            seq,
            offset,
            size,
            &mut self.pkt,
            &mut self.body,
        );
        let total = self.msgs[m].payload.len();
        trace!(self, @trace_taken(ch, m));
        if self.ch.ack[ch].repeating {
            self.ctr.bump(Counter::Retransmits);
        }
        let a = &mut self.ch.ack[ch];
        a.repeating = a.repeating && (end as isize) < a.sent_end;
        a.next_offset = end;
        a.sent_end = a.sent_end.max(end as isize);
        a.fragmented = a.fragmented || frag;
        if !reliable {
            a.outst.push(end as u16);
        }
        if end >= total {
            a.phase = Phase::Waiting;
        }
        a.retransmit_at = plus(now, a.timeout);
        true
    }

    /// Restarts the retransmission timer after a progress ACK.
    pub(super) fn rearm(&mut self, ch: usize, now: u64) {
        let a = &mut self.ch.ack[ch];
        if a.m.is_some() {
            a.retransmit_at = plus(now, a.timeout);
        }
    }

    /// The retransmission timer of a channel (section 6.4).
    pub(super) fn ack_timeout(&mut self, ch: usize) {
        self.ch.ack[ch].retransmit_at = NEVER;
        if self.ch.ack[ch].m.is_none() {
            return;
        }
        let both = self.both_reliable();
        if self.ch.ack[ch].retries >= self.lim.ack_retries(both) {
            self.lose(LostCause::Retries);
            return;
        }
        let cap = self.lim.ack_cap(both);
        let a = &mut self.ch.ack[ch];
        a.retries += 1;
        a.timeout = (a.timeout * 2).min(cap);
        a.next_offset = a.acked_offset;
        a.repeating = true;
        a.phase = Phase::Sending;
        a.outst.clear();
        trace!(self, @trace_retx(ch));
    }

    /// Sends the message again as a new one (section 6.6).
    pub(super) fn busy_resend(&mut self, ch: usize) {
        let first = self.lim.ack_initial(self.both_reliable());
        let a = &mut self.ch.ack[ch];
        a.resend_at = NEVER;
        if a.m.is_some() {
            let seq = a.next_seq;
            a.restart(seq, first);
            a.sends += 1;
            a.next_seq = a.next_seq.wrapping_add(1);
            trace!(self, @trace_retx(ch));
        }
    }
}

//! The receiver state of one channel (spec section 5.2) and the ACKs it owes.

use super::Core;
use super::listener::Listener;
use super::slots::RxSlot;
use super::status::ACK_UNSUPPORTED;
use crate::wire::{self, Ack};

/// BE_STALE_WINDOW of spec section 5.2.
pub(super) const BE_STALE_WINDOW: u8 = 16;

/// Both sequence spaces and the pending ACKs of one channel.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct RxState {
    pub expected: u8,
    pub last_status: u8,
    pub finished: bool,
    pub last_be: u8,
    pub have_be: bool,
    pub final_pending: bool,
    pub progress_seq: u8,
    pub progress_offset: usize,
}

impl RxState {
    /// Ends the current acknowledged message with a status.
    pub fn finish(&mut self, status: u8) {
        self.last_status = status;
        self.finished = true;
        self.expected = self.expected.wrapping_add(1);
        self.mark_final();
    }

    /// Marks the final ACK pending; it supersedes a progress ACK.
    pub fn mark_final(&mut self) {
        self.final_pending = true;
        self.progress_offset = 0;
    }

    fn mark_progress(&mut self, seq: u8, offset: usize) {
        self.progress_seq = seq;
        self.progress_offset = offset;
    }
}

impl<L: Listener> Core<L> {
    /// Builds the pending ACK of the lowest channel into `pkt`: the final one first.
    pub(super) fn take_ack(&mut self) -> bool {
        self.pkt.clear();
        for (ch, r) in self.ch.rx.iter_mut().enumerate() {
            if r.final_pending {
                r.final_pending = false;
                let a = Ack {
                    channel: ch as u8,
                    status: r.last_status,
                    seq: r.expected.wrapping_sub(1),
                    ..Ack::default()
                };
                wire::append_ack(&mut self.pkt, &a);
                return true;
            }
            if r.progress_offset > 0 {
                let a = Ack {
                    progress: true,
                    channel: ch as u8,
                    seq: r.progress_seq,
                    offset: r.progress_offset,
                    status: 0,
                };
                r.progress_offset = 0;
                wire::append_ack(&mut self.pkt, &a);
                return true;
            }
        }
        if let Some((ch, seq)) = self.ch.absent.take() {
            let a = Ack {
                channel: ch as u8,
                status: ACK_UNSUPPORTED,
                seq,
                ..Ack::default()
            };
            wire::append_ack(&mut self.pkt, &a);
            return true;
        }
        false
    }

    /// Marks a progress ACK for the slot when section 6.2 says one is due.
    pub(super) fn mark_progress(&mut self, ch: usize, si: usize, always: bool) {
        let both = self.both_reliable();
        let due = self.lim.frag_window.div_ceil(2);
        let s: &mut RxSlot = &mut self.ch.slots[si];
        if !both && (always || s.count >= due) {
            self.ch.rx[ch].mark_progress(s.seq, s.next_offset);
            s.count = 0;
        }
    }
}

//! ACKs received (spec section 6.3).

use super::Core;
use super::counter::Counter;
use super::listener::Listener;
use super::sender::{MAX_SENDS, Phase};
use super::status::ACK_BUSY;
#[cfg(feature = "trace")]
use super::trfields::Tr;
use crate::wire::Ack;

impl<L: Listener> Core<L> {
    /// Runs spec section 6.3 on an ACK.
    pub(super) fn on_ack(&mut self, a: &Ack, now: u64) {
        let ch = usize::from(a.channel);
        if ch >= self.lim.channels {
            self.ctr.bump(Counter::NoChannel);
        } else if a.progress {
            self.on_progress_ack(ch, a.seq, a.offset, now);
        } else {
            self.on_final_ack(ch, a.seq, a.status, now);
        }
    }

    fn on_final_ack(&mut self, ch: usize, seq: u8, status: u8, now: u64) {
        let a = &self.ch.ack[ch];
        let Some(m) =
            a.m.filter(|_| a.seq == seq && a.phase != Phase::BusyWait && a.sent_end >= 0)
        else {
            self.ctr.bump(Counter::UnsolicitedAck);
            return;
        };
        trace!(
            self,
            Acked,
            Tr::of_msg(&self.msgs[m]).seq(seq).status(status)
        );
        if status == ACK_BUSY && self.ch.ack[ch].sends < MAX_SENDS && self.resend_on_busy(m) {
            self.wait_for_resend(ch, now);
        } else {
            self.finish_flight(ch, i32::from(status));
        }
    }

    fn on_progress_ack(&mut self, ch: usize, seq: u8, offset: usize, now: u64) {
        let a = &self.ch.ack[ch];
        let m =
            a.m.filter(|_| a.seq == seq && a.phase != Phase::BusyWait && a.fragmented);
        let Some(m) = m.filter(|_| !self.both_reliable()) else {
            self.ctr.bump(Counter::UnsolicitedAck);
            return;
        };
        if offset as isize > a.sent_end || offset >= self.msgs[m].payload.len() {
            self.ctr.bump(Counter::BadAck);
            return;
        }
        if offset > a.acked_offset {
            let first = self.lim.ack_initial(false);
            let a = &mut self.ch.ack[ch];
            a.acked_offset = offset;
            a.next_offset = a.next_offset.max(offset);
            a.retries = 0;
            a.timeout = first;
            a.outst.retain(|&e| usize::from(e) > offset);
            a.repeating = a.repeating && (a.next_offset as isize) < a.sent_end;
            self.rearm(ch, now);
        }
    }
}

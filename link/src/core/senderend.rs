//! The end of the message in flight: its outcome, a removal, a lost session.

use super::engine::Core;
use super::listener::Listener;
use super::sender::Phase;
use super::times::NEVER;

impl<L: Listener> Core<L> {
    /// Ends the message in flight with an outcome and offers the position to a
    /// message that waits for it.
    pub(super) fn finish_flight(&mut self, ch: usize, outcome: i32) {
        let a = &mut self.ch.ack[ch];
        let m = a.m.take();
        a.retransmit_at = NEVER;
        a.resend_at = NEVER;
        let Some(m) = m else { return };
        self.release(m);
        self.finished(m, outcome);
        if self.ch.ack[ch].m.is_none() {
            self.offer_position(ch);
        }
        self.freed();
    }

    /// No packet of `m` was taken, or `m` waits for a BUSY resend (it holds no seq).
    pub(super) fn is_untaken(&self, id: usize) -> bool {
        let a = &self.ch.ack[usize::from(self.msgs[id].channel)];
        a.m == Some(id) && (a.phase == Phase::BusyWait || a.sent_end < 0)
    }

    /// Removes a message of which no packet was taken and gives its seq back
    /// (section 5.2); the callers have checked [`Core::is_untaken`].
    pub(super) fn drop_untaken(&mut self, id: usize) {
        let ch = usize::from(self.msgs[id].channel);
        let a = &mut self.ch.ack[ch];
        if a.phase != Phase::BusyWait {
            a.next_seq = a.seq;
        }
        a.m = None;
        a.retransmit_at = NEVER;
        a.resend_at = NEVER;
        self.release(id);
        self.offer_position(ch);
        self.freed();
    }

    /// Ends the message in flight because the session is lost.
    pub(super) fn end_sender(&mut self, ch: usize) {
        let a = &mut self.ch.ack[ch];
        let m = a.m.take();
        a.next_seq = 0;
        a.retransmit_at = NEVER;
        a.resend_at = NEVER;
        if let Some(m) = m {
            self.finished(m, super::status::OUTCOME_LOST);
        }
    }
}

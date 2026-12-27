//! The wait for a resend after a BUSY ACK (spec section 6.6).

use super::engine::Core;
use super::listener::Listener;
use super::sender::Phase;
use super::times::{NEVER, plus};

const BUSY_FIRST_MS: u64 = 100;
const BUSY_CAP_MS: u64 = 3200;

impl<L: Listener> Core<L> {
    /// Puts the message in BusyWait after a BUSY ACK.
    pub(super) fn wait_for_resend(&mut self, ch: usize, now: u64) {
        let a = &mut self.ch.ack[ch];
        a.retransmit_at = NEVER;
        a.phase = Phase::BusyWait;
        a.outst.clear();
        a.resend_at = plus(now, (BUSY_FIRST_MS << (a.sends - 1)).min(BUSY_CAP_MS));
    }
}

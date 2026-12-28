//! The next unit to send (spec section 5.5).

use super::Core;
use super::listener::Listener;
use crate::wire;

impl<L: Listener> Core<L> {
    /// Writes the next unit into `out` and returns its length, or 0: a queued
    /// CLOSE, a pending HELLO, then ACKs and DATA of an open session. `out` holds
    /// at least [`Core::wire_unit_size`] bytes.
    pub(super) fn poll(&mut self, out: &mut [u8], now: u64) -> usize {
        self.pkt.clear();
        let close = self.take_close();
        let hello = if close {
            false
        } else if self.take_hello(now) {
            true
        } else if self.s.is_open_session() && (self.take_ack() || self.take_data(now)) {
            false
        } else {
            return 0;
        };
        if !hello && self.sec.is_some() && !self.seal_out(close) {
            return 0; // dropped, or the session was lost: no packet is taken
        }
        if self.pkt.len() > self.bind.usable() {
            return 0; // does not fit the unit: taken and lost
        }
        if self.bind.crc {
            let prefix = if hello {
                wire::prefix(0, 0)
            } else {
                wire::prefix(self.s.my_nonce, self.s.peer_nonce)
            };
            let crc = wire::crc32(prefix, &self.pkt);
            self.pkt.extend_from_slice(&crc.to_le_bytes());
        }
        self.ctr.bump(super::counter::Counter::PacketsOut);
        #[cfg(feature = "trace")]
        self.trace_pkt_out();
        if !self.bind.framed {
            out[..self.pkt.len()].copy_from_slice(&self.pkt);
            return self.pkt.len();
        }
        let lead = self.bind.take_frame(now);
        self.frame.clear();
        wire::append_frame(&mut self.frame, &self.pkt, lead);
        out[..self.frame.len()].copy_from_slice(&self.frame);
        self.frame.len()
    }
}

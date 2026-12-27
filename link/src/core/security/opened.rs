//! A SEALED packet that arrives (spec section 3.7, Receiver): the checks in their order, then
//! the inner packet processed as if it had arrived plain.

use super::config::SecurityCounter;
use super::hkdf::nonce_of;
use crate::core::Core;
use crate::core::counter::Counter;
use crate::core::listener::Listener;
use crate::core::types::State;
use crate::wire::{DropReason, Packet, PacketType, parse};

/// The smallest SEALED packet: the smallest inner packet is a final ACK of 3 bytes.
const MIN_SEALED: usize = 24;

impl<L: Listener> Core<L> {
    /// Steps 5 and 6 of spec section 3.5 for a SEALED packet, then the checks of section 3.7.
    pub(in crate::core) fn sealed_in(&mut self, pkt: &[u8]) {
        if pkt[0] & 0x0F != 0 {
            self.ctr.bump(Counter::from_drop(DropReason::ReservedFlag));
            return;
        }
        match self.s.state {
            State::Closed => self.ctr.bump(Counter::NotEstablished),
            State::Hello => {
                self.ctr.bump(Counter::NotEstablished);
                self.hello.send_stray(self.rx_now);
            }
            _ => self.open_sealed(pkt),
        }
    }

    /// Checks 3 to 7 of the receiver of spec section 3.7; the opened packet goes on to `inner`.
    fn open_sealed(&mut self, pkt: &[u8]) {
        let Some(sec) = self.sec.as_deref_mut() else {
            return;
        };
        let Some(mut key) = sec.rx_key.filter(|_| sec.keyed()) else {
            sec.count(SecurityCounter::NoKeys);
            return;
        };
        let mut buf = core::mem::take(&mut sec.scratch);
        buf.clear();
        let mut opened = false;
        if pkt.len() < MIN_SEALED {
            self.ctr.bump(Counter::from_drop(DropReason::Truncated));
        } else {
            let counter = u32::from_le_bytes([pkt[1], pkt[2], pkt[3], pkt[4]]);
            if !sec.window.accepts(counter) {
                sec.count(SecurityCounter::Replay);
            } else {
                buf.extend_from_slice(&pkt[5..]);
                let nonce = nonce_of(u64::from(counter));
                opened = sec.crypto.open(&key, &nonce, &[], &mut buf).is_ok();
                if opened {
                    sec.window.mark(counter);
                } else {
                    sec.count(SecurityCounter::Auth);
                }
            }
        }
        sec.crypto.wipe(&mut key);
        if opened {
            self.inner(&buf);
        }
        buf.clear();
        if let Some(sec) = self.sec.as_deref_mut() {
            sec.scratch = buf;
        }
    }

    /// Checks 8 and 9 of spec section 3.7: the inner packet is DATA or ACK of format 0, and is
    /// processed as if it had arrived plain, from step 5 on.
    fn inner(&mut self, b: &[u8]) {
        let now = self.rx_now;
        let bad = b.is_empty()
            || b[0] >> 6 != 0
            || !matches!(PacketType::of(b[0]), PacketType::Data | PacketType::Ack);
        if bad {
            self.ctr.bump(Counter::from_drop(DropReason::BadType));
            return;
        }
        if let Some(sec) = self.sec.as_deref_mut() {
            sec.rx_sealed = true;
        }
        match parse(b) {
            Ok(Packet::Data(d)) => self.on_data(&d, now),
            Ok(Packet::Ack(a)) => self.on_ack(&a, now),
            Ok(Packet::Hello(_)) => self.ctr.bump(Counter::from_drop(DropReason::BadType)),
            Err(d) => self.ctr.bump(Counter::from_drop(d)),
        }
        if let Some(sec) = self.sec.as_deref_mut() {
            sec.rx_sealed = false;
        }
    }
}

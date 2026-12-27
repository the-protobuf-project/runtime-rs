//! SEALED packets (spec section 3.7): sealing what is taken, opening what arrives, and the
//! size that a sealed message is cut to.

use super::hkdf::nonce_of;
use super::state::{Role, SecState};
use crate::core::Core;
use crate::core::control::OP_SECURE;
use crate::core::listener::Listener;
use crate::core::txmsg::TxMsg;
use crate::core::types::LostCause;
use crate::wire::PacketType;

/// The bytes a SEALED packet adds to the packet it carries: control 1, counter 4, tag 16.
pub const OVERHEAD: usize = 21;
/// The counter that is never used (spec section 3.7).
const LAST_COUNTER: u64 = 0xFFFF_FFFF;

/// What becomes of a packet that was taken at a required side.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// A packet of the handshake: it goes out as it is.
    Plain,
    /// Every other DATA and ACK packet of a keyed side.
    Seal,
    /// Not allowed at a side that is not keyed (spec section 3.7): taken and lost.
    Drop,
}

/// Decides from the bytes of a built packet: byte 0 is the control byte, byte 1 holds the
/// channel and the kind (DATA) or the status (ACK).
fn fate(sec: &SecState, pkt: &[u8], slot_is_secure: bool) -> Fate {
    let (kind, ch0) = (PacketType::of(pkt[0]), pkt[1] >> 4 == 0);
    let progress = pkt[0] & 1 != 0;
    let handshake = match kind {
        PacketType::Data => pkt[1] == OP_SECURE,
        PacketType::Ack if !ch0 => false,
        PacketType::Ack if progress => slot_is_secure,
        _ => sec.note,
    };
    if handshake {
        Fate::Plain
    } else if sec.keyed() {
        Fate::Seal
    } else if kind == PacketType::Ack && ch0 {
        Fate::Plain
    } else {
        Fate::Drop
    }
}

impl<L: Listener> Core<L> {
    /// The packet size of `m` for cutting: a sealed message loses the 21 bytes of the SEALED
    /// packet, a SECURE message does not (spec section 4.2). The size kept for the message stays
    /// the outer one.
    pub(in crate::core) fn sealed_room(&self, m: &TxMsg, size: usize) -> usize {
        match self.sec.as_deref() {
            Some(sec) if sec.keyed() && !(m.channel == 0 && m.kind == OP_SECURE) => {
                size.saturating_sub(OVERHEAD)
            }
            _ => size,
        }
    }

    /// Turns the packet in `pkt` into what goes out. False when no packet is taken: it is
    /// dropped, or the session was lost (the counter is used up, or the interface failed).
    pub(in crate::core) fn seal_out(&mut self, close: bool) -> bool {
        let slot_secure = self
            .ch
            .slots
            .last()
            .is_some_and(|s| s.used && s.kind == OP_SECURE);
        let Some(sec) = self.sec.as_deref_mut() else {
            return true;
        };
        let what = if close {
            Fate::Seal
        } else {
            fate(sec, &self.pkt, slot_secure)
        };
        match what {
            Fate::Plain => {
                let secure =
                    PacketType::of(self.pkt[0]) == PacketType::Data && self.pkt[1] == OP_SECURE;
                sec.sent1 |= secure && sec.role == Role::Initiator;
                return true;
            }
            Fate::Drop => return false,
            Fate::Seal => {}
        }
        let key = if close {
            sec.close.take()
        } else {
            sec.tx_key.map(|k| (k, sec.tx_counter))
        };
        let Some((mut key, counter)) = key else {
            return false;
        };
        let mut buf = core::mem::take(&mut sec.scratch);
        buf.clear();
        buf.extend_from_slice(&self.pkt);
        let sealed = counter < LAST_COUNTER
            && sec
                .crypto
                .seal(&key, &nonce_of(counter), &[], &mut buf)
                .is_ok();
        sec.crypto.wipe(&mut key);
        if sealed {
            self.pkt.clear();
            self.pkt.push(0x30);
            self.pkt.extend_from_slice(&(counter as u32).to_le_bytes());
            self.pkt.extend_from_slice(&buf);
            sec.tx_counter += u64::from(!close);
        }
        buf.clear();
        sec.scratch = buf;
        if !sealed && !close {
            self.lose(LostCause::Security);
        }
        sealed
    }
}

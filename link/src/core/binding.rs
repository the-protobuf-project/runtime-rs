//! What Link turned on for the transport (section 4.2).

use super::config::Facts;
use super::times::NEVER;
use crate::wire::TRAILER_SIZE;

const MIN_UNIT: usize = 20;
const MAX_UNIT: usize = 65535;
/// The idle time after which a stream frame gets an extra 00 (section 4.4).
const IDLE_GAP_MS: u64 = 100;

/// The binding: the CRC trailer, COBS framing, the unit size.
#[derive(Clone, Debug)]
pub(super) struct Binding {
    /// The CRC trailer: integrity or ordered is false.
    pub crc: bool,
    /// COBS framing: boundaries is false.
    pub framed: bool,
    /// Reliable and ordered: bit 0 of the HELLO capabilities.
    pub reliable: bool,
    pub mtu: usize,
    pub last_frame: u64,
}

impl Binding {
    pub fn new(f: &Facts) -> Self {
        Self {
            crc: !f.integrity || !f.ordered,
            framed: !f.boundaries,
            reliable: f.reliable && f.ordered,
            mtu: f.mtu,
            last_frame: NEVER,
        }
    }

    /// The largest packet this side can send (section 4.2).
    pub fn usable(&self) -> usize {
        if self.crc && !self.framed {
            self.mtu - TRAILER_SIZE
        } else {
            self.mtu
        }
    }

    /// Whether `m` is a unit size this binding can use.
    pub fn accepts(&self, m: usize) -> bool {
        let lo = MIN_UNIT
            + if self.crc && !self.framed {
                TRAILER_SIZE
            } else {
                0
            };
        (lo..=MAX_UNIT).contains(&m)
    }

    /// The size of the buffer `poll_send` needs: the frame with its two delimiters
    /// and every COBS code byte, or the unit itself.
    pub fn wire_unit_size(&self) -> usize {
        if !self.framed {
            return self.mtu;
        }
        let n = self.mtu + if self.crc { TRAILER_SIZE } else { 0 };
        n + n.div_ceil(254) + 2
    }

    /// Records that a frame is taken now and says whether it needs the extra 00 in
    /// front: the first one after up, or one 100 ms after the last.
    pub fn take_frame(&mut self, now: u64) -> bool {
        let lead = super::times::elapsed(self.last_frame, now, IDLE_GAP_MS);
        self.last_frame = now;
        lead
    }
}

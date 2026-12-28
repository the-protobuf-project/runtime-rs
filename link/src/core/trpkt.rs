//! The packet events: what a unit says about itself, from its own bytes (feature `trace`).

use super::Core;
use super::listener::Listener;
use super::trace::{TraceCode, TraceMask};
use super::trfields::Tr;
use crate::wire::{self, DropReason, Packet, kind};

/// What a plain packet (no trailer) says: its type and flags, and for DATA and ACK the channel,
/// kind, seq and fragment offset, and the ids of a message header in a first fragment.
fn describe(unit: &[u8]) -> Tr {
    let t = Tr::packet(unit.first().copied().unwrap_or(0));
    match wire::parse(unit) {
        Ok(Packet::Data(d)) => {
            let off = if d.frag { d.offset } else { 0 };
            let t = t.on_packet(d.channel, d.kind, d.seq, d.ack_req, off);
            let first = off == 0 && d.channel != 0 && d.kind <= kind::RGRANT;
            match wire::parse_header(d.kind, d.body) {
                Some((h, _)) if first => t.with_call(h.id, h.call_id),
                _ => t,
            }
        }
        Ok(Packet::Ack(a)) => t
            .on_packet(a.channel, 0, a.seq, true, a.offset)
            .status(a.status),
        _ => t,
    }
}

impl<L: Listener> Core<L> {
    /// PKT_OUT for the unit in `pkt`, built and sealed, with its trailer if the binding has one.
    pub(super) fn trace_pkt_out(&mut self) {
        if self.rep.l.trace_mask() & TraceMask::PACKETS == 0 {
            return;
        }
        let n = self.pkt.len();
        let plain = n - if self.bind.crc { wire::TRAILER_SIZE } else { 0 };
        let t = describe(&self.pkt[..plain]).size(n);
        self.emit(TraceCode::PktOut, t);
    }

    /// PKT_IN for a unit that parsed: `plain` is the packet, `size` the unit with its trailer.
    pub(super) fn trace_pkt_in(&mut self, plain: &[u8], size: usize) {
        if self.rep.l.trace_mask() & TraceMask::PACKETS != 0 {
            self.emit(TraceCode::PktIn, describe(plain).size(size));
        }
    }

    /// PKT_DROP for a unit that was dropped, with the index of its reason.
    pub(super) fn trace_drop(&mut self, d: DropReason, size: usize) {
        let t = Tr::default().size(size).aux(d.index() as u32);
        self.emit(TraceCode::PktDrop, t);
    }
}

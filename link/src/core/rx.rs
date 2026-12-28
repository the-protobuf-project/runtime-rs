//! The receive pipeline: steps 1 to 7 of spec section 3.5.

use super::Core;
use super::counter::Counter;
use super::listener::Listener;
use super::types::State;
use crate::wire::{self, DropReason, Packet, PacketType, TRAILER_SIZE};

impl<L: Listener> Core<L> {
    /// The entry of the pipeline: a stream binding cuts frames first.
    pub(super) fn rx(&mut self, data: &[u8], now: u64) {
        self.rx_now = now;
        if let Some(mut split) = self.split.take() {
            split.feed(data, |r| self.on_frame(r));
            self.split = Some(split);
        } else {
            self.unit(data);
        }
    }

    /// Takes what the splitter found: a unit or the reason it dropped one.
    fn on_frame(&mut self, r: Result<&[u8], DropReason>) {
        match r {
            Ok(content) => self.unit(content),
            Err(d) => {
                self.ctr.bump(Counter::from_drop(d));
                #[cfg(feature = "trace")]
                self.trace_drop(d, 0);
            }
        }
    }

    /// Runs steps 1 to 7 on one deframed unit.
    fn unit(&mut self, b: &[u8]) {
        if !b.is_empty() {
            self.ctr.bump(Counter::PacketsIn);
        }
        #[cfg(feature = "trace")]
        {
            self.tr.unit = b.len();
        }
        if let Some(d) = check_control(b, self.sec.is_some()) {
            self.ctr.bump(Counter::from_drop(d));
            #[cfg(feature = "trace")]
            self.trace_drop(d, b.len());
            return;
        }
        let mut pkt = b;
        if self.bind.crc {
            if b.len() <= TRAILER_SIZE {
                self.ctr.bump(Counter::Crc);
                #[cfg(feature = "trace")]
                self.trace_drop(DropReason::Crc, b.len());
                return;
            }
            let (prefix, compare) = if PacketType::of(b[0]) == PacketType::Hello {
                (wire::prefix(0, 0), true)
            } else {
                (
                    wire::prefix(self.s.peer_nonce, self.s.my_nonce),
                    self.s.is_open_session(),
                )
            };
            let (p, ok) = wire::check_trailer(b, prefix);
            pkt = p;
            if compare && !ok {
                self.ctr.bump(Counter::Crc);
                #[cfg(feature = "trace")]
                self.trace_drop(DropReason::Crc, b.len());
                return;
            }
        }
        if pkt.len() > self.lim.max_packet {
            self.ctr.bump(Counter::Oversize);
            #[cfg(feature = "trace")]
            self.trace_drop(DropReason::Oversize, b.len());
            return;
        }
        if PacketType::of(pkt[0]) == PacketType::Sealed {
            #[cfg(feature = "trace")]
            self.trace_pkt_in(pkt, b.len());
            self.sealed_in(pkt);
            return;
        }
        match wire::parse(pkt) {
            Ok(p) => {
                #[cfg(feature = "trace")]
                self.trace_pkt_in(pkt, b.len());
                self.by_state(&p);
            }
            Err(d) => {
                self.ctr.bump(Counter::from_drop(d));
                #[cfg(feature = "trace")]
                self.trace_drop(d, b.len());
            }
        }
    }

    /// Steps 6 and 7: what each packet does in each state (section 8.3).
    fn by_state(&mut self, p: &Packet<'_>) {
        let now = self.rx_now;
        if self.s.state == State::Closed {
            self.ctr.bump(Counter::NotEstablished);
            #[cfg(feature = "trace")]
            self.trace_drop(DropReason::NotEstablished, self.tr.unit);
            return;
        }
        match p {
            Packet::Hello(h) => self.on_hello(h, now),
            _ if self.s.state == State::Hello => {
                self.ctr.bump(Counter::NotEstablished);
                #[cfg(feature = "trace")]
                self.trace_drop(DropReason::NotEstablished, self.tr.unit);
                self.hello.send_stray(now);
            }
            _ if self.plain_drop(p) => {}
            Packet::Data(d) => self.on_data(d, now),
            Packet::Ack(a) => self.on_ack(a, now),
        }
    }
}

/// Step 2: the format, then the type, before any CRC.
/// A SEALED packet is a wrong type at an off side (spec section 10.2).
fn check_control(b: &[u8], required: bool) -> Option<DropReason> {
    match b.first() {
        None => Some(DropReason::EmptyFrame),
        Some(c) if c >> 6 != 0 => Some(DropReason::BadFormat),
        Some(c) if !required && PacketType::of(*c) == PacketType::Sealed => {
            Some(DropReason::BadType)
        }
        _ => None,
    }
}

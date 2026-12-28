//! DATA received: the entry, the answers and the delivery (spec section 5).

use super::Core;
use super::admit::Accepted;
use super::control::{OP_CLOSE, OP_PING, OP_SECURE, OP_SETUP};
use super::counter::Counter;
use super::events::Message;
use super::listener::Listener;
use super::slots::RxSlot;
use super::status::*;
#[cfg(feature = "trace")]
use super::trfields::Tr;
use crate::wire::{Data, Header, kind};

/// A message whose answer is being decided.
#[derive(Clone, Copy, Debug)]
pub(super) struct Arrived {
    pub channel: u8,
    pub kind: u8,
    pub ack_req: bool,
    pub has_hdr: bool,
    pub hdr: Header,
    #[cfg(feature = "trace")]
    pub seq: u8,
}

impl Arrived {
    pub fn of(d: &Data<'_>, a: &Accepted) -> Self {
        Self {
            channel: d.channel,
            kind: a.kind,
            ack_req: d.ack_req,
            has_hdr: a.has_hdr,
            hdr: a.hdr,
            #[cfg(feature = "trace")]
            seq: d.seq,
        }
    }

    pub fn of_slot(s: &RxSlot) -> Self {
        Self {
            channel: s.channel,
            kind: s.kind,
            ack_req: s.ack_req,
            has_hdr: s.has_hdr,
            hdr: s.hdr,
            #[cfg(feature = "trace")]
            seq: s.seq,
        }
    }

    pub fn bare(d: &Data<'_>) -> Self {
        Self {
            channel: d.channel,
            kind: d.kind,
            ack_req: d.ack_req,
            has_hdr: false,
            hdr: Header::default(),
            #[cfg(feature = "trace")]
            seq: d.seq,
        }
    }
}

impl<L: Listener> Core<L> {
    /// The entry of DATA in ESTABLISHED and OPEN.
    pub(super) fn on_data(&mut self, d: &Data<'_>, now: u64) {
        if usize::from(d.channel) >= self.lim.channels {
            self.ctr.bump(Counter::NoChannel);
            if d.ack_req {
                self.ch.absent = Some((usize::from(d.channel), d.seq));
            }
        } else if self.violates_ack_req(d) {
            self.ctr.bump(Counter::Protocol);
        } else if d.ack_req {
            self.receive_acked(d, now);
        } else {
            self.receive_be(d, now);
        }
    }

    /// Step 2 of spec section 5.4.
    fn violates_ack_req(&self, d: &Data<'_>) -> bool {
        let first = !d.frag || d.offset == 0;
        if d.channel == 0 {
            if !d.ack_req && d.frag {
                return true;
            }
            let needs = d.kind <= OP_PING || (d.kind == OP_SECURE && self.sec.is_some());
            return first && ((needs && !d.ack_req) || (d.kind == OP_CLOSE && d.ack_req));
        }
        let last = if self.lim.stream_window > 0 {
            kind::RGRANT
        } else {
            kind::CANCEL
        };
        first && !d.ack_req && d.kind >= kind::REQUEST && d.kind <= last
    }

    /// Ends an acknowledged message with a status: its seq is consumed.
    pub(super) fn answer(&mut self, a: &Arrived, status: u8, release: bool) {
        if release && a.has_hdr && a.kind == kind::REQUEST {
            self.call_abandoned(&a.hdr);
        }
        self.answered(a, status);
        self.ch.rx[usize::from(a.channel)].finish(status);
    }

    /// Counts a refusal and tells the control channel the fate of a SETUP.
    pub(super) fn answered(&mut self, a: &Arrived, status: u8) {
        if status == ACK_AUTH {
            self.sec_count(super::SecurityCounter::Auth);
        } else if status != ACK_OK {
            self.ctr.bump(refused_counter(status));
        }
        if a.channel == 0 && a.kind == OP_SETUP {
            self.setup_answered(status);
        }
        if a.channel == 0 {
            self.sec_answered(a.kind, status);
        }
    }

    /// Hands a complete message to its handler and returns the ACK status (7.3).
    pub(super) fn deliver(&mut self, a: &Arrived, payload: &[u8], now: u64) -> u8 {
        if a.channel == 0 {
            self.complete_control(a.kind, payload)
        } else if a.kind == kind::PUBLISH {
            #[cfg(feature = "trace")]
            {
                self.tr.cur = Tr::incoming(a.channel, a.kind, &a.hdr, a.ack_req).seq(a.seq);
            }
            trace!(self, In, self.tr.cur.size(payload.len()));
            let m = Message {
                channel: usize::from(a.channel),
                id: u32::from(a.hdr.id),
                acknowledged: a.ack_req,
                payload,
            };
            let r = self.run_message(&m);
            self.handler_status(r)
        } else if a.has_hdr {
            #[cfg(feature = "trace")]
            {
                self.tr.cur = Tr::incoming(a.channel, a.kind, &a.hdr, a.ack_req).seq(a.seq);
            }
            self.call_deliver(a.channel, a.kind, &a.hdr, payload, now)
        } else {
            ACK_UNSUPPORTED
        }
    }

    /// Delivers the message of a completed slot; the buffer is lent for the call.
    pub(super) fn deliver_slot(&mut self, si: usize, now: u64) -> u8 {
        let msg = Arrived::of_slot(&self.ch.slots[si]);
        let buf = core::mem::take(&mut self.ch.slots[si].buf);
        let total = self.ch.slots[si].total_len;
        self.ch.slots[si].free();
        let status = self.deliver(&msg, &buf[..total], now);
        self.ch.slots[si].buf = buf;
        status
    }
}

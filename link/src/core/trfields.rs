//! What an emission site says: the fields of an event that its site knows (feature `trace`).

use super::txmsg::TxMsg;
use crate::wire::{Header, kind};

/// What an emission site says; every field it leaves out is 0.
#[derive(Clone, Copy, Debug, Default)]
pub struct Tr {
    pub(in crate::core) side: u8,
    pub(in crate::core) channel: u8,
    pub(in crate::core) kind: u8,
    pub(in crate::core) id: u16,
    pub(in crate::core) call_id: u16,
    pub(in crate::core) seq: u8,
    pub(in crate::core) ack_req: bool,
    pub(in crate::core) status: u8,
    pub(in crate::core) size: u32,
    pub(in crate::core) aux: u32,
    pub(in crate::core) ptype: u8,
    pub(in crate::core) pflags: u8,
}

impl Tr {
    /// An own message as the sender knows it: side 1 for the messages of a callee.
    pub fn of_msg(m: &TxMsg) -> Self {
        let served = matches!(m.kind, kind::REPLY | kind::RITEM | kind::GRANT);
        Self {
            side: u8::from(served),
            channel: m.channel,
            kind: m.kind,
            id: m.hdr.id,
            call_id: m.hdr.call_id,
            ack_req: m.acked,
            ..Self::default()
        }
    }

    /// A message that arrived: side 1 for the messages of a caller.
    pub fn incoming(channel: u8, k: u8, h: &Header, ack_req: bool) -> Self {
        let caller = !matches!(k, kind::REPLY | kind::RITEM | kind::GRANT);
        Self {
            side: u8::from(caller),
            channel,
            kind: k,
            id: h.id,
            call_id: h.call_id,
            ack_req,
            ..Self::default()
        }
    }

    /// A call as one end knows it: `served` is true at the callee.
    pub fn call(served: bool, channel: usize, k: u8, id: u32, call_id: u32) -> Self {
        Self {
            side: u8::from(served),
            channel: channel as u8,
            kind: k,
            id: id as u16,
            call_id: call_id as u16,
            ack_req: true,
            ..Self::default()
        }
    }

    /// A packet: its type and flags, which every packet event has.
    pub fn packet(control: u8) -> Self {
        Self {
            ptype: (control >> 4) & 3,
            pflags: control & 15,
            ..Self::default()
        }
    }

    /// The channel, kind, seq, space and fragment offset of a DATA or ACK packet.
    pub fn on_packet(mut self, channel: u8, k: u8, seq: u8, ack_req: bool, offset: usize) -> Self {
        (self.channel, self.kind, self.seq, self.ack_req) = (channel, k, seq, ack_req);
        self.aux = offset as u32;
        self
    }

    /// The call id of a packet that carries a message header.
    pub fn with_call(mut self, id: u16, call_id: u16) -> Self {
        (self.id, self.call_id) = (id, call_id);
        self
    }

    /// The sequence number, once it is known.
    pub fn seq(mut self, v: u8) -> Self {
        self.seq = v;
        self
    }

    /// The status field.
    pub fn status(mut self, v: u8) -> Self {
        self.status = v;
        self
    }

    /// The size field.
    pub fn size(mut self, v: usize) -> Self {
        self.size = v as u32;
        self
    }

    /// The aux field.
    pub fn aux(mut self, v: u32) -> Self {
        self.aux = v;
        self
    }
}

//! Admission of a DATA packet: steps 3 to 8 of spec section 5.4.

use super::Core;
use super::limits::{CONTROL_LIMIT, FIRST_ID};
use super::listener::Listener;
use super::status::*;
use crate::wire::{Data, Header, has_no_payload, kind, parse_header};

/// A message that passed admission.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Accepted {
    pub kind: u8,
    pub hdr: Header,
    pub has_hdr: bool,
    /// The length of the message header in the body.
    pub hlen: usize,
    /// The length of the whole payload.
    pub total: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Accepted,
    Refused,
    BadFragment,
}

/// What the head of a first packet says: the status, the header, its length.
pub(super) struct Head {
    pub status: u8,
    pub hdr: Header,
    pub has_hdr: bool,
    pub hlen: usize,
}

fn refuse(status: u8) -> Head {
    Head {
        status,
        hdr: Header::default(),
        has_hdr: false,
        hlen: 0,
    }
}

impl<L: Listener> Core<L> {
    /// Reads the message header of a first packet: its status is OK, UNSUPPORTED
    /// or MALFORMED (steps 4 and 5).
    pub(super) fn parse_head(&self, d: &Data<'_>) -> Head {
        let first = !d.frag || d.offset == 0;
        if d.channel == 0 || !first {
            return refuse(if d.frag && first && d.body.is_empty() {
                ACK_MALFORMED
            } else {
                ACK_OK
            });
        }
        let k = d.kind;
        if k > kind::RGRANT || (k >= kind::ITEM && self.lim.stream_window == 0) {
            return refuse(ACK_UNSUPPORTED);
        }
        let Some((hdr, payload)) = parse_header(k, d.body) else {
            return refuse(ACK_MALFORMED);
        };
        let none = has_no_payload(k);
        if (none && d.frag) || (!none && d.frag && payload.is_empty()) {
            return refuse(ACK_MALFORMED);
        }
        Head {
            status: ACK_OK,
            hdr,
            has_hdr: true,
            hlen: d.body.len() - payload.len(),
        }
    }

    /// Steps 3 to 5: the state, the opcode, the message header.
    pub(super) fn read_head(&self, d: &Data<'_>) -> Head {
        if d.channel != 0 && !self.ch.setup_recv {
            return refuse(ACK_NOT_OPEN);
        }
        if d.channel == 0 {
            let s = self.opcode_status(d.kind);
            if s != ACK_OK {
                return refuse(s);
            }
        }
        self.parse_head(d)
    }

    /// The part of admission that needs no size and no id: it answers at once or
    /// drops a first fragment that is longer than its `total_len`.
    pub(super) fn early(&self, d: &Data<'_>, h: &Head) -> Option<(Verdict, u8)> {
        if h.status != ACK_OK {
            Some((Verdict::Refused, h.status))
        } else if d.frag && d.body.len() - h.hlen > d.total_len {
            Some((Verdict::BadFragment, 0))
        } else {
            None
        }
    }

    /// Runs admission steps 3 to 8 on a whole packet or a first fragment.
    pub(super) fn judge(&mut self, d: &Data<'_>) -> (Verdict, u8, Accepted) {
        let h = self.read_head(d);
        if let Some((v, s)) = self.early(d, &h) {
            return (v, s, Accepted::default());
        }
        let total = if d.frag {
            d.total_len
        } else {
            d.body.len() - h.hlen
        };
        let limit = if d.channel == 0 {
            CONTROL_LIMIT
        } else {
            self.lim.max_message
        };
        if total > limit {
            return (Verdict::Refused, ACK_TOO_LARGE, Accepted::default());
        }
        let s = self.id_check(d.kind, &h.hdr, h.has_hdr);
        if s >= 0 {
            return (Verdict::Refused, s as u8, Accepted::default());
        }
        let a = Accepted {
            kind: d.kind,
            hdr: h.hdr,
            has_hdr: h.has_hdr,
            hlen: h.hlen,
            total,
        };
        (Verdict::Accepted, 0, a)
    }

    /// Step 8: the id of a PUBLISH or REQUEST and the call of the rest. Returns -1
    /// to go on, else the status that answers the message (OK too).
    fn id_check(&mut self, k: u8, h: &Header, has: bool) -> i32 {
        if !has {
            return -1;
        }
        if k >= kind::ITEM {
            return self.call_admit_stream(k, h);
        }
        if k != kind::PUBLISH && k != kind::REQUEST {
            return -1;
        }
        let id = usize::from(h.id);
        if id < FIRST_ID || id >= FIRST_ID + self.s.agreed_names {
            return i32::from(ACK_UNKNOWN_ID);
        }
        if k == kind::REQUEST {
            self.call_admit_request(h)
        } else {
            -1
        }
    }

    /// A FRAG packet at offset 0 whose payload is the whole message.
    pub(super) fn complete_in_itself(&self, d: &Data<'_>) -> bool {
        if !d.frag || d.offset != 0 {
            return false;
        }
        let h = self.parse_head(d);
        h.status == ACK_OK && d.body.len() - h.hlen == d.total_len
    }
}

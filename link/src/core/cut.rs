//! Cutting a message into packets (spec section 6.1).

use alloc::vec::Vec;

use super::txmsg::TxMsg;
use crate::wire::{self, Data};

/// The fixed part of a DATA packet: control, channel and kind, seq.
const DATA_FIXED: usize = 3;

/// Builds the packet of `m` that starts at `offset` into `pkt` and returns the
/// end offset it reaches and whether it is a fragment. `body` is scratch.
pub(super) fn cut(
    m: &TxMsg,
    seq: u8,
    offset: usize,
    size: usize,
    pkt: &mut Vec<u8>,
    body: &mut Vec<u8>,
) -> (usize, bool) {
    let mut d = Data {
        ack_req: m.acked,
        channel: m.channel,
        kind: m.kind,
        seq,
        ..Data::default()
    };
    let total = m.payload.len();
    body.clear();
    if m.has_hdr {
        wire::append_header(body, m.kind, &m.hdr);
    }
    let head = body.len();
    let end;
    if offset == 0 && DATA_FIXED + head + total <= size {
        body.extend_from_slice(&m.payload);
        end = total;
    } else if offset == 0 {
        let room = size - DATA_FIXED - 1 - var_size(total) - head;
        end = room.min(total);
        d.frag = true;
        d.total_len = total;
        body.extend_from_slice(&m.payload[..end]);
    } else {
        let room = size - DATA_FIXED - var_size(offset);
        end = offset + room.min(total - offset);
        d.frag = true;
        d.offset = offset;
    }
    d.body = if offset == 0 {
        body
    } else {
        &m.payload[offset..end]
    };
    pkt.clear();
    wire::append_data(pkt, &d);
    (end, d.frag)
}

/// The length of a varint.
fn var_size(v: usize) -> usize {
    match v {
        0..=0x7F => 1,
        0x80..=0x3FFF => 2,
        _ => 3,
    }
}

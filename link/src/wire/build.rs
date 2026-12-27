//! Building a packet.

use alloc::vec::Vec;

use super::packet::{Ack, Data, Hello, PacketType};
use super::varint::append_varint;

/// Appends the HELLO packet to `dst`.
pub fn append_hello(dst: &mut Vec<u8>, h: &Hello) {
    dst.push(u8::from(h.echo));
    dst.push(h.versions);
    dst.extend_from_slice(&h.my_nonce.to_le_bytes());
    dst.extend_from_slice(&h.echo_nonce.to_le_bytes());
    dst.extend_from_slice(&h.max_packet.to_le_bytes());
    dst.extend_from_slice(&h.max_message.to_le_bytes());
    dst.extend_from_slice(&[h.frag_window, h.capabilities]);
    dst.extend_from_slice(&h.names_count.to_le_bytes());
}

/// Appends the DATA packet to `dst`. In a continuation fragment the caller puts
/// the kind of the first fragment in `kind` (spec section 3.2).
pub fn append_data(dst: &mut Vec<u8>, d: &Data<'_>) {
    let control = (PacketType::Data as u8) << 4 | u8::from(d.frag) | u8::from(d.ack_req) << 1;
    dst.extend_from_slice(&[control, d.channel << 4 | d.kind & 15, d.seq]);
    if d.frag {
        append_varint(dst, d.offset as u32);
        if d.offset == 0 {
            append_varint(dst, d.total_len as u32);
        }
    }
    dst.extend_from_slice(d.body);
}

/// Appends the ACK packet to `dst`.
pub fn append_ack(dst: &mut Vec<u8>, a: &Ack) {
    let status = if a.progress { 0 } else { a.status & 15 };
    let control = (PacketType::Ack as u8) << 4 | u8::from(a.progress);
    dst.extend_from_slice(&[control, a.channel << 4 | status, a.seq]);
    if a.progress {
        append_varint(dst, a.offset as u32);
    }
}

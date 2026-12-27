//! Parsing a packet (spec section 3.5 steps 2 and 5).

use super::drop::DropReason;
use super::packet::{
    Ack, Data, FIXED_SIZE, HELLO_SIZE, Hello, MAX_NAMES, MAX_OFFSET, MAX_TOTAL_LEN, MIN_MAX_PACKET,
    Packet, PacketType,
};
use super::varint::{VarintError, read_varint};

/// Runs steps 2 and 5 of spec section 3.5 on a packet whose framing and CRC
/// trailer are gone: the format, the type, the reserved flag bits, the fixed part
/// and every packet-level varint, in the order of the specification.
///
/// It returns the drop reason of the first failure. A SEALED packet is
/// [`DropReason::BadType`]: this build has no security (spec section 10.2). An
/// empty input is [`DropReason::EmptyFrame`]. The body of a DATA packet aliases `b`.
pub fn parse(b: &[u8]) -> Result<Packet<'_>, DropReason> {
    let Some(&c) = b.first() else {
        return Err(DropReason::EmptyFrame);
    };
    if c >> 6 != 0 {
        return Err(DropReason::BadFormat);
    }
    match PacketType::of(c) {
        PacketType::Hello => parse_hello(b),
        PacketType::Data => parse_data(b),
        PacketType::Ack => parse_ack(b),
        PacketType::Sealed => Err(DropReason::BadType),
    }
}

fn le16(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}

fn le32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

fn parse_hello(b: &[u8]) -> Result<Packet<'_>, DropReason> {
    if b.len() < HELLO_SIZE {
        return Err(DropReason::Truncated);
    }
    let h = Hello {
        echo: b[0] & 1 != 0,
        versions: b[1],
        my_nonce: le32(b, 2),
        echo_nonce: le32(b, 6),
        max_packet: le16(b, 10),
        max_message: le16(b, 12),
        frag_window: b[14],
        capabilities: b[15],
        names_count: le16(b, 16),
    };
    let (lo, hi) = (h.versions & 15, h.versions >> 4);
    if lo < 1
        || lo > hi
        || h.my_nonce == 0
        || h.max_packet < MIN_MAX_PACKET
        || h.max_message < 1
        || h.frag_window < 1
        || h.names_count > MAX_NAMES
    {
        return Err(DropReason::BadHello);
    }
    Ok(Packet::Hello(h))
}

/// Reads a packet-level varint of at most 3 bytes in `lo..=hi`.
fn varint_field(b: &[u8], lo: usize, hi: usize) -> Result<(usize, usize), DropReason> {
    match read_varint(b, 3) {
        Err(VarintError::Truncated) => Err(DropReason::Truncated),
        Err(VarintError::Bad) => Err(DropReason::BadVarint),
        Ok((v, n)) if (lo..=hi).contains(&(v as usize)) => Ok((v as usize, n)),
        Ok(_) => Err(DropReason::BadVarint),
    }
}

fn parse_data(b: &[u8]) -> Result<Packet<'_>, DropReason> {
    if b[0] & 0x0C != 0 {
        return Err(DropReason::ReservedFlag);
    }
    if b.len() < FIXED_SIZE {
        return Err(DropReason::Truncated);
    }
    let mut d = Data {
        frag: b[0] & 1 != 0,
        ack_req: b[0] & 2 != 0,
        channel: b[1] >> 4,
        kind: b[1] & 15,
        seq: b[2],
        ..Data::default()
    };
    let mut pos = FIXED_SIZE;
    if d.frag {
        let (off, n) = varint_field(&b[pos..], 0, MAX_OFFSET)?;
        d.offset = off;
        pos += n;
        if off == 0 {
            let (total, n) = varint_field(&b[pos..], 1, MAX_TOTAL_LEN)?;
            d.total_len = total;
            pos += n;
        }
        if off > 0 && pos >= b.len() {
            return Err(DropReason::BadFragment);
        }
    }
    d.body = &b[pos..];
    Ok(Packet::Data(d))
}

fn parse_ack(b: &[u8]) -> Result<Packet<'_>, DropReason> {
    if b[0] & 0x0E != 0 {
        return Err(DropReason::ReservedFlag);
    }
    if b.len() < FIXED_SIZE {
        return Err(DropReason::Truncated);
    }
    let mut a = Ack {
        progress: b[0] & 1 != 0,
        channel: b[1] >> 4,
        status: b[1] & 15,
        seq: b[2],
        offset: 0,
    };
    if a.progress {
        if a.status != 0 {
            return Err(DropReason::ReservedFlag);
        }
        a.offset = varint_field(&b[FIXED_SIZE..], 1, MAX_OFFSET)?.0;
    }
    Ok(Packet::Ack(a))
}

//! The CRC-32 trailer (spec section 4.3).

use alloc::vec::Vec;

/// The size of the CRC trailer in bytes.
pub const TRAILER_SIZE: usize = 4;

/// The reflected polynomial of CRC-32/ISO-HDLC.
const POLY: u32 = 0xEDB8_8320;

const TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { (c >> 1) ^ POLY } else { c >> 1 };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

fn update(state: u32, bytes: &[u8]) -> u32 {
    bytes.iter().fold(state, |s, &b| {
        TABLE[((s ^ u32::from(b)) & 0xFF) as usize] ^ (s >> 8)
    })
}

/// The 8 bytes that start the input of the CRC (spec section 4.3): the sender's
/// nonce then the receiver's nonce, each as a u32 little endian, or 8 zero bytes
/// for a HELLO.
pub fn prefix(sender: u32, receiver: u32) -> [u8; 8] {
    let mut p = [0u8; 8];
    p[..4].copy_from_slice(&sender.to_le_bytes());
    p[4..].copy_from_slice(&receiver.to_le_bytes());
    p
}

/// CRC-32/ISO-HDLC over `prefix` then `packet`, for a prefix of any length (the
/// function cases of the vectors also use an empty one). The check value of
/// `"123456789"` is `0xCBF43926`.
pub fn checksum(prefix: &[u8], packet: &[u8]) -> u32 {
    !update(update(!0, prefix), packet)
}

/// CRC-32 of a packet with the 8 byte prefix of [`prefix()`].
pub fn crc32(prefix: [u8; 8], packet: &[u8]) -> u32 {
    checksum(&prefix, packet)
}

/// Appends `packet` and its 4 byte CRC trailer to `dst`.
pub fn append_trailer(dst: &mut Vec<u8>, prefix: [u8; 8], packet: &[u8]) {
    dst.extend_from_slice(packet);
    dst.extend_from_slice(&crc32(prefix, packet).to_le_bytes());
}

/// Strips the trailer of `unit` and reports whether the CRC matches `prefix`.
///
/// A unit shorter than 5 bytes is not ok (spec section 3.5 step 3). The stripped
/// packet is returned either way, empty for a unit shorter than the trailer.
pub fn check_trailer(unit: &[u8], prefix: [u8; 8]) -> (&[u8], bool) {
    let Some(n) = unit.len().checked_sub(TRAILER_SIZE) else {
        return (&[], false);
    };
    let (packet, trailer) = unit.split_at(n);
    let ok = n != 0 && trailer == crc32(prefix, packet).to_le_bytes();
    (packet, ok)
}

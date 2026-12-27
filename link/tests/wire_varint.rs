//! Varints of spec section 1.

use link::wire::{VarintError, append_varint, read_varint};

fn enc(v: u32) -> Vec<u8> {
    let mut b = Vec::new();
    append_varint(&mut b, v);
    b
}

#[test]
fn the_lengths_and_the_bytes() {
    assert_eq!(enc(0), [0x00]);
    assert_eq!(enc(127), [0x7F]);
    assert_eq!(enc(128), [0x80, 0x01]);
    assert_eq!(enc(16383), [0xFF, 0x7F]);
    assert_eq!(enc(16384), [0x80, 0x80, 0x01]);
    assert_eq!(enc(2_097_151), [0xFF, 0xFF, 0x7F]);
    assert_eq!(enc(u32::MAX), [0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
}

#[test]
fn round_trip() {
    for v in (0..70_000u32).chain([u32::MAX, u32::MAX - 1, 1 << 28, (1 << 28) - 1]) {
        let b = enc(v);
        assert_eq!(read_varint(&b, 5), Ok((v, b.len())), "{v}");
    }
}

#[test]
fn only_the_minimal_form() {
    assert_eq!(read_varint(&[0x80, 0x00], 5), Err(VarintError::Bad));
    assert_eq!(read_varint(&[0xFF, 0x80, 0x00], 5), Err(VarintError::Bad));
    assert_eq!(read_varint(&[0x00], 5), Ok((0, 1)));
}

#[test]
fn truncated_against_bad() {
    assert_eq!(read_varint(&[], 3), Err(VarintError::Truncated));
    assert_eq!(read_varint(&[0x80], 3), Err(VarintError::Truncated));
    assert_eq!(read_varint(&[0x80, 0x80], 3), Err(VarintError::Truncated));
    // the allowed length is reached with the continuation bit set: bad, not truncated
    assert_eq!(read_varint(&[0x80, 0x80, 0x80], 3), Err(VarintError::Bad));
    assert_eq!(
        read_varint(&[0x80, 0x80, 0x80, 0x01], 3),
        Err(VarintError::Bad)
    );
}

#[test]
fn a_fifth_byte_above_15_does_not_fit_a_u32() {
    assert_eq!(
        read_varint(&[0xFF, 0xFF, 0xFF, 0xFF, 0x10], 5),
        Err(VarintError::Bad)
    );
    assert_eq!(
        read_varint(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F], 5),
        Ok((u32::MAX, 5))
    );
    // a maximum above 5 is 5
    assert_eq!(
        read_varint(&[0x80, 0x80, 0x80, 0x80, 0x80, 0x01], 9),
        Err(VarintError::Bad)
    );
}

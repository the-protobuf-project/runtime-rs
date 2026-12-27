//! The CRC-32 trailer of spec section 4.3.

use link::wire::{append_trailer, check_trailer, checksum, crc32, prefix};

/// A bit-at-a-time CRC-32/ISO-HDLC, written apart from the table of the crate.
fn reference(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

#[test]
fn check_value() {
    assert_eq!(checksum(&[], b"123456789"), 0xCBF4_3926);
    assert_eq!(checksum(b"1234", b"56789"), 0xCBF4_3926);
    assert_eq!(checksum(&[], &[]), 0);
}

#[test]
fn matches_the_reference() {
    let mut rng = common::Rng(0x1234_5678_9ABC_DEF1);
    for n in 0..300 {
        let (p, q) = (rng.bytes(n % 9, 4), rng.bytes(n, 5));
        let all: Vec<u8> = p.iter().chain(&q).copied().collect();
        assert_eq!(checksum(&p, &q), reference(&all), "{n}");
    }
}

#[test]
fn prefix_is_two_little_endian_nonces() {
    assert_eq!(
        prefix(0x1122_3344, 0xA1B2_C3D4),
        [0x44, 0x33, 0x22, 0x11, 0xD4, 0xC3, 0xB2, 0xA1]
    );
    assert_eq!(prefix(0, 0), [0; 8]);
}

#[test]
fn trailer_round_trip_and_damage() {
    let pre = prefix(7, 9);
    let mut unit = Vec::new();
    append_trailer(&mut unit, pre, b"packet");
    assert_eq!(unit.len(), 10);
    assert_eq!(unit[6..], crc32(pre, b"packet").to_le_bytes());
    assert_eq!(check_trailer(&unit, pre), (&b"packet"[..], true));
    assert!(!check_trailer(&unit, prefix(9, 7)).1);
    for i in 0..unit.len() {
        let mut bad = unit.clone();
        bad[i] ^= 0x10;
        assert!(!check_trailer(&bad, pre).1, "byte {i}");
    }
}

#[test]
fn a_short_unit_is_never_ok() {
    let pre = prefix(0, 0);
    assert_eq!(check_trailer(&[1, 2, 3], pre), (&[][..], false));
    // four bytes are a trailer with no packet: not ok either (spec 3.5 step 3)
    assert_eq!(
        check_trailer(&crc32(pre, &[]).to_le_bytes(), pre),
        (&[][..], false)
    );
}

mod common;

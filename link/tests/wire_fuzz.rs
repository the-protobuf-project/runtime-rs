//! Deterministic fuzzing of every parser: no input panics, and what is accepted round-trips.

mod common;

use link::wire::{
    Packet, Splitter, append_ack, append_cobs, append_data, append_hello, check_trailer,
    decode_cobs, parse, parse_header, prefix,
};

const ROUNDS: usize = 20_000;

fn input(rng: &mut common::Rng) -> Vec<u8> {
    let n = rng.below(40);
    let mut b = rng.bytes(n, 4);
    if let Some(first) = b.first_mut() {
        *first &= 0x3F; // most inputs get past the format check
    }
    b
}

#[test]
fn parse_never_panics_and_rebuilds_what_it_accepts() {
    let mut rng = common::Rng(0xDEAD_BEEF);
    let mut accepted = 0;
    for _ in 0..ROUNDS {
        let b = input(&mut rng);
        let Ok(p) = parse(&b) else { continue };
        accepted += 1;
        let mut out = Vec::new();
        match p {
            Packet::Hello(h) => append_hello(&mut out, &h),
            Packet::Data(d) => append_data(&mut out, &d),
            Packet::Ack(a) => append_ack(&mut out, &a),
        }
        // a rebuilt packet parses to the same value (a HELLO may carry more than 18 bytes)
        assert_eq!(parse(&out), Ok(p), "{b:?}");
    }
    assert!(accepted > 1000, "only {accepted} inputs were accepted");
}

#[test]
fn headers_never_panic() {
    let mut rng = common::Rng(99);
    for _ in 0..ROUNDS {
        let b = input(&mut rng);
        for kind in 0..=16 {
            if let Some((_, payload)) = parse_header(kind, &b) {
                assert!(payload.len() <= b.len());
            }
        }
    }
}

#[test]
fn cobs_round_trips_and_decode_never_panics() {
    let mut rng = common::Rng(5);
    for _ in 0..ROUNDS {
        let b = input(&mut rng);
        let mut dec = Vec::new();
        let _ = decode_cobs(&mut dec, &b);
        let mut e = Vec::new();
        append_cobs(&mut e, &b);
        let mut d = Vec::new();
        decode_cobs(&mut d, &e).unwrap();
        assert_eq!(d, b);
    }
}

#[test]
fn trailer_and_splitter_never_panic() {
    let mut rng = common::Rng(11);
    let mut s = Splitter::new(60, true);
    for _ in 0..ROUNDS {
        let b = input(&mut rng);
        let _ = check_trailer(&b, prefix(1, 2));
        s.feed(&b, |r| {
            if let Ok(c) = r {
                assert!(!c.is_empty() && c.len() <= 64);
            }
        });
    }
}

//! COBS framing of spec section 4.4.

mod common;

use link::wire::{CobsError, append_cobs, append_frame, decode_cobs, encoded_size};

fn enc(src: &[u8]) -> Vec<u8> {
    let mut v = Vec::new();
    append_cobs(&mut v, src);
    v
}

fn dec(src: &[u8]) -> Result<Vec<u8>, CobsError> {
    let mut v = Vec::new();
    decode_cobs(&mut v, src).map(|()| v)
}

#[test]
fn the_table_of_the_specification() {
    assert_eq!(enc(&[]), [0x01]);
    assert_eq!(enc(&[0]), [0x01, 0x01]);
    assert_eq!(enc(&[0, 0]), [0x01, 0x01, 0x01]);
    assert_eq!(
        enc(&[0x11, 0x22, 0x00, 0x33]),
        [0x03, 0x11, 0x22, 0x02, 0x33]
    );
    assert_eq!(
        enc(&[0x11, 0x22, 0x33, 0x44]),
        [0x05, 0x11, 0x22, 0x33, 0x44]
    );
    assert_eq!(
        enc(&[0x11, 0x00, 0x00, 0x00]),
        [0x02, 0x11, 0x01, 0x01, 0x01]
    );
}

#[test]
fn runs_of_254_and_255_bytes() {
    let run = vec![0x55u8; 254];
    let mut want = vec![0xFF];
    want.extend(&run);
    assert_eq!(enc(&run), want);
    let long = vec![0x55u8; 255];
    let mut want = vec![0xFF];
    want.extend(&long[..254]);
    want.extend([0x02, 0x55]);
    assert_eq!(enc(&long), want);
    assert_eq!(dec(&want).unwrap(), long);
}

#[test]
fn decode_inverts_encode_and_the_size_is_a_bound() {
    let mut rng = common::Rng(42);
    for n in (0..700).step_by(3) {
        for zeros in [2, 7, 1000] {
            let src = rng.bytes(n, zeros);
            let e = enc(&src);
            assert!(!e.contains(&0));
            assert!(e.len() <= encoded_size(n), "{n}");
            assert_eq!(dec(&e).unwrap(), src);
        }
    }
}

#[test]
fn non_canonical_input_decodes() {
    assert_eq!(dec(&[0x01]).unwrap(), Vec::<u8>::new());
    assert_eq!(dec(&[0x01, 0x01]).unwrap(), [0]);
    assert_eq!(dec(&[0x02, 0x11]).unwrap(), [0x11]);
    let mut full = vec![0xFF];
    full.extend([1u8; 254]);
    assert_eq!(dec(&full).unwrap(), vec![1u8; 254]);
}

#[test]
fn bad_input_is_refused_and_leaves_dst_alone() {
    for bad in [
        &[0x00][..],
        &[0x03, 0x11],
        &[0x02, 0x00],
        &[0x03, 0x11, 0x00],
        &[0x03, 0x00, 0x11],
    ] {
        let mut dst = vec![9, 9];
        assert_eq!(decode_cobs(&mut dst, bad), Err(CobsError), "{bad:?}");
        assert_eq!(dst, [9, 9]);
    }
}

#[test]
fn frames_carry_the_delimiter_and_the_lead() {
    let mut f = Vec::new();
    append_frame(&mut f, &[0x11, 0x00], false);
    assert_eq!(f, [0x02, 0x11, 0x01, 0x00]);
    let mut f = Vec::new();
    append_frame(&mut f, &[0x11, 0x00], true);
    assert_eq!(f, [0x00, 0x02, 0x11, 0x01, 0x00]);
}

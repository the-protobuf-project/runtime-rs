//! The primitives of the provider, through the crypto interface, against published vectors:
//! FIPS 180 SHA-256, RFC 4231 HMAC-SHA-256, RFC 5869 HKDF built from that HMAC, RFC 7748 X25519
//! and RFC 8439 ChaCha20-Poly1305. The values are in `data.rs`, with the Mbed TLS file of each.

mod data;

use link::core::{Crypto, CryptoError, KEY_SIZE, Key, NONCE_SIZE};
use link::provider::Provider;

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn key(s: &str) -> Key {
    hex(s).try_into().expect("32 bytes")
}

fn provider() -> Provider {
    Provider::new().expect("the system has a random source")
}

#[test]
fn sha256_matches_the_nist_vectors_in_one_part_and_two() {
    let mut p = provider();
    for (input, digest) in data::SHA256 {
        let (m, want) = (hex(input), key(digest));
        assert_eq!(p.sha256(&m, &[]).unwrap(), want, "{input:.16}");
        let (a, b) = m.split_at(m.len() / 2);
        assert_eq!(p.sha256(a, b).unwrap(), want, "two parts of {input:.16}");
        assert_eq!(
            p.sha256(&[], &m).unwrap(),
            want,
            "the other order of {input:.16}"
        );
    }
}

#[test]
fn hmac_sha256_matches_rfc_4231_with_short_and_long_keys() {
    let mut p = provider();
    for (k, m, mac) in data::HMAC {
        let (k, m, want) = (hex(k), hex(m), key(mac));
        assert_eq!(
            p.hmac_sha256(&k, &m, &[]).unwrap(),
            want,
            "key of {}",
            k.len()
        );
        let (a, b) = m.split_at(m.len() / 2);
        assert_eq!(
            p.hmac_sha256(&k, a, b).unwrap(),
            want,
            "two parts, key of {}",
            k.len()
        );
    }
}

/// HKDF (RFC 5869) built from the HMAC of the interface, as the core builds Noise's.
fn hkdf(p: &mut Provider, salt: &[u8], ikm: &[u8], info: &[u8], len: usize) -> Vec<u8> {
    let zero = [0u8; KEY_SIZE];
    let prk = p
        .hmac_sha256(if salt.is_empty() { &zero } else { salt }, ikm, &[])
        .unwrap();
    let (mut okm, mut t) = (Vec::new(), Vec::new());
    for i in 1..=len.div_ceil(KEY_SIZE) {
        let mut input = t.clone();
        input.extend_from_slice(info);
        input.push(i as u8);
        t = p.hmac_sha256(&prk, &input, &[]).unwrap().to_vec();
        okm.extend_from_slice(&t);
    }
    okm.truncate(len);
    okm
}

#[test]
fn hkdf_built_from_the_interface_matches_rfc_5869() {
    let mut p = provider();
    for (salt, ikm, info, okm) in data::HKDF {
        let want = hex(okm);
        let got = hkdf(&mut p, &hex(salt), &hex(ikm), &hex(info), want.len());
        assert_eq!(got, want, "salt of {} bytes", salt.len() / 2);
    }
}

#[test]
fn x25519_matches_rfc_7748_and_ignores_the_top_bit_of_the_peer_value() {
    let mut p = provider();
    for (private, peer, shared) in data::X25519 {
        let got = p.dh(&key(private), &key(peer)).unwrap();
        assert_eq!(got, key(shared), "private {private:.8}");
    }
    let (alice, bob) = (key(data::X25519[0].0), key(data::X25519[1].0));
    let (pa, pb) = (Provider::public_key(&alice), Provider::public_key(&bob));
    assert_eq!(pa, key(data::X25519[1].1), "Alice's public value");
    assert_eq!(pb, key(data::X25519[0].1), "Bob's public value");
}

#[test]
fn x25519_gives_zeros_for_a_point_of_small_order_and_the_core_checks_for_them() {
    let mut p = provider();
    let private = key(data::X25519[0].0);
    for point in [[0u8; 32], {
        let mut one = [0u8; 32];
        one[0] = 1;
        one
    }] {
        let got = p.dh(&private, &point);
        assert!(matches!(got, Ok(z) if p.equal(&z, &[0; 32])) || got == Err(CryptoError::Rejected));
    }
}

#[test]
fn chacha20_poly1305_matches_rfc_8439_seals_and_opens() {
    let mut p = provider();
    for (k, n, aad, plain, cipher, tag) in data::CHACHA {
        let (k, aad) = (key(k), hex(aad));
        let nonce: [u8; NONCE_SIZE] = hex(n).try_into().unwrap();
        let mut want = hex(cipher);
        want.extend_from_slice(&hex(tag));
        let mut buf = hex(plain);
        p.seal(&k, &nonce, &aad, &mut buf).unwrap();
        assert_eq!(buf, want, "seal");
        p.open(&k, &nonce, &aad, &mut buf).unwrap();
        assert_eq!(buf, hex(plain), "open");
    }
}

#[test]
fn chacha20_poly1305_refuses_a_changed_tag_text_aad_nonce_or_key() {
    let mut p = provider();
    let (k, n, aad, plain, ..) = data::CHACHA[0];
    let (k, aad) = (key(k), hex(aad));
    let nonce: [u8; NONCE_SIZE] = hex(n).try_into().unwrap();
    let mut sealed = hex(plain);
    p.seal(&k, &nonce, &aad, &mut sealed).unwrap();
    type Case = (Vec<u8>, Key, [u8; NONCE_SIZE], Vec<u8>);
    let mut tests: Vec<Case> = Vec::new();
    for at in [0, sealed.len() / 2, sealed.len() - 1] {
        let mut bad = sealed.clone();
        bad[at] ^= 1;
        tests.push((bad, k, nonce, aad.clone()));
    }
    tests.push((sealed.clone(), k, nonce, b"other".to_vec()));
    tests.push((sealed.clone(), k, [9; NONCE_SIZE], aad.clone()));
    tests.push((sealed.clone(), [1; KEY_SIZE], nonce, aad.clone()));
    for (mut buf, k, n, a) in tests {
        assert_eq!(p.open(&k, &n, &a, &mut buf), Err(CryptoError::Auth));
    }
    let mut short = vec![0u8; 15];
    assert_eq!(p.open(&k, &nonce, &aad, &mut short), Err(CryptoError::Auth));
}

#[test]
fn the_random_source_gives_a_fresh_pair_whose_public_value_follows_from_the_private_one() {
    let mut p = provider();
    let (a, b) = (p.generate_keypair().unwrap(), p.generate_keypair().unwrap());
    assert_ne!(a.private, b.private);
    assert_eq!(a.public, Provider::public_key(&a.private));
    let (ab, ba) = (
        p.dh(&a.private, &b.public).unwrap(),
        p.dh(&b.private, &a.public).unwrap(),
    );
    assert_eq!(ab, ba);
    assert!(
        !format!("{a:?}").contains(&format!("{:?}", a.private)),
        "Debug hides the private value"
    );
}

#[test]
fn equal_compares_and_wipe_zeroes() {
    let p = provider();
    assert!(p.equal(&[1, 2, 3], &[1, 2, 3]));
    assert!(!p.equal(&[1, 2, 3], &[1, 2, 4]));
    assert!(!p.equal(&[1, 2, 3], &[1, 2]));
    let mut buf = [7u8; 40];
    p.wipe(&mut buf);
    assert_eq!(buf, [0; 40]);
}

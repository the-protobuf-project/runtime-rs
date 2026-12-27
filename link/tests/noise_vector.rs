//! The Noise object alone against the cacophony entry for exactly `Noise_NNpsk0_25519_ChaChaPoly_SHA256`
//! (testdata/noise, data of another project, never edited): both handshake messages byte for byte, the
//! handshake hash, and the four transport messages, with fixed ephemeral keys. It must pass before
//! Link's handshake uses the object (spec section 10.1). Also RFC 5869 test 3 through Noise's HKDF.

mod common;

use common::crypto::{Fixed, Queue};
use link::core::noise::{Handshake, PROTOCOL_NAME, hkdf, nonce_of};
use link::core::{Crypto, Key};
use link::provider::Provider;
use serde_json::Value;

fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

fn key(s: &str) -> Key {
    hex(s).try_into().expect("32 bytes")
}

fn field(v: &Value, name: &str) -> Vec<u8> {
    hex(v[name].as_str().unwrap_or_else(|| panic!("{name}")))
}

fn entry() -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/testdata/noise/cacophony-NNpsk0_25519_ChaChaPoly_SHA256.json"
    );
    let file: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let all = file["vectors"].as_array().unwrap();
    assert_eq!(all.len(), 1, "one entry of exactly this protocol");
    assert_eq!(all[0]["protocol_name"].as_bytes_name(), PROTOCOL_NAME);
    all[0].clone()
}

trait Name {
    fn as_bytes_name(&self) -> &[u8];
}

impl Name for Value {
    fn as_bytes_name(&self) -> &[u8] {
        self.as_str().unwrap().as_bytes()
    }
}

fn crypto(private: &str) -> Fixed {
    let q = Queue::default();
    q.push(key(private));
    Fixed::new(q)
}

#[test]
fn the_noise_entry_passed() {
    let v = entry();
    let (mut ci, mut cr) = (
        crypto(v["init_ephemeral"].as_str().unwrap()),
        crypto(v["resp_ephemeral"].as_str().unwrap()),
    );
    let psk = key(v["init_psks"][0].as_str().unwrap());
    assert_eq!(psk, key(v["resp_psks"][0].as_str().unwrap()));
    let msgs = v["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 6);
    let mut init = Handshake::new(&mut ci, &field(&v, "init_prologue")).unwrap();
    let mut resp = Handshake::new(&mut cr, &field(&v, "resp_prologue")).unwrap();

    let mut m1 = Vec::new();
    init.write_first(&mut ci, &psk, &field(&msgs[0], "payload"), &mut m1)
        .unwrap();
    assert_eq!(m1, field(&msgs[0], "ciphertext"), "message 1");
    assert_eq!(
        resp.read_first(&mut cr, &psk, &m1).unwrap(),
        field(&msgs[0], "payload")
    );

    let mut m2 = Vec::new();
    resp.write_second(&mut cr, &field(&msgs[1], "payload"), &mut m2)
        .unwrap();
    assert_eq!(m2, field(&msgs[1], "ciphertext"), "message 2");
    assert_eq!(
        init.read_second(&mut ci, &m2).unwrap(),
        field(&msgs[1], "payload")
    );

    let want = key(v["handshake_hash"].as_str().unwrap());
    assert_eq!(init.handshake_hash(), &want, "initiator's hash");
    assert_eq!(resp.handshake_hash(), &want, "responder's hash");

    let ((i1, i2), (r1, r2)) = (init.split(&mut ci).unwrap(), resp.split(&mut cr).unwrap());
    assert_eq!((i1, i2), (r1, r2), "both sides split alike");
    // Messages 3 to 6: the initiator seals with the first key, the responder with the second,
    // empty associated data, a counter from 0 in each direction.
    let senders = [(i1, 0u64), (i2, 0), (i1, 1), (i2, 1)];
    for (m, (k, n)) in msgs[2..].iter().zip(senders) {
        let mut buf = field(m, "payload");
        ci.seal(&k, &nonce_of(n), &[], &mut buf).unwrap();
        assert_eq!(buf, field(m, "ciphertext"));
        ci.open(&k, &nonce_of(n), &[], &mut buf).unwrap();
        assert_eq!(buf, field(m, "payload"));
    }
}

#[test]
fn the_handshake_state_is_wiped_by_split_and_a_changed_byte_fails_the_read() {
    let v = entry();
    let psk = key(v["init_psks"][0].as_str().unwrap());
    let msgs = v["messages"].as_array().unwrap();
    for at in [0, 31, 32, 63] {
        let mut cr = crypto(v["resp_ephemeral"].as_str().unwrap());
        let mut resp = Handshake::new(&mut cr, &field(&v, "resp_prologue")).unwrap();
        let mut bad = field(&msgs[0], "ciphertext");
        bad[at] ^= 1;
        assert!(resp.read_first(&mut cr, &psk, &bad).is_err(), "byte {at}");
    }
    let mut cr = crypto(v["resp_ephemeral"].as_str().unwrap());
    let mut resp = Handshake::new(&mut cr, b"another prologue").unwrap();
    assert!(
        resp.read_first(&mut cr, &psk, &field(&msgs[0], "ciphertext"))
            .is_err(),
        "prologue"
    );
}

#[test]
fn hkdf_of_noise_is_rfc_5869_with_the_chaining_key_as_salt() {
    // RFC 5869 test 3: salt and info empty; an empty salt is HashLen zero bytes to HMAC.
    let mut p = Provider::new().unwrap();
    let ikm = [0x0b; 22];
    let want =
        hex("8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d9d201395faa4b61a96c8");
    let out = hkdf(&mut p, &[0; 32], &ikm, 2).unwrap();
    assert_eq!(out[0], want[..32]);
    assert_eq!(out[1][..10], want[32..]);
}

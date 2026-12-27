//! The handshake object of `Noise_NNpsk0_25519_ChaChaPoly_SHA256` (spec section 10.1; Noise
//! revision 34): `-> psk, e` then `<- e, ee`, the payloads given by the caller (empty in Link).
//!
//! Called in the order of its role: the initiator `write_first` then `read_second`; the
//! responder `read_first` then `write_second`; then `split`. The key pair comes from the crypto
//! interface at the moment it is needed (spec section 10.4). A failed read is
//! [`CryptoError::Auth`]; a value that X25519 rejects, or a result of 32 zero bytes, is
//! [`CryptoError::Rejected`] (spec section 10.3); a fault of the library is
//! [`CryptoError::Failed`]. After an error the object is not used again; `clear` wipes it.

use alloc::vec::Vec;

use super::crypto::{Crypto, CryptoError, KEY_SIZE, Key, KeyPair, TAG_SIZE};
use super::noise_sym::Symmetric;

pub use super::hkdf::{hkdf, nonce_of};

/// The protocol name of suite 1 (spec section 10.1), 36 ASCII bytes.
pub const PROTOCOL_NAME: &[u8] = b"Noise_NNpsk0_25519_ChaChaPoly_SHA256";

/// One handshake in progress.
pub struct Handshake {
    sym: Symmetric,
    e: Option<KeyPair>,
    re: Option<Key>,
}

impl Handshake {
    /// Starts a handshake: the protocol name is hashed (36 bytes is more than 32) and the
    /// prologue is mixed in.
    pub fn new(c: &mut dyn Crypto, prologue: &[u8]) -> Result<Self, CryptoError> {
        let mut sym = Symmetric::new(c, PROTOCOL_NAME)?;
        sym.mix_hash(c, prologue)?;
        Ok(Self {
            sym,
            e: None,
            re: None,
        })
    }

    /// The handshake hash h; it is complete after the second message.
    pub fn handshake_hash(&self) -> &Key {
        self.sym.hash()
    }

    /// Initiator, message 1: the pre-shared key, then e. Appends e (32 bytes) and the sealed
    /// payload to `out`. The caller wipes its copy of `psk`.
    pub fn write_first(
        &mut self,
        c: &mut dyn Crypto,
        psk: &Key,
        payload: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        self.sym.mix_key_and_hash(c, psk)?;
        self.put_e(c, out)?;
        self.sym.encrypt_and_hash(c, payload, out)
    }

    /// Responder, message 1: the pre-shared key, then re. The payload.
    pub fn read_first(
        &mut self,
        c: &mut dyn Crypto,
        psk: &Key,
        msg: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        self.sym.mix_key_and_hash(c, psk)?;
        let body = self.get_e(c, msg)?;
        self.sym.decrypt_and_hash(c, body)
    }

    /// Responder, message 2: e, then ee. Appends e and the sealed payload to `out`.
    pub fn write_second(
        &mut self,
        c: &mut dyn Crypto,
        payload: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        self.put_e(c, out)?;
        self.mix_dh(c)?;
        self.sym.encrypt_and_hash(c, payload, out)
    }

    /// Initiator, message 2: re, then ee. The payload.
    pub fn read_second(&mut self, c: &mut dyn Crypto, msg: &[u8]) -> Result<Vec<u8>, CryptoError> {
        let body = self.get_e(c, msg)?;
        self.mix_dh(c)?;
        self.sym.decrypt_and_hash(c, body)
    }

    /// Split (after the second message): the transport keys, the first for the initiator's
    /// packets. The handshake state is wiped.
    pub fn split(&mut self, c: &mut dyn Crypto) -> Result<(Key, Key), CryptoError> {
        let keys = self.sym.split(c);
        self.clear(c);
        keys
    }

    /// Wipes what the handshake holds: the private value, the chaining key, the cipher key.
    pub fn clear(&mut self, c: &mut dyn Crypto) {
        self.sym.clear(c);
        if let Some(e) = self.e.as_mut() {
            c.wipe(&mut e.private);
        }
        self.e = None;
        self.re = None;
    }

    fn put_e(&mut self, c: &mut dyn Crypto, out: &mut Vec<u8>) -> Result<(), CryptoError> {
        let pair = c.generate_keypair()?;
        let public = pair.public;
        self.e = Some(pair);
        self.sym.mix_hash(c, &public)?;
        self.sym.mix_key(c, &public)?;
        out.extend_from_slice(&public);
        Ok(())
    }

    /// Reads re from the front of `msg`; the rest is the sealed payload.
    fn get_e<'m>(&mut self, c: &mut dyn Crypto, msg: &'m [u8]) -> Result<&'m [u8], CryptoError> {
        if msg.len() < KEY_SIZE + TAG_SIZE {
            return Err(CryptoError::Auth);
        }
        let (re, body) = msg.split_at(KEY_SIZE);
        let re: Key = re.try_into().map_err(|_| CryptoError::Auth)?;
        self.re = Some(re);
        self.sym.mix_hash(c, &re)?;
        self.sym.mix_key(c, &re)?;
        Ok(body)
    }

    /// MixKey(DH(e, re)); a rejected value or an all-zero result is `Rejected` (spec 10.3).
    fn mix_dh(&mut self, c: &mut dyn Crypto) -> Result<(), CryptoError> {
        let (Some(e), Some(re)) = (self.e.as_mut(), self.re) else {
            return Err(CryptoError::Failed);
        };
        let shared = c.dh(&e.private, &re);
        c.wipe(&mut e.private);
        let mut shared = shared?;
        let r = if c.equal(&shared, &[0; KEY_SIZE]) {
            Err(CryptoError::Rejected)
        } else {
            self.sym.mix_key(c, &shared)
        };
        c.wipe(&mut shared);
        r
    }
}

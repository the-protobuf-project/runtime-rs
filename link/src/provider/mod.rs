//! A provider of the crypto interface on published crates (feature `provider`).
//!
//! Link writes no cryptography and neither does this module: every primitive is a library's.
//!
//! | Primitive | Crate |
//! |---|---|
//! | X25519 with a chosen private key | `curve25519-dalek` 4.1.3 (`MontgomeryPoint`, clamped as RFC 7748 says) |
//! | ChaCha20-Poly1305, SHA-256, HMAC-SHA-256, the random source | `ring` 0.17.14 |
//! | the constant-time compare | `subtle` 2.6.1 |
//! | the wipe | `zeroize` |
//!
//! `ring` has X25519 only with a private key that it generates, and the vectors of the shared
//! test files need fixed ephemeral keys, so the key agreement is the other crate's.
//!
//! **This design needs an independent review before a product relies on it** (spec section 10).
//! Nothing here is called secure or reviewed.

use alloc::vec::Vec;
use core::fmt;

use curve25519_dalek::montgomery::MontgomeryPoint;
use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac};
use subtle::ConstantTimeEq;
use zeroize::Zeroize;

use crate::core::{Crypto, CryptoError, KEY_SIZE, Key, KeyPair, NONCE_SIZE};

/// The operating system has no cryptographic random source, so security cannot be enabled
/// (spec section 10.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoRandomSource;

impl fmt::Display for NoRandomSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("link: no cryptographic random source: security is not enabled")
    }
}

impl core::error::Error for NoRandomSource {}

/// The crypto interface on `ring` and `curve25519-dalek`.
pub struct Provider {
    rng: SystemRandom,
}

impl Provider {
    /// A provider, after one draw from the random source to see that it works.
    pub fn new() -> Result<Self, NoRandomSource> {
        let rng = SystemRandom::new();
        let mut probe = [0u8; KEY_SIZE];
        let ok = rng.fill(&mut probe).is_ok();
        probe.zeroize();
        if ok {
            Ok(Self { rng })
        } else {
            Err(NoRandomSource)
        }
    }

    /// The public value of a private X25519 value (RFC 7748 section 6.1). A harness that returns
    /// fixed key pairs through the interface builds them with it.
    pub fn public_key(private: &Key) -> Key {
        MontgomeryPoint::mul_base_clamped(*private).to_bytes()
    }
}

fn aead_key(key: &Key) -> Result<LessSafeKey, CryptoError> {
    UnboundKey::new(&CHACHA20_POLY1305, key)
        .map(LessSafeKey::new)
        .map_err(|_| CryptoError::Failed)
}

fn out(bytes: &[u8]) -> Result<Key, CryptoError> {
    bytes.try_into().map_err(|_| CryptoError::Failed)
}

impl Crypto for Provider {
    fn generate_keypair(&mut self) -> Result<KeyPair, CryptoError> {
        let mut private = [0u8; KEY_SIZE];
        self.rng
            .fill(&mut private)
            .map_err(|_| CryptoError::Failed)?;
        let public = Self::public_key(&private);
        Ok(KeyPair { private, public })
    }

    fn dh(&mut self, private: &Key, public: &Key) -> Result<Key, CryptoError> {
        Ok(MontgomeryPoint(*public).mul_clamped(*private).to_bytes())
    }

    fn sha256(&mut self, a: &[u8], b: &[u8]) -> Result<Key, CryptoError> {
        let mut ctx = digest::Context::new(&digest::SHA256);
        ctx.update(a);
        ctx.update(b);
        out(ctx.finish().as_ref())
    }

    fn hmac_sha256(&mut self, key: &[u8], a: &[u8], b: &[u8]) -> Result<Key, CryptoError> {
        let key = hmac::Key::new(hmac::HMAC_SHA256, key);
        let mut ctx = hmac::Context::with_key(&key);
        ctx.update(a);
        ctx.update(b);
        out(ctx.sign().as_ref())
    }

    fn seal(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        aead_key(key)?
            .seal_in_place_append_tag(Nonce::assume_unique_for_key(*nonce), Aad::from(aad), buf)
            .map_err(|_| CryptoError::Failed)
    }

    fn open(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        let plain = aead_key(key)?
            .open_in_place(Nonce::assume_unique_for_key(*nonce), Aad::from(aad), buf)
            .map_err(|_| CryptoError::Auth)?
            .len();
        buf.truncate(plain);
        Ok(())
    }

    fn equal(&self, a: &[u8], b: &[u8]) -> bool {
        a.ct_eq(b).into()
    }

    fn wipe(&self, buf: &mut [u8]) {
        buf.zeroize();
    }
}

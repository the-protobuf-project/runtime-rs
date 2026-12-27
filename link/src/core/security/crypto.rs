//! The crypto interface: every primitive of Link's protection, supplied by the application.
//!
//! Link writes no cryptography (spec section 10.1). The core holds the Noise state machine and
//! Link's framing and calls everything else through [`Crypto`]: X25519, ChaCha20-Poly1305,
//! SHA-256, HMAC-SHA-256, the random source, the constant-time compare and the wipe.
//!
//! **This design needs an independent review before a product relies on it** (spec section 10).

use alloc::vec::Vec;
use core::fmt;

/// The size of a key, a hash and an X25519 value in bytes.
pub const KEY_SIZE: usize = 32;
/// The size of the ChaCha20-Poly1305 tag in bytes.
pub const TAG_SIZE: usize = 16;
/// The size of the ChaCha20-Poly1305 nonce in bytes.
pub const NONCE_SIZE: usize = 12;

/// A 32-byte key, hash or X25519 value.
pub type Key = [u8; KEY_SIZE];

/// Why an operation of the interface did not give its result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CryptoError {
    /// A fault that is neither of the other two: the random source gave no bytes, or the
    /// library reported an internal error. A fault of the platform, not of the peer
    /// (spec section 10.3, "Failure of the crypto interface").
    Failed,
    /// `open`: the tag does not verify.
    Auth,
    /// `dh`: the library rejects the peer's public value.
    Rejected,
}

impl fmt::Display for CryptoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Failed => "link: the crypto interface failed",
            Self::Auth => "link: the tag does not verify",
            Self::Rejected => "link: the X25519 value is rejected",
        })
    }
}

impl core::error::Error for CryptoError {}

/// An X25519 key pair. The private value is secret: the core wipes it when it is dead, and
/// `Debug` does not print it.
#[derive(Clone, PartialEq, Eq)]
pub struct KeyPair {
    /// The private value.
    pub private: Key,
    /// The public value, the u-coordinate of the private value times the base point.
    pub public: Key,
}

impl fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyPair")
            .field("private", &"<secret>")
            .field("public", &self.public)
            .finish()
    }
}

/// What Link needs from a cryptographic library, supplied by the application: PSA Crypto,
/// Mbed TLS, a crate. Every method must be the published algorithm, and none may fall back to
/// another one: an interface that lacks one refuses to be made (spec section 10.2).
///
/// **This design needs an independent review before a product relies on it** (spec section 10).
pub trait Crypto: Send {
    /// A fresh X25519 key pair from the platform's cryptographic random generator. This is the
    /// only place where randomness enters; a test harness returns fixed pairs.
    fn generate_keypair(&mut self) -> Result<KeyPair, CryptoError>;

    /// X25519 (RFC 7748) of `private` and the peer's `public` value. A library that refuses
    /// the value returns [`CryptoError::Rejected`]; one that does not may return 32 zero
    /// bytes, which the core checks for itself (spec section 10.3).
    fn dh(&mut self, private: &Key, public: &Key) -> Result<Key, CryptoError>;

    /// SHA-256 of `a` followed by `b` (either may be empty).
    fn sha256(&mut self, a: &[u8], b: &[u8]) -> Result<Key, CryptoError>;

    /// HMAC-SHA-256 (RFC 4231) of `a` followed by `b`, under a key of any length.
    fn hmac_sha256(&mut self, key: &[u8], a: &[u8], b: &[u8]) -> Result<Key, CryptoError>;

    /// ChaCha20-Poly1305 (RFC 8439): `buf` holds the plain text and is replaced by the
    /// ciphertext followed by the 16-byte tag.
    fn seal(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError>;

    /// ChaCha20-Poly1305: `buf` holds the ciphertext and the tag and is replaced by the plain
    /// text. A tag that does not verify is [`CryptoError::Auth`]; `buf` is then not to be used.
    fn open(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError>;

    /// Whether `a` and `b` are equal, in time that does not depend on where they differ.
    fn equal(&self, a: &[u8], b: &[u8]) -> bool;

    /// Overwrites `buf` with zeros so that the compiler cannot remove the write.
    fn wipe(&self, buf: &mut [u8]);
}

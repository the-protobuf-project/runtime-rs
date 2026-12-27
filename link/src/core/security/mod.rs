//! Link's protection (spec sections 3.7, 8.6 and 10): the interface that the application
//! supplies, the Noise handshake object, and the state machine that glues them to the core.
//!
//! Nothing here is compiled into a decision of an off side: a core that never calls
//! `enable_security` behaves byte for byte as before.
//!
//! **This design needs an independent review before a product relies on it** (spec section 10).
//! Nothing in this package is called secure.

mod config;
mod crypto;
mod exchange;
mod handshake;
mod hkdf;
pub mod noise;
mod noise_sym;
mod opened;
mod plain;
mod prologue;
mod replay;
mod sealed;
mod state;

pub use config::{KeyLookup, SECURITY_COUNTER_NAMES, Security, SecurityCounter, SecurityError};
pub use crypto::{Crypto, CryptoError, KEY_SIZE, Key, KeyPair, NONCE_SIZE, TAG_SIZE};
pub(super) use plain::Carry;
pub(super) use prologue::hello_part;
pub(super) use state::SecState;

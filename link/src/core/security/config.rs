//! What the application gives the core to protect a link: the interface, the key id, the keys.

use alloc::boxed::Box;
use core::fmt;

use super::crypto::{Crypto, Key};

/// The pre-shared keys of the application: a function from a key id to a 32-byte key
/// (spec section 10.4). Link keeps none, logs none, and wipes its copy after use. The lookup
/// must not call into the link. Any `FnMut(u8) -> Option<[u8; 32]>` that is `Send` is one.
pub trait KeyLookup: Send {
    /// The key named `key_id`, or none.
    fn key(&mut self, key_id: u8) -> Option<Key>;
}

impl<F: FnMut(u8) -> Option<Key> + Send> KeyLookup for F {
    fn key(&mut self, key_id: u8) -> Option<Key> {
        self(key_id)
    }
}

/// The protection of one link: the crypto interface, the key id of this side's own handshakes
/// and the key lookup. Giving it to [`Core::enable_security`](crate::core::Core::enable_security)
/// makes the side required (spec section 10.2); nothing else does.
///
/// **This design needs an independent review before a product relies on it** (spec section 10).
#[allow(dead_code)] // read by the handshake, the next step
pub struct Security {
    pub(super) crypto: Box<dyn Crypto>,
    pub(super) key_id: u8,
    pub(super) keys: Box<dyn KeyLookup>,
}

impl Security {
    /// The protection with this interface, the key id of this side's own handshakes (0 to 255)
    /// and the application's keys.
    pub fn new(crypto: impl Crypto + 'static, key_id: u8, keys: impl KeyLookup + 'static) -> Self {
        Self {
            crypto: Box::new(crypto),
            key_id,
            keys: Box::new(keys),
        }
    }
}

impl fmt::Debug for Security {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Security")
            .field("key_id", &self.key_id)
            .finish_non_exhaustive()
    }
}

/// Why [`Core::enable_security`](crate::core::Core::enable_security) refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecurityError {
    /// The core is not CLOSED: security is enabled before the first `transport_up`.
    NotClosed,
    /// Security is enabled already.
    AlreadyEnabled,
}

impl fmt::Display for SecurityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotClosed => "link: security is enabled while the core is CLOSED",
            Self::AlreadyEnabled => "link: security is enabled already",
        })
    }
}

impl core::error::Error for SecurityError {}

/// The four counters that exist only at a required side (spec section 3.6). They are not in
/// [`Counter`](crate::core::Counter): an off side counts none of them, and the 35 counters of a
/// build without security stay as they are.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SecurityCounter {
    /// PLAIN: a plain DATA or ACK packet that a required side does not process.
    Plain,
    /// NO_KEYS: a SEALED packet at a required side that is not keyed.
    NoKeys,
    /// REPLAY: a SEALED packet whose counter the replay window refuses.
    Replay,
    /// AUTH: a SEALED packet whose tag fails, or a SECURE message answered AUTH.
    Auth,
}

/// The names of the security counters, as the vector files write them.
pub const SECURITY_COUNTER_NAMES: [&str; 4] = ["PLAIN", "NO_KEYS", "REPLAY", "AUTH"];

impl SecurityCounter {
    /// The name of the counter as the vector files write it.
    pub const fn name(self) -> &'static str {
        SECURITY_COUNTER_NAMES[self as usize]
    }

    /// The counter with this name in the vector files.
    pub fn from_name(name: &str) -> Option<Self> {
        let i = SECURITY_COUNTER_NAMES.iter().position(|n| *n == name)?;
        Some([Self::Plain, Self::NoKeys, Self::Replay, Self::Auth][i])
    }
}

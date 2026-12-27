//! The protection of a security case: the provider of the crate with the ephemeral keys of the
//! case, and the hook that sets a send counter. Only a build with the features `provider` and
//! `test-hooks` runs security cases; any other skips them by name and counts them.

use link::core::Core;

use crate::ctx::Ctx;
use crate::spec::LinkSpec;

/// Whether this build runs the cases that need security.
pub const RUNS: bool = cfg!(all(feature = "provider", feature = "test-hooks"));

#[cfg(all(feature = "provider", feature = "test-hooks"))]
#[path = "../common/crypto.rs"]
mod crypto;

#[cfg(all(feature = "provider", feature = "test-hooks"))]
mod real {
    use super::*;
    use link::core::Security;

    /// The queue of ephemeral keys that the key-pair source of the case draws from.
    #[derive(Default)]
    pub struct Prot(crypto::Queue);

    impl Prot {
        /// One more private X25519 key (the step `ephemeral`).
        pub fn push(&self, k: [u8; 32]) {
            self.0.push(k);
        }

        /// How many key pairs were asked for while the queue was empty.
        pub fn missed(&self) -> usize {
            self.0.missed()
        }

        /// Gives the core its protection: the provider, the key id and the keys of the case.
        pub fn enable(&self, core: &mut Core<Ctx>, spec: &LinkSpec) -> Result<(), String> {
            let keys = spec.keys.clone();
            let lookup = move |id: u8| keys.iter().find(|(i, _)| *i == id).map(|(_, k)| *k);
            let s = Security::new(crypto::Fixed::new(self.0.clone()), spec.key_id, lookup);
            core.enable_security(s).map_err(|e| e.to_string())
        }
    }

    /// The step `send_counter`.
    pub fn send_counter(core: &mut Core<Ctx>, n: u32) -> Result<(), String> {
        core.set_send_counter(n)
            .map_err(|e| format!("send_counter: {}", e.name()))
    }
}

#[cfg(not(all(feature = "provider", feature = "test-hooks")))]
mod real {
    use super::*;

    /// Nothing: this build runs no security case.
    #[derive(Default)]
    pub struct Prot(());

    impl Prot {
        pub fn push(&self, _: [u8; 32]) {}

        pub fn missed(&self) -> usize {
            0
        }

        pub fn enable(&self, _: &mut Core<Ctx>, spec: &LinkSpec) -> Result<(), String> {
            let named = (spec.key_id, spec.keys.len());
            Err(format!(
                "this build has no provider and no test hooks {named:?}"
            ))
        }
    }

    pub fn send_counter(_: &mut Core<Ctx>, _: u32) -> Result<(), String> {
        Err("this build has no test hooks".into())
    }
}

pub use real::{Prot, send_counter};

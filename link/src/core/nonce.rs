//! The nonce of a session attempt (spec section 8.1).

use super::Core;
use super::listener::Listener;

/// Picks a nonce that is not 0, nor the previous own one, nor the peer's (8.1).
fn distinct_nonce(candidate: u32, previous: u32, peer: u32) -> u32 {
    let taken = |v: u32| v == 0 || v == previous || v == peer;
    let mut v = candidate;
    if taken(v) {
        v = previous.wrapping_add(1);
    }
    while taken(v) {
        v = v.wrapping_add(1);
    }
    v
}

impl<L: Listener> Core<L> {
    pub(super) fn fresh_nonce(&mut self) -> u32 {
        let candidate = self.rep.l.nonce();
        distinct_nonce(candidate, self.s.my_nonce, self.s.peer_nonce)
    }
}

//! What a core holds for protection: the interface, the keys of a session, the replay window,
//! the flags of spec sections 3.7, 8.6 and 10.3, and the four counters.

use alloc::boxed::Box;
use alloc::vec::Vec;

use super::config::{KeyLookup, Security, SecurityCounter};
use super::crypto::{Crypto, Key};
use super::noise::Handshake;
use super::replay::Replay;

/// The suite of this specification.
pub const SUITE: u8 = 1;

/// Which Noise role this side has in the session (the larger my_nonce initiates).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// Not known yet: before ESTABLISHED.
    None,
    /// Sends message 1.
    Initiator,
    /// Answers with message 2.
    Responder,
}

/// The protection of a core that is required. It exists only after `enable_security`.
pub struct SecState {
    pub crypto: Box<dyn Crypto>,
    pub keys: Box<dyn KeyLookup>,
    pub key_id: u8,
    pub counts: [u32; 4],
    pub role: Role,
    pub hs: Option<Handshake>,
    pub tx_key: Option<Key>,
    pub rx_key: Option<Key>,
    pub tx_counter: u64,
    pub window: Replay,
    /// secure_refused (spec section 8.6): not keyed for the rest of the session.
    pub refused: bool,
    /// SECURITY_REFUSED was reported in this session.
    pub reported: bool,
    /// The status of a side that did not start (the unit floor, the own key, the interface).
    pub start_status: Option<u8>,
    /// The initiator took its message 1.
    pub sent1: bool,
    /// The final ACK of this side's own SECURE message was OK.
    pub own_acked: bool,
    /// The SETUP was queued.
    pub setup_queued: bool,
    /// The note of spec section 3.7: the message finished last on channel 0 was a SECURE
    /// message that arrived plain.
    pub note: bool,
    /// The packet being processed came out of a SEALED packet.
    pub rx_sealed: bool,
    /// The key and counter that seal the CLOSE of a local close.
    pub close: Option<(Key, u64)>,
    /// Scratch for the packet being sealed or opened.
    pub scratch: Vec<u8>,
}

impl SecState {
    /// The state of a core that was given its protection.
    pub fn new(s: Security) -> Self {
        Self {
            crypto: s.crypto,
            keys: s.keys,
            key_id: s.key_id,
            counts: [0; 4],
            role: Role::None,
            hs: None,
            tx_key: None,
            rx_key: None,
            tx_counter: 0,
            window: Replay::new(),
            refused: false,
            reported: false,
            start_status: None,
            sent1: false,
            own_acked: false,
            setup_queued: false,
            note: false,
            rx_sealed: false,
            close: None,
            scratch: Vec::new(),
        }
    }

    /// Both directions have a key.
    pub fn keyed(&self) -> bool {
        self.tx_key.is_some() && self.rx_key.is_some()
    }

    /// Counts one of the four security counters.
    pub fn count(&mut self, c: SecurityCounter) {
        let n = &mut self.counts[c as usize];
        *n = n.wrapping_add(1);
    }

    /// Wipes the handshake and the keys; the session is not keyed afterwards.
    pub fn drop_keys(&mut self) {
        if let Some(mut hs) = self.hs.take() {
            hs.clear(&mut *self.crypto);
        }
        for mut k in [self.tx_key.take(), self.rx_key.take()]
            .into_iter()
            .flatten()
        {
            self.crypto.wipe(&mut k);
        }
        self.tx_counter = 0;
    }

    /// Forgets everything of a session; the counters stay.
    pub fn end_session(&mut self) {
        self.drop_keys();
        self.window = Replay::new();
        self.role = Role::None;
        self.refused = false;
        self.reported = false;
        self.start_status = None;
        self.sent1 = false;
        self.own_acked = false;
        self.setup_queued = false;
        self.note = false;
        self.rx_sealed = false;
        self.scratch.clear();
    }

    /// Wipes the key kept for a CLOSE.
    pub fn drop_close(&mut self) {
        if let Some((mut k, _)) = self.close.take() {
            self.crypto.wipe(&mut k);
        }
    }
}

impl Drop for SecState {
    fn drop(&mut self) {
        self.drop_keys();
        self.drop_close();
    }
}

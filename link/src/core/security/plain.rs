//! The PLAIN rule of spec section 3.7, the pieces of a core that the session and the program
//! layer ask, and the hooks of a local close.

use super::config::{Security, SecurityCounter, SecurityError};
use super::handshake::MIN_USABLE;
use super::state::SecState;
use crate::core::Core;
use crate::core::control::OP_SECURE;
use crate::core::listener::Listener;
use crate::core::types::State;
use crate::wire::{Ack, Data, Packet};

/// What a local close carries over the end of the session: the key that seals its CLOSE.
pub enum Carry {
    /// No protection: the CLOSE is plain.
    Off,
    /// A required side that is not keyed has no key to seal it: no CLOSE is sent.
    NoKey,
    /// The key and the counter of the CLOSE.
    Key(super::crypto::Key, u64),
}

impl<L: Listener> Core<L> {
    /// Gives this core its protection and makes it a required side (spec section 10.2). It is
    /// done while the core is CLOSED, once, before the first `transport_up`.
    pub fn enable_security(&mut self, s: Security) -> Result<(), SecurityError> {
        if self.sec.is_some() {
            return Err(SecurityError::AlreadyEnabled);
        }
        if self.s.state != State::Closed {
            return Err(SecurityError::NotClosed);
        }
        self.sec = Some(alloc::boxed::Box::new(SecState::new(s)));
        Ok(())
    }

    /// The value of one of the four security counters; 0 at an off side.
    pub fn security_counter(&self, c: SecurityCounter) -> u32 {
        self.sec.as_deref().map_or(0, |s| s.counts[c as usize])
    }

    /// Whether this core is required and keyed: it seals what it sends.
    pub fn is_protected(&self) -> bool {
        self.sec.as_deref().is_some_and(SecState::keyed)
    }

    /// Sets the counter of the next SEALED packet (the vector step `send_counter`). Only a
    /// keyed side takes it. This exists in a test build only: a product must not choose a counter.
    #[cfg(feature = "test-hooks")]
    pub fn set_send_counter(&mut self, counter: u32) -> Result<(), crate::error::Error> {
        match self.sec.as_deref_mut() {
            Some(sec) if sec.keyed() => {
                sec.tx_counter = u64::from(counter);
                Ok(())
            }
            _ => Err(crate::error::Error::BadState),
        }
    }

    pub(in crate::core) fn sec_count(&mut self, c: SecurityCounter) {
        if let Some(sec) = self.sec.as_deref_mut() {
            sec.count(c);
        }
    }

    /// The end of a session: the keys, the window and the flags go.
    pub(in crate::core) fn sec_ended(&mut self) {
        if let Some(sec) = self.sec.as_deref_mut() {
            sec.end_session();
        }
    }

    /// A ping is a plain message, which a required side never sends before it is keyed.
    pub(in crate::core) fn sec_blocks_ping(&self) -> bool {
        self.sec.as_deref().is_some_and(|s| !s.keyed())
    }

    /// A usable size below 41 loses a protected session (spec section 4.2).
    pub(in crate::core) fn sec_below_floor(&self) -> bool {
        let keyed = self.sec.as_deref().is_some_and(SecState::keyed);
        keyed && self.bind.usable() < MIN_USABLE
    }

    /// The key and counter of the CLOSE of a local close, taken before the session ends.
    pub(in crate::core) fn sec_carry(&mut self) -> Carry {
        match self.sec.as_deref() {
            None => Carry::Off,
            Some(sec) => match sec.tx_key.filter(|_| sec.keyed()) {
                Some(k) => Carry::Key(k, sec.tx_counter),
                None => Carry::NoKey,
            },
        }
    }

    /// Keeps the key of a CLOSE until it is taken; false when no CLOSE can be sent.
    pub(in crate::core) fn sec_keep_close(&mut self, carry: Carry) -> bool {
        match (carry, self.sec.as_deref_mut()) {
            (Carry::Key(k, n), Some(sec)) => {
                sec.close = Some((k, n));
                true
            }
            (Carry::Off, _) => true,
            _ => false,
        }
    }

    pub(in crate::core) fn sec_drop_close(&mut self) {
        if let Some(sec) = self.sec.as_deref_mut() {
            sec.drop_close();
        }
    }

    /// The PLAIN rule: whether a plain DATA or ACK packet of ESTABLISHED or OPEN is dropped
    /// (and counted) at a required side.
    pub(in crate::core) fn plain_drop(&mut self, p: &Packet<'_>) -> bool {
        let Some(sec) = self.sec.as_deref() else {
            return false;
        };
        let processed = match p {
            Packet::Data(d) => self.plain_data_ok(sec, d),
            Packet::Ack(a) => self.plain_ack_ok(sec, a),
            Packet::Hello(_) => true,
        };
        if !processed {
            self.sec_count(SecurityCounter::Plain);
        }
        !processed
    }

    fn plain_data_ok(&self, sec: &SecState, d: &Data<'_>) -> bool {
        let secure = d.channel == 0 && d.kind == OP_SECURE;
        if !sec.keyed() {
            return secure;
        }
        let repeat = d.seq.wrapping_sub(self.ch.rx[0].expected) == 255;
        secure && d.ack_req && repeat && sec.note
    }

    fn plain_ack_ok(&self, sec: &SecState, a: &Ack) -> bool {
        if a.channel != 0 {
            return false;
        }
        let own = &self.ch.ack[0];
        let secure_in_flight = own.m.is_some_and(|m| self.msgs[m].kind == OP_SECURE);
        !sec.keyed() || (secure_in_flight && own.seq == a.seq)
    }
}

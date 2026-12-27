//! The handshake at ESTABLISHED and the answers to the two SECURE messages (spec sections
//! 8.6 and 10.3). The Noise work itself is in [`super::noise`]; this file decides what each
//! outcome means to the session.

use super::exchange::{build_first, finish, respond};
use super::prologue::{Side, hello_part};
use super::state::Role;
use crate::core::Core;
use crate::core::control::OP_SECURE;
use crate::core::events::EventCode;
use crate::core::listener::Listener;
use crate::core::status::*;
use crate::core::txmsg::Owner;

/// A usable packet size below this cannot carry a SEALED packet (spec section 10.3).
pub const MIN_USABLE: usize = 41;

impl<L: Listener> Core<L> {
    fn own_side(&self) -> Side {
        Side {
            nonce: self.s.my_nonce,
            part: hello_part(&self.make_hello()),
        }
    }

    fn peer_side(&self) -> Side {
        Side {
            nonce: self.s.peer_nonce,
            part: self.s.peer.part,
        }
    }

    /// ESTABLISHED at a required side (spec section 8.2 step 3): the hint, the roles, the unit
    /// floor, and message 1 of the initiator. Nothing is queued but a SECURE message.
    pub(in crate::core) fn sec_establish(&mut self) {
        if !self.s.peer.secure {
            self.rep.event(EventCode::SecurityDiffers, 0, 0);
        }
        let (own, peer) = (self.own_side(), self.peer_side());
        let initiator = own.nonce > peer.nonce;
        let floor = self.packet_size() < MIN_USABLE;
        let first = {
            let Some(sec) = self.sec.as_deref_mut() else {
                return;
            };
            sec.role = if initiator {
                Role::Initiator
            } else {
                Role::Responder
            };
            if floor {
                Err(ACK_TOO_LARGE)
            } else if initiator {
                build_first(sec, &own, &peer).map(Some)
            } else {
                Ok(None)
            }
        };
        match first {
            Ok(Some(payload)) => self.queue_secure(&payload),
            Ok(None) => {}
            Err(status) => {
                if let Some(sec) = self.sec.as_deref_mut() {
                    sec.start_status = Some(status);
                }
                self.sec_refuse(status);
            }
        }
    }

    /// The answer to a SECURE message at admission (step 4 of spec section 5.4): OK when this
    /// side expects it, the status of a side that did not start, or UNSUPPORTED.
    pub(in crate::core) fn secure_status(&self) -> u8 {
        let Some(sec) = self.sec.as_deref() else {
            return ACK_UNSUPPORTED;
        };
        let expected = !sec.refused
            && !sec.keyed()
            && !sec.rx_sealed
            && match sec.role {
                Role::Responder => true,
                Role::Initiator => sec.sent1,
                Role::None => false,
            };
        match (sec.start_status, expected) {
            (Some(status), _) => status,
            (None, true) => ACK_OK,
            (None, false) => ACK_UNSUPPORTED,
        }
    }

    /// Runs the checks of a SECURE message at completion (spec section 10.3, flow steps 2 and 3).
    pub(in crate::core) fn complete_secure(&mut self, payload: &[u8]) -> u8 {
        let (own, peer) = (self.own_side(), self.peer_side());
        let Some(sec) = self.sec.as_deref_mut() else {
            return ACK_UNSUPPORTED;
        };
        let done = match sec.role {
            Role::Responder => respond(sec, payload, &peer, &own).map(Some),
            Role::Initiator => finish(sec, payload).map(|()| None),
            Role::None => Err(ACK_UNSUPPORTED),
        };
        match done {
            Ok(Some(message2)) => self.queue_secure(&message2),
            Ok(None) => self.sec_try_setup(),
            Err(status) => {
                self.sec_refuse(status);
                return status;
            }
        }
        ACK_OK
    }

    /// Queues a SECURE message as the first acknowledged message of channel 0.
    fn queue_secure(&mut self, payload: &[u8]) {
        let id = self.ctl_id();
        let m = &mut self.msgs[id];
        m.reset();
        m.load(payload);
        m.kind = OP_SECURE;
        m.acked = true;
        m.owner = Owner::Secure;
        self.accept(id);
    }

    /// Queues the SETUP once this side is keyed and its own SECURE message was acknowledged OK.
    pub(in crate::core) fn sec_try_setup(&mut self) {
        let Some(sec) = self.sec.as_deref_mut() else {
            return;
        };
        if sec.keyed() && sec.own_acked && !sec.refused && !sec.setup_queued {
            sec.setup_queued = true;
            self.queue_setup();
        }
    }

    /// The end of this side's own SECURE message: OK lets the SETUP follow, a refusal status is
    /// a refusal (spec section 8.6); BUSY and a lost session change nothing here.
    pub(in crate::core) fn secure_finished(&mut self, outcome: i32) {
        match u8::try_from(outcome) {
            Ok(ACK_OK) => {
                if let Some(sec) = self.sec.as_deref_mut() {
                    sec.own_acked = true;
                }
                self.sec_try_setup();
            }
            Ok(
                s @ (ACK_TOO_LARGE | ACK_UNKNOWN_ID | ACK_UNSUPPORTED | ACK_MALFORMED | ACK_AUTH),
            ) => {
                self.sec_refuse(s);
            }
            _ => {}
        }
    }

    /// secure_refused (spec section 8.6): not keyed for the rest of the session, the application
    /// told once, no SETUP.
    pub(in crate::core) fn sec_refuse(&mut self, status: u8) {
        let Some(sec) = self.sec.as_deref_mut() else {
            return;
        };
        sec.drop_keys();
        sec.refused = true;
        let first = !core::mem::replace(&mut sec.reported, true);
        if first {
            self.rep
                .event(EventCode::SecurityRefused, i32::from(status), 0);
        }
        let id = self.ctl_id();
        if self.msgs[id].owner == Owner::Setup && self.is_untaken(id) {
            self.drop_untaken(id);
        }
    }

    /// The note of spec section 3.7 and the refusals that an answer to a SECURE message means.
    pub(in crate::core) fn sec_answered(&mut self, kind: u8, status: u8) {
        let Some(sec) = self.sec.as_deref_mut() else {
            return;
        };
        sec.note = kind == OP_SECURE && !sec.rx_sealed;
        let refusal = matches!(
            status,
            ACK_TOO_LARGE | ACK_UNKNOWN_ID | ACK_MALFORMED | ACK_AUTH
        );
        if kind == OP_SECURE && refusal {
            self.sec_refuse(status);
        }
    }
}

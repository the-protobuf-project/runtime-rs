//! Channel 0: SETUP, PING and CLOSE (spec section 8.5).

use super::Core;
use super::events::Completion;
use super::listener::Listener;
use super::status::*;
use super::txmsg::Owner;
use crate::error::Error;

// The control opcodes of channel 0.
pub(super) const OP_SETUP: u8 = 0;
pub(super) const OP_PING: u8 = 1;
pub(super) const OP_CLOSE: u8 = 2;
pub(super) const OP_SECURE: u8 = 3;
const MAX_PING: usize = 8;

fn is_refusal(status: u8) -> bool {
    matches!(status, ACK_TOO_LARGE | ACK_UNSUPPORTED | ACK_MALFORMED)
}

impl<L: Listener> Core<L> {
    /// Admission step 4 on channel 0: an unknown opcode or a second SETUP.
    pub(super) fn opcode_status(&self, op: u8) -> u8 {
        if op == OP_SECURE && self.sec.is_some() {
            return self.secure_status();
        }
        if op > OP_CLOSE || (op == OP_SETUP && self.ch.setup_done) {
            ACK_UNSUPPORTED
        } else {
            ACK_OK
        }
    }

    /// Runs the opcode's own check at completion.
    pub(super) fn complete_control(&mut self, op: u8, payload: &[u8]) -> u8 {
        match op {
            OP_SETUP => {
                let (status, info) = super::setup::parse_setup(payload);
                if status == ACK_OK {
                    self.ch.setup_recv = true;
                    self.apply_agreement(&info);
                    self.open_if_ready();
                }
                status
            }
            OP_SECURE if self.sec.is_some() => self.complete_secure(payload),
            OP_PING if payload.len() > MAX_PING => ACK_MALFORMED,
            OP_PING => ACK_OK,
            OP_CLOSE => {
                self.lose(super::types::LostCause::CloseReceived);
                ACK_OK
            }
            _ => ACK_UNSUPPORTED,
        }
    }

    /// Notes the answer to the peer's SETUP: the first OK or refusal counts.
    pub(super) fn setup_answered(&mut self, status: u8) {
        if !self.ch.setup_done && (status == ACK_OK || is_refusal(status)) {
            self.ch.setup_done = true;
            if is_refusal(status) {
                self.setup_refused(status);
            }
        }
    }

    fn open_if_ready(&mut self) {
        if self.ch.setup_recv && self.ch.setup_ackd {
            self.open(self.s.agreed_names);
        }
    }

    /// Queues this side's SETUP on entering ESTABLISHED.
    pub(super) fn queue_setup(&mut self) {
        let id = self.ctl_id();
        let mut p = core::mem::take(&mut self.msgs[id].payload);
        self.build_setup(&mut p);
        let m = &mut self.msgs[id];
        m.reset();
        m.payload = p;
        m.kind = OP_SETUP;
        m.acked = true;
        m.owner = Owner::Setup;
        self.accept(id);
    }

    /// Ping: an acknowledged message of channel 0.
    pub(super) fn ping_impl(&mut self) -> Result<(), Error> {
        if !self.s.is_open_session() || self.sec_blocks_ping() {
            return Err(Error::NotOpen);
        }
        if self.ch.ack[0].m.is_some() {
            self.blocked();
            return Err(Error::WouldBlock);
        }
        let id = self.ctl_id();
        let m = &mut self.msgs[id];
        m.reset();
        m.kind = OP_PING;
        m.acked = true;
        m.owner = Owner::Ping;
        self.accept(id);
        Ok(())
    }

    /// The end of a message of channel 0 or of a publish.
    pub(super) fn control_finished(&mut self, id: usize, outcome: i32) {
        let (owner, channel) = (self.msgs[id].owner, self.msgs[id].channel);
        match owner {
            Owner::Setup if outcome == i32::from(ACK_OK) => {
                self.ch.setup_ackd = true;
                self.open_if_ready();
            }
            Owner::Setup if outcome >= 0 && is_refusal(outcome as u8) => {
                self.setup_refused(outcome as u8)
            }
            Owner::Secure => self.secure_finished(outcome),
            Owner::Ping | Owner::Publish => {
                #[cfg(feature = "trace")]
                if owner == Owner::Publish {
                    self.trace_message_done(id, outcome);
                }
                let c = Completion {
                    call_id: 0,
                    channel: usize::from(channel),
                    status: completion_status(outcome),
                    payload: &[],
                };
                self.rep.result(c);
            }
            _ => {}
        }
    }
}

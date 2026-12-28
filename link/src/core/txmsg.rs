//! Messages accepted for sending, kept in one arena and named by index.

use alloc::vec::Vec;

use super::Core;
use super::counter::Counter;
use super::events::EventCode;
use super::listener::Listener;
use crate::wire::Header;

/// Who is told when a message ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Owner {
    /// Best effort: nobody.
    #[default]
    None,
    /// An acknowledged publish: a completion.
    Publish,
    /// SETUP: opens the session.
    Setup,
    /// PING: a completion.
    Ping,
    /// A SECURE message of the handshake (spec section 10.3).
    Secure,
    /// The REQUEST of an issued call.
    Request,
    /// The REPLY of a served call.
    Reply,
    /// An ITEM of an issued call.
    Item,
    /// An RITEM of a served call.
    RItem,
    /// The END of an issued call.
    End,
    /// A GRANT of a served call.
    Grant,
    /// An RGRANT of an issued call.
    RGrant,
    /// The CANCEL of an issued call.
    Cancel,
}

/// A message accepted for sending. It lives in a transmit slot, in the buffer of
/// channel 0, or in the arena place of a call entry (the messages built from an
/// entry need no slot). The arena is: the transmit slots, the control buffer, then
/// a CANCEL and an END or RGRANT place for each issued entry, then a GRANT place
/// for each served entry.
#[derive(Default)]
pub(super) struct TxMsg {
    pub channel: u8,
    pub kind: u8,
    pub acked: bool,
    pub has_hdr: bool,
    pub hdr: Header,
    pub payload: Vec<u8>,
    pub owner: Owner,
    /// The index of the call entry of a call owner.
    pub entry: usize,
    /// Counts against the transmit slots.
    pub pooled: bool,
    pub in_use: bool,
    /// The queue of a best-effort channel.
    pub next: Option<usize>,
    pub be_seq: u8,
    pub be_offset: usize,
    pub be_packet: usize,
    /// The retransmissions of the message, for the trace.
    #[cfg(feature = "trace")]
    pub retx: u32,
}

impl TxMsg {
    /// Starts the place afresh and keeps its buffer.
    pub fn reset(&mut self) {
        let mut payload = core::mem::take(&mut self.payload);
        payload.clear();
        *self = Self {
            payload,
            ..Self::default()
        };
    }

    /// Copies `payload` into the buffer.
    pub fn load(&mut self, payload: &[u8]) {
        self.payload.clear();
        self.payload.extend_from_slice(payload);
    }
}

impl<L: Listener> Core<L> {
    /// The control buffer of channel 0.
    pub(super) fn ctl_id(&self) -> usize {
        self.lim.tx_slots
    }

    /// The place of the CANCEL of issued entry `i`.
    pub(super) fn cancel_id(&self, i: usize) -> usize {
        self.lim.tx_slots + 1 + 2 * i
    }

    /// The place of the END or RGRANT of issued entry `i`.
    pub(super) fn out_issued_id(&self, i: usize) -> usize {
        self.lim.tx_slots + 2 + 2 * i
    }

    /// The place of the GRANT of served entry `i`.
    pub(super) fn out_served_id(&self, i: usize) -> usize {
        self.lim.tx_slots + 1 + 2 * self.lim.max_calls + i
    }

    /// Takes a free transmit slot.
    pub(super) fn take_tx(&mut self) -> Option<usize> {
        let id = (0..self.lim.tx_slots).find(|&i| !self.msgs[i].in_use)?;
        let m = &mut self.msgs[id];
        m.reset();
        m.in_use = true;
        m.pooled = true;
        Some(id)
    }

    pub(super) fn has_free_tx(&self) -> bool {
        (0..self.lim.tx_slots).any(|i| !self.msgs[i].in_use)
    }

    /// Gives a message's transmit slot back; the contents stay readable.
    pub(super) fn release(&mut self, id: usize) {
        let m = &mut self.msgs[id];
        if m.pooled {
            m.in_use = false;
        }
    }

    /// Sets the flag of spec section 6.7 and counts the WOULD_BLOCK.
    pub(super) fn blocked(&mut self) {
        self.ch.can_flag = true;
        self.ctr.bump(Counter::WouldBlock);
    }

    /// Reports CAN_SEND once when something was freed after a WOULD_BLOCK.
    pub(super) fn freed(&mut self) {
        if self.ch.can_holds > 0 {
            self.ch.can_owed = self.ch.can_owed || self.ch.can_flag;
        } else if self.ch.can_flag {
            self.ch.can_flag = false;
            self.rep.event(EventCode::CanSend, 0, 0);
        }
    }

    /// Defers CAN_SEND until the matching `release_can`.
    pub(super) fn hold_can(&mut self) {
        self.ch.can_holds += 1;
    }

    pub(super) fn release_can(&mut self) {
        self.ch.can_holds -= 1;
        if self.ch.can_holds == 0 && self.ch.can_owed {
            self.ch.can_owed = false;
            self.freed();
        }
    }

    /// This side and the peer are RELIABLE: no progress ACKs.
    pub(super) fn both_reliable(&self) -> bool {
        self.bind.reliable && self.s.peer.reliable
    }

    /// The size of the packets of a message started now (section 4.2).
    pub(super) fn packet_size(&self) -> usize {
        self.bind.usable().min(self.s.peer.max_packet)
    }
}

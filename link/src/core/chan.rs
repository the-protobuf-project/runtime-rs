//! The state of every channel: senders, receivers, slots and the control channel
//! (spec sections 5, 6 and 8.5).

use alloc::vec;
use alloc::vec::Vec;

use super::Core;
use super::besend::BeSender;
use super::limits::{CONTROL_LIMIT, Limits};
use super::listener::Listener;
use super::rxstate::RxState;
use super::sender::AckSender;
use super::slots::RxSlot;
use super::txmsg::TxMsg;

pub(super) struct ChanLayer {
    pub ack: Vec<AckSender>,
    pub be: Vec<BeSender>,
    pub rx: Vec<RxState>,
    /// The channel of the pending UNSUPPORTED answer, and its seq.
    pub absent: Option<(usize, u8)>,
    /// The pool, then the slot of channel 0.
    pub slots: Vec<RxSlot>,
    pub can_flag: bool,
    pub can_owed: bool,
    pub can_holds: usize,
    pub setup_recv: bool,
    pub setup_ackd: bool,
    pub setup_done: bool,
    pub close_queued: bool,
    pub close_reason: u8,
    pub close_seq: u8,
}

impl ChanLayer {
    pub fn new(l: &Limits) -> Self {
        let n = l.channels;
        let slots = (0..=l.rx_slots)
            .map(|i| {
                RxSlot::new(if i == l.rx_slots {
                    CONTROL_LIMIT
                } else {
                    l.max_message
                })
            })
            .collect();
        Self {
            ack: (0..n).map(|_| AckSender::new()).collect(),
            be: vec![BeSender::default(); n],
            rx: vec![RxState::default(); n],
            absent: None,
            slots,
            can_flag: false,
            can_owed: false,
            can_holds: 0,
            setup_recv: false,
            setup_ackd: false,
            setup_done: false,
            close_queued: false,
            close_reason: 0,
            close_seq: 0,
        }
    }
}

/// The arena of messages: the transmit slots, the control buffer, and the places
/// that the call entries build their messages in.
pub(super) fn new_arena(l: &Limits) -> Vec<TxMsg> {
    let mut v: Vec<TxMsg> = (0..l.tx_slots)
        .map(|_| TxMsg {
            payload: Vec::with_capacity(l.max_message),
            ..TxMsg::default()
        })
        .collect();
    v.push(TxMsg {
        payload: Vec::with_capacity(CONTROL_LIMIT),
        ..TxMsg::default()
    });
    v.extend((0..3 * l.max_calls).map(|_| TxMsg::default()));
    v
}

impl<L: Listener> Core<L> {
    /// Clears every table of the channel layer; the callbacks it causes are held by
    /// the caller (spec section 8.7).
    pub(super) fn session_ended(&mut self) {
        self.ch.can_flag = false;
        self.ch.can_owed = false;
        for i in 0..self.lim.tx_slots {
            self.msgs[i].in_use = false;
        }
        self.clear_slots();
        self.ch.rx.iter_mut().for_each(|r| *r = RxState::default());
        self.ch.absent = None;
        self.ch.setup_recv = false;
        self.ch.setup_ackd = false;
        self.ch.setup_done = false;
        self.calls_ended();
        self.ch.be.iter_mut().for_each(BeSender::end);
        for i in 0..self.ch.ack.len() {
            self.end_sender(i);
        }
    }

    /// A message holds the in-flight position of the channel, or one that is built
    /// from a call entry waits for it (section 6.7).
    pub(super) fn position_taken(&self, channel: usize) -> bool {
        self.ch.ack[channel].m.is_some() || self.waiting_for_position(channel)
    }

    /// Hands a free position to a message that waits for it.
    pub(super) fn offer_position(&mut self, channel: usize) {
        if self.ch.ack[channel].m.is_none()
            && let Some(m) = self.next_for_position(channel)
        {
            self.accept(m);
        }
    }

    /// Queues a message on its channel.
    pub(super) fn accept(&mut self, id: usize) {
        let ch = usize::from(self.msgs[id].channel);
        if self.msgs[id].acked {
            self.accept_acked(ch, id);
        } else {
            self.be_accept(ch, id);
        }
        #[cfg(feature = "trace")]
        self.trace_start(id);
    }

    /// The largest packet size kept for a message that is in use.
    pub(super) fn largest_kept(&self) -> usize {
        let ack = self.ch.ack.iter().map(AckSender::kept_size);
        let be = self.ch.be.iter().map(|b| b.kept_size(&self.msgs));
        ack.chain(be).max().unwrap_or(0)
    }

    /// Builds the next packet of the lowest channel that has one into `pkt`.
    pub(super) fn take_data(&mut self, now: u64) -> bool {
        for i in 0..self.ch.ack.len() {
            let ready = self.ack_ready(i);
            if ready && self.ch.ack[i].repeating {
                return self.take_acked(i, now);
            }
            if self.ch.be[i].head.is_some() {
                return self.take_be(i);
            }
            if ready {
                return self.take_acked(i, now);
            }
        }
        false
    }
}

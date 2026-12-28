//! The core itself: its state, its construction and its three entry points.

use alloc::boxed::Box;
use alloc::vec::Vec;

use super::binding::Binding;
use super::calls::CallLayer;
use super::chan::{ChanLayer, new_arena};
use super::config::{Config, ConfigError, Facts};
use super::counters::Counters;
use super::hello::HelloSender;
use super::limits::Limits;
use super::listener::Listener;
use super::report::Reporter;
use super::security::SecState;
use super::session::Session;
use super::times::NEVER;
use super::txmsg::TxMsg;
use super::types::State;
use crate::error::Error;
use crate::wire::Splitter;

/// One link: the state machine of spec sections 3 to 8 and 14. It is built in
/// state CLOSED and holds all its state; the tables are sized at [`Core::new`] and
/// nothing grows on the receive path afterwards. It is not shared between threads
/// without a lock, and it never blocks.
pub struct Core<L: Listener> {
    pub(super) cfg: Config,
    pub(super) lim: Limits,
    pub(super) bind: Binding,
    pub(super) s: Session,
    pub(super) ctr: Counters,
    pub(super) rep: Reporter<L>,
    pub(super) hello: HelloSender,
    pub(super) ch: ChanLayer,
    pub(super) calls: CallLayer,
    pub(super) msgs: Vec<TxMsg>,
    /// The deadline of the setup timeout.
    pub(super) setup_at: u64,
    /// The latest time seen: time never goes back.
    pub(super) last_now: u64,
    /// The time of the unit being processed.
    pub(super) rx_now: u64,
    pub(super) split: Option<Splitter>,
    /// The packet being built.
    pub(super) pkt: Vec<u8>,
    /// Scratch for a message header and payload.
    pub(super) body: Vec<u8>,
    /// The frame being built.
    pub(super) frame: Vec<u8>,
    /// The protection of a required side; none for an off side (spec section 10.2).
    pub(super) sec: Option<Box<SecState>>,
    /// The numbering of the trace events and the key of a session that is ending.
    #[cfg(feature = "trace")]
    pub(super) tr: super::tr::TrState,
}

impl<L: Listener> Core<L> {
    /// Builds a link from its settings, the facts of its transport and the
    /// listener. It returns [`ConfigError`] for a setting that the C init refuses.
    pub fn new(cfg: Config, facts: Facts, listener: L) -> Result<Self, ConfigError> {
        let lim = Limits::new(&cfg, &facts)?;
        let bind = Binding::new(&facts);
        let split = bind.framed.then(|| Splitter::new(lim.max_packet, bind.crc));
        let mut c = Self {
            ch: ChanLayer::new(&lim),
            calls: CallLayer::new(lim.max_calls),
            msgs: new_arena(&lim),
            cfg,
            lim,
            bind,
            s: Session::new(),
            ctr: Counters::default(),
            rep: Reporter::new(listener),
            hello: HelloSender::new(),
            setup_at: NEVER,
            last_now: 0,
            rx_now: 0,
            split,
            pkt: Vec::new(),
            body: Vec::new(),
            frame: Vec::new(),
            sec: None,
            #[cfg(feature = "trace")]
            tr: super::tr::TrState::default(),
        };
        c.grow_scratch();
        Ok(c)
    }

    /// Starts the handshake from CLOSED; in any other state it does nothing. The
    /// nonce is not 0 ([`Error::InvalidArgument`] otherwise) and differs from the
    /// previous attempt's, which is the caller's duty.
    pub fn transport_up(&mut self, nonce: u32, now: u64) -> Result<(), Error> {
        self.enter(now);
        if nonce == 0 {
            return Err(Error::InvalidArgument);
        }
        self.up(nonce);
        Ok(())
    }

    /// Loses the session (cause TRANSPORT_DOWN): every open call ends UNAVAILABLE
    /// and the state is CLOSED. From state HELLO nothing is reported.
    pub fn transport_down(&mut self, now: u64) -> Result<(), Error> {
        self.enter(now);
        self.down();
        Ok(())
    }

    /// Reports a new unit size. A size below the packet size kept for a message
    /// that uses the old size loses the session inside the call (cause MTU).
    pub fn set_mtu(&mut self, mtu: usize, now: u64) -> Result<(), Error> {
        self.enter(now);
        if !self.bind.accepts(mtu) {
            return Err(Error::InvalidArgument);
        }
        self.bind.mtu = mtu;
        self.grow_scratch();
        if self.largest_kept() > self.bind.usable() || self.sec_below_floor() {
            self.lose(super::types::LostCause::Mtu);
        }
        Ok(())
    }

    /// Hands over bytes that arrived: one unit when the binding has boundaries,
    /// any chunk of a stream otherwise. The core never keeps the data.
    pub fn receive(&mut self, data: &[u8], now: u64) -> Result<(), Error> {
        let now = self.enter(now);
        self.rx(data, now);
        Ok(())
    }

    /// Runs the timers that are due.
    pub fn tick(&mut self, now: u64) -> Result<(), Error> {
        self.enter(now);
        Ok(())
    }

    /// The time at which [`Core::tick`] must run next, or none if no timer runs.
    pub fn next_deadline(&self) -> Option<u64> {
        self.earliest()
    }

    /// The size the buffer of [`Core::poll_send`] must have, framing included, for
    /// the unit size now.
    pub fn wire_unit_size(&self) -> usize {
        self.bind.wire_unit_size()
    }

    /// Writes the next unit to send into `out` and returns its length, or none. A
    /// unit returned here is taken (spec section 1): the core never offers it
    /// again, so the caller sends it and keeps it if the transport refuses it.
    /// `out` must hold [`Core::wire_unit_size`] bytes.
    pub fn poll_send(&mut self, out: &mut [u8], now: u64) -> Result<Option<usize>, Error> {
        let now = self.enter(now);
        if out.len() < self.bind.wire_unit_size() {
            return Err(Error::BufferTooSmall);
        }
        Ok(match self.poll(out, now) {
            0 => None,
            n => Some(n),
        })
    }

    /// The state of the session. It runs no timer and no callback.
    pub fn state(&self) -> State {
        self.s.state
    }

    /// The listener, for a caller that keeps state in it.
    pub fn listener(&mut self) -> &mut L {
        &mut self.rep.l
    }

    /// The listener, read only.
    pub fn listener_ref(&self) -> &L {
        &self.rep.l
    }
}

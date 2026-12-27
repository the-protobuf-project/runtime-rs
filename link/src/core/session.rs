//! The session: states, the agreement of section 9, and how a session starts,
//! opens and ends (spec sections 8.1 to 8.7).

use super::Core;
use super::counter::Counter;
use super::events::EventCode;
use super::listener::Listener;
use super::security::Carry;
use super::times::{NEVER, plus};
use super::types::{LostCause, State};

/// The sizes of the peer's last valid HELLO (section 8.1).
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct PeerSizes {
    pub max_packet: usize,
    pub max_message: usize,
    pub frag_window: usize,
    pub names_count: usize,
    pub stream_window: usize,
    pub reliable: bool,
    /// The peer's SECURE bit, a hint (spec section 10.2).
    pub secure: bool,
    /// The peer's HELLO bytes 1 and 10 to 17, which the handshake binds.
    pub part: [u8; 9],
}

/// The state of section 8.1 and the agreement of section 9.
#[derive(Clone, Debug)]
pub(super) struct Session {
    pub state: State,
    pub my_nonce: u32,
    pub peer_nonce: u32,
    pub incomp_nonce: u32,
    pub version: u8,
    pub peer: PeerSizes,
    pub agreed_names: usize,
    pub schemas_equal: bool,
    pub tx_codec: Option<u8>,
    pub rx_codec: Option<u8>,
}

impl Session {
    pub fn new() -> Self {
        Self {
            state: State::Closed,
            my_nonce: 0,
            peer_nonce: 0,
            incomp_nonce: 0,
            version: 0,
            peer: PeerSizes::default(),
            agreed_names: 0,
            schemas_equal: false,
            tx_codec: None,
            rx_codec: None,
        }
    }

    pub fn is_open_session(&self) -> bool {
        matches!(self.state, State::Established | State::Open)
    }

    fn clear_agreement(&mut self) {
        self.version = 0;
        self.agreed_names = 0;
        self.schemas_equal = false;
        self.peer = PeerSizes::default();
        self.tx_codec = None;
        self.rx_codec = None;
    }
}

/// Picks a nonce that is not 0, nor the previous own one, nor the peer's (8.1).
pub(super) fn distinct_nonce(candidate: u32, previous: u32, peer: u32) -> u32 {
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

    /// Starts the handshake from CLOSED.
    pub(super) fn up(&mut self, nonce: u32) {
        if self.s.state != State::Closed {
            return;
        }
        self.discard_close();
        self.s.my_nonce = nonce;
        self.bind.last_frame = NEVER;
        self.enter_hello();
    }

    /// Loses the session because the transport went down.
    pub(super) fn down(&mut self) {
        self.discard_close();
        match self.s.state {
            State::Closed => {}
            State::Hello => self.end_session(State::Closed, None),
            _ => self.end_session(State::Closed, Some(LostCause::TransportDown)),
        }
    }

    /// Closes the session on the application's word (section 8.5).
    pub(super) fn close_local(&mut self, reason: u8) {
        let existed = self.s.is_open_session();
        let carry = if existed {
            self.sec_carry()
        } else {
            Carry::Off
        };
        if self.s.state != State::Closed {
            self.end_session(State::Closed, None);
        }
        if existed && self.sec_keep_close(carry) {
            self.queue_close(reason);
        }
    }

    /// Enters ESTABLISHED: the peer echoed my nonce (section 8.2 step 3).
    pub(super) fn establish(&mut self, now: u64) {
        self.s.state = State::Established;
        self.hello.stop_repeat();
        self.hello.pending = true;
        self.setup_at = plus(now, self.lim.setup_ms);
        if self.sec.is_some() {
            self.sec_establish();
        } else {
            self.queue_setup();
        }
    }

    /// Loses the session and starts again at HELLO (section 8.7).
    pub(super) fn lose(&mut self, cause: LostCause) {
        if self.s.is_open_session() {
            self.end_session(State::Hello, Some(cause));
        }
    }

    /// Enters OPEN once both SETUPs are done (section 8.6).
    pub(super) fn open(&mut self, agreed: usize) {
        if self.s.state == State::Established {
            self.s.state = State::Open;
            self.setup_at = NEVER;
            self.ctr.bump(Counter::SessionsOpened);
            self.rep.event(EventCode::Open, agreed as i32, 0);
        }
    }

    /// Reports a refused SETUP and stops the setup timeout.
    pub(super) fn setup_refused(&mut self, status: u8) {
        self.setup_at = NEVER;
        self.rep.event(EventCode::NotOpen, i32::from(status), 0);
    }

    pub(super) fn enter_hello(&mut self) {
        self.s.state = State::Hello;
        self.s.peer_nonce = 0;
        self.s.incomp_nonce = 0;
        self.hello.enter();
    }

    /// Leaves the session for state `next`; no cause reports nothing.
    pub(super) fn end_session(&mut self, next: State, cause: Option<LostCause>) {
        let existed = self.s.is_open_session();
        let fresh = if next == State::Hello {
            self.fresh_nonce()
        } else {
            0
        };
        self.setup_at = NEVER;
        self.s.clear_agreement();
        self.sec_ended();
        if next == State::Hello {
            self.s.my_nonce = fresh;
            self.enter_hello();
        } else {
            self.s.state = next;
            self.hello.clear();
        }
        if existed {
            self.ctr.bump(Counter::SessionsLost);
            self.rep.hold();
            self.session_ended();
            self.rep.release();
            if let Some(c) = cause {
                self.rep.event(EventCode::Lost, i32::from(c as u8), 0);
            }
        }
    }
}

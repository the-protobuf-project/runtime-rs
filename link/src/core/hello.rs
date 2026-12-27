//! HELLO: the repeat schedule, the packet, and the rules of section 8.2.

use super::Core;
use super::counter::Counter;
use super::events::EventCode;
use super::limits::OWN_VERSION;
use super::listener::Listener;
use super::times::{NEVER, elapsed, plus};
use super::types::{LostCause, State};
use crate::wire::{self, Hello};

const FIRST_MS: u64 = 500;
const MAX_MS: u64 = 4000;
const RATE_MS: u64 = 100;

/// The HELLO that waits to be taken and its repeat schedule (section 8.2). At
/// most one HELLO is pending.
#[derive(Clone, Debug)]
pub(super) struct HelloSender {
    pub pending: bool,
    scheduled: bool,
    stray_caused: bool,
    pub deadline: u64,
    interval: u64,
    last_taken: u64,
    last_stray_taken: u64,
}

impl HelloSender {
    pub fn new() -> Self {
        Self {
            pending: false,
            scheduled: false,
            stray_caused: false,
            deadline: NEVER,
            interval: 0,
            last_taken: NEVER,
            last_stray_taken: NEVER,
        }
    }

    pub fn enter(&mut self) {
        self.pending = true;
        self.scheduled = true;
        self.stray_caused = false;
        self.interval = FIRST_MS;
        self.deadline = NEVER;
        self.last_stray_taken = NEVER;
    }

    pub fn stop_repeat(&mut self) {
        self.scheduled = false;
        self.stray_caused = false;
        self.deadline = NEVER;
    }

    pub fn clear(&mut self) {
        self.stop_repeat();
        self.pending = false;
    }

    /// Asks for a HELLO unless one was taken in the last 100 ms.
    pub fn send_limited(&mut self, now: u64) {
        if elapsed(self.last_taken, now, RATE_MS) {
            self.pending = true;
        }
    }

    /// Asks for a HELLO because of a stray packet, at most one per 100 ms.
    pub fn send_stray(&mut self, now: u64) {
        if elapsed(self.last_stray_taken, now, RATE_MS) {
            self.pending = true;
            self.stray_caused = true;
        }
    }

    /// The repeat timer: the next scheduled HELLO is due.
    pub fn fire(&mut self) {
        self.pending = true;
        self.scheduled = true;
        self.deadline = NEVER;
    }
}

impl<L: Listener> Core<L> {
    /// The HELLO of this side as it would be taken now.
    pub(super) fn make_hello(&self) -> Hello {
        let secure = u8::from(self.sec.is_some()) << 1;
        let caps = (self.lim.stream_window as u8) << 4 | secure | u8::from(self.bind.reliable);
        Hello {
            echo: self.s.is_open_session(),
            versions: OWN_VERSION << 4 | OWN_VERSION,
            my_nonce: self.s.my_nonce,
            echo_nonce: self.s.peer_nonce,
            max_packet: self.lim.max_packet as u16,
            max_message: self.lim.max_message as u16,
            frag_window: self.lim.frag_window as u8,
            capabilities: caps,
            names_count: self.cfg.names_count as u16,
        }
    }

    /// Builds the pending HELLO into `pkt` and says whether there was one.
    pub(super) fn take_hello(&mut self, now: u64) -> bool {
        if !self.hello.pending {
            return false;
        }
        let h = self.make_hello();
        self.pkt.clear();
        wire::append_hello(&mut self.pkt, &h);
        let hs = &mut self.hello;
        hs.pending = false;
        hs.last_taken = now;
        if hs.stray_caused {
            hs.last_stray_taken = now;
        }
        if hs.scheduled {
            hs.deadline = plus(now, hs.interval);
            hs.interval = (hs.interval * 2).min(MAX_MS);
        }
        hs.stray_caused = false;
        hs.scheduled = false;
        true
    }

    /// Runs the HELLO rules of spec section 8.2 on a valid HELLO.
    pub(super) fn on_hello(&mut self, h: &Hello, now: u64) {
        if h.my_nonce == self.s.my_nonce {
            self.ctr.bump(Counter::BadHello);
            if self.s.state == State::Hello {
                self.s.my_nonce = self.fresh_nonce();
            }
        } else if self.s.is_open_session() && h.my_nonce != self.s.peer_nonce {
            if h.echo_nonce == self.s.my_nonce {
                self.lose(LostCause::PeerRestart);
                self.hello_in_hello(h, now);
            } else {
                self.hello.send_limited(now);
            }
        } else if self.s.state == State::Hello {
            self.hello_in_hello(h, now);
        } else if !h.echo || h.echo_nonce != self.s.my_nonce {
            self.hello.send_limited(now);
        }
    }

    /// Steps 3 and 5 for a HELLO that meets state HELLO.
    fn hello_in_hello(&mut self, h: &Hello, now: u64) {
        let (hi, lo) = (h.versions >> 4, h.versions & 15);
        let agreed = OWN_VERSION.min(hi);
        if agreed < OWN_VERSION.max(lo) {
            if h.my_nonce != self.s.incomp_nonce {
                self.s.incomp_nonce = h.my_nonce;
                self.rep.event(EventCode::Incompatible, 0, 0);
                self.hello.pending = true;
            }
            return;
        }
        let p = &mut self.s.peer;
        self.s.peer_nonce = h.my_nonce;
        self.s.version = agreed;
        p.max_packet = usize::from(h.max_packet);
        p.max_message = usize::from(h.max_message);
        p.frag_window = usize::from(h.frag_window);
        p.reliable = h.capabilities & 1 != 0;
        p.stream_window = usize::from(h.capabilities >> 4);
        p.names_count = usize::from(h.names_count);
        p.secure = h.capabilities & 2 != 0;
        p.part = crate::core::security::hello_part(h);
        if h.echo_nonce == self.s.my_nonce {
            self.establish(now);
        } else {
            self.hello.pending = true;
        }
    }
}

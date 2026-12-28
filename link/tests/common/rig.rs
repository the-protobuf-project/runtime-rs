//! Two cores wired to each other: what one polls, the other receives.

use link::core::{
    Command, Completion, Config, Core, Event, EventCode, Facts, Item, Later, Listener, Message,
    Request,
};
use link::error::Error;

/// What a link reports, kept for the test to read.
#[derive(Default)]
pub struct Rec {
    pub messages: Vec<(usize, u32, bool, Vec<u8>)>,
    pub requests: Vec<(u32, u32, Vec<u8>)>,
    pub items: Vec<(u32, bool, Vec<u8>)>,
    pub results: Vec<(u32, u8, Vec<u8>)>,
    pub events: Vec<(EventCode, i32, i32)>,
    pub laters: Vec<(Command, Result<(), Error>)>,
    /// The next nonce the core asks for.
    pub nonce: u32,
    /// The request handler replies with this status and payload.
    pub reply: Option<(u32, Vec<u8>)>,
    /// The message handler publishes this on channel 1 with id 32, acknowledged.
    pub echo: bool,
    /// The trace events the hook was given (feature `trace`).
    #[cfg(feature = "trace")]
    pub trace: Vec<link::core::TraceEvent>,
    /// The groups of trace events wanted; 0 asks for none.
    #[cfg(feature = "trace")]
    pub mask: u8,
    /// The hook panics on the event with this number (0: never).
    #[cfg(feature = "trace")]
    pub panic_on: u8,
}

impl Listener for Rec {
    fn on_message(&mut self, m: &Message<'_>, later: &mut Later) -> Result<(), Error> {
        self.messages
            .push((m.channel, m.id, m.acknowledged, m.payload.to_vec()));
        if self.echo {
            later.publish(1, 32, true, m.payload);
        }
        Ok(())
    }

    fn on_request(&mut self, r: &Request<'_>, later: &mut Later) -> Result<(), Error> {
        self.requests.push((r.call_id, r.id, r.payload.to_vec()));
        if let Some((status, p)) = &self.reply {
            later.reply(r.call_id, *status, p);
        }
        Ok(())
    }

    fn on_item(&mut self, i: &Item<'_>, _: &mut Later) -> Result<(), Error> {
        self.items.push((i.call_id, i.reply, i.payload.to_vec()));
        Ok(())
    }

    fn on_result(&mut self, c: &Completion<'_>) {
        self.results
            .push((c.call_id, c.status.0, c.payload.to_vec()));
    }

    fn on_event(&mut self, e: Event) {
        self.events.push((e.code, e.arg, e.arg2));
    }

    fn on_later(&mut self, c: &Command, r: Result<(), Error>) {
        self.laters.push((c.clone(), r));
    }

    fn nonce(&mut self) -> u32 {
        self.nonce += 1;
        self.nonce
    }

    #[cfg(feature = "trace")]
    fn on_trace(&mut self, e: &link::core::TraceEvent) {
        self.trace.push(*e);
        if self.panic_on != 0 && e.code.number() == self.panic_on {
            panic!("the hook fails on purpose");
        }
    }

    #[cfg(feature = "trace")]
    fn trace_mask(&self) -> u8 {
        self.mask
    }
}

/// Two cores, A and B, and the clock.
pub struct Pair {
    pub a: Core<Rec>,
    pub b: Core<Rec>,
    pub now: u64,
}

/// A datagram binding with a unit size of 100.
pub fn datagram() -> Facts {
    Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: true,
    }
}

/// A byte stream (serial): COBS frames and the CRC trailer.
pub fn stream() -> Facts {
    Facts {
        mtu: 100,
        boundaries: false,
        integrity: false,
        ordered: true,
        reliable: true,
    }
}

impl Pair {
    /// Builds both cores with the same settings and facts.
    pub fn new(cfg: Config, facts: Facts) -> Self {
        let mk = |nonce| {
            Core::new(
                cfg.clone(),
                facts,
                Rec {
                    nonce,
                    ..Rec::default()
                },
            )
            .unwrap()
        };
        Self {
            a: mk(100),
            b: mk(200),
            now: 0,
        }
    }

    /// Moves units between the cores until neither has one to send.
    pub fn pump(&mut self) {
        let mut buf = vec![0; self.a.wire_unit_size().max(self.b.wire_unit_size())];
        for _ in 0..10_000 {
            let mut moved = false;
            if let Some(n) = self.a.poll_send(&mut buf, self.now).unwrap() {
                self.b.receive(&buf[..n], self.now).unwrap();
                moved = true;
            }
            if let Some(n) = self.b.poll_send(&mut buf, self.now).unwrap() {
                self.a.receive(&buf[..n], self.now).unwrap();
                moved = true;
            }
            if !moved {
                return;
            }
        }
        panic!("the cores never fall silent");
    }

    /// Brings the transport up on both and runs the handshake to OPEN.
    pub fn open(&mut self) {
        self.a.transport_up(0x11, self.now).unwrap();
        self.b.transport_up(0x22, self.now).unwrap();
        self.pump();
    }

    /// Moves the clock forward and runs the timers, then the units they cause.
    pub fn advance(&mut self, ms: u64) {
        self.now += ms;
        self.a.tick(self.now).unwrap();
        self.b.tick(self.now).unwrap();
        self.pump();
    }
}

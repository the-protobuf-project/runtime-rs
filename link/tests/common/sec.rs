//! Two cores, each required or off, over a wire that a test reads and changes. Every unit that a
//! required side sends is checked: nothing leaves plain but a HELLO, a SECURE message and an ACK
//! of channel 0 (spec section 3.7).

use super::faulty::{Faulty, Plan};
use super::rig::{Rec, datagram};
#[allow(unused_imports)] // each test crate uses some of them
pub use super::units::{is_hello, is_sealed, is_secure, key, plain_allowed};
use link::core::{Config, Core, EventCode, Facts, Key, Security, SecurityCounter, State};

/// The protection of one side.
#[derive(Clone)]
pub enum Mode {
    /// A build without security.
    Off,
    /// Required, with its own key id and the keys it holds.
    Req { key_id: u8, keys: Vec<(u8, Key)> },
}

impl Mode {
    /// Required, holding one key under id 1.
    pub fn req(key: Key) -> Self {
        Self::Req {
            key_id: 1,
            keys: vec![(1, key)],
        }
    }
}

/// What a filter does to a unit.
#[derive(PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Drop,
}

/// Which way a unit goes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Dir {
    AtoB,
    BtoA,
}

/// Two cores and the clock. A sends with nonce 0x11 and B with 0x22, so B is the Noise initiator
/// unless `nonces` says otherwise.
pub struct Sp {
    pub a: Core<Rec>,
    pub b: Core<Rec>,
    pub now: u64,
    pub plan_a: Plan,
    pub plan_b: Plan,
    pub log: Vec<(Dir, Vec<u8>)>,
    pub required: [bool; 2],
    pub nonces: (u32, u32),
}

fn make(mode: &Mode, facts: Facts, plan: &Plan) -> Core<Rec> {
    let cfg = Config {
        setup_timeout_ms: 2000,
        names_count: 2,
        names_digests: vec![0, 1, 2],
        ..Config::default()
    };
    let mut core = Core::new(cfg, facts, Rec::default()).unwrap();
    if let Mode::Req { key_id, keys } = mode {
        let keys = keys.clone();
        let lookup = move |id: u8| keys.iter().find(|(i, _)| *i == id).map(|(_, k)| *k);
        let s = Security::new(Faulty::new(plan.clone()), *key_id, lookup);
        core.enable_security(s).unwrap();
    }
    core
}

impl Sp {
    /// Two cores on datagram bindings with these units.
    pub fn new(a: &Mode, b: &Mode, mtu: (usize, usize)) -> Self {
        let (plan_a, plan_b) = (Plan::default(), Plan::default());
        let facts = |mtu| Facts { mtu, ..datagram() };
        Self {
            a: make(a, facts(mtu.0), &plan_a),
            b: make(b, facts(mtu.1), &plan_b),
            now: 0,
            plan_a,
            plan_b,
            log: Vec::new(),
            required: [matches!(a, Mode::Req { .. }), matches!(b, Mode::Req { .. })],
            nonces: (0x11, 0x22),
        }
    }

    /// Both required with the same key, units of 100.
    pub fn pair() -> Self {
        let m = Mode::req(key(7));
        Self::new(&m, &m, (100, 100))
    }

    /// Brings the transport up on both sides.
    pub fn up(&mut self) {
        self.a.transport_up(self.nonces.0, self.now).unwrap();
        self.b.transport_up(self.nonces.1, self.now).unwrap();
    }

    /// Moves units between the cores, each through `f`, until neither has one to send.
    pub fn pump_with(&mut self, f: &mut dyn FnMut(Dir, &mut Vec<u8>) -> Verdict) {
        let mut buf = vec![0; 4096];
        for _ in 0..20_000 {
            let mut moved = false;
            for dir in [Dir::AtoB, Dir::BtoA] {
                let (src, dst) = match dir {
                    Dir::AtoB => (&mut self.a, &mut self.b),
                    Dir::BtoA => (&mut self.b, &mut self.a),
                };
                let Some(n) = src.poll_send(&mut buf, self.now).unwrap() else {
                    continue;
                };
                let mut unit = buf[..n].to_vec();
                let from = usize::from(dir == Dir::BtoA);
                assert!(
                    !self.required[from] || plain_allowed(&unit),
                    "plain {dir:?}: {unit:02X?}"
                );
                self.log.push((dir, unit.clone()));
                if f(dir, &mut unit) == Verdict::Pass {
                    dst.receive(&unit, self.now).unwrap();
                }
                moved = true;
            }
            if !moved {
                return;
            }
        }
        panic!("the cores never fall silent");
    }

    /// Moves every unit unchanged.
    pub fn pump(&mut self) {
        self.pump_with(&mut |_, _| Verdict::Pass);
    }

    /// Moves the clock forward and runs the timers, then the units they cause.
    pub fn advance(&mut self, ms: u64) {
        self.now += ms;
        self.a.tick(self.now).unwrap();
        self.b.tick(self.now).unwrap();
        self.pump();
    }

    /// Up and a full exchange.
    pub fn open(&mut self) {
        self.up();
        self.pump();
    }

    /// Both sides are OPEN.
    pub fn is_open(&self) -> bool {
        self.a.state() == State::Open && self.b.state() == State::Open
    }

    /// The arguments of the events of one code at side `a` or `b`.
    pub fn events(&self, a: bool, code: EventCode) -> Vec<i32> {
        let rec = if a {
            self.a.listener_ref()
        } else {
            self.b.listener_ref()
        };
        rec.events
            .iter()
            .filter(|e| e.0 == code)
            .map(|e| e.1)
            .collect()
    }

    /// A security counter of side A or B.
    pub fn count(&self, a: bool, c: SecurityCounter) -> u32 {
        if a {
            self.a.security_counter(c)
        } else {
            self.b.security_counter(c)
        }
    }
}

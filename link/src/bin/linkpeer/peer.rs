//! The listener of the peer: it turns every callback of the core into a line, in order.

use std::collections::{HashMap, VecDeque};
use std::io::Write;

use link::core::{
    Command, Completion, Config, Core, Event, EventCode, Facts, Item, Later, Listener, Message,
    Request,
};
use link::error::Error;

use crate::words::{hex, splitmix};

/// What an init asks for.
#[derive(Clone, Debug)]
pub struct Init {
    pub role: u64,
    pub unit: usize,
    pub flags: u64,
    pub channels: usize,
    pub max_message: usize,
    pub rx_slots: usize,
    pub tx_slots: usize,
    pub max_calls: usize,
    pub ids: usize,
    pub seed: u64,
    pub window: usize,
}

/// The listener: lines of the callbacks, the tags of the results and the nonce series.
pub struct Peer {
    /// Print each line as it happens (real time) instead of keeping it for the answer.
    pub live: bool,
    pub lines: Vec<String>,
    pub calls: HashMap<u32, u64>,
    pub by_tag: HashMap<u64, u32>,
    pub pubs: HashMap<usize, VecDeque<u64>>,
    pub pings: VecDeque<u64>,
    pub seed: u64,
    pub role: u64,
    pub k: u64,
}

impl Peer {
    pub fn new(i: &Init, live: bool, k: u64) -> Self {
        Self {
            live,
            lines: Vec::new(),
            calls: HashMap::new(),
            by_tag: HashMap::new(),
            pubs: HashMap::new(),
            pings: VecDeque::new(),
            seed: i.seed,
            role: i.role,
            k,
        }
    }

    pub fn emit(&mut self, s: String) {
        if self.live {
            let mut o = std::io::stdout().lock();
            let _ = writeln!(o, "{s}");
            let _ = o.flush();
        } else {
            self.lines.push(s);
        }
    }

    /// The next nonce of the series of the protocol: the low 32 bits of
    /// splitmix64(SEED xor ROLE << 40 xor k), or 1 if that is 0.
    pub fn next_nonce(&mut self) -> u32 {
        self.k += 1;
        let n = splitmix(self.seed ^ (self.role << 40) ^ self.k) as u32;
        n.max(1)
    }
}

fn event_name(c: EventCode) -> &'static str {
    match c {
        EventCode::Lost => "LOST",
        EventCode::Incompatible => "INCOMPATIBLE",
        EventCode::NoCodec => "NO_CODEC",
        EventCode::NotOpen => "NOT_OPEN",
        other => other.name(),
    }
}

impl Listener for Peer {
    fn on_message(&mut self, m: &Message<'_>, _: &mut Later) -> Result<(), Error> {
        let l = format!(
            "message {} {} {} {}",
            m.channel,
            m.id,
            u8::from(m.acknowledged),
            hex(m.payload)
        );
        self.emit(l);
        Ok(())
    }

    fn on_request(&mut self, r: &Request<'_>, _: &mut Later) -> Result<(), Error> {
        let l = format!(
            "request {} {} {} {} {}",
            r.call_id,
            r.channel,
            r.id,
            r.deadline_ms,
            hex(r.payload)
        );
        self.emit(l);
        Ok(())
    }

    fn on_item(&mut self, i: &Item<'_>, _: &mut Later) -> Result<(), Error> {
        if !i.reply {
            self.emit(format!("item {} {}", i.call_id, hex(i.payload)));
            return Ok(());
        }
        let tag = *self.calls.get(&i.call_id).ok_or(Error::NoHandler)?;
        self.emit(format!("ritem {tag} {}", hex(i.payload)));
        Ok(())
    }

    fn on_result(&mut self, c: &Completion<'_>) {
        let s = c.status.0;
        let l = if c.call_id != 0 {
            let Some(tag) = self.calls.remove(&c.call_id) else {
                return;
            };
            self.by_tag.remove(&tag);
            format!("result {tag} {s} {}", hex(c.payload))
        } else if c.channel == 0 {
            let Some(tag) = self.pings.pop_front() else {
                return;
            };
            format!("done {tag} {s}")
        } else {
            let Some(tag) = self.pubs.entry(c.channel).or_default().pop_front() else {
                return;
            };
            format!("done {tag} {s}")
        };
        self.emit(l);
    }

    fn on_event(&mut self, e: Event) {
        let name = event_name(e.code);
        let l = if e.code == EventCode::StreamFailed {
            format!("event {name} {} {}", e.arg, e.arg2)
        } else {
            format!("event {name} {}", e.arg)
        };
        self.emit(l);
    }

    fn on_later(&mut self, _: &Command, _: Result<(), Error>) {}

    fn nonce(&mut self) -> u32 {
        self.next_nonce()
    }
}

/// Builds a core in CLOSED for an init; `Err` is the C result of a refusal (-2).
pub fn build(i: &Init, live: bool, k: u64) -> Result<Core<Peer>, i32> {
    let trailer = !(i.flags & 2 != 0 && i.flags & 4 != 0);
    let mut digests = vec![0; i.ids + 1];
    digests[i.ids] = 0x50A4_C0DE;
    let cfg = Config {
        max_packet: if trailer {
            i.unit.saturating_sub(4)
        } else {
            i.unit
        },
        channels: i.channels,
        max_message: i.max_message,
        rx_slots: i.rx_slots,
        tx_slots: i.tx_slots,
        max_calls: i.max_calls,
        names_count: i.ids,
        names_digests: digests,
        schema_digest: 0x5EED,
        codecs: vec![0],
        stream_window: i.window,
        ..Config::default()
    };
    let facts = Facts {
        mtu: i.unit,
        boundaries: true,
        integrity: i.flags & 2 != 0,
        ordered: i.flags & 4 != 0,
        reliable: i.flags & 8 != 0,
    };
    Core::new(cfg, facts, Peer::new(i, live, k)).map_err(|_| Error::InvalidArgument.code())
}

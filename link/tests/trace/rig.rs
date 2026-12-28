//! Two cores with a hook, a deterministic loss script and the one-line form of an event.

use crate::common::rig::{Pair, Rec};
use link::core::{Config, Facts, TraceCode, TraceEvent, TraceMask};

/// Settings with quick timers, so that a run takes a few ticks of the fake clock.
pub fn cfg() -> Config {
    Config {
        max_packet: 100,
        max_message: 2000,
        names_count: 16,
        stream_window: 4,
        ack_timeout_ms: 100,
        retries: 5,
        ..Config::default()
    }
}

/// A datagram binding that is not RELIABLE, so that the retries are the 5 of the config.
pub fn facts() -> Facts {
    Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: false,
    }
}

/// Two cores with the session open, a mask on both and the handshake's events forgotten.
pub fn open(mask: u8) -> Pair {
    let mut p = Pair::new(cfg(), facts());
    p.a.listener().mask = mask;
    p.b.listener().mask = mask;
    p.open();
    p.a.listener().trace.clear();
    p.b.listener().trace.clear();
    p
}

/// The one-line form shared with the Kotlin tests: the fields that tell the order and the keys.
pub fn line(e: &TraceEvent) -> String {
    format!(
        "{} s{} ch{} k{} c{} q{} st{} sz{} aux{}",
        e.code.name(),
        e.side,
        e.channel,
        e.kind,
        e.call_id,
        e.seq,
        e.status,
        e.size,
        e.aux
    )
}

/// The lines of one end, with the events of the groups in `mask` only.
pub fn lines(r: &Rec, mask: u8) -> Vec<String> {
    let keep = |e: &&TraceEvent| e.group() & mask != 0;
    r.trace.iter().filter(keep).map(line).collect()
}

/// The lines of the codes only, for a short comparison.
pub fn codes(r: &Rec) -> Vec<TraceCode> {
    r.trace.iter().map(|e| e.code).collect()
}

/// Which end a unit came from, and its number among that end's units since the script began.
#[derive(Clone, Copy)]
pub struct Unit {
    /// True when the unit comes from A.
    pub from_a: bool,
    /// How many units this end sent before it.
    pub nth: usize,
}

/// Moves units between the cores until neither has one, losing the ones `lose` says.
pub fn pump_losing(p: &mut Pair, sent: &mut [usize; 2], mut lose: impl FnMut(Unit) -> bool) {
    let mut buf = vec![0; p.a.wire_unit_size().max(p.b.wire_unit_size())];
    for _ in 0..10_000 {
        let mut moved = false;
        if let Some(n) = p.a.poll_send(&mut buf, p.now).unwrap() {
            let u = Unit {
                from_a: true,
                nth: sent[0],
            };
            sent[0] += 1;
            if !lose(u) {
                p.b.receive(&buf[..n], p.now).unwrap();
            }
            moved = true;
        }
        if let Some(n) = p.b.poll_send(&mut buf, p.now).unwrap() {
            let u = Unit {
                from_a: false,
                nth: sent[1],
            };
            sent[1] += 1;
            if !lose(u) {
                p.a.receive(&buf[..n], p.now).unwrap();
            }
            moved = true;
        }
        if !moved {
            return;
        }
    }
    panic!("the cores never fall silent");
}

/// Runs the clock for `ms` in steps of 50, moving units and losing the ones `lose` says.
pub fn run(p: &mut Pair, ms: u64, mut lose: impl FnMut(bool, usize) -> bool) {
    let mut sent = [0usize; 2];
    pump_losing(p, &mut sent, |u| lose(u.from_a, u.nth));
    for _ in 0..ms / 50 {
        p.now += 50;
        p.a.tick(p.now).unwrap();
        p.b.tick(p.now).unwrap();
        pump_losing(p, &mut sent, |u| lose(u.from_a, u.nth));
    }
}

pub fn ab(p: &Pair, mask: u8) -> (Vec<String>, Vec<String>) {
    (
        lines(p.a.listener_ref(), mask),
        lines(p.b.listener_ref(), mask),
    )
}

/// The default groups of a hook that asks for the session and the calls.
pub const DEFAULT: u8 = TraceMask::DEFAULT;

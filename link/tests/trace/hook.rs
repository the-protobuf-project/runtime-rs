//! The hook: mask, numbering, packets in step with the counters, a hook that panics, the
//! session events, and no payload in an event (T3, T5, T6, T7 of tracing-tests.md).

use std::panic::{AssertUnwindSafe, catch_unwind};

use link::core::{Counter, LostCause, TraceCode, TraceEvent, TraceMask};

use crate::rig::{DEFAULT, codes, open};

fn one_call(p: &mut crate::common::rig::Pair, payload: &[u8]) {
    p.b.listener().reply = Some((0, payload.to_vec()));
    p.a.call(1, 33, 5000, payload, p.now).unwrap();
    p.pump();
}

#[test]
fn mask_zero_gives_no_event() {
    let mut p = open(0);
    one_call(&mut p, b"ping");
    assert!(p.a.listener_ref().trace.is_empty() && p.b.listener_ref().trace.is_empty());
    assert_eq!(
        p.a.listener_ref().results.len(),
        1,
        "the call itself was not touched"
    );
}

#[test]
fn events_are_numbered_without_a_gap() {
    let mut p = open(DEFAULT);
    one_call(&mut p, b"ping");
    for r in [p.a.listener_ref(), p.b.listener_ref()] {
        let n: Vec<u32> = r.trace.iter().map(|e| e.n).collect();
        assert_eq!(
            n[0], 2,
            "SESSION_OPEN, forgotten by open(), was the first event"
        );
        assert!(n.windows(2).all(|w| w[1] == w[0] + 1), "{n:?}");
    }
}

#[test]
fn packets_are_in_step_with_the_counters() {
    let mut p = open(TraceMask::PACKETS);
    let (out0, in0) = (
        p.a.counter(Counter::PacketsOut),
        p.a.counter(Counter::PacketsIn),
    );
    one_call(&mut p, b"ping");
    let a = p.a.listener_ref();
    let count = |c| a.trace.iter().filter(|e| e.code == c).count() as u32;
    assert_eq!(
        count(TraceCode::PktOut),
        p.a.counter(Counter::PacketsOut) - out0
    );
    assert_eq!(
        count(TraceCode::PktIn),
        p.a.counter(Counter::PacketsIn) - in0
    );
    assert!(
        a.trace.iter().all(|e| e.group() == TraceMask::PACKETS),
        "no call event without CALLS"
    );
    // The REQUEST: a DATA packet of kind 1 on channel 1 with its call id, then its ACK.
    let want = |e: &TraceEvent| (e.code, e.ptype, e.channel, e.kind, e.call_id, e.seq, e.size);
    assert_eq!(want(&a.trace[0]), (TraceCode::PktOut, 1, 1, 1, 1, 0, 12));
    assert_eq!(want(&a.trace[1]), (TraceCode::PktIn, 2, 1, 0, 0, 0, 3));
    assert_eq!(want(&a.trace[2]), (TraceCode::PktIn, 1, 1, 2, 1, 0, 10));
}

#[test]
fn a_unit_that_does_not_parse_is_a_drop_with_its_reason() {
    let mut p = open(TraceMask::PACKETS);
    p.b.receive(&[0xFF], p.now).unwrap();
    let e = p.b.listener_ref().trace[0];
    assert_eq!(
        (e.code, e.size, e.aux),
        (TraceCode::PktDrop, 1, 0),
        "BAD_FORMAT is index 0"
    );
    assert_eq!(p.b.listener_ref().trace.len(), 1, "no PKT_IN for it");
}

#[test]
fn the_session_events_come_with_the_nonces_and_a_local_close_gives_no_lost() {
    let mut p = crate::common::rig::Pair::new(crate::rig::cfg(), crate::rig::facts());
    p.a.listener().mask = TraceMask::SESSION;
    p.b.listener().mask = TraceMask::SESSION;
    p.open();
    let (a, b) = (p.a.listener_ref().trace[0], p.b.listener_ref().trace[0]);
    assert_eq!((a.code, a.aux), (TraceCode::SessionOpen, 16));
    assert_eq!(
        (a.my_nonce, a.peer_nonce),
        (b.peer_nonce, b.my_nonce),
        "the key is the same, swapped"
    );
    assert!(a.my_nonce != 0 && a.peer_nonce != 0);
    p.a.close(0, p.now).unwrap();
    p.pump();
    assert_eq!(
        p.a.listener_ref().trace.len(),
        1,
        "a local close is not a SESSION_LOST"
    );
    let lost = p.b.listener_ref().trace[1];
    assert_eq!(
        (lost.code, lost.aux),
        (TraceCode::SessionLost, LostCause::CloseReceived as u32)
    );
    assert_eq!(
        (lost.my_nonce, lost.peer_nonce),
        (b.my_nonce, b.peer_nonce),
        "the key of the session that ended"
    );
}

#[test]
fn a_hook_that_panics_unwinds_out_of_the_entry_point_and_the_core_goes_on() {
    let mut p = open(DEFAULT);
    p.a.listener().panic_on = TraceCode::Start.number();
    let r = catch_unwind(AssertUnwindSafe(|| p.a.call(1, 33, 5000, b"ping", p.now)));
    assert!(
        r.is_err(),
        "the panic reaches the caller of the entry point, as a listener's does"
    );
    p.a.listener().panic_on = 0;
    p.b.listener().reply = Some((0, b"pong".to_vec()));
    p.pump();
    assert_eq!(
        p.a.listener_ref().results.len(),
        1,
        "the call that was being started still completes"
    );
    assert_eq!(codes(p.a.listener_ref()).last(), Some(&TraceCode::Done));
}

#[test]
fn an_event_holds_no_payload_key_or_text() {
    let src = include_str!("../../src/core/trace.rs");
    let body = src
        .split("pub struct TraceEvent {")
        .nth(1)
        .unwrap()
        .split("\n}\n")
        .next()
        .unwrap();
    let fields: Vec<&str> = body
        .lines()
        .filter(|l| l.trim_start().starts_with("pub "))
        .collect();
    assert!(fields.len() >= 18);
    for f in fields {
        for bad in ["&", "*", "Vec", "String", "[u8", "Box", "str", "dyn"] {
            assert!(!f.contains(bad), "a field that can carry data: {f}");
        }
    }
    let mut p = open(TraceMask::ALL);
    one_call(&mut p, &[0xA5; 90]);
    for e in
        p.a.listener_ref()
            .trace
            .iter()
            .chain(&p.b.listener_ref().trace)
    {
        let seen = [
            e.status, e.seq, e.ptype, e.pflags, e.kind, e.channel, e.side,
        ]
        .contains(&0xA5);
        assert!(!seen && e.size != 0xA5A5 && e.aux != 0xA5A5_A5A5, "{e:?}");
    }
}

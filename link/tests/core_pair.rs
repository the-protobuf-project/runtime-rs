//! Two cores wired to each other: the handshake, messages, calls, a byte stream,
//! the commands a handler queues, and the end of a session.

mod common;

use common::rig::{Pair, datagram, stream};
use link::core::{Command, Config, EventCode, LostCause, State};
use link::error::Error;

fn cfg() -> Config {
    Config {
        max_packet: 100,
        max_message: 2000,
        names_count: 16,
        stream_window: 4,
        ..Config::default()
    }
}

fn lost(p: &Pair) -> Vec<i32> {
    let ev = &p.a.listener_ref().events;
    ev.iter()
        .filter(|e| e.0 == EventCode::Lost)
        .map(|e| e.1)
        .collect()
}

#[test]
fn the_handshake_opens_both_sides() {
    for facts in [datagram(), stream()] {
        let mut p = Pair::new(cfg(), facts);
        p.open();
        assert_eq!((p.a.state(), p.b.state()), (State::Open, State::Open));
        let opens =
            |r: &common::rig::Rec| r.events.iter().filter(|e| e.0 == EventCode::Open).count();
        assert_eq!(
            (opens(p.a.listener_ref()), opens(p.b.listener_ref())),
            (1, 1)
        );
        assert_eq!(p.a.peer().max_message, 2000);
        assert!(p.a.peer().streaming_used);
    }
}

#[test]
fn a_publish_arrives_whole_even_when_cut_into_fragments() {
    for facts in [datagram(), stream()] {
        let mut p = Pair::new(cfg(), facts);
        p.open();
        let big: Vec<u8> = (0..1500u32).map(|i| (i % 251) as u8).collect();
        p.a.publish(1, 40, false, &[1, 2, 3], p.now).unwrap();
        p.a.publish(2, 41, true, &big, p.now).unwrap();
        p.pump();
        let got = &p.b.listener_ref().messages;
        assert_eq!(got[0], (1, 40, false, vec![1, 2, 3]));
        assert_eq!(got[1], (2, 41, true, big));
        assert_eq!(p.a.listener_ref().results, [(0, 0, vec![])]);
    }
}

#[test]
fn a_call_is_answered_by_the_handler_through_later() {
    let mut p = Pair::new(cfg(), datagram());
    p.open();
    p.b.listener().reply = Some((0, b"pong".to_vec()));
    let id = p.a.call(1, 33, 5000, b"ping", p.now).unwrap();
    p.pump();
    assert_eq!(p.b.listener_ref().requests, [(id, 33, b"ping".to_vec())]);
    assert_eq!(p.a.listener_ref().results, [(id, 0, b"pong".to_vec())]);
    let laters = &p.b.listener_ref().laters;
    assert!(matches!(laters[0], (Command::Reply { .. }, Ok(()))));
    assert_eq!(p.a.reply(id, 0, b"", p.now), Err(Error::NotFound));
}

#[test]
fn a_handler_may_queue_a_publish_and_the_core_runs_it() {
    let mut p = Pair::new(cfg(), datagram());
    p.open();
    p.b.listener().echo = true;
    p.a.publish(1, 32, false, b"hi", p.now).unwrap();
    p.pump();
    assert_eq!(p.a.listener_ref().messages, [(1, 32, true, b"hi".to_vec())]);
    let laters = &p.b.listener_ref().laters;
    assert!(matches!(laters[0], (Command::Publish { .. }, Ok(()))));
    assert_eq!(p.b.listener_ref().results.len(), 1);
}

#[test]
fn a_ping_ends_with_a_completion() {
    let mut p = Pair::new(cfg(), stream());
    p.open();
    p.a.ping(p.now).unwrap();
    p.pump();
    assert_eq!(p.a.listener_ref().results, [(0, 0, vec![])]);
}

#[test]
fn a_streaming_call_moves_items_under_credit() {
    let mut p = Pair::new(cfg(), datagram());
    p.open();
    let id = p.a.call(1, 34, 5000, b"", p.now).unwrap();
    p.pump();
    for i in 0..4u8 {
        p.a.item(id, &[i], p.now).unwrap();
        p.pump();
    }
    assert_eq!(p.a.item(id, &[9], p.now), Err(Error::WouldBlock));
    assert_eq!(p.b.listener_ref().items.len(), 4);
    p.b.consume(link::core::Side::Callee, id, 4, p.now).unwrap();
    p.pump();
    p.a.item(id, &[9], p.now).unwrap();
    p.a.end(id, p.now).unwrap();
    p.b.ritem(id, b"r", p.now).unwrap();
    p.pump();
    p.b.reply(id, 0, b"", p.now).unwrap();
    p.pump();
    assert_eq!(p.a.listener_ref().items, [(id, true, b"r".to_vec())]);
    assert_eq!(p.a.listener_ref().results, [(id, 0, vec![])]);
}

#[test]
fn a_close_ends_the_session_on_both_sides() {
    let mut p = Pair::new(cfg(), datagram());
    p.open();
    p.a.close(7, p.now).unwrap();
    assert_eq!(p.a.state(), State::Closed);
    p.pump();
    assert_eq!(p.b.state(), State::Hello);
    let causes: Vec<i32> =
        p.b.listener_ref()
            .events
            .iter()
            .filter(|e| e.0 == EventCode::Lost)
            .map(|e| e.1)
            .collect();
    assert_eq!(causes, [LostCause::CloseReceived as i32]);
    assert!(lost(&p).is_empty());
}

#[test]
fn a_session_lost_to_silence_ends_the_calls_with_unavailable() {
    let mut p = Pair::new(
        Config {
            retries: 2,
            ..cfg()
        },
        datagram(),
    );
    p.open();
    let id = p.a.call(1, 33, 60_000, b"x", p.now).unwrap();
    let mut buf = vec![0; p.a.wire_unit_size()];
    while p.a.poll_send(&mut buf, p.now).unwrap().is_some() {}
    for _ in 0..8 {
        p.now = p.a.next_deadline().unwrap_or(p.now).max(p.now);
        p.a.tick(p.now).unwrap();
        while p.a.poll_send(&mut buf, p.now).unwrap().is_some() {}
    }
    assert_eq!(p.a.state(), State::Hello);
    assert_eq!(p.a.listener_ref().results, [(id, 14, vec![])]);
    assert_eq!(lost(&p), [LostCause::Retries as i32]);
    assert!(p.a.counter(link::core::Counter::Retransmits) >= 2);
}

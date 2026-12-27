//! Negative tests of SEALED packets over the memory pair (spec section 3.7): replayed, reordered
//! and altered packets, a short packet, plain packets at a keyed side, the CLOSE. The design under
//! test needs an independent review (spec section 10).

mod common;

use common::sec::{Dir, Sp, is_sealed};
use link::core::{Counter, SecurityCounter as Sc, State};

/// An open pair, and `n` best-effort publishes of A that were taken but not yet delivered.
fn taken(n: usize) -> (Sp, Vec<Vec<u8>>) {
    let mut sp = Sp::pair();
    sp.open();
    assert!(sp.is_open());
    let mut buf = vec![0; 200];
    let mut units = Vec::new();
    for i in 0..n {
        sp.a.publish(1, 32, false, &[i as u8; 8], sp.now).unwrap();
        let len = sp.a.poll_send(&mut buf, sp.now).unwrap().expect("a unit");
        assert!(is_sealed(&buf[..len]));
        units.push(buf[..len].to_vec());
    }
    (sp, units)
}

fn delivered(sp: &Sp) -> usize {
    sp.b.listener_ref().messages.len()
}

#[test]
fn a_replayed_packet_is_counted_and_not_delivered_again() {
    let (mut sp, units) = taken(2);
    sp.b.receive(&units[0], sp.now).unwrap();
    sp.b.receive(&units[0], sp.now).unwrap();
    sp.b.receive(&units[1], sp.now).unwrap();
    sp.b.receive(&units[0], sp.now).unwrap();
    assert_eq!(delivered(&sp), 2);
    assert_eq!(sp.count(false, Sc::Replay), 2);
    assert_eq!(sp.b.state(), State::Open);
}

#[test]
fn reordered_packets_inside_the_window_are_accepted_and_older_ones_are_replays() {
    // The security layer accepts a counter below the highest that was not seen; the best-effort
    // rule of the layer above then drops the older message as stale (STALE_SEQ), which shows
    // that the packet got past the window.
    let (mut sp, units) = taken(70);
    let stale = |sp: &Sp| sp.b.counter(Counter::StaleSeq);
    sp.b.receive(&units[1], sp.now).unwrap();
    sp.b.receive(&units[0], sp.now).unwrap();
    assert_eq!((sp.count(false, Sc::Replay), stale(&sp)), (0, 1));
    sp.b.receive(&units[69], sp.now).unwrap();
    sp.b.receive(&units[2], sp.now).unwrap();
    assert_eq!(
        sp.count(false, Sc::Replay),
        1,
        "69 counters behind the highest: the window is 64"
    );
    sp.b.receive(&units[20], sp.now).unwrap();
    assert_eq!(
        sp.count(false, Sc::Replay),
        1,
        "49 behind and not seen: accepted"
    );
    sp.b.receive(&units[20], sp.now).unwrap();
    assert_eq!(sp.count(false, Sc::Replay), 2, "now it is seen");
    assert_eq!(sp.count(false, Sc::Auth), 0);
}

#[test]
fn every_altered_byte_fails_and_leaves_the_window_as_it_was() {
    let (mut sp, units) = taken(1);
    let u = &units[0];
    for at in 0..u.len() {
        let mut bad = u.clone();
        bad[at] ^= 0x01;
        let (auth, replay) = (sp.count(false, Sc::Auth), sp.count(false, Sc::Replay));
        let flags = sp.b.counter(Counter::ReservedFlag);
        sp.b.receive(&bad, sp.now).unwrap();
        let counted = (sp.count(false, Sc::Auth) - auth)
            + (sp.count(false, Sc::Replay) - replay)
            + (sp.b.counter(Counter::ReservedFlag) - flags);
        assert_eq!(counted, 1, "byte {at} is dropped by exactly one rule");
        assert_eq!(delivered(&sp), 0, "byte {at}");
    }
    sp.b.receive(u, sp.now).unwrap();
    assert_eq!(
        delivered(&sp),
        1,
        "the packet itself still opens: nothing was marked"
    );
}

#[test]
fn a_short_packet_is_truncated_after_the_keys_and_before_the_tag() {
    let (mut sp, units) = taken(1);
    for n in 1..24 {
        let before = sp.b.counter(Counter::Truncated);
        sp.b.receive(&units[0][..n], sp.now).unwrap();
        assert_eq!(sp.b.counter(Counter::Truncated), before + 1, "length {n}");
    }
    assert_eq!(sp.count(false, Sc::Auth), 0);
}

#[test]
fn plain_packets_at_a_keyed_side_are_dropped_and_never_processed() {
    let (mut sp, _) = taken(0);
    // A plain CLOSE, a plain SETUP, a plain PING and a plain publish.
    let plain: [&[u8]; 4] = [
        &[0x10, 0x02, 0x00, 0x01],
        &[0x12, 0x00, 0x05, 0x01, 0x06, 0x01, 0x00, 0x00, 0x00, 0x00],
        &[0x12, 0x01, 0x06],
        &[0x10, 0x14, 0x07, 0x20, 0x00, 1, 2, 3],
    ];
    for (i, p) in plain.iter().enumerate() {
        sp.b.receive(p, sp.now).unwrap();
        assert_eq!(sp.count(false, Sc::Plain), i as u32 + 1);
    }
    assert_eq!(sp.b.state(), State::Open);
    assert_eq!(delivered(&sp), 0);
    sp.pump();
    assert!(sp.is_open());
}

#[test]
fn a_keyed_close_is_sealed_and_ends_the_peer() {
    let mut sp = Sp::pair();
    sp.open();
    let before = sp.log.len();
    sp.a.close(0, sp.now).unwrap();
    sp.pump();
    let sent: Vec<_> = sp.log[before..]
        .iter()
        .filter(|(d, _)| *d == Dir::AtoB)
        .collect();
    assert_eq!(sent.len(), 1, "one CLOSE");
    assert!(is_sealed(&sent[0].1));
    assert_eq!(sp.a.state(), State::Closed);
    assert_eq!(
        sp.b.state(),
        State::Hello,
        "the CLOSE was opened and honoured"
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn the_counter_ffff_fffe_is_the_last_and_the_session_is_lost_instead_of_using_ffff_ffff() {
    let (mut sp, _) = taken(0);
    sp.a.set_send_counter(0xFFFF_FFFE).unwrap();
    let mut buf = vec![0; 200];
    sp.a.publish(1, 32, false, b"last", sp.now).unwrap();
    let n =
        sp.a.poll_send(&mut buf, sp.now)
            .unwrap()
            .expect("the last counter is used");
    assert_eq!(&buf[1..5], &[0xFE, 0xFF, 0xFF, 0xFF]);
    assert_eq!(n, 21 + 3 + 1 + 4);
    sp.a.publish(1, 32, false, b"more", sp.now).unwrap();
    assert!(
        sp.a.poll_send(&mut buf, sp.now).unwrap().is_none(),
        "no packet for FFFFFFFF"
    );
    assert_eq!(sp.a.state(), State::Hello);
    let lost = sp.events(true, link::core::EventCode::Lost);
    assert_eq!(lost, [link::core::LostCause::Security as i32]);
    let hello =
        sp.a.poll_send(&mut buf, sp.now)
            .unwrap()
            .expect("the next call returns the HELLO");
    assert_eq!(buf[0] >> 4 & 3, 0);
    assert!(hello > 0);
}

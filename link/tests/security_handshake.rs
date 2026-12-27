//! Negative tests of the handshake over the memory pair (spec sections 10.3 and 10.6): a wrong
//! key, an unknown key id, every altered byte of the bound HELLO fields and of both SECURE
//! messages. A side that is refused reports SECURITY_REFUSED once, never opens, and nothing
//! leaves plain but a HELLO, a SECURE message and an ACK of channel 0 (checked on every unit).
//! The design under test needs an independent review (spec section 10).

mod common;

use common::sec::{Dir, Mode, Sp, Verdict, is_hello, is_secure, key};
use link::core::{EventCode, LostCause, State};

const REFUSED: EventCode = EventCode::SecurityRefused;
const UNSUPPORTED: i32 = 4;
const UNKNOWN_ID: i32 = 3;
const AUTH: i32 = 8;

#[test]
fn both_roles_open_with_the_same_key_and_count_nothing() {
    for nonces in [(0x11, 0x22), (0x22, 0x11)] {
        let mut sp = Sp::pair();
        sp.nonces = nonces;
        sp.open();
        assert!(sp.is_open(), "{nonces:?}");
        for a in [true, false] {
            assert!(sp.events(a, REFUSED).is_empty());
        }
    }
}

#[test]
fn a_wrong_key_is_refused_with_auth_at_both_sides_and_costs_one_quiet_retry() {
    for nonces in [(0x11, 0x22), (0x22, 0x11)] {
        let (a, b) = (Mode::req(key(7)), Mode::req(key(8)));
        let mut sp = Sp::new(&a, &b, (100, 100));
        sp.nonces = nonces;
        sp.open();
        assert_eq!(sp.a.state(), State::Established);
        assert_eq!(sp.b.state(), State::Established);
        assert_eq!(sp.events(true, REFUSED), [AUTH]);
        assert_eq!(sp.events(false, REFUSED), [AUTH]);
        let responder_is_a = nonces.0 < nonces.1;
        assert_eq!(
            sp.count(responder_is_a, link::core::SecurityCounter::Auth),
            1
        );
        sp.advance(2000);
        let lost = |a| sp.events(a, EventCode::Lost);
        assert_eq!(lost(true), [LostCause::SetupTimeout as i32]);
        assert_eq!(lost(false), [LostCause::SetupTimeout as i32]);
        sp.advance(500);
        assert_eq!(
            sp.events(true, REFUSED),
            [AUTH, AUTH],
            "one report for each session"
        );
        assert!(!sp.is_open());
    }
}

#[test]
fn an_unknown_key_id_is_answered_unknown_id_and_a_missing_own_key_does_not_start() {
    let responder = Mode::req(key(7));
    let initiator = Mode::Req {
        key_id: 5,
        keys: vec![(5, key(7))],
    };
    let mut sp = Sp::new(&responder, &initiator, (100, 100));
    sp.open();
    assert_eq!(sp.events(true, REFUSED), [UNKNOWN_ID]);
    assert_eq!(sp.events(false, REFUSED), [UNKNOWN_ID]);
    let nokey = Mode::Req {
        key_id: 5,
        keys: vec![],
    };
    let mut sp = Sp::new(&responder, &nokey, (100, 100));
    sp.open();
    assert_eq!(sp.events(false, REFUSED), [UNKNOWN_ID]);
    assert!(sp.events(true, REFUSED).is_empty());
    assert!(
        !sp.log.iter().any(|(_, u)| is_secure(u)),
        "no SECURE message was sent"
    );
    assert!(!sp.is_open());
}

/// The nine bytes of a HELLO that the prologue binds: byte 1 and bytes 10 to 17.
const BOUND: [usize; 9] = [1, 10, 11, 12, 13, 14, 15, 16, 17];

#[test]
fn every_altered_byte_of_a_bound_hello_field_stops_the_handshake() {
    for dir in [Dir::AtoB, Dir::BtoA] {
        for at in BOUND {
            let mut sp = Sp::pair();
            sp.up();
            sp.pump_with(&mut |d, u| {
                if d == dir && is_hello(u) {
                    u[at] ^= 1;
                }
                Verdict::Pass
            });
            assert!(!sp.is_open(), "{dir:?} byte {at}");
            if at == 1 {
                // The versions byte: an invalid HELLO is dropped and no session is made.
                assert_eq!((sp.a.state(), sp.b.state()), (State::Hello, State::Hello));
            } else {
                assert_eq!(sp.events(true, REFUSED), [AUTH], "{dir:?} byte {at} at A");
                assert_eq!(sp.events(false, REFUSED), [AUTH], "{dir:?} byte {at} at B");
            }
        }
    }
}

fn alter_secure(from: Dir, payload_byte: usize) -> Sp {
    let mut sp = Sp::pair();
    sp.up();
    let mut done = false;
    sp.pump_with(&mut |d, u| {
        if d == from && is_secure(u) && !done {
            done = true;
            u[3 + payload_byte] ^= 1;
        }
        Verdict::Pass
    });
    assert!(done);
    sp
}

#[test]
fn every_altered_byte_of_message_1_and_of_message_2_is_refused() {
    // B is the initiator: message 1 goes B to A, message 2 goes A to B.
    for from in [Dir::BtoA, Dir::AtoB] {
        for p in 0..50 {
            let sp = alter_secure(from, p);
            let want = match p {
                0 => UNSUPPORTED,
                1 => UNKNOWN_ID,
                _ => AUTH,
            };
            assert!(!sp.is_open(), "{from:?} byte {p}");
            assert_eq!(sp.events(true, REFUSED), [want], "{from:?} byte {p} at A");
            assert_eq!(sp.events(false, REFUSED), [want], "{from:?} byte {p} at B");
        }
    }
}

#[test]
fn a_refused_side_is_not_keyed_and_sends_no_close() {
    let (a, b) = (Mode::req(key(7)), Mode::req(key(8)));
    let mut sp = Sp::new(&a, &b, (100, 100));
    sp.open();
    let before = sp.log.len();
    sp.a.close(0, sp.now).unwrap();
    sp.b.close(0, sp.now).unwrap();
    sp.pump();
    assert_eq!(sp.a.state(), State::Closed);
    assert!(
        sp.log[before..].is_empty(),
        "no CLOSE: {:02X?}",
        &sp.log[before..]
    );
}

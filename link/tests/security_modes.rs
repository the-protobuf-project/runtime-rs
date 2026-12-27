//! Negative tests of the modes (spec sections 10.2, 10.3 and 10.6): a required side against an
//! off side in both roles, downgrade by HELLO and by removal, the unit floor of 41. A required
//! side never opens a plain session and sends nothing plain but a HELLO, a SECURE message and
//! an ACK of channel 0 (checked on every unit). The design needs an independent review.

mod common;

use common::sec::{Dir, Mode, Sp, Verdict, is_hello, is_secure, key};
use link::core::{Counter, EventCode, LostCause, SecurityCounter, State};

const REFUSED: EventCode = EventCode::SecurityRefused;
const DIFFERS: EventCode = EventCode::SecurityDiffers;

fn required_against_off(nonces: (u32, u32)) -> Sp {
    let mut sp = Sp::new(&Mode::req(key(7)), &Mode::Off, (100, 100));
    sp.nonces = nonces;
    sp.open();
    sp
}

#[test]
fn a_required_side_never_opens_a_plain_session_with_an_off_peer_in_either_role() {
    // A is the initiator when its nonce is the larger one.
    for (nonces, a_initiator) in [((0x22, 0x11), true), ((0x11, 0x22), false)] {
        let mut sp = required_against_off(nonces);
        assert_eq!(
            (sp.a.state(), sp.b.state()),
            (State::Established, State::Established)
        );
        assert_eq!(sp.events(true, DIFFERS), [0], "the hint, once");
        let refused = sp.events(true, REFUSED);
        assert_eq!(
            refused,
            if a_initiator { vec![4] } else { vec![] },
            "UNSUPPORTED from the off side"
        );
        assert_eq!(
            a_initiator,
            sp.log.iter().any(|(d, u)| *d == Dir::AtoB && is_secure(u))
        );
        if !a_initiator {
            assert!(
                sp.count(true, SecurityCounter::Plain) > 0,
                "the plain SETUP of B is dropped"
            );
        }
        sp.advance(2000);
        assert_eq!(
            sp.events(true, EventCode::Lost),
            [LostCause::SetupTimeout as i32]
        );
        assert!(!sp.is_open());
        for code in [REFUSED, DIFFERS] {
            assert!(
                sp.events(false, code).is_empty(),
                "the off side reports neither"
            );
        }
        let b = |c| sp.count(false, c);
        assert_eq!(
            0,
            b(SecurityCounter::Plain) + b(SecurityCounter::NoKeys) + b(SecurityCounter::Auth)
        );
    }
}

#[test]
fn an_off_side_drops_a_sealed_packet_as_bad_type_before_anything_else() {
    let mut sp = Sp::new(&Mode::Off, &Mode::Off, (100, 100));
    let sealed = [0x30u8; 30];
    sp.a.receive(&sealed, 0).unwrap();
    assert_eq!(sp.a.counter(Counter::BadType), 1, "CLOSED");
    sp.up();
    let mut buf = vec![0; 200];
    while sp.a.poll_send(&mut buf, 0).unwrap().is_some() {}
    sp.a.receive(&sealed, 0).unwrap();
    assert_eq!(sp.a.counter(Counter::BadType), 2, "HELLO");
    assert_eq!(sp.a.counter(Counter::NotEstablished), 0);
    assert!(
        sp.a.poll_send(&mut buf, 0).unwrap().is_none(),
        "no stray HELLO"
    );
}

#[test]
fn clearing_the_secure_bit_of_a_hello_is_reported_and_stops_the_handshake() {
    let mut sp = Sp::pair();
    sp.up();
    sp.pump_with(&mut |d, u| {
        if d == Dir::BtoA && is_hello(u) {
            u[15] &= !2;
        }
        Verdict::Pass
    });
    assert_eq!(sp.events(true, DIFFERS), [0]);
    assert!(sp.events(false, DIFFERS).is_empty());
    assert!(
        !sp.is_open(),
        "the bound HELLO bytes differ, so the handshake fails"
    );
    assert_eq!(sp.events(true, REFUSED), [8]);
}

#[test]
fn removing_every_secure_message_leaves_the_sessions_unopened_until_the_timeout() {
    let mut sp = Sp::pair();
    sp.up();
    sp.pump_with(&mut |_, u| {
        if is_secure(u) {
            Verdict::Drop
        } else {
            Verdict::Pass
        }
    });
    sp.now += 1;
    assert_eq!(
        (sp.a.state(), sp.b.state()),
        (State::Established, State::Established)
    );
    sp.advance(2000);
    for a in [true, false] {
        assert_eq!(
            sp.events(a, EventCode::Lost),
            [LostCause::SetupTimeout as i32]
        );
    }
}

#[test]
fn a_unit_below_41_does_not_start_and_41_opens_with_a_fragmented_secure_message() {
    for (mtu, nonces) in [
        ((100, 40), (0x11, 0x22)),
        ((40, 100), (0x11, 0x22)),
        ((100, 40), (0x22, 0x11)),
    ] {
        let m = Mode::req(key(7));
        let mut sp = Sp::new(&m, &m, mtu);
        sp.nonces = nonces;
        sp.open();
        let small_is_a = mtu.0 < mtu.1;
        assert_eq!(
            sp.events(small_is_a, REFUSED),
            [2],
            "TOO_LARGE at the small side {mtu:?}"
        );
        assert!(!sp.is_open());
    }
    let m = Mode::req(key(7));
    let mut sp = Sp::new(&m, &m, (41, 41));
    sp.open();
    assert!(sp.is_open(), "41 is the floor");
    assert!(sp.log.iter().all(|(_, u)| u.len() <= 41));
    assert!(
        sp.log.iter().filter(|(_, u)| is_secure(u)).count() >= 2,
        "the 53-byte message is fragmented"
    );
    sp.a.set_mtu(40, sp.now).unwrap();
    assert_eq!(sp.events(true, EventCode::Lost), [LostCause::Mtu as i32]);
}

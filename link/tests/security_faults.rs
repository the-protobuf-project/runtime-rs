//! Negative tests of the crypto interface (spec section 10.3): an all-zero or a rejected X25519
//! result at each side, and a failure of the interface at every step of the handshake, when a
//! packet is sealed and when one is opened. Nothing is ever sent plain because of a fault (checked
//! on every unit). The design under test needs an independent review (spec section 10).

mod common;

use common::sec::{Dir, Sp, Verdict, is_hello, is_sealed, is_secure};
use link::core::{Counter, EventCode, LostCause, SecurityCounter, State};

const REFUSED: EventCode = EventCode::SecurityRefused;
const UNSUPPORTED: i32 = 4;
const AUTH: i32 = 8;

/// Runs the handshake and drops every SEALED unit, so that only the handshake is under test.
fn handshake(sp: &mut Sp) {
    sp.up();
    sp.pump_with(&mut |_, u| {
        if is_sealed(u) {
            Verdict::Drop
        } else {
            Verdict::Pass
        }
    });
}

#[test]
fn an_all_zero_or_rejected_x25519_result_is_answered_auth_at_each_side() {
    // A is the responder (the smaller nonce), B the initiator.
    for reject in [false, true] {
        for at_a in [true, false] {
            let mut sp = Sp::pair();
            let plan = if at_a { &sp.plan_a } else { &sp.plan_b };
            if reject {
                plan.reject_dh()
            } else {
                plan.zero_dh()
            }
            handshake(&mut sp);
            let who = format!("reject={reject} at_a={at_a}");
            assert_eq!(sp.events(true, REFUSED), [AUTH], "{who}");
            assert_eq!(sp.events(false, REFUSED), [AUTH], "{who}");
            assert!(!sp.is_open(), "{who}");
            let a_sent_secure = sp.log.iter().any(|(d, u)| *d == Dir::AtoB && is_secure(u));
            assert_eq!(
                a_sent_secure, !at_a,
                "a responder that rejects message 1 builds no message 2"
            );
        }
    }
}

/// The number of calls that a side makes before its first SEALED packet.
fn handshake_calls(at_a: bool) -> usize {
    let mut sp = Sp::pair();
    handshake(&mut sp);
    let sealed = sp
        .log
        .iter()
        .filter(|(d, u)| (*d == Dir::AtoB) == at_a && is_sealed(u))
        .count();
    let plan = if at_a { &sp.plan_a } else { &sp.plan_b };
    plan.calls() - sealed
}

#[test]
fn a_failure_of_the_interface_at_any_step_of_the_handshake_is_refused_unsupported() {
    for at_a in [true, false] {
        let n = handshake_calls(at_a);
        assert!(n > 10, "the handshake makes many calls: {n}");
        for k in 0..n {
            let mut sp = Sp::pair();
            let plan = if at_a { &sp.plan_a } else { &sp.plan_b };
            plan.fail_nth(k);
            handshake(&mut sp);
            let seen = [sp.events(true, REFUSED), sp.events(false, REFUSED)].concat();
            let who = format!("call {k} of {n} at_a={at_a}: {seen:?}");
            assert!(
                !seen.is_empty() && seen.iter().all(|s| *s == UNSUPPORTED),
                "{who}"
            );
            let state = |a| if a { sp.a.state() } else { sp.b.state() };
            assert!(
                [true, false]
                    .iter()
                    .all(|a| state(*a) == State::Established),
                "{who}"
            );
            assert!(!sp.is_open(), "{who}");
        }
    }
}

#[test]
fn an_initiator_that_cannot_build_message_1_sends_no_secure_message() {
    let mut sp = Sp::pair();
    sp.plan_b.fail_nth_of(common::faulty::Op::Keypair, 0);
    handshake(&mut sp);
    assert_eq!(sp.events(false, REFUSED), [UNSUPPORTED]);
    assert!(
        sp.events(true, REFUSED).is_empty(),
        "the responder is not told"
    );
    assert!(!sp.log.iter().any(|(_, u)| is_secure(u)));
}

#[test]
fn a_failure_when_a_packet_is_sealed_loses_the_session_inside_the_call() {
    let mut sp = Sp::pair();
    sp.open();
    sp.plan_a.fail_nth_of(common::faulty::Op::Seal, 0);
    sp.a.publish(1, 32, false, b"x", sp.now).unwrap();
    let mut buf = vec![0; 200];
    assert!(
        sp.a.poll_send(&mut buf, sp.now).unwrap().is_none(),
        "no packet is taken"
    );
    assert_eq!(sp.a.state(), State::Hello);
    assert_eq!(
        sp.events(true, EventCode::Lost),
        [LostCause::Security as i32]
    );
    let n =
        sp.a.poll_send(&mut buf, sp.now)
            .unwrap()
            .expect("the HELLO of the new attempt");
    assert!(is_hello(&buf[..n]));
}

#[test]
fn a_failure_when_a_packet_is_opened_is_dropped_as_auth_and_marks_nothing() {
    let mut sp = Sp::pair();
    sp.open();
    sp.a.publish(1, 32, false, b"x", sp.now).unwrap();
    let mut buf = vec![0; 200];
    let n = sp.a.poll_send(&mut buf, sp.now).unwrap().expect("a unit");
    sp.plan_b.fail_nth_of(common::faulty::Op::Open, 0);
    sp.b.receive(&buf[..n], sp.now).unwrap();
    assert_eq!(sp.count(false, SecurityCounter::Auth), 1);
    assert!(sp.b.listener_ref().messages.is_empty());
    sp.b.receive(&buf[..n], sp.now).unwrap();
    assert_eq!(
        sp.b.listener_ref().messages.len(),
        1,
        "the same packet opens once the interface works"
    );
    assert_eq!(sp.b.counter(Counter::Truncated), 0);
}

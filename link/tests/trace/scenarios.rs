//! The scenarios of tracing-events.md section 3 (T4 of tracing-tests.md), over two cores with a
//! fake clock and a loss script: the lines of both ends, in order. A line is
//! `CODE s<side> ch<channel> k<kind> c<call id> q<seq> st<status> sz<size> aux<aux>`, the form
//! of the Kotlin tests; a `q0` is also the seq of the first message of a channel.

use crate::rig::{DEFAULT, ab, open, run};

#[test]
fn a_unary_call_with_no_loss() {
    let mut p = open(DEFAULT);
    p.b.listener().reply = Some((0, b"pong".to_vec()));
    p.a.call(1, 33, 5000, b"ping", p.now).unwrap();
    run(&mut p, 0, |_, _| false);
    let (a, b) = ab(&p, DEFAULT);
    assert_eq!(
        a,
        [
            "START s0 ch1 k1 c1 q0 st0 sz4 aux5000",
            "FIRST_OUT s0 ch1 k1 c1 q0 st0 sz12 aux0",
            "ACKED s0 ch1 k1 c1 q0 st0 sz0 aux0",
            "IN s0 ch1 k2 c1 q0 st0 sz4 aux0",
            "DONE s0 ch1 k1 c1 q0 st0 sz0 aux0",
        ]
    );
    // A reply made inside the handler comes before the handler's end (spec 7.3).
    assert_eq!(
        b,
        [
            "IN s1 ch1 k1 c1 q0 st0 sz4 aux0",
            "HANDLER_BEGIN s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "REPLY_QUEUED s1 ch1 k2 c1 q0 st0 sz4 aux0",
            "HANDLER_END s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "FIRST_OUT s1 ch1 k2 c1 q0 st0 sz10 aux0",
            "ACKED s1 ch1 k2 c1 q0 st0 sz0 aux0",
            "DONE s1 ch1 k1 c1 q0 st0 sz0 aux0",
        ]
    );
}

#[test]
fn the_first_packet_of_the_request_lost() {
    let mut p = open(DEFAULT);
    p.b.listener().reply = Some((0, b"pong".to_vec()));
    p.a.call(1, 33, 5000, b"ping", p.now).unwrap();
    run(&mut p, 400, |from_a, nth| from_a && nth == 0);
    let (a, b) = ab(&p, DEFAULT);
    assert_eq!(
        a,
        [
            "START s0 ch1 k1 c1 q0 st0 sz4 aux5000",
            "FIRST_OUT s0 ch1 k1 c1 q0 st0 sz12 aux0",
            "RETX s0 ch1 k1 c1 q0 st0 sz12 aux1",
            "ACKED s0 ch1 k1 c1 q0 st0 sz0 aux0",
            "IN s0 ch1 k2 c1 q0 st0 sz4 aux0",
            "DONE s0 ch1 k1 c1 q0 st0 sz0 aux1",
        ]
    );
    assert_eq!(b.len(), 7, "{b:?}");
    assert_eq!(b[0], "IN s1 ch1 k1 c1 q0 st0 sz4 aux0");
}

#[test]
fn retries_used_up_then_the_session_is_lost() {
    // T4, the required vector: the first packet lost and every retry too; DONE comes before SESSION_LOST.
    let mut p = open(DEFAULT);
    p.a.call(1, 33, 60_000, b"ping", p.now).unwrap();
    run(&mut p, 7000, |from_a, _| from_a);
    let (a, b) = ab(&p, DEFAULT);
    assert_eq!(
        a,
        [
            "START s0 ch1 k1 c1 q0 st0 sz4 aux60000",
            "FIRST_OUT s0 ch1 k1 c1 q0 st0 sz13 aux0",
            "RETX s0 ch1 k1 c1 q0 st0 sz13 aux1",
            "RETX s0 ch1 k1 c1 q0 st0 sz13 aux2",
            "RETX s0 ch1 k1 c1 q0 st0 sz13 aux3",
            "RETX s0 ch1 k1 c1 q0 st0 sz13 aux4",
            "RETX s0 ch1 k1 c1 q0 st0 sz13 aux5",
            "DONE s0 ch1 k1 c1 q0 st14 sz0 aux5",
            "SESSION_LOST s0 ch0 k0 c0 q0 st0 sz0 aux1",
        ]
    );
    assert!(b.is_empty(), "the REQUEST never arrived: {b:?}");
}

#[test]
fn the_caller_cancels() {
    let mut p = open(DEFAULT);
    let id = p.a.call(1, 33, 5000, b"ping", p.now).unwrap();
    run(&mut p, 0, |_, _| false);
    p.a.cancel(id, p.now).unwrap();
    run(&mut p, 0, |_, _| false);
    let (a, b) = ab(&p, DEFAULT);
    assert_eq!(
        a,
        [
            "START s0 ch1 k1 c1 q0 st0 sz4 aux5000",
            "FIRST_OUT s0 ch1 k1 c1 q0 st0 sz12 aux0",
            "ACKED s0 ch1 k1 c1 q0 st0 sz0 aux0",
            "DONE s0 ch1 k1 c1 q0 st1 sz0 aux0",
            "FIRST_OUT s0 ch1 k3 c1 q1 st0 sz5 aux0",
            "ACKED s0 ch1 k3 c1 q1 st0 sz0 aux0",
        ]
    );
    assert_eq!(
        b,
        [
            "IN s1 ch1 k1 c1 q0 st0 sz4 aux0",
            "HANDLER_BEGIN s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "HANDLER_END s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "DONE s1 ch1 k1 c1 q0 st1 sz0 aux0",
        ]
    );
}

#[test]
fn the_deadline_passes() {
    let mut p = open(DEFAULT);
    p.a.call(1, 33, 300, b"ping", p.now).unwrap();
    run(&mut p, 500, |_, _| false);
    let (a, b) = ab(&p, DEFAULT);
    assert_eq!(
        a,
        [
            "START s0 ch1 k1 c1 q0 st0 sz4 aux300",
            "FIRST_OUT s0 ch1 k1 c1 q0 st0 sz12 aux0",
            "ACKED s0 ch1 k1 c1 q0 st0 sz0 aux0",
            "DONE s0 ch1 k1 c1 q0 st4 sz0 aux0",
            "FIRST_OUT s0 ch1 k3 c1 q1 st0 sz5 aux0",
            "ACKED s0 ch1 k3 c1 q1 st0 sz0 aux0",
        ]
    );
    assert_eq!(
        b[..3],
        [
            "IN s1 ch1 k1 c1 q0 st0 sz4 aux0",
            "HANDLER_BEGIN s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "HANDLER_END s1 ch1 k1 c1 q0 st0 sz0 aux0",
        ]
    );
    assert_eq!(b[3], "DONE s1 ch1 k1 c1 q0 st4 sz0 aux0");
}

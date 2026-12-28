//! A publish, acknowledged or not: START, the packet, the final ACK, DONE; and at the receiver IN
//! and the handler (tracing-events.md section 3).

use crate::rig::{DEFAULT, ab, open, run};

#[test]
fn an_acknowledged_publish() {
    let mut p = open(DEFAULT);
    p.a.publish(1, 40, true, b"abc", p.now).unwrap();
    run(&mut p, 0, |_, _| false);
    let (a, b) = ab(&p, DEFAULT);
    assert_eq!(
        a,
        [
            "START s0 ch1 k0 c0 q0 st0 sz3 aux0",
            "FIRST_OUT s0 ch1 k0 c0 q0 st0 sz7 aux0",
            "ACKED s0 ch1 k0 c0 q0 st0 sz0 aux0",
            "DONE s0 ch1 k0 c0 q0 st0 sz0 aux0",
        ]
    );
    assert_eq!(
        b,
        [
            "IN s1 ch1 k0 c0 q0 st0 sz3 aux0",
            "HANDLER_BEGIN s1 ch1 k0 c0 q0 st0 sz0 aux0",
            "HANDLER_END s1 ch1 k0 c0 q0 st0 sz0 aux0",
        ]
    );
}

#[test]
fn a_best_effort_publish() {
    let mut p = open(DEFAULT);
    p.a.publish(1, 40, false, b"abc", p.now).unwrap();
    run(&mut p, 0, |_, _| false);
    let (a, b) = ab(&p, DEFAULT);
    assert_eq!(
        a,
        [
            "START s0 ch1 k0 c0 q0 st0 sz3 aux0",
            "FIRST_OUT s0 ch1 k0 c0 q0 st0 sz7 aux0",
            "DONE s0 ch1 k0 c0 q0 st0 sz0 aux0",
        ]
    );
    assert_eq!(b[0], "IN s1 ch1 k0 c0 q0 st0 sz3 aux0");
}

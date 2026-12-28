//! A streaming call: the items have their own group, and every message of the call has the
//! same shape as a call or a publish (tracing-events.md sections 2 and 3).

use link::core::{Side, TraceMask};

use crate::rig::{DEFAULT, lines, open};

#[test]
fn a_streaming_call_with_items_ends_and_grants() {
    let mut p = open(TraceMask::ALL & !TraceMask::PACKETS);
    let id = p.a.call(1, 34, 5000, b"", p.now).unwrap();
    p.pump();
    for i in 0..2u8 {
        p.a.item(id, &[i], p.now).unwrap();
        p.pump();
    }
    p.b.consume(Side::Callee, id, 2, p.now).unwrap();
    p.pump();
    p.a.end(id, p.now).unwrap();
    p.b.ritem(id, b"r", p.now).unwrap();
    p.pump();
    p.b.reply(id, 0, b"", p.now).unwrap();
    p.pump();
    assert_eq!(
        lines(p.a.listener_ref(), 15),
        [
            "START s0 ch1 k1 c1 q0 st0 sz0 aux5000",
            "FIRST_OUT s0 ch1 k1 c1 q0 st0 sz8 aux0",
            "ACKED s0 ch1 k1 c1 q0 st0 sz0 aux0",
            "START s0 ch1 k4 c1 q0 st0 sz1 aux0",
            "FIRST_OUT s0 ch1 k4 c1 q1 st0 sz6 aux0",
            "ACKED s0 ch1 k4 c1 q1 st0 sz0 aux0",
            "DONE s0 ch1 k4 c1 q1 st0 sz0 aux0",
            "START s0 ch1 k4 c1 q0 st0 sz1 aux0",
            "FIRST_OUT s0 ch1 k4 c1 q2 st0 sz6 aux0",
            "ACKED s0 ch1 k4 c1 q2 st0 sz0 aux0",
            "DONE s0 ch1 k4 c1 q2 st0 sz0 aux0",
            "IN s0 ch1 k7 c1 q0 st0 sz0 aux0",
            "START s0 ch1 k5 c1 q0 st0 sz0 aux0",
            "FIRST_OUT s0 ch1 k5 c1 q3 st0 sz5 aux0",
            "ACKED s0 ch1 k5 c1 q3 st0 sz0 aux0",
            "DONE s0 ch1 k5 c1 q3 st0 sz0 aux0",
            "IN s0 ch1 k6 c1 q1 st0 sz1 aux0",
            "HANDLER_BEGIN s0 ch1 k6 c1 q1 st0 sz0 aux0",
            "HANDLER_END s0 ch1 k6 c1 q1 st0 sz0 aux0",
            "IN s0 ch1 k2 c1 q2 st0 sz0 aux0",
            "DONE s0 ch1 k1 c1 q0 st0 sz0 aux0",
        ]
    );
    assert_eq!(
        lines(p.b.listener_ref(), 15),
        [
            "IN s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "HANDLER_BEGIN s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "HANDLER_END s1 ch1 k1 c1 q0 st0 sz0 aux0",
            "IN s1 ch1 k4 c1 q1 st0 sz1 aux0",
            "HANDLER_BEGIN s1 ch1 k4 c1 q1 st0 sz0 aux0",
            "HANDLER_END s1 ch1 k4 c1 q1 st0 sz0 aux0",
            "IN s1 ch1 k4 c1 q2 st0 sz1 aux0",
            "HANDLER_BEGIN s1 ch1 k4 c1 q2 st0 sz0 aux0",
            "HANDLER_END s1 ch1 k4 c1 q2 st0 sz0 aux0",
            "START s1 ch1 k7 c1 q0 st0 sz0 aux0",
            "FIRST_OUT s1 ch1 k7 c1 q0 st0 sz6 aux0",
            "ACKED s1 ch1 k7 c1 q0 st0 sz0 aux0",
            "DONE s1 ch1 k7 c1 q0 st0 sz0 aux0",
            "START s1 ch1 k6 c1 q0 st0 sz1 aux0",
            "IN s1 ch1 k5 c1 q3 st0 sz0 aux0",
            "FIRST_OUT s1 ch1 k6 c1 q1 st0 sz6 aux0",
            "ACKED s1 ch1 k6 c1 q1 st0 sz0 aux0",
            "DONE s1 ch1 k6 c1 q1 st0 sz0 aux0",
            "REPLY_QUEUED s1 ch1 k2 c1 q0 st0 sz0 aux0",
            "FIRST_OUT s1 ch1 k2 c1 q2 st0 sz6 aux0",
            "ACKED s1 ch1 k2 c1 q2 st0 sz0 aux0",
            "DONE s1 ch1 k1 c1 q0 st0 sz0 aux0",
        ]
    );
}

#[test]
fn the_default_mask_leaves_the_items_out() {
    let mut p = open(DEFAULT);
    let id = p.a.call(1, 34, 5000, b"", p.now).unwrap();
    p.pump();
    p.a.item(id, &[1], p.now).unwrap();
    p.pump();
    for r in [p.a.listener_ref(), p.b.listener_ref()] {
        assert!(
            r.trace.iter().all(|e| e.kind <= 3),
            "an item event with the default mask"
        );
    }
}

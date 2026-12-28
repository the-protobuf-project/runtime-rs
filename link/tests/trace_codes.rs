//! The trace event type: the numbers of tracing-events.md section 2, the groups, the mask.
#![cfg(feature = "trace")]

use link::core::{TRACE_VERSION, TraceCode, TraceEvent, TraceMask};

/// The list of the design (and of the Kotlin runtime): number, name, group by kind.
const LIST: [(u8, &str); 14] = [
    (1, "SESSION_OPEN"),
    (2, "SESSION_LOST"),
    (3, "START"),
    (4, "FIRST_OUT"),
    (5, "RETX"),
    (6, "ACKED"),
    (7, "IN"),
    (8, "HANDLER_BEGIN"),
    (9, "HANDLER_END"),
    (10, "REPLY_QUEUED"),
    (11, "DONE"),
    (12, "PKT_OUT"),
    (13, "PKT_IN"),
    (14, "PKT_DROP"),
];

#[test]
fn the_codes_have_the_numbers_and_names_of_the_design() {
    for (n, name) in LIST {
        let c = TraceCode::from_number(n).unwrap();
        assert_eq!((c.number(), c.name()), (n, name));
    }
    assert_eq!(TraceCode::from_number(0), Some(TraceCode::None));
    assert_eq!(
        TraceCode::from_number(15),
        None,
        "a consumer ignores what it does not know"
    );
    assert_eq!(TraceCode::default(), TraceCode::None);
    assert_eq!(TRACE_VERSION, 1);
}

#[test]
fn the_mask_bits_are_those_of_kotlin() {
    assert_eq!(
        [
            TraceMask::SESSION,
            TraceMask::CALLS,
            TraceMask::ITEMS,
            TraceMask::PACKETS
        ],
        [1, 2, 4, 8]
    );
    assert_eq!(TraceMask::DEFAULT, 3);
    assert_eq!(TraceMask::ALL, 15);
}

#[test]
fn an_event_belongs_to_the_group_of_its_code_and_kind() {
    let ev = |code, kind| TraceEvent {
        code,
        kind,
        ..TraceEvent::default()
    };
    assert_eq!(ev(TraceCode::SessionOpen, 0).group(), TraceMask::SESSION);
    assert_eq!(ev(TraceCode::SessionLost, 0).group(), TraceMask::SESSION);
    for kind in 0..=3 {
        assert_eq!(ev(TraceCode::Start, kind).group(), TraceMask::CALLS);
    }
    for kind in 4..=8 {
        assert_eq!(ev(TraceCode::Done, kind).group(), TraceMask::ITEMS);
    }
    for code in [TraceCode::PktOut, TraceCode::PktIn, TraceCode::PktDrop] {
        assert_eq!(ev(code, 1).group(), TraceMask::PACKETS);
    }
}

#[test]
fn an_event_is_a_small_copy_value() {
    fn plain<T: Copy + Send + Sync + 'static>() {}
    plain::<TraceEvent>();
    assert!(
        std::mem::size_of::<TraceEvent>() <= 64,
        "{}",
        std::mem::size_of::<TraceEvent>()
    );
}

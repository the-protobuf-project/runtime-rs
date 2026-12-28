//! The sink alone: what is open when it stops, and a queue that is full.

use std::time::Instant;

use link::core::{TraceCode, TraceEvent};
use link::program::TraceSink;
use link_telemetry::LinkTelemetry;
use telemetry::testing::Recorder;

/// An event of a call that starts and does not end.
fn start_event() -> TraceEvent {
    TraceEvent {
        code: TraceCode::Start,
        n: 1,
        now_ms: 0,
        at_ns: 1,
        my_nonce: 7,
        peer_nonce: 9,
        side: 0,
        channel: 1,
        kind: 1,
        id: 33,
        call_id: 4,
        seq: 0,
        ack_req: true,
        status: 0,
        size: 3,
        aux: 0,
        ptype: 0,
        pflags: 0,
    }
}

#[test]
fn what_is_open_when_the_sink_stops_ends_as_closed() {
    let rec = Recorder::new();
    let sink = LinkTelemetry::new(rec.signals().observer("link"), "test", 8);
    sink.on_trace(&start_event(), Instant::now());
    sink.stop();
    assert_eq!(rec.outcomes()["call"], "closed");
    assert_eq!(rec.spans().len(), 1);
    sink.on_trace(&start_event(), Instant::now());
    assert_eq!(
        sink.dropped(),
        1,
        "an event after the stop is dropped and counted"
    );
}

#[test]
fn a_full_queue_drops_events_and_counts_them() {
    let rec = Recorder::new();
    let sink = LinkTelemetry::new(rec.signals().observer("link"), "test", 1);
    let n = 200_000u64;
    let t = Instant::now();
    for _ in 0..n {
        sink.on_trace(&start_event(), t);
    }
    assert!(
        sink.dropped() > 0,
        "a one-slot queue must have dropped some of {n}"
    );
    assert!(sink.dropped() < n, "and taken some");
    sink.stop();
}

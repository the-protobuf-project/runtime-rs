//! The program layer with a trace sink: both ends of a call over a memory wire, the handler
//! events from the handler's task, and the time stamps of two links on one clock.
#![cfg(all(feature = "trace", feature = "program", feature = "memory"))]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use link::core::{Config, TraceCode, TraceEvent, TraceMask};
use link::memory::{Wire, WireOptions};
use link::program::{Method, Options, TraceSink, connect_with, from_fn};
use link::trace::Recorder;
use tokio::time::{sleep, timeout};

/// A sink that keeps what it is given.
#[derive(Default)]
struct Collect(Mutex<Vec<(TraceEvent, Instant)>>);

impl TraceSink for Collect {
    fn on_trace(&self, e: &TraceEvent, at: Instant) {
        self.0.lock().unwrap().push((*e, at));
    }
}

impl Collect {
    fn events(&self) -> Vec<(TraceEvent, Instant)> {
        self.0.lock().unwrap().clone()
    }
}

const METHOD: Method = Method {
    id: 33,
    channel: 1,
    deadline: Duration::from_secs(3),
};

fn cfg() -> Config {
    Config {
        max_message: 2000,
        names_count: 8,
        ..Config::default()
    }
}

#[tokio::test]
async fn both_ends_of_a_call_are_traced_and_the_handler_events_come_from_its_task() {
    let wire = Wire::new(WireOptions::default());
    let (sa, sb) = (Arc::new(Collect::default()), Arc::new(Collect::default()));
    let a = connect_with(
        wire.a(),
        cfg(),
        Options::new().trace(sa.clone(), TraceMask::DEFAULT),
    )
    .unwrap();
    let b = connect_with(
        wire.b(),
        cfg(),
        Options::new().trace(sb.clone(), TraceMask::DEFAULT),
    )
    .unwrap();
    let _serve = b.serve(METHOD, from_fn(|r| async move { Ok(r) })).unwrap();
    timeout(Duration::from_secs(5), a.wait_open())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.call(METHOD, b"hi").await.unwrap(), b"hi");
    while !sb.events().iter().any(|(e, _)| e.code == TraceCode::Done) {
        sleep(Duration::from_millis(5)).await;
    }
    let code = |s: &Collect| {
        s.events()
            .iter()
            .map(|(e, _)| e.code.name())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        code(&sa),
        ["SESSION_OPEN", "START", "FIRST_OUT", "ACKED", "IN", "DONE"]
    );
    assert_eq!(
        code(&sb),
        [
            "SESSION_OPEN",
            "IN",
            "HANDLER_BEGIN",
            "HANDLER_END",
            "REPLY_QUEUED",
            "FIRST_OUT",
            "ACKED",
            "DONE",
        ]
    );
    let (ea, eb) = (sa.events(), sb.events());
    let at =
        |v: &[(TraceEvent, Instant)], c: TraceCode| v.iter().find(|(e, _)| e.code == c).unwrap().1;
    assert!(
        at(&ea, TraceCode::FirstOut) <= at(&eb, TraceCode::In),
        "the request was in before it was out"
    );
    assert!(at(&eb, TraceCode::ReplyQueued) <= at(&ea, TraceCode::In));
    for (e, i) in ea.iter().chain(&eb) {
        assert_ne!(e.at_ns, 0, "{e:?}");
        let _ = i;
    }
    let ns: Vec<i64> = ea.iter().map(|(e, _)| e.at_ns).collect();
    assert!(ns.windows(2).all(|w| w[0] <= w[1]), "{ns:?}");
    // The handler's own events carry the handler's moment, between IN and REPLY_QUEUED.
    let ns = |c| eb.iter().find(|(e, _)| e.code == c).unwrap().0.at_ns;
    assert!(
        ns(TraceCode::In) <= ns(TraceCode::HandlerBegin)
            && ns(TraceCode::HandlerEnd) <= ns(TraceCode::ReplyQueued)
    );
    // The recorder folds each end into one record, joined by the caller's nonce and the call id.
    let (mut ra, mut rb) = (Recorder::new(), Recorder::new());
    ea.iter().for_each(|(e, _)| ra.on_event(e));
    eb.iter().for_each(|(e, _)| rb.on_event(e));
    let (fa, fb) = (ra.take_finished(), rb.take_finished());
    assert_eq!(
        (fa.len(), fb.len(), ra.in_flight(), rb.in_flight()),
        (1, 1, 0, 0)
    );
    assert_eq!(fa[0].key(), fb[0].key());
    assert_eq!(
        (fa[0].side, fb[0].side, fa[0].status, fb[0].status),
        (0, 1, 0, 0)
    );
    assert_eq!(fa[0].request_bytes(), Some(2));
}

#[tokio::test]
async fn a_link_without_a_sink_or_with_mask_zero_gives_no_event() {
    let wire = Wire::new(WireOptions::default());
    let s = Arc::new(Collect::default());
    let a = connect_with(wire.a(), cfg(), Options::new().trace(s.clone(), 0)).unwrap();
    let b = connect_with(wire.b(), cfg(), Options::new()).unwrap();
    let _serve = b.serve(METHOD, from_fn(|r| async move { Ok(r) })).unwrap();
    timeout(Duration::from_secs(5), a.wait_open())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.call(METHOD, b"hi").await.unwrap(), b"hi");
    assert!(s.events().is_empty());
}

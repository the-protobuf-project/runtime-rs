//! The ring that a sink uses, and a sink nobody reads (tracing-tests.md T9): 100,000 echo calls
//! over the memory pair finish, within 20 % of the time with no tracer, no call fails, and the ring's
//! drop count is exactly what did not fit.
#![cfg(all(feature = "trace", feature = "program", feature = "memory"))]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use link::core::{Config, TraceEvent, TraceMask};
use link::memory::{Wire, WireOptions};
use link::program::{Method, Options, TraceSink, connect_with, from_fn};
use link::trace::Ring;

const METHOD: Method = Method {
    id: 34,
    channel: 2,
    deadline: Duration::from_secs(5),
};

/// A ring that nobody takes from, and a count of every event it was offered.
struct Unread {
    ring: Ring,
    offered: AtomicU64,
}

impl TraceSink for Unread {
    fn on_trace(&self, e: &TraceEvent, at: Instant) {
        self.offered.fetch_add(1, Ordering::Relaxed);
        self.ring.push(e, at);
    }
}

/// Runs `n` echo calls with the sink on the caller's end (none: no tracer); returns the time.
async fn echo(n: usize, sink: Option<Arc<Unread>>) -> Duration {
    let wire = Wire::new(WireOptions::default());
    let cfg = Config {
        max_message: 2000,
        names_count: 16,
        ..Config::default()
    };
    let opt = sink.map_or_else(Options::new, |s| {
        Options::new().trace(s, TraceMask::DEFAULT)
    });
    let a = connect_with(wire.a(), cfg.clone(), opt).unwrap();
    let b = connect_with(wire.b(), cfg, Options::new()).unwrap();
    let _serve = b.serve(METHOD, from_fn(|r| async move { Ok(r) })).unwrap();
    a.wait_open().await.unwrap();
    let t = Instant::now();
    for _ in 0..n {
        a.call(METHOD, &[7; 12]).await.unwrap();
    }
    t.elapsed()
}

#[test]
fn a_full_ring_drops_what_does_not_fit_and_counts_it() {
    let ring = Ring::new(3);
    let e = link::core::TraceEvent {
        code: link::core::TraceCode::Start,
        n: 1,
        now_ms: 0,
        at_ns: 0,
        my_nonce: 0,
        peer_nonce: 0,
        side: 0,
        channel: 1,
        kind: 1,
        id: 0,
        call_id: 1,
        seq: 0,
        ack_req: false,
        status: 0,
        size: 0,
        aux: 0,
        ptype: 0,
        pflags: 0,
    };
    let pushed: Vec<bool> = (0..5).map(|_| ring.push(&e, Instant::now())).collect();
    assert_eq!(pushed, [true, true, true, false, false]);
    assert_eq!(ring.dropped(), 2);
    let mut got = Vec::with_capacity(3);
    ring.take(&mut got);
    assert_eq!(got.len(), 3);
    got.clear();
    assert!(ring.push(&e, Instant::now()), "taking made room");
    ring.close();
    assert!(!ring.push(&e, Instant::now()), "a closed ring refuses");
    assert_eq!(ring.dropped(), 3);
    ring.take(&mut got);
    assert_eq!(got.len(), 1, "what waited at the close can still be taken");
}

#[tokio::test]
async fn a_sink_nobody_reads_does_not_slow_the_calls() {
    let n = 100_000;
    let (mut plain, mut traced) = (Duration::MAX, Duration::MAX);
    let mut last = None;
    for _ in 0..3 {
        plain = plain.min(echo(n, None).await);
        let s = Arc::new(Unread {
            ring: Ring::new(1000),
            offered: AtomicU64::new(0),
        });
        traced = traced.min(echo(n, Some(s.clone())).await);
        last = Some(s);
    }
    let s = last.unwrap();
    let offered = s.offered.load(Ordering::Relaxed);
    assert!(offered >= 5 * n as u64, "{offered} events for {n} calls");
    assert_eq!(
        s.ring.dropped(),
        offered - 1000,
        "the drop count is what did not fit"
    );
    println!(
        "T9: {n} calls, no tracer {plain:?}, unread ring {traced:?}, {} dropped of {offered}",
        s.ring.dropped()
    );
    assert!(
        traced.as_secs_f64() <= plain.as_secs_f64() * 1.2,
        "{traced:?} against {plain:?}"
    );
}

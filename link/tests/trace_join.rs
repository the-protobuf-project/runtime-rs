//! The two ends of one call join (tracing-tests.md T8, in one process): 1,000 calls over the memory
//! wire's bad link, with loss, duplication and reordering. Each end's events are folded by the
//! recorder; every finished call of the caller joins the record of the serving end by the caller's
//! nonce and the call id, with the moments in a consistent order. One line of counts is printed.
#![cfg(all(feature = "trace", feature = "program", feature = "memory"))]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use link::core::{Config, TraceCode, TraceEvent, TraceMask};
use link::memory::{Impairment, Wire, WireOptions};
use link::program::{Method, Options, TraceSink, connect_with, from_fn};
use link::trace::{CallKey, CallRecord, Recorder};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

/// A sink that keeps every event in the order it arrived.
#[derive(Default)]
struct Keep(Mutex<Vec<TraceEvent>>);

impl TraceSink for Keep {
    fn on_trace(&self, e: &TraceEvent, _: Instant) {
        self.0.lock().unwrap().push(*e);
    }
}

fn cfg() -> Config {
    Config {
        max_message: 2000,
        names_count: 16,
        ack_timeout_ms: 40,
        retries: 12,
        ..Config::default()
    }
}

fn method(i: usize) -> Method {
    Method {
        id: 34 + i as u32,
        channel: 2 + i,
        deadline: Duration::from_secs(20),
    }
}

/// Folds the events kept by a sink and takes the finished records.
fn fold(k: &Keep) -> (Vec<CallRecord>, usize) {
    let mut r = Recorder::new();
    k.0.lock().unwrap().iter().for_each(|e| r.on_event(e));
    (r.take_finished(), r.in_flight())
}

/// The records of one end by key, each key's records in the order they finished.
fn by_key(v: Vec<CallRecord>) -> std::collections::HashMap<CallKey, Vec<CallRecord>> {
    let mut m: std::collections::HashMap<CallKey, Vec<CallRecord>> = Default::default();
    v.into_iter()
        .for_each(|r| m.entry(r.key()).or_default().push(r));
    m
}

/// What is wrong with the order of one call's moments, as seen by the two ends, or "".
fn disorder(a: &CallRecord, b: &CallRecord) -> &'static str {
    let n_up = |r: &CallRecord| {
        r.moments
            .windows(2)
            .all(|w| w[0].n < w[1].n && w[0].at_ns <= w[1].at_ns)
    };
    if !n_up(a) || !n_up(b) {
        return "moments of one end out of order";
    }
    let at = |r: &CallRecord, c, k| r.moment_of(c, k).map(|m| m.at_ns);
    let (start, first_out) = (at(a, TraceCode::Start, 1), at(a, TraceCode::FirstOut, 1));
    let (b_in, queued) = (at(b, TraceCode::In, 1), at(b, TraceCode::ReplyQueued, 2));
    let a_in = at(a, TraceCode::In, 2);
    if start > b_in {
        return "START after the request was in";
    }
    if first_out > b_in {
        return "FIRST_OUT after the request was in";
    }
    if queued > a_in && a.status == 0 {
        return "the reply was in before it was queued";
    }
    ""
}

#[tokio::test]
async fn every_finished_call_joins_over_a_lossy_link() {
    let imp = Impairment {
        drop: 0.03,
        repeat: 0.03,
        reorder: 0.05,
        seed: 11,
        ..Impairment::default()
    };
    let wire = Wire::new(WireOptions {
        impairment: imp,
        ..WireOptions::default()
    });
    let (ka, kb) = (Arc::new(Keep::default()), Arc::new(Keep::default()));
    let opt =
        |k: &Arc<Keep>| Options::new().trace(k.clone() as Arc<dyn TraceSink>, TraceMask::DEFAULT);
    let a = connect_with(wire.a(), cfg(), opt(&ka)).unwrap();
    let b = connect_with(wire.b(), cfg(), opt(&kb)).unwrap();
    let serve = (0..4)
        .map(|i| {
            b.serve(method(i), from_fn(|r| async move { Ok(r) }))
                .unwrap()
        })
        .collect::<Vec<_>>();
    timeout(Duration::from_secs(20), a.wait_open())
        .await
        .unwrap()
        .unwrap();
    let (gate, calls) = (Arc::new(Semaphore::new(16)), 1000usize);
    let mut set = tokio::task::JoinSet::new();
    for i in 0..calls {
        let (a, gate) = (a.clone(), gate.clone());
        set.spawn(async move {
            let _p = gate.acquire().await.unwrap();
            let body = vec![i as u8; 8 + i % 50];
            a.call(method(i % 2), &body).await.map(|r| r == body)
        });
    }
    let mut ok = 0;
    while let Some(r) = set.join_next().await {
        ok += usize::from(matches!(r.unwrap(), Ok(true)));
    }
    // The serving end finishes a call when its reply is acknowledged: wait for the last of them.
    for _ in 0..400 {
        if fold(&kb).1 == 0 {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    let ((fa, open_a), (fb, open_b)) = (fold(&ka), fold(&kb));
    let (calls_a, mut calls_b) = (by_key(fa), by_key(fb));
    let (mut joined, mut unmatched, mut bad, mut retx, mut dup_keys) = (0, 0, 0, 0, 0);
    for (key, ra) in &calls_a {
        dup_keys += usize::from(ra.len() > 1);
        let mut rb = calls_b.remove(key).unwrap_or_default().into_iter();
        for a in ra {
            let Some(b) = rb.next() else {
                unmatched += 1;
                continue;
            };
            joined += 1;
            retx += usize::from(a.retransmits > 0);
            let d = disorder(a, &b);
            bad += usize::from(!d.is_empty() || a.request_bytes() != b.request_bytes());
            assert!(d.is_empty(), "{key:?}: {d}\n{a:#?}\n{b:#?}");
        }
    }
    let only_b: usize = calls_b.values().map(Vec::len).sum();
    let finished_a: usize = calls_a.values().map(Vec::len).sum();
    println!(
        "join: calls={calls} ok={ok} finished_a={finished_a} joined={joined} unmatched_a={unmatched} \
         only_b={only_b} open_a={open_a} open_b={open_b} with_retx={retx} reused_keys={dup_keys} bad_order={bad}"
    );
    assert_eq!(
        finished_a, calls,
        "every call of the caller finished with a record"
    );
    assert!(ok * 100 >= calls * 99, "{ok} of {calls} calls went through");
    assert_eq!((bad, open_a), (0, 0));
    assert!(
        unmatched * 100 <= calls,
        "{unmatched} calls without a serving record"
    );
    assert!(joined * 100 >= calls * 99, "{joined} of {calls} joined");
    assert!(retx > 0, "a lossy link must have made some calls retry");
    drop(serve);
}

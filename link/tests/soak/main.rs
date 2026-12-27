//! The soak: the workload of the Go runtime's `internal/soak` over the bad link profiles
//! of the memory wire, in both directions at once, with a watchdog.
//!
//! `LINK_SOAK_SEED` (default 1) picks the seed, `LINK_SOAK_PLAN` (`small`, the default, or
//! `standard`) the number of messages, `LINK_SOAK_STALL` the watchdog's seconds.
#![cfg(all(feature = "program", feature = "memory"))]

mod drive;
mod plan;
mod serve;
mod watch;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use link::core::{Config, Counter};
use link::memory::{Impairment, Wire, WireOptions};
use link::program::connect;
use tokio::time::{Instant, sleep, timeout};

use plan::Plan;
use serve::Callee;

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn plan_of_env() -> Plan {
    match std::env::var("LINK_SOAK_PLAN").as_deref() {
        Ok("standard") => Plan::standard(),
        _ => Plan::small(),
    }
}

async fn run(profile: &str, im: Impairment, cfg: Config, p: Plan) {
    let wire = Wire::new(WireOptions {
        impairment: im,
        ..WireOptions::default()
    });
    let a = connect(wire.a(), cfg.clone()).unwrap();
    let b = connect(wire.b(), cfg).unwrap();
    let t = Duration::from_secs(60);
    timeout(t, a.wait_open()).await.unwrap().unwrap();
    timeout(t, b.wait_open()).await.unwrap().unwrap();
    let moved = Arc::new(AtomicU64::new(0));
    let (ca, cb) = (Arc::new(Callee::default()), Arc::new(Callee::default()));
    let (sa, ta) = ca.install(&*a, &moved);
    let (sb, tb) = cb.install(&*b, &moved);
    let start = Instant::now();
    let both = async {
        let (x, y) = tokio::join!(
            tokio::spawn(drive::drive(a.clone(), p, moved.clone())),
            tokio::spawn(drive::drive(b.clone(), p, moved.clone()))
        );
        [x.unwrap(), y.unwrap()].concat()
    };
    let stall = Duration::from_secs(env("LINK_SOAK_STALL", watch::STALL.as_secs()));
    let errs = tokio::select! {
        errs = both => errs,
        report = watch::watch([a.clone(), b.clone()], moved.clone(), stall) => panic!("{report}"),
    };
    let elapsed = start.elapsed();
    sleep(Duration::from_millis(200)).await; // a duplicate that arrives late is counted now
    let mut problems = errs;
    problems.extend(ca.verify(&p));
    problems.extend(cb.verify(&p));
    let (mut retransmits, mut packets, mut lost) = (0, 0, 0);
    for l in [&a, &b] {
        let c = l.counters().await.unwrap();
        retransmits += c.get(Counter::Retransmits);
        packets += c.get(Counter::PacketsOut);
        lost += c.get(Counter::SessionsLost);
    }
    println!(
        "soak profile={profile} seed={} messages={} duration={:.1}s retransmits={retransmits} packets_out={packets} sessions_lost={lost} problems={}",
        im.seed,
        p.messages(),
        elapsed.as_secs_f64(),
        problems.len()
    );
    drop((sa, sb, ta, tb));
    a.close().await.unwrap();
    b.close().await.unwrap();
    assert!(problems.is_empty(), "{profile}: {problems:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_soak_over_a_mild_wire_loses_nothing() {
    let seed = env("LINK_SOAK_SEED", 1u64);
    run(
        "mild",
        Impairment::mild(seed),
        plan::config(),
        plan_of_env(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_soak_over_a_harsh_wire_loses_nothing() {
    let seed = env("LINK_SOAK_SEED", 1u64);
    run(
        "harsh",
        Impairment::harsh(seed),
        plan::harsh_config(),
        plan_of_env(),
    )
    .await;
}

#[tokio::test]
async fn the_watchdog_dumps_both_links_when_nothing_moves() {
    let wire = Wire::new(WireOptions::default());
    let a = connect(wire.a(), plan::config()).unwrap();
    let b = connect(wire.b(), plan::config()).unwrap();
    a.wait_open().await.unwrap();
    let moved = Arc::new(AtomicU64::new(0));
    let report = watch::watch([a, b], moved, Duration::from_secs(2)).await;
    assert!(report.contains("no progress"), "{report}");
    assert!(report.contains("link a: state=OPEN"), "{report}");
    assert!(report.contains("link b: state="), "{report}");
}

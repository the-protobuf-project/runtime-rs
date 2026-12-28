//! The cost of call tracing (tracing.md section 3, test T13): prints lines with the time of an
//! echo call of 12 bytes over the memory pair of the program layer, and of one trace event in the core.
//!
//! ```text
//! cargo run --release -p tpp-link --example trace_cost --features program,memory            # trace_off
//! cargo run --release -p tpp-link --example trace_cost --features program,memory,trace      # the other variants
//! ```

mod script;
mod sinks;

use std::time::{Duration, Instant};

use link::core::Config;
use link::memory::{Wire, WireOptions};
use link::program::{Method, connect_with, from_fn};

const CALLS: usize = 10_000;
const ROUNDS: usize = 7;
const METHOD: Method = Method {
    id: 34,
    channel: 2,
    deadline: Duration::from_secs(5),
};

/// Times `CALLS` echo calls and returns (p50, p99, mean) in ns.
async fn echo(variant: &str) -> (u64, u64, u64) {
    let wire = Wire::new(WireOptions::default());
    let cfg = Config {
        max_message: 2000,
        names_count: 16,
        ..Config::default()
    };
    let a = connect_with(wire.a(), cfg.clone(), sinks::options(variant)).unwrap();
    let b = connect_with(wire.b(), cfg, sinks::options(variant)).unwrap();
    let _serve = b.serve(METHOD, from_fn(|r| async move { Ok(r) })).unwrap();
    a.wait_open().await.unwrap();
    let body = [7u8; 12];
    let mut ns = Vec::with_capacity(CALLS);
    for i in 0..CALLS + 2000 {
        let t = Instant::now();
        a.call(METHOD, &body).await.unwrap();
        if i >= 2000 {
            ns.push(t.elapsed().as_nanos() as u64);
        }
    }
    ns.sort_unstable();
    let mean = ns.iter().sum::<u64>() / ns.len() as u64;
    (ns[ns.len() / 2], ns[ns.len() * 99 / 100], mean)
}

/// Runs the variants in turn, `ROUNDS` times over, so that a change of the machine's state falls on
/// all of them, and prints the median of each figure for each variant.
async fn echoes(variants: &[&str]) {
    let mut all: Vec<Vec<(u64, u64, u64)>> = vec![Vec::new(); variants.len()];
    for _ in 0..ROUNDS {
        for (i, v) in variants.iter().enumerate() {
            all[i].push(echo(v).await);
        }
    }
    let med = |v: &[(u64, u64, u64)], f: fn(&(u64, u64, u64)) -> u64| {
        let mut x: Vec<u64> = v.iter().map(f).collect();
        x.sort_unstable();
        x[x.len() / 2]
    };
    for (v, r) in variants.iter().zip(&all) {
        println!(
            "cost echo.12 variant={v} rounds={ROUNDS} n={CALLS} p50_ns={} p99_ns={} mean_ns={}",
            med(r, |x| x.0),
            med(r, |x| x.1),
            med(r, |x| x.2)
        );
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    script::core_events();
    #[cfg(not(feature = "trace"))]
    echoes(&["trace_off"]).await;
    #[cfg(feature = "trace")]
    echoes(&["trace_none", "trace_mask0", "trace_empty", "trace_ring"]).await;
}

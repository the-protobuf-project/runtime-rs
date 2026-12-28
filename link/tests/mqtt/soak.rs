//! Ten thousand calls over the broker, 32 at a time, with the count of what was lost and what ran twice.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering::Relaxed};
use std::time::{Duration, Instant};

use link::program::from_fn;
use tokio::sync::Semaphore;

use crate::broker::{Proxy, broker};
use crate::rig::{method, open_on, options};

const CALLS: usize = 10_000;
const AT_ONCE: usize = 32;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ten_thousand_calls_are_neither_lost_nor_run_twice() {
    let port = broker();
    let pair = open_on(&options(port), &options(port), "dev-001").await;
    let m = method(40, 60);
    // How many times the handler ran for each call: the request is its number, the reply is the number plus one.
    let runs: Arc<Vec<AtomicU8>> = Arc::new((0..CALLS).map(|_| AtomicU8::new(0)).collect());
    let count = runs.clone();
    let _stop = pair
        .host
        .serve(
            m,
            from_fn(move |req| {
                let n = u32::from_be_bytes(req[..4].try_into().unwrap());
                count[n as usize].fetch_add(1, Relaxed);
                async move { Ok((n + 1).to_be_bytes().to_vec()) }
            }),
        )
        .unwrap();
    let (gate, started) = (Arc::new(Semaphore::new(AT_ONCE)), Instant::now());
    let mut tasks = Vec::with_capacity(CALLS);
    for n in 0..CALLS as u32 {
        let (permit, device) = (
            gate.clone().acquire_owned().await.unwrap(),
            pair.device.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            let mut request = n.to_be_bytes().to_vec();
            request.resize(120, 0xA5);
            device.call(m, &request).await
        }));
    }
    let (mut failed, mut wrong) = (0, 0);
    for (n, t) in tasks.into_iter().enumerate() {
        match t.await.unwrap() {
            Ok(reply) if reply == (n as u32 + 1).to_be_bytes() => {}
            Ok(_) => wrong += 1,
            Err(_) => failed += 1,
        }
    }
    let duplicates = runs.iter().filter(|r| r.load(Relaxed) > 1).count();
    let lost = runs.iter().filter(|r| r.load(Relaxed) == 0).count() + failed + wrong;
    println!(
        "mqtt soak: {CALLS} calls, {lost} lost, {duplicates} duplicates, {failed} failed, {wrong} wrong replies, in {:.1} s",
        started.elapsed().as_secs_f64()
    );
    assert_eq!((lost, duplicates), (0, 0));
}

/// The connection of the device is cut three times in the middle of three thousand calls: a call that was open then fails,
/// and no handler runs twice, whatever the broker does (spec 7.6, item 3).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_runs_at_most_once_when_the_connection_is_cut_during_the_calls() {
    const N: usize = 3_000;
    let port = broker();
    let proxy = Proxy::start(port).await;
    let pair = open_on(&options(proxy.port), &options(port), "dev-001").await;
    let m = method(40, 20);
    let runs: Arc<Vec<AtomicU8>> = Arc::new((0..N).map(|_| AtomicU8::new(0)).collect());
    let count = runs.clone();
    let _stop = pair
        .host
        .serve(
            m,
            from_fn(move |req| {
                let n = u32::from_be_bytes(req[..4].try_into().unwrap());
                count[n as usize].fetch_add(1, Relaxed);
                async move { Ok(req) }
            }),
        )
        .unwrap();
    let cutter = {
        let proxy = proxy.clone();
        tokio::spawn(async move {
            for _ in 0..3 {
                tokio::time::sleep(Duration::from_millis(300)).await;
                proxy.cut();
            }
        })
    };
    let (mut done, mut unavailable) = (0, 0);
    for n in 0..N as u32 {
        match tokio::time::timeout(
            Duration::from_secs(20),
            pair.device.call(m, &n.to_be_bytes()),
        )
        .await
        {
            Ok(Ok(reply)) => {
                assert_eq!(reply, n.to_be_bytes());
                done += 1;
            }
            Ok(Err(_)) => {
                unavailable += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(_) => panic!("a call did not end in 20 s"),
        }
    }
    cutter.await.unwrap();
    let twice = runs.iter().filter(|r| r.load(Relaxed) > 1).count();
    println!("mqtt cuts: {N} calls, {done} done, {unavailable} failed, {twice} ran twice");
    assert_eq!(twice, 0);
    assert!(done > 0 && done + unavailable == N);
}

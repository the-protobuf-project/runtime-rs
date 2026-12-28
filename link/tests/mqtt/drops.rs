//! A connection that is lost, a broker that is down for a while and a broker that is replaced (spec 4.7, "Sessions,
//! restarts and drops"): the end that sees it is down at once, calls fail UNAVAILABLE, nothing is replayed, and the
//! next connection that reaches transport up is a new session.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::error::Status;
use link::mqtt::{Event, Options};
use link::program::{LinkError, from_fn};
use tokio::time::{sleep, timeout};

use crate::broker::{Proxy, broker, until};
use crate::rig::{T, method, open, open_on, options, reopened};

#[tokio::test]
async fn a_lost_connection_fails_the_open_call_and_the_link_opens_again_by_itself() {
    let port = broker();
    let proxy = Proxy::start(port).await;
    let pair = open_on(&options(proxy.port), &options(port), "dev-001").await;
    let (slow, quick) = (method(40, 20), method(41, 5));
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    let _a = pair
        .host
        .serve(
            slow,
            from_fn(move |r| {
                count.fetch_add(1, Relaxed);
                async move {
                    sleep(Duration::from_secs(2)).await;
                    Ok(r)
                }
            }),
        )
        .unwrap();
    let _b = pair
        .host
        .serve(quick, from_fn(|r| async move { Ok(r) }))
        .unwrap();
    let call = {
        let d = pair.device.clone();
        tokio::spawn(async move { d.call(slow, b"x").await })
    };
    assert!(
        until(5, || runs.load(Relaxed) == 1).await,
        "the handler runs"
    );
    proxy.cut(); // the connection of the device ends, however briefly
    let e = timeout(T, call).await.unwrap().unwrap().unwrap_err();
    assert_eq!(e, LinkError::Status(Status::UNAVAILABLE));
    assert!(
        reopened(&pair.device, 10).await && reopened(&pair.host, 10).await,
        "a new session opens"
    );
    assert_eq!(pair.device.call(quick, b"again").await.unwrap(), b"again");
    sleep(Duration::from_millis(300)).await;
    assert_eq!(
        runs.load(Relaxed),
        1,
        "the handler ran once: nothing is replayed after UNAVAILABLE"
    );
}

#[tokio::test]
async fn a_broker_that_is_replaced_by_a_new_one_is_a_new_session_at_both_ends() {
    let first = broker();
    let proxy = Proxy::start(first).await;
    let opts = options(proxy.port);
    let pair = open(&opts, "dev-001").await;
    let m = method(40, 10);
    let _s = pair
        .host
        .serve(m, from_fn(|r| async move { Ok(r) }))
        .unwrap();
    assert_eq!(pair.device.call(m, b"before").await.unwrap(), b"before");
    let second = broker(); // a broker that has nothing of the first: no session, no subscription, no unit
    sleep(Duration::from_millis(300)).await;
    proxy.aim(second);
    proxy.cut();
    assert!(
        until(5, || opts.stats.downs.load(Relaxed) == 2).await,
        "both ends see their connections end"
    );
    assert!(reopened(&pair.device, 15).await && reopened(&pair.host, 15).await);
    assert_eq!(pair.device.call(m, b"after").await.unwrap(), b"after");
    let ups = opts.stats.ups.load(Relaxed);
    assert_eq!(ups, 4, "two connections before, two after");
    assert_eq!(opts.stats.downs.load(Relaxed), 2);
}

#[tokio::test]
async fn a_broker_that_is_down_is_tried_again_with_a_wait_that_doubles_and_then_the_link_opens() {
    let port = broker();
    let proxy = Proxy::start(port).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook = seen.clone();
    let opts = Options {
        reconnect_min: Duration::from_millis(100),
        reconnect_max: Duration::from_millis(800),
        on_event: Some(Arc::new(move |e: &Event| {
            hook.lock().unwrap().push(e.clone())
        })),
        ..options(proxy.port)
    };
    let pair = open(&opts, "dev-001").await;
    let (before, m) = (opts.stats.refused.load(Relaxed), method(40, 10));
    let _s = pair
        .host
        .serve(m, from_fn(|r| async move { Ok(r) }))
        .unwrap();
    proxy.refuse(true);
    proxy.cut();
    assert!(until(5, || opts.stats.downs.load(Relaxed) == 2).await);
    sleep(Duration::from_millis(1500)).await;
    let tried = opts.stats.refused.load(Relaxed) - before;
    // Two ends, each waits 100, 200, 400, 800 ms: about five attempts in 1.5 s each; a wait that did not double gives fifteen.
    assert!(
        (4..=14).contains(&tried),
        "{tried} attempts that were refused"
    );
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Event::Refused { .. }))
    );
    proxy.refuse(false);
    assert!(reopened(&pair.device, 15).await && reopened(&pair.host, 15).await);
    assert_eq!(pair.device.call(m, b"back").await.unwrap(), b"back");
}

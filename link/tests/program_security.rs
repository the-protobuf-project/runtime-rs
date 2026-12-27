//! The program layer with the protection of the link (spec section 10): two protected links
//! over a memory wire open, carry a call and a publish, and refuse a wrong key, with the events
//! as Rust values. The design under test needs an independent review (spec section 10).
#![cfg(all(feature = "program", feature = "memory", feature = "provider"))]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::prog::{T, cfg};
use link::core::{Config, Event, EventCode, Key, Security, State};
use link::memory::{Wire, WireOptions};
use link::program::{Handler, Link, LinkError, Method, Options, Topic, connect_with, from_fn};
use link::provider::Provider;
use tokio::sync::broadcast::Receiver;
use tokio::time::timeout;

const METHOD: Method = Method {
    id: 32,
    channel: 1,
    deadline: Duration::ZERO,
};
const TOPIC: Topic = Topic {
    id: 33,
    channel: 2,
    acknowledged: true,
};

fn protect(key: u8, key_id: u8) -> Options {
    let keys = move |id: u8| (id == key_id).then_some([key; 32] as Key);
    Options::new().security(Security::new(Provider::new().unwrap(), key_id, keys))
}

/// Two links and the events of each.
type Pair = (
    Arc<dyn Link>,
    Arc<dyn Link>,
    Receiver<Event>,
    Receiver<Event>,
);

/// Two links on one wire; each gets its own options. The wire is kept alive by the test.
fn pair(a: Options, b: Options, c: Config) -> Pair {
    let wire = Wire::new(WireOptions::default());
    let la = connect_with(wire.a(), c.clone(), a).unwrap();
    let lb = connect_with(wire.b(), c, b).unwrap();
    let (ea, eb) = (la.events(), lb.events());
    std::mem::forget(wire);
    (la, lb, ea, eb)
}

/// The arguments of the events of `code` that arrive within `wait`.
async fn seen(rx: &mut Receiver<Event>, code: EventCode, wait: Duration) -> Vec<i32> {
    let mut v = Vec::new();
    let _ = timeout(wait, async {
        while let Ok(e) = rx.recv().await {
            if e.code == code {
                v.push(e.arg);
            }
        }
    })
    .await;
    v
}

#[tokio::test]
async fn two_protected_links_open_and_carry_a_call_and_an_acknowledged_publish() {
    let (a, b, _, _) = pair(protect(7, 7), protect(7, 7), cfg());
    timeout(T, a.wait_open()).await.unwrap().unwrap();
    timeout(T, b.wait_open()).await.unwrap().unwrap();
    let echo: Arc<dyn Handler> = from_fn(|r: Vec<u8>| async move { Ok(r) });
    let _stop = b.serve(METHOD, echo).unwrap();
    let mut sub = b.subscribe(TOPIC).unwrap();
    let r = timeout(T, a.call(METHOD, b"hello")).await.unwrap().unwrap();
    assert_eq!(r, b"hello");
    timeout(T, a.publish(TOPIC, b"news"))
        .await
        .unwrap()
        .unwrap();
    let d = timeout(T, sub.next()).await.unwrap().unwrap();
    assert_eq!(d.payload, b"news");
    let units = a.counters().await.unwrap();
    assert!(units.get(link::core::Counter::PacketsOut) > 0);
}

#[tokio::test]
async fn a_wrong_key_never_opens_and_both_links_report_auth() {
    let (a, b, mut ea, mut eb) = pair(protect(7, 7), protect(8, 7), cfg());
    assert!(
        timeout(Duration::from_millis(1500), a.wait_open())
            .await
            .is_err()
    );
    assert_ne!((a.state(), b.state()), (State::Open, State::Open));
    for rx in [&mut ea, &mut eb] {
        let refused = seen(rx, EventCode::SecurityRefused, Duration::from_millis(500)).await;
        assert!(
            !refused.is_empty() && refused.iter().all(|s| *s == 8),
            "{refused:?}"
        );
    }
    assert!(matches!(
        a.publish(TOPIC, b"x").await,
        Err(LinkError::Core(_))
    ));
}

#[tokio::test]
async fn a_protected_link_against_a_plain_one_is_told_and_never_opens() {
    let (a, b, mut ea, mut eb) = pair(protect(7, 7), Options::new(), cfg());
    assert!(
        timeout(Duration::from_millis(1500), a.wait_open())
            .await
            .is_err()
    );
    assert!(a.state() != State::Open && b.state() != State::Open);
    let differs = seen(
        &mut ea,
        EventCode::SecurityDiffers,
        Duration::from_millis(500),
    )
    .await;
    assert_eq!(differs, [0]);
    assert!(
        seen(
            &mut eb,
            EventCode::SecurityDiffers,
            Duration::from_millis(100)
        )
        .await
        .is_empty()
    );
    assert!(
        seen(
            &mut eb,
            EventCode::SecurityRefused,
            Duration::from_millis(100)
        )
        .await
        .is_empty()
    );
}

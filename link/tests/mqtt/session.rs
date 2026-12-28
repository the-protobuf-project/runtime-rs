//! The session opens over the broker, the facts of the binding are those of spec 4.7, and a setting that breaks a rule is
//! refused by name before any connection is made.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::mqtt::{Event, Host, Mqtt, MqttError, Options};
use link::transport::{Bits, Transport};

use crate::broker::{broker, until};
use crate::rig::{method, open, options};
use link::program::from_fn;

#[tokio::test]
async fn a_session_opens_and_a_call_returns() {
    let port = broker();
    let pair = open(&options(port), "dev-001").await;
    let m = method(40, 5);
    let _stop = pair
        .host
        .serve(m, from_fn(|req| async move { Ok(req) }))
        .unwrap();
    assert_eq!(pair.device.call(m, b"ping").await.unwrap(), b"ping");
    let _stop = pair
        .device
        .serve(m, from_fn(|req| async move { Ok(req) }))
        .unwrap();
    assert_eq!(pair.host.call(m, b"pong").await.unwrap(), b"pong");
}

#[tokio::test]
async fn the_events_and_the_counters_tell_what_happened() {
    let port = broker();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook = seen.clone();
    let opts = Options {
        on_event: Some(Arc::new(move |e: &Event| {
            hook.lock().unwrap().push(e.clone())
        })),
        ..options(port)
    };
    let pair = open(&opts, "dev-001").await;
    pair.device.close().await.unwrap();
    assert!(
        until(5, || seen
            .lock()
            .unwrap()
            .iter()
            .any(|e| matches!(e, Event::Down { .. })))
        .await
    );
    let events = seen.lock().unwrap().clone();
    let (up, down) = (
        events.iter().position(|e| *e == Event::Up),
        events.iter().position(|e| matches!(e, Event::Down { .. })),
    );
    assert!(up < down, "an Up, then a Down: {events:?}");
    let s = &opts.stats;
    let n = |c: &std::sync::atomic::AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        n(&s.ups) == 2 && n(&s.downs) == 1,
        "a device and a host were up, the device was closed"
    );
    // (An attempt may be refused before: the broker thread may not listen yet.)
    assert!(n(&s.published) > 0 && n(&s.received) > 0);
}

#[tokio::test]
async fn the_facts_are_boundaries_integrity_and_order_and_not_reliable() {
    let port = broker();
    let t = Mqtt::connect("dev-001", &options(port)).await.unwrap();
    let f = t.facts();
    assert!(f.boundaries && f.integrity && f.ordered && !f.reliable);
    assert_eq!(f.mtu, 1100);
}

#[tokio::test]
async fn a_setting_that_breaks_a_rule_is_refused_by_name_and_nothing_connects() {
    let o = options(1);
    let bad = |e: Result<Mqtt, MqttError>| matches!(e, Err(MqttError::InvalidArgument(_)));
    assert!(
        bad(Mqtt::connect(
            "dev-001",
            &Options {
                unit_size: 19,
                ..o.clone()
            }
        )
        .await),
        "C below 20"
    );
    assert!(
        bad(Mqtt::connect("a b", &o).await),
        "a device_id with a space"
    );
    assert!(bad(Mqtt::connect("", &o).await), "an empty device_id");
    assert!(bad(Mqtt::connect(
        "dev-001",
        &Options {
            prefix: "a//b".into(),
            ..o.clone()
        }
    )
    .await));
    assert!(bad(Mqtt::connect(
        "dev-001",
        &Options {
            prefix: "$x".into(),
            ..o.clone()
        }
    )
    .await));
    assert!(bad(Mqtt::connect(
        "dev-001",
        &Options {
            inflight: 65,
            ..o.clone()
        }
    )
    .await));
    assert!(bad(Mqtt::connect(
        "dev-001",
        &Options {
            hand_over: 0,
            ..o.clone()
        }
    )
    .await));
    assert!(bad(Mqtt::connect(
        "dev-001",
        &Options {
            broker: "nothing".into(),
            ..o.clone()
        }
    )
    .await));
    assert!(bad(Mqtt::connect(
        "dev-001",
        &Options {
            devices: vec!["x y".into()],
            ..o.clone()
        }
    )
    .await));
    let tls = Options {
        broker: "tls://127.0.0.1:8883".into(),
        ..o.clone()
    };
    assert!(matches!(
        Mqtt::connect("dev-001", &tls).await,
        Err(MqttError::Unsupported(_))
    ));
    let reliable = Options {
        require: Bits::RELIABLE,
        ..o.clone()
    };
    assert!(matches!(
        Mqtt::connect("dev-001", &reliable).await,
        Err(MqttError::Missing(_))
    ));
    assert_eq!(
        Host::listen(&reliable).await.err().unwrap().to_string(),
        "link: transport lacks reliable"
    );
    let _ = Duration::ZERO;
}

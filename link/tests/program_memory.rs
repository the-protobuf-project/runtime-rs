//! The program layer over a memory wire: two links, publish, call, close.
#![cfg(all(feature = "program", feature = "memory"))]

use std::sync::Arc;
use std::time::Duration;

use link::core::{Config, EventCode, State};
use link::error::Status;
use link::memory::{Wire, WireOptions};
use link::program::{Link, LinkError, Method, Topic, connect, from_fn};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);

fn cfg() -> Config {
    Config {
        max_message: 2000,
        names_count: 8,
        ..Config::default()
    }
}

async fn open_pair() -> (Arc<dyn Link>, Arc<dyn Link>) {
    let wire = Wire::new(WireOptions::default());
    let a = connect(wire.a(), cfg()).unwrap();
    let b = connect(wire.b(), cfg()).unwrap();
    timeout(T, a.wait_open()).await.unwrap().unwrap();
    timeout(T, b.wait_open()).await.unwrap().unwrap();
    (a, b)
}

const TOPIC: Topic = Topic {
    id: 33,
    channel: 1,
    acknowledged: false,
};
const METHOD: Method = Method {
    id: 34,
    channel: 2,
    deadline: Duration::from_secs(3),
};

#[tokio::test]
async fn two_links_open_and_see_each_other() {
    let (a, b) = open_pair().await;
    assert_eq!((a.state(), b.state()), (State::Open, State::Open));
    let info = a.info().await.unwrap();
    assert_eq!(info.state, State::Open);
    assert!(a.counters().await.is_ok());
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn an_events_receiver_sees_open() {
    let wire = Wire::new(WireOptions::default());
    let a = connect(wire.a(), cfg()).unwrap();
    let mut ev = a.events();
    let _b = connect(wire.b(), cfg()).unwrap();
    loop {
        let e = timeout(T, ev.recv()).await.unwrap().unwrap();
        if e.code == EventCode::Open {
            break;
        }
    }
}

#[tokio::test]
async fn a_message_reaches_every_subscription_of_its_topic() {
    let (a, b) = open_pair().await;
    let mut s1 = b.subscribe(TOPIC).unwrap();
    let mut s2 = b.subscribe(TOPIC).unwrap();
    a.publish(TOPIC, b"one").await.unwrap();
    for s in [&mut s1, &mut s2] {
        let d = timeout(T, s.next()).await.unwrap().unwrap();
        assert_eq!(
            (d.channel, d.id, d.payload.as_slice()),
            (1, 33, &b"one"[..])
        );
    }
    let acked = Topic {
        acknowledged: true,
        ..TOPIC
    };
    timeout(T, a.publish(acked, &[9; 1500]))
        .await
        .unwrap()
        .unwrap();
    let d = timeout(T, s1.next()).await.unwrap().unwrap();
    assert!(
        d.acknowledged && d.payload.len() == 1500,
        "a fragmented message arrives whole"
    );
}

#[tokio::test]
async fn a_call_reaches_the_handler_and_a_stopped_method_has_none() {
    let (a, b) = open_pair().await;
    let stop = b
        .serve(
            METHOD,
            from_fn(|req: Vec<u8>| async move { Ok([req.as_slice(), b"!"].concat()) }),
        )
        .unwrap();
    assert!(matches!(
        b.serve(METHOD, from_fn(|_| async { Ok(vec![]) })),
        Err(LinkError::AlreadyServed)
    ));
    let r = timeout(T, a.call(METHOD, b"ping")).await.unwrap().unwrap();
    assert_eq!(r, b"ping!");
    let big = vec![5u8; 1800];
    assert_eq!(
        timeout(T, a.call(METHOD, &big))
            .await
            .unwrap()
            .unwrap()
            .len(),
        1801
    );
    stop.stop();
    let e = timeout(T, a.call(METHOD, b"x")).await.unwrap().unwrap_err();
    assert!(matches!(e, LinkError::Status(_)), "{e}");
}

#[tokio::test]
async fn a_handler_status_is_the_status_of_the_call() {
    let (a, b) = open_pair().await;
    let _stop = b
        .serve(METHOD, from_fn(|_| async { Err(Status::NOT_FOUND) }))
        .unwrap();
    let e = timeout(T, a.call(METHOD, b"x")).await.unwrap().unwrap_err();
    assert_eq!(e, LinkError::Status(Status::NOT_FOUND));
}

#[tokio::test]
async fn a_refused_call_and_a_dropped_call_leave_the_link_usable() {
    let (a, b) = open_pair().await;
    let bad = Method { id: 9999, ..METHOD };
    assert_eq!(
        a.call(bad, b"x").await.unwrap_err(),
        LinkError::Core(link::error::Error::UnknownId)
    );
    let _stop = b
        .serve(
            METHOD,
            from_fn(|r| async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                Ok(r)
            }),
        )
        .unwrap();
    assert!(
        timeout(Duration::from_millis(20), a.call(METHOD, b"slow"))
            .await
            .is_err()
    );
    assert_eq!(
        timeout(T, a.call(METHOD, b"next")).await.unwrap().unwrap(),
        b"next"
    );
}

#[tokio::test]
async fn close_ends_subscriptions_and_waiters_and_is_idempotent() {
    let (a, b) = open_pair().await;
    let mut s = b.subscribe(TOPIC).unwrap();
    b.close().await.unwrap();
    assert!(timeout(T, s.next()).await.unwrap().is_none());
    b.close().await.unwrap();
    assert_eq!(b.publish(TOPIC, b"x").await, Err(LinkError::Closed));
    assert_eq!(b.wait_open().await, Err(LinkError::Closed));
    assert!(b.subscribe(TOPIC).is_err());
    assert_eq!(b.state(), State::Closed);
    drop(a);
}

#[tokio::test]
async fn a_bad_config_is_refused_at_start() {
    let wire = Wire::new(WireOptions::default());
    let bad = Config {
        codecs: vec![],
        ..Config::default()
    };
    assert!(matches!(connect(wire.a(), bad), Err(LinkError::Config(_))));
}

//! Subscriptions: any number on one topic, each gets every message; an acknowledged
//! message goes to all or to none, a best-effort one to each that has room.
#![cfg(all(feature = "program", feature = "memory"))]

mod common;

use std::time::Duration;

use common::prog::{T, cfg, open_pair};
use link::error::Status;
use link::program::{Delivery, LinkError, Subscription, Topic};
use tokio::time::timeout;

const BEST: Topic = Topic {
    id: 33,
    channel: 1,
    acknowledged: false,
};
const ACKED: Topic = Topic {
    id: 34,
    channel: 2,
    acknowledged: true,
};
/// The queue of a subscription (the buffer of Go's `Config.SubscribeBuffer`).
const ROOM: usize = 16;

/// What `s` holds, waiting a moment for the last one.
async fn drain(s: &mut Subscription) -> Vec<Delivery> {
    let mut v = Vec::new();
    while let Ok(Some(d)) = timeout(Duration::from_millis(400), s.next()).await {
        v.push(d);
    }
    v
}

fn firsts(v: &[Delivery]) -> Vec<u8> {
    v.iter().map(|d| d.payload[0]).collect()
}

#[tokio::test]
async fn every_subscriber_of_a_topic_gets_every_message() {
    let (a, b) = open_pair(cfg()).await;
    let mut subs: Vec<Subscription> = (0..3).map(|_| b.subscribe(ACKED).unwrap()).collect();
    for i in 0..5u8 {
        timeout(T, a.publish(ACKED, &[i])).await.unwrap().unwrap();
    }
    for s in &mut subs {
        assert_eq!(firsts(&drain(s).await), [0, 1, 2, 3, 4]);
    }
}

#[tokio::test]
async fn an_acknowledged_message_goes_to_all_or_to_none() {
    let (a, b) = open_pair(cfg()).await;
    let (mut s1, mut s2) = (b.subscribe(ACKED).unwrap(), b.subscribe(ACKED).unwrap());
    for i in 0..ROOM as u8 {
        timeout(T, a.publish(ACKED, &[i])).await.unwrap().unwrap();
    }
    // Both queues are full. The next message is answered BUSY and sent again.
    let last = tokio::spawn({
        let a = a.clone();
        async move { a.publish(ACKED, &[99]).await }
    });
    let first = drain(&mut s1).await; // s1 has room now, s2 has not
    assert_eq!(first.len(), ROOM);
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(
        !last.is_finished(),
        "the publish waits for every subscriber"
    );
    assert!(
        timeout(Duration::from_millis(200), s1.next())
            .await
            .is_err(),
        "a subscriber with room does not get what another one could not take"
    );
    let second = drain(&mut s2).await; // now all have room
    assert_eq!(
        second.len(),
        ROOM + 1,
        "the held message came once, after the 16"
    );
    timeout(T, last).await.unwrap().unwrap().unwrap();
    let rest = drain(&mut s1).await;
    assert_eq!(firsts(&rest), [99], "s1 got it once");
    assert_eq!(second.last().unwrap().payload, [99], "and s2 once");
    assert!(drain(&mut s2).await.is_empty(), "no copy comes twice");
}

#[tokio::test]
async fn a_best_effort_message_goes_to_each_subscriber_that_has_room() {
    let (a, b) = open_pair(cfg()).await;
    let (mut s1, mut s2) = (b.subscribe(BEST).unwrap(), b.subscribe(BEST).unwrap());
    let reader = tokio::spawn(async move {
        let mut got = Vec::new();
        while let Ok(Some(d)) = timeout(Duration::from_secs(1), s1.next()).await {
            got.push(d.payload[0]);
        }
        got
    });
    for i in 0..(ROOM + 20) as u8 {
        a.publish(BEST, &[i]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let got = timeout(T, reader).await.unwrap().unwrap();
    assert_eq!(got.len(), ROOM + 20, "the reader missed none: {got:?}");
    let kept = drain(&mut s2).await;
    assert_eq!(
        firsts(&kept),
        (0..ROOM as u8).collect::<Vec<_>>(),
        "the full one lost its copies"
    );
}

#[tokio::test]
async fn no_subscriber_is_no_handler_and_a_dropped_one_leaves_the_others() {
    let (a, b) = open_pair(cfg()).await;
    let e = timeout(T, a.publish(ACKED, &[1]))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        e,
        LinkError::Status(Status::UNIMPLEMENTED),
        "nobody listens"
    );
    let (s1, mut s2) = (b.subscribe(ACKED).unwrap(), b.subscribe(ACKED).unwrap());
    drop(s1);
    timeout(T, a.publish(ACKED, &[2])).await.unwrap().unwrap();
    assert_eq!(firsts(&drain(&mut s2).await), [2]);
    drop(s2);
    let e = timeout(T, a.publish(ACKED, &[3]))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(e, LinkError::Status(Status::UNIMPLEMENTED));
}

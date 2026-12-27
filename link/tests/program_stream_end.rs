//! Streaming calls over the program layer: credit, cancel by drop, deadline, streaming off.
#![cfg(all(feature = "program", feature = "memory"))]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::prog::{T, cfg, open_pair};
use link::error::{Error, Status};
use link::program::{LinkError, Method, STREAM_WINDOW_OFF, Served, connect, stream_fn};
use tokio::time::timeout;

const fn method(id: u32, channel: usize) -> Method {
    Method {
        id,
        channel,
        deadline: Duration::from_secs(10),
    }
}

fn item(n: u32) -> Vec<u8> {
    n.to_be_bytes().to_vec()
}

#[tokio::test]
async fn a_sender_waits_when_the_window_is_full_and_goes_on_when_the_reader_takes_one() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(44, 2);
    let (taken_tx, mut taken_rx) = tokio::sync::mpsc::unbounded_channel();
    let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
    let go = std::sync::Mutex::new(Some(go_rx));
    let _stop = b
        .serve_stream(
            m,
            stream_fn(move |call: Arc<Served>| {
                let go = go.lock().unwrap().take().unwrap();
                let taken = taken_tx.clone();
                async move {
                    let _ = go.await;
                    while let Some(got) = call.recv().await.map_err(|_| Status::UNKNOWN)? {
                        let _ = taken.send(got);
                    }
                    Ok(vec![])
                }
            }),
        )
        .unwrap();
    let s = Arc::new(a.open_stream(m, &[]).await.unwrap());
    for i in 0..4 {
        timeout(T, s.send(&item(i))).await.unwrap().unwrap(); // the window is 4
    }
    let fifth = {
        let s = s.clone();
        tokio::spawn(async move { s.send(&item(4)).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !fifth.is_finished(),
        "the fifth item has no credit and waits"
    );
    go_tx.send(()).unwrap(); // the handler reads: credit comes back
    timeout(T, fifth).await.unwrap().unwrap().unwrap();
    for i in 0..5 {
        assert_eq!(timeout(T, taken_rx.recv()).await.unwrap(), Some(item(i)));
    }
}

#[tokio::test]
async fn dropping_the_stream_cancels_the_call_and_the_handler_learns_it() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(45, 2);
    let (why_tx, mut why_rx) = tokio::sync::mpsc::unbounded_channel();
    let _stop = b
        .serve_stream(
            m,
            stream_fn(move |call: Arc<Served>| {
                let why = why_tx.clone();
                async move {
                    let _ = why.send(call.ended().await);
                    Ok(vec![])
                }
            }),
        )
        .unwrap();
    let s = a.open_stream(m, &[]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(s);
    let why = timeout(T, why_rx.recv()).await.unwrap().unwrap();
    assert_eq!(why, LinkError::Status(Status::CANCELLED));
}

#[tokio::test]
async fn the_deadline_of_the_method_ends_the_stream_at_both_ends() {
    let (a, b) = open_pair(cfg()).await;
    let m = Method {
        deadline: Duration::from_millis(400),
        ..method(46, 2)
    };
    let (why_tx, mut why_rx) = tokio::sync::mpsc::unbounded_channel();
    let _stop = b
        .serve_stream(
            m,
            stream_fn(move |call: Arc<Served>| {
                let why = why_tx.clone();
                async move {
                    let _ = why.send(call.ended().await);
                    Ok(vec![])
                }
            }),
        )
        .unwrap();
    let s = a.open_stream(m, &[]).await.unwrap();
    let e = timeout(T, s.recv()).await.unwrap().unwrap_err();
    assert_eq!(e, LinkError::Status(Status::DEADLINE_EXCEEDED));
    let why = timeout(T, why_rx.recv()).await.unwrap().unwrap();
    assert_eq!(why, LinkError::Status(Status::DEADLINE_EXCEEDED));
    assert_eq!(
        s.send(&item(1)).await,
        Err(LinkError::Status(Status::DEADLINE_EXCEEDED)),
        "a send on a call that ended returns how it ended"
    );
}

#[tokio::test]
async fn a_link_with_streaming_off_refuses_a_streaming_call() {
    let wire = link::memory::Wire::new(link::memory::WireOptions::default());
    let off = link::core::Config {
        stream_window: STREAM_WINDOW_OFF,
        ..cfg()
    };
    let a = connect(wire.a(), off.clone()).unwrap();
    let _b = connect(wire.b(), off).unwrap();
    timeout(T, a.wait_open()).await.unwrap().unwrap();
    let e = a.open_stream(method(40, 2), &[]).await.err();
    assert_eq!(e, Some(LinkError::Core(Error::Unsupported)));
}

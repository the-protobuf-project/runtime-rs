//! Streaming calls over the program layer: the three shapes, credit, cancel, deadline.
#![cfg(all(feature = "program", feature = "memory"))]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::prog::{T, cfg, open_pair};
use link::error::{Error, Status};
use link::program::{LinkError, Method, Served, stream_fn};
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
async fn a_server_stream_delivers_every_reply_in_order_and_ends_with_none() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(40, 2);
    let _stop = b
        .serve_stream(
            m,
            stream_fn(|call: Arc<Served>| async move {
                let n = u32::from_be_bytes(call.request[..4].try_into().unwrap());
                for i in 0..n {
                    call.send(&item(i)).await.map_err(|_| Status::UNKNOWN)?;
                }
                Ok(vec![])
            }),
        )
        .unwrap();
    // 20 items through a window of 4: the grants of recv keep it going.
    let s = timeout(T, a.open_stream(m, &item(20)))
        .await
        .unwrap()
        .unwrap();
    for i in 0..20 {
        let got = timeout(T, s.recv()).await.unwrap().unwrap();
        assert_eq!(got, Some(item(i)));
    }
    assert_eq!(timeout(T, s.recv()).await.unwrap().unwrap(), None);
    assert_eq!(s.status(), Some(Ok(())));
}

#[tokio::test]
async fn a_client_stream_sends_items_then_end_and_gets_one_reply() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(41, 2);
    let _stop = b
        .serve_stream(
            m,
            stream_fn(|call: Arc<Served>| async move {
                let mut n = 0u32;
                while let Some(got) = call.recv().await.map_err(|_| Status::UNKNOWN)? {
                    assert_eq!(got, item(n));
                    n += 1;
                }
                Ok(item(n))
            }),
        )
        .unwrap();
    let s = a.open_stream(m, &[]).await.unwrap();
    for i in 0..15 {
        timeout(T, s.send(&item(i))).await.unwrap().unwrap();
    }
    timeout(T, s.close_send()).await.unwrap().unwrap();
    assert_eq!(
        s.send(&item(99)).await,
        Err(LinkError::Core(Error::InvalidArgument)),
        "an item after END is refused at its sender"
    );
    assert_eq!(timeout(T, s.result()).await.unwrap().unwrap(), item(15));
}

#[tokio::test]
async fn a_bidi_stream_echoes_in_both_directions_at_once() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(42, 3);
    let _stop = b
        .serve_stream(
            m,
            stream_fn(|call: Arc<Served>| async move {
                while let Some(got) = call.recv().await.map_err(|_| Status::UNKNOWN)? {
                    call.send(&got).await.map_err(|_| Status::UNKNOWN)?;
                }
                Ok(vec![])
            }),
        )
        .unwrap();
    let s = Arc::new(a.open_stream(m, &[]).await.unwrap());
    let sender = {
        let s = s.clone();
        tokio::spawn(async move {
            for i in 0..30 {
                s.send(&item(i)).await.unwrap();
            }
            s.close_send().await.unwrap();
        })
    };
    for i in 0..30 {
        assert_eq!(timeout(T, s.recv()).await.unwrap().unwrap(), Some(item(i)));
    }
    assert_eq!(timeout(T, s.recv()).await.unwrap().unwrap(), None);
    timeout(T, sender).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_handler_status_ends_the_stream_after_the_items_that_came_before() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(43, 2);
    let _stop = b
        .serve_stream(
            m,
            stream_fn(|call: Arc<Served>| async move {
                for i in 0..3 {
                    call.send(&item(i)).await.map_err(|_| Status::UNKNOWN)?;
                }
                Err(Status::NOT_FOUND)
            }),
        )
        .unwrap();
    let s = a.open_stream(m, &[]).await.unwrap();
    for i in 0..3 {
        assert_eq!(timeout(T, s.recv()).await.unwrap().unwrap(), Some(item(i)));
    }
    let e = timeout(T, s.recv()).await.unwrap().unwrap_err();
    assert_eq!(e, LinkError::Status(Status::NOT_FOUND));
}

//! The rule of spec 7.7, "Queued sends and credit", through the program layer: one
//! channel, two bidi streams, one in each direction, the first without credit, and the
//! second must flow. Before the rule a send that waited for credit held every later send
//! of its channel, and two such streams waited for each other for ever.
#![cfg(all(feature = "program", feature = "memory"))]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::prog::{T, cfg, open_pair};
use link::error::Status;
use link::program::{Method, Served, stream_fn};
use tokio::sync::oneshot;
use tokio::time::timeout;

const FIRST: Method = Method {
    id: 44,
    channel: 2,
    deadline: Duration::from_secs(20),
};
const SECOND: Method = Method {
    id: 45,
    channel: 2,
    deadline: Duration::from_secs(20),
};

#[tokio::test]
async fn a_stream_without_credit_does_not_hold_another_stream_of_its_channel() {
    let (a, b) = open_pair(cfg()).await;
    let (hold_tx, hold_rx) = oneshot::channel::<()>();
    let hold = std::sync::Mutex::new(Some(hold_rx));
    // B takes no item of the first stream: the credit of the caller runs out.
    let _sb = b
        .serve_stream(
            FIRST,
            stream_fn(move |call: Arc<Served>| {
                let hold = hold.lock().unwrap().take();
                async move {
                    if let Some(h) = hold {
                        tokio::select! { _ = h => {}, _ = call.ended() => {} }
                    }
                    Ok(vec![])
                }
            }),
        )
        .unwrap();
    // A sends one reply item of the second stream at once, and then waits.
    let _sa = a
        .serve_stream(
            SECOND,
            stream_fn(|call: Arc<Served>| async move {
                call.send(&[7]).await.map_err(|_| Status::UNKNOWN)?;
                call.ended().await;
                Ok(vec![])
            }),
        )
        .unwrap();
    let s1 = Arc::new(a.open_stream(FIRST, &[]).await.unwrap());
    let blocked = {
        let s1 = s1.clone();
        tokio::spawn(async move {
            for i in 0..=255u8 {
                s1.send(&[i]).await?; // the fifth has no credit: the window is 4
            }
            Ok::<(), link::program::LinkError>(())
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !blocked.is_finished(),
        "the sender of the first stream waits for credit"
    );
    let s2 = b.open_stream(SECOND, &[]).await.unwrap();
    let got = timeout(T, s2.recv())
        .await
        .expect("the first stream, without credit, holds the channel")
        .unwrap();
    assert_eq!(got, Some(vec![7]));
    assert!(!blocked.is_finished(), "the first stream still waits");
    drop(hold_tx);
}

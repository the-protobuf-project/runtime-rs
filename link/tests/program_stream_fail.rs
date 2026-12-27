//! STREAM_FAILED (spec 7.7): an RITEM the peer refuses BUSY nine times ends the call.
//! The handler must not go on with a gap in the stream: it learns the status, and the
//! caller gets that status in the REPLY, after the items that came before it.
#![cfg(all(feature = "program", feature = "memory"))]

mod common;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common::prog::{T, cfg};
use link::error::Status;
use link::memory::{End, Wire, WireOptions};
use link::program::{LinkError, Method, Served, connect, stream_fn};
use link::transport::{Event, Facts, Transport, TransportError};
use link::wire::{Packet, kind, parse, parse_header};
use tokio::time::timeout;

/// Loses the first fragment of the first `left` sends of an RITEM, so that its other
/// fragments find no slot and are answered BUSY, as on a lossy wire.
struct DropFirstFragments {
    inner: End,
    left: usize,
}

#[async_trait]
impl Transport for DropFirstFragments {
    fn facts(&self) -> Facts {
        self.inner.facts()
    }

    async fn recv(&mut self) -> Option<Event> {
        self.inner.recv().await
    }

    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        if let Ok(Packet::Data(d)) = parse(unit) {
            let first = d.frag && d.offset == 0 && d.kind == kind::RITEM;
            if first && parse_header(d.kind, d.body).is_some() && self.left > 0 {
                self.left -= 1;
                return Ok(());
            }
        }
        self.inner.send(unit).await
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.inner.close().await
    }
}

const STREAM: Method = Method {
    id: 40,
    channel: 2,
    deadline: Duration::from_secs(60),
};

/// It takes the 12.7 seconds of the eight resends, which the specification fixes.
#[tokio::test]
async fn an_ritem_refused_busy_nine_times_ends_the_call_with_resource_exhausted() {
    let wire = Wire::new(WireOptions::default());
    let a = connect(wire.a(), cfg()).unwrap();
    let b = connect(
        DropFirstFragments {
            inner: wire.b(),
            left: 9,
        },
        cfg(),
    )
    .unwrap();
    timeout(T, a.wait_open()).await.unwrap().unwrap();
    timeout(T, b.wait_open()).await.unwrap().unwrap();
    let (why_tx, mut why_rx) = tokio::sync::mpsc::unbounded_channel();
    let _stop = b
        .serve_stream(
            STREAM,
            stream_fn(move |call: Arc<Served>| {
                let why = why_tx.clone();
                async move {
                    for i in 0..3u8 {
                        if let Err(e) = call.send(&[i; 600]).await {
                            let _ = why.send(e.clone());
                            return Err(Status::UNKNOWN); // the failure replaces it
                        }
                    }
                    let _ = why.send(call.ended().await);
                    Ok(vec![])
                }
            }),
        )
        .unwrap();
    let s = a.open_stream(STREAM, &[]).await.unwrap();
    let e = timeout(Duration::from_secs(40), s.recv())
        .await
        .expect("the call ends")
        .expect_err("no item arrived before the failed one");
    assert_eq!(e, LinkError::Status(Status::RESOURCE_EXHAUSTED));
    let learned = timeout(T, why_rx.recv()).await.unwrap().unwrap();
    assert_eq!(learned, LinkError::Status(Status::RESOURCE_EXHAUSTED));
    assert!(
        s.recv().await.is_err(),
        "after the failure the stream stays over"
    );
}

//! The handler of a unary call when the call ends before the handler does: cancel, deadline,
//! the link closing. The handler's future is dropped, and a handler that wants to know asks
//! `program::current`.
#![cfg(all(feature = "program", feature = "memory"))]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::prog::{T, cfg, open_pair};
use link::codec::Raw;
use link::error::Status;
use link::program::typed::serve_typed;
use link::program::{LinkError, Method, current, from_fn};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

const fn method(id: u32, deadline_ms: u64) -> Method {
    Method {
        id,
        channel: 2,
        deadline: Duration::from_millis(deadline_ms),
    }
}

/// Tells its channel when it is dropped.
struct Gone(mpsc::UnboundedSender<&'static str>);

impl Drop for Gone {
    fn drop(&mut self) {
        let _ = self.0.send("dropped");
    }
}

/// A handler that sleeps for a minute holding a `Gone`; `started` says it is running.
fn sleeper(
    gone: mpsc::UnboundedSender<&'static str>,
    started: mpsc::UnboundedSender<&'static str>,
) -> Arc<dyn link::program::Handler> {
    from_fn(move |_| {
        let (gone, started) = (gone.clone(), started.clone());
        async move {
            let _guard = Gone(gone);
            let _ = started.send("running");
            sleep(Duration::from_secs(60)).await;
            Ok(Vec::new())
        }
    })
}

#[tokio::test]
async fn the_handler_of_a_cancelled_call_is_dropped() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(40, 20_000);
    let ((gone_tx, mut gone), (st_tx, mut started)) =
        (mpsc::unbounded_channel(), mpsc::unbounded_channel());
    let _stop = b.serve(m, sleeper(gone_tx, st_tx)).unwrap();
    let call = {
        let a = a.clone();
        tokio::spawn(async move { a.call(m, b"x").await })
    };
    assert_eq!(timeout(T, started.recv()).await.unwrap(), Some("running"));
    call.abort(); // the future of the call is dropped: the call is cancelled
    assert_eq!(timeout(T, gone.recv()).await.unwrap(), Some("dropped"));
}

#[tokio::test]
async fn the_handler_of_an_expired_call_is_dropped_and_the_caller_gets_the_deadline() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(41, 400);
    let ((gone_tx, mut gone), (st_tx, _started)) =
        (mpsc::unbounded_channel(), mpsc::unbounded_channel());
    let _stop = b.serve(m, sleeper(gone_tx, st_tx)).unwrap();
    let e = timeout(T, a.call(m, b"x")).await.unwrap().unwrap_err();
    assert_eq!(e, LinkError::Status(Status::DEADLINE_EXCEEDED));
    assert_eq!(timeout(T, gone.recv()).await.unwrap(), Some("dropped"));
}

#[tokio::test]
async fn the_handler_is_dropped_when_its_link_closes() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(42, 20_000);
    let ((gone_tx, mut gone), (st_tx, mut started)) =
        (mpsc::unbounded_channel(), mpsc::unbounded_channel());
    let _stop = b.serve(m, sleeper(gone_tx, st_tx)).unwrap();
    let call = {
        let a = a.clone();
        tokio::spawn(async move { a.call(m, b"x").await })
    };
    assert_eq!(timeout(T, started.recv()).await.unwrap(), Some("running"));
    b.close().await.unwrap();
    assert_eq!(timeout(T, gone.recv()).await.unwrap(), Some("dropped"));
    call.abort();
}

#[tokio::test]
async fn a_typed_handler_is_dropped_too() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(43, 20_000);
    let ((gone_tx, mut gone), (st_tx, mut started)) =
        (mpsc::unbounded_channel(), mpsc::unbounded_channel());
    let _stop = serve_typed::<Vec<u8>, Vec<u8>, _, _, _>(&*b, m, Raw, move |q: Vec<u8>| {
        let (gone, started) = (gone_tx.clone(), st_tx.clone());
        async move {
            let _guard = Gone(gone);
            let _ = started.send("running");
            sleep(Duration::from_secs(60)).await;
            Ok(q)
        }
    })
    .unwrap();
    let call = {
        let a = a.clone();
        tokio::spawn(async move { a.call(m, b"x").await })
    };
    assert_eq!(timeout(T, started.recv()).await.unwrap(), Some("running"));
    call.abort();
    assert_eq!(timeout(T, gone.recv()).await.unwrap(), Some("dropped"));
}

#[tokio::test]
async fn a_handler_that_finishes_still_replies() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(44, 20_000);
    let _stop = b.serve(m, from_fn(|r| async move { Ok(r) })).unwrap();
    assert_eq!(
        timeout(T, a.call(m, b"echo")).await.unwrap().unwrap(),
        b"echo"
    );
}

#[tokio::test]
async fn a_handler_can_ask_how_the_call_ends_and_what_its_deadline_is() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(45, 20_000);
    let (why_tx, mut why) = mpsc::unbounded_channel();
    let (dl_tx, mut dl) = mpsc::unbounded_channel();
    let _stop = b
        .serve(
            m,
            from_fn(move |_| {
                let (why_tx, dl_tx) = (why_tx.clone(), dl_tx.clone());
                async move {
                    let ended = current::ended().expect("inside a handler");
                    let _ = dl_tx.send(current::deadline());
                    // A task of the handler's own learns it, though the handler is dropped.
                    tokio::spawn(async move {
                        let _ = why_tx.send(ended.await);
                    });
                    sleep(Duration::from_secs(60)).await;
                    Ok(Vec::new())
                }
            }),
        )
        .unwrap();
    let call = {
        let a = a.clone();
        tokio::spawn(async move { a.call(m, b"x").await })
    };
    assert_eq!(
        timeout(T, dl.recv()).await.unwrap(),
        Some(Some(Duration::from_secs(20)))
    );
    call.abort();
    assert_eq!(
        timeout(T, why.recv()).await.unwrap(),
        Some(LinkError::Status(Status::CANCELLED))
    );
}

#[tokio::test]
async fn outside_a_handler_there_is_no_call_to_ask_about() {
    assert!(current::ended().is_none());
    assert!(current::deadline().is_none());
}

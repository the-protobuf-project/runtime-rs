//! A callee that answers before the end of the requests: the caller gets the answer.
#![cfg(all(feature = "protobuf", feature = "memory"))]

mod common;

use std::time::Duration;

use common::prog::{cfg, open_pair};
use link::codec::Prost;
use link::error::Error;
use link::program::typed::{Receiver, open_client_stream, serve_client_stream};
use link::program::{LinkError, Method};

const METHOD: Method = Method {
    id: 34,
    channel: 1,
    deadline: Duration::from_secs(10),
};

#[tokio::test]
async fn an_answer_before_the_end_of_the_requests_is_kept() {
    let (a, b) = open_pair(cfg()).await;
    let _stop = serve_client_stream(
        &*b,
        METHOD,
        Prost,
        |rx: Receiver<String, Prost>| async move { Ok(rx.recv().await?.unwrap_or_default()) },
    )
    .unwrap();
    let s = open_client_stream::<String, String, _>(&*a, METHOD, Prost)
        .await
        .unwrap();
    let over = loop {
        if let Err(e) = s.send(&"first".to_string()).await {
            break e;
        }
    };
    assert_eq!(over, LinkError::Core(Error::NotFound)); // the call is over, with OK
    assert_eq!(s.close_and_recv().await, Ok("first".to_string()));
}

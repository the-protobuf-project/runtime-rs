//! The typed layer over the program layer: a protobuf codec on prost, the typed byte
//! calls and the three typed stream shapes.
#![cfg(all(feature = "protobuf", feature = "memory"))]

mod common;

use std::time::Duration;

use common::prog::{T, cfg, open_pair};
use link::codec::{Codec, Prost};
use link::error::Status;
use link::program::typed::{Receiver, Sender};
use link::program::typed::{
    call_server_stream, call_typed, open_bidi_stream, open_client_stream, publish_typed,
    serve_bidi_stream, serve_client_stream, serve_server_stream, serve_typed, subscribe_typed,
};
use link::program::{LinkError, Method, Topic};
use tokio::time::timeout;

#[derive(Clone, PartialEq, prost::Message)]
struct Reading {
    #[prost(uint32, tag = "1")]
    n: u32,
    #[prost(string, tag = "2")]
    label: String,
}

fn reading(n: u32) -> Reading {
    Reading {
        n,
        label: format!("r{n}"),
    }
}

const fn method(id: u32, channel: usize) -> Method {
    Method {
        id,
        channel,
        deadline: Duration::from_secs(10),
    }
}

const TOPIC: Topic = Topic {
    id: 33,
    channel: 1,
    acknowledged: true,
};

#[test]
fn the_protobuf_codec_has_the_id_of_the_spec_and_round_trips() {
    let c = Prost;
    assert_eq!(Codec::<Reading>::id(&c), 1);
    let bytes = Codec::encode(&c, &reading(7)).unwrap();
    assert_eq!(Codec::<Reading>::decode(&c, &bytes).unwrap(), reading(7));
    assert!(Codec::<Reading>::decode(&c, &[0xFF]).is_err());
}

#[tokio::test]
async fn a_typed_message_arrives_decoded_and_a_bad_payload_is_dropped_and_counted() {
    let (a, b) = open_pair(cfg()).await;
    let mut s = subscribe_typed::<Reading, _>(&*b, TOPIC, Prost).unwrap();
    a.publish(TOPIC, &[0xFF]).await.unwrap(); // not a protobuf message
    publish_typed(&*a, TOPIC, &Prost, &reading(3))
        .await
        .unwrap();
    let got = timeout(T, s.next()).await.unwrap().unwrap();
    assert_eq!((got.value, got.channel, got.id), (reading(3), 1, 33));
    assert_eq!(
        s.dropped(),
        1,
        "the payload that did not decode was never a default value"
    );
}

#[tokio::test]
async fn a_typed_call_encodes_the_request_and_decodes_the_reply() {
    let (a, b) = open_pair(cfg()).await;
    let m = method(34, 2);
    let _stop = serve_typed(&*b, m, Prost, |q: Reading| async move {
        if q.n == 0 {
            return Err(Status::NOT_FOUND);
        }
        Ok(Reading { n: q.n + 1, ..q })
    })
    .unwrap();
    let r: Reading = timeout(T, call_typed(&*a, m, &Prost, &reading(4)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.n, 5);
    let e = call_typed::<Reading, Reading, _>(&*a, m, &Prost, &reading(0)).await;
    assert_eq!(e, Err(LinkError::Status(Status::NOT_FOUND)));
    let e = a.call(m, &[0xFF]).await; // a request that does not decode
    assert_eq!(e, Err(LinkError::Status(Status::INVALID_ARGUMENT)));
}

#[tokio::test]
async fn the_three_typed_stream_shapes_work_in_both_directions() {
    let (a, b) = open_pair(cfg()).await;
    let (server, client, bidi) = (method(40, 2), method(41, 3), method(42, 1));
    let _s1 = serve_server_stream(
        &*b,
        server,
        Prost,
        |q: Reading, out: Sender<Reading, Prost>| async move {
            for i in 0..q.n {
                out.send(&reading(i)).await?;
            }
            Ok(())
        },
    )
    .unwrap();
    let _s2 = serve_client_stream(
        &*b,
        client,
        Prost,
        |inp: Receiver<Reading, Prost>| async move {
            let mut n = 0;
            while inp.recv().await?.is_some() {
                n += 1;
            }
            Ok(reading(n))
        },
    )
    .unwrap();
    let _s3 = serve_bidi_stream(
        &*b,
        bidi,
        Prost,
        |inp: Receiver<Reading, Prost>, out: Sender<Reading, Prost>| async move {
            while let Some(q) = inp.recv().await? {
                out.send(&Reading { n: q.n * 2, ..q }).await?;
            }
            Ok(())
        },
    )
    .unwrap();
    let s = call_server_stream::<Reading, Reading, _>(&*a, server, Prost, &reading(9))
        .await
        .unwrap();
    for i in 0..9 {
        assert_eq!(
            timeout(T, s.recv()).await.unwrap().unwrap(),
            Some(reading(i))
        );
    }
    assert_eq!(timeout(T, s.recv()).await.unwrap().unwrap(), None);
    let c = open_client_stream::<Reading, Reading, _>(&*a, client, Prost)
        .await
        .unwrap();
    for i in 0..6 {
        timeout(T, c.send(&reading(i))).await.unwrap().unwrap();
    }
    assert_eq!(
        timeout(T, c.close_and_recv()).await.unwrap().unwrap(),
        reading(6)
    );
    let d = open_bidi_stream::<Reading, Reading, _>(&*a, bidi, Prost)
        .await
        .unwrap();
    for i in 1..=3 {
        d.send(&reading(i)).await.unwrap();
        assert_eq!(
            timeout(T, d.recv()).await.unwrap().unwrap().unwrap().n,
            i * 2
        );
    }
    d.close_send().await.unwrap();
    assert_eq!(timeout(T, d.recv()).await.unwrap().unwrap(), None);
}

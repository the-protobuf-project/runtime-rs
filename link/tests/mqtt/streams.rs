//! The three shapes of streaming call over the broker, and a unit of the largest size.

use std::sync::Arc;
use std::time::Duration;

use link::error::Status;
use link::mqtt::{Host, Mqtt, Options};
use link::program::{Link, LinkError, Served, connect, stream_fn};
use link::transport::{Event, Transport, TransportError};
use tokio::time::timeout;

use crate::broker::broker;
use crate::rig::{T, config, method, open, options};

fn item(n: u32) -> Vec<u8> {
    n.to_be_bytes().to_vec()
}

#[tokio::test]
async fn a_server_stream_a_client_stream_and_a_bidi_stream_over_the_broker() {
    let port = broker();
    let pair = open(&options(port), "dev-001").await;
    let (server, client, bidi) = (method(42, 10), method(43, 10), method(44, 10));
    let _s = pair
        .host
        .serve_stream(
            server,
            stream_fn(|call: Arc<Served>| async move {
                let n = u32::from_be_bytes(call.request[..4].try_into().unwrap());
                for i in 0..n {
                    call.send(&item(i)).await.map_err(|_| Status::UNKNOWN)?;
                }
                Ok(vec![])
            }),
        )
        .unwrap();
    let _c = pair
        .host
        .serve_stream(
            client,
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
    let _b = pair
        .host
        .serve_stream(
            bidi,
            stream_fn(|call: Arc<Served>| async move {
                while let Some(got) = call.recv().await.map_err(|_| Status::UNKNOWN)? {
                    call.send(&got).await.map_err(|_| Status::UNKNOWN)?;
                }
                Ok(vec![])
            }),
        )
        .unwrap();

    let s = timeout(T, pair.device.open_stream(server, &item(40)))
        .await
        .unwrap()
        .unwrap();
    for i in 0..40 {
        assert_eq!(timeout(T, s.recv()).await.unwrap().unwrap(), Some(item(i)));
    }
    assert_eq!(timeout(T, s.recv()).await.unwrap().unwrap(), None);

    let s = pair.device.open_stream(client, &[]).await.unwrap();
    for i in 0..25 {
        timeout(T, s.send(&item(i))).await.unwrap().unwrap();
    }
    timeout(T, s.close_send()).await.unwrap().unwrap();
    assert_eq!(timeout(T, s.result()).await.unwrap().unwrap(), item(25));

    let s = Arc::new(pair.device.open_stream(bidi, &[]).await.unwrap());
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
    assert_eq!(s.status(), Some(Ok(())));
    let _ = LinkError::Closed;
}

/// A unit of 65535 bytes, the largest, goes through the broker in both directions and is delivered whole; one byte more
/// is refused by the transport and nothing is sent.
#[tokio::test]
async fn a_unit_of_the_largest_size_crosses_the_broker_both_ways() {
    let port = broker();
    let opts = Options {
        unit_size: 65535,
        ..options(port)
    };
    let mut host = Host::listen(&opts).await.unwrap();
    let mut dev = Mqtt::connect("dev-001", &opts).await.unwrap();
    assert_eq!(
        timeout(T, dev.recv()).await.unwrap(),
        Some(Event::Up { size: 65535 })
    );
    // A unit that meets no subscriber is discarded by the broker (spec 4.7): wait until the host is subscribed
    // (both ends share the counters of `opts`: two connections are up).
    let ups = || host.stats().ups.load(std::sync::atomic::Ordering::Relaxed);
    assert!(crate::broker::until(5, || ups() == 2).await);
    let unit: Vec<u8> = (0..65535u32).map(|i| (i % 251) as u8).collect();
    assert_eq!(
        dev.send(&vec![0; 65536]).await,
        Err(TransportError::UnitTooLarge)
    );
    dev.send(&unit).await.unwrap();
    let (id, mut at_host) = timeout(T, host.accept()).await.unwrap().unwrap();
    assert_eq!(id, "dev-001");
    assert_eq!(
        timeout(T, at_host.recv()).await.unwrap(),
        Some(Event::Up { size: 65535 })
    );
    assert_eq!(
        timeout(T, at_host.recv()).await.unwrap(),
        Some(Event::Received(unit.clone()))
    );
    at_host.send(&unit).await.unwrap();
    assert_eq!(
        timeout(T, dev.recv()).await.unwrap(),
        Some(Event::Received(unit))
    );
}

/// A whole message of 65000 bytes, in fragments of the largest unit, with the call that carries it.
#[tokio::test]
async fn a_message_of_65000_bytes_goes_in_units_of_the_largest_size() {
    let port = broker();
    let opts = Options {
        unit_size: 65535,
        ..options(port)
    };
    let mut host = Host::listen(&opts).await.unwrap();
    let cfg = || link::core::Config {
        max_message: 65535,
        ..config(65535)
    };
    let device = connect(Mqtt::connect("dev-001", &opts).await.unwrap(), cfg()).unwrap();
    let (_, t) = timeout(T, host.accept()).await.unwrap().unwrap();
    let at_host: Arc<dyn Link> = connect(t, cfg()).unwrap();
    timeout(T, device.wait_open()).await.unwrap().unwrap();
    let m = method(45, 20);
    let _stop = at_host
        .serve(m, link::program::from_fn(|r| async move { Ok(r) }))
        .unwrap();
    let big: Vec<u8> = (0..65000u32).map(|i| (i % 253) as u8).collect();
    assert_eq!(
        timeout(Duration::from_secs(20), device.call(m, &big))
            .await
            .unwrap()
            .unwrap(),
        big
    );
}

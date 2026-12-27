//! Connect owns its transport and Use does not close it.
#![cfg(all(feature = "program", feature = "memory", feature = "udp"))]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use link::core::Config;
use link::memory::{End, Wire, WireOptions};
use link::program::{Method, connect, from_fn, using};
use link::transport::{Event, Facts, Transport, TransportError};
use link::udp::{Options, Udp};
use tokio::net::UdpSocket;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);

/// A transport that notes whether its `close` was called.
struct Probe {
    inner: End,
    closed: Arc<AtomicBool>,
}

#[async_trait]
impl Transport for Probe {
    fn facts(&self) -> Facts {
        self.inner.facts()
    }
    async fn recv(&mut self) -> Option<Event> {
        self.inner.recv().await
    }
    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        self.inner.send(unit).await
    }
    async fn close(&mut self) -> Result<(), TransportError> {
        self.closed.store(true, Ordering::SeqCst);
        self.inner.close().await
    }
}

fn cfg() -> Config {
    Config {
        max_message: 500,
        names_count: 8,
        ..Config::default()
    }
}

#[tokio::test]
async fn connect_closes_the_transport_and_using_leaves_it() {
    for own in [true, false] {
        let wire = Wire::new(WireOptions::default());
        let closed = Arc::new(AtomicBool::new(false));
        let probe = Probe {
            inner: wire.a(),
            closed: closed.clone(),
        };
        let a = if own {
            connect(probe, cfg())
        } else {
            using(probe, cfg())
        }
        .unwrap();
        let _b = connect(wire.b(), cfg()).unwrap();
        timeout(T, a.wait_open()).await.unwrap().unwrap();
        a.close().await.unwrap();
        assert_eq!(closed.load(Ordering::SeqCst), own, "own = {own}");
    }
}

#[tokio::test]
async fn using_a_borrowed_socket_leaves_it_open_after_close() {
    let server = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let mine = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    server.connect(mine.local_addr().unwrap()).await.unwrap();
    mine.connect(server.local_addr().unwrap()).await.unwrap();
    let a = using(
        Udp::using(mine.clone(), &Options::default()).unwrap(),
        cfg(),
    )
    .unwrap();
    let b = using(
        Udp::using(server.clone(), &Options::default()).unwrap(),
        cfg(),
    )
    .unwrap();
    let m = Method {
        id: 33,
        channel: 1,
        deadline: Duration::from_secs(3),
    };
    let _stop = b.serve(m, from_fn(|r| async move { Ok(r) })).unwrap();
    timeout(T, a.wait_open()).await.unwrap().unwrap();
    assert_eq!(
        timeout(T, a.call(m, b"over udp")).await.unwrap().unwrap(),
        b"over udp"
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
    mine.send(b"still mine").await.unwrap();
    let mut buf = [0; 32];
    let n = timeout(T, server.recv(&mut buf)).await.unwrap().unwrap();
    assert!(n > 0, "the borrowed socket still works");
}

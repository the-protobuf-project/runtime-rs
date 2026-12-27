//! The UDP transport on the loopback address: connect, borrow, listen, and two cores.
#![cfg(feature = "udp")]

use std::sync::Arc;
use std::time::Duration;

use link::transport::{Bits, Event, Transport, TransportError};
use link::udp::{Listener, MAX_UNIT, Options, Udp, UdpError};
use tokio::net::UdpSocket;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);

async fn next<X: Transport>(t: &mut X) -> Option<Event> {
    timeout(T, t.recv()).await.expect("no event in time")
}

async fn pair() -> (Udp, Listener, link::udp::Peer) {
    let mut l = Listener::listen("127.0.0.1:0", &Options::default())
        .await
        .unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let mut c = Udp::connect(&addr, &Options::default()).await.unwrap();
    assert_eq!(next(&mut c).await, Some(Event::Up { size: MAX_UNIT }));
    c.send(b"hello").await.unwrap();
    let peer = timeout(T, l.accept()).await.unwrap().expect("a peer");
    (c, l, peer)
}

#[tokio::test]
async fn a_unit_goes_both_ways() {
    let (mut c, _l, mut p) = pair().await;
    assert_eq!(next(&mut p).await, Some(Event::Up { size: MAX_UNIT }));
    assert_eq!(next(&mut p).await, Some(Event::Received(b"hello".to_vec())));
    p.send(b"back").await.unwrap();
    assert_eq!(next(&mut c).await, Some(Event::Received(b"back".to_vec())));
    let f = c.facts();
    assert!(f.boundaries && !f.integrity && !f.ordered && !f.reliable);
    assert_eq!(f.mtu, 1400);
}

#[tokio::test]
async fn a_bad_unit_size_and_a_missing_fact_are_refused_by_name() {
    for mtu in [23, 1401] {
        let o = Options {
            mtu,
            ..Options::default()
        };
        assert!(
            matches!(Udp::connect("127.0.0.1:9", &o).await, Err(UdpError::UnitSize(n)) if n == mtu)
        );
    }
    let o = Options {
        require: Bits::RELIABLE,
        ..Options::default()
    };
    let e = Udp::connect("127.0.0.1:9", &o).await.err().unwrap();
    assert_eq!(e.to_string(), "link: transport lacks reliable");
    let o = Options {
        require: Bits::BOUNDARIES | Bits::INTEGRITY,
        ..Options::default()
    };
    assert!(Udp::connect("127.0.0.1:9", &o).await.is_ok());
}

#[tokio::test]
async fn a_unit_above_the_unit_size_is_refused_and_a_closed_transport_sends_nothing() {
    let (mut c, _l, _p) = pair().await;
    assert_eq!(c.send(&[0; 1401]).await, Err(TransportError::UnitTooLarge));
    c.close().await.unwrap();
    c.close().await.unwrap();
    assert_eq!(c.send(&[1]).await, Err(TransportError::Closed));
    assert_eq!(c.recv().await, None);
}

#[tokio::test]
async fn using_borrows_a_connected_socket_and_never_closes_it() {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let loose = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    assert!(matches!(
        Udp::using(loose, &Options::default()),
        Err(UdpError::NotConnected)
    ));
    let sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
    sock.connect(server.local_addr().unwrap()).await.unwrap();
    let mut u = Udp::using(
        sock.clone(),
        &Options {
            mtu: 100,
            ..Options::default()
        },
    )
    .unwrap();
    assert_eq!(next(&mut u).await, Some(Event::Up { size: 100 }));
    u.send(b"x").await.unwrap();
    let mut buf = [0; 8];
    assert_eq!(
        timeout(T, server.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap()
            .0,
        1
    );
    u.close().await.unwrap();
    drop(u);
    sock.send(b"y").await.unwrap();
    assert_eq!(
        timeout(T, server.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap()
            .0,
        1
    );
}

#[tokio::test]
async fn the_listener_gives_one_peer_for_each_address_and_a_closed_peer_frees_its_address() {
    let mut l = Listener::listen("127.0.0.1:0", &Options::default())
        .await
        .unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let mut a = Udp::connect(&addr, &Options::default()).await.unwrap();
    let mut b = Udp::connect(&addr, &Options::default()).await.unwrap();
    a.send(b"a1").await.unwrap();
    a.send(b"a2").await.unwrap();
    b.send(b"b1").await.unwrap();
    let mut first = timeout(T, l.accept()).await.unwrap().unwrap();
    let second = timeout(T, l.accept()).await.unwrap().unwrap();
    assert_ne!(first.remote_addr(), second.remote_addr());
    assert!(matches!(next(&mut first).await, Some(Event::Up { .. })));
    assert!(matches!(next(&mut first).await, Some(Event::Received(_))));
    first.close().await.unwrap();
    a.send(b"a3").await.unwrap();
    let again = timeout(T, l.accept()).await.unwrap().unwrap();
    assert_eq!(again.remote_addr(), a.local_addr().unwrap());
    drop(second);
}

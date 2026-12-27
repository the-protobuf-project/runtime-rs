//! The serial transport on a pseudo-terminal pair: no hardware, the same termios calls.
#![cfg(all(feature = "serial", unix))]

mod common;

use std::os::fd::OwnedFd;
use std::time::{Duration, Instant};

use common::node::Node;
use link::core::{Config, State};
use link::serial::{Options, Serial, SerialError};
use link::transport::{Bits, Event, Transport, TransportError};
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);

/// The master side of a pty, non-blocking, and the path of its slave.
fn pty() -> (OwnedFd, String) {
    let m = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
    grantpt(&m).unwrap();
    unlockpt(&m).unwrap();
    let name = ptsname(&m, Vec::new()).unwrap().into_string().unwrap();
    fcntl_setfl(&m, fcntl_getfl(&m).unwrap() | OFlags::NONBLOCK).unwrap();
    (m, name)
}

async fn next(t: &mut Serial) -> Option<Event> {
    timeout(T, t.recv()).await.expect("no event in time")
}

/// Reads from `t` until `n` bytes of the stream came in.
async fn read_n(t: &mut Serial, n: usize) -> Vec<u8> {
    let mut got = Vec::new();
    while got.len() < n {
        match next(t).await {
            Some(Event::Received(d)) => got.extend(d),
            other => panic!("{other:?}"),
        }
    }
    got
}

#[tokio::test]
async fn a_stream_goes_both_ways_through_the_line() {
    let (m, path) = pty();
    let mut port = Serial::connect(&path, &Options::default()).await.unwrap();
    let mut peer = Serial::using(&m, &Options::default()).unwrap();
    assert_eq!(next(&mut port).await, Some(Event::Up { size: 128 }));
    assert_eq!(next(&mut peer).await, Some(Event::Up { size: 128 }));
    let data: Vec<u8> = (0..=255u8).cycle().take(3000).collect();
    // the line holds a few hundred bytes: the writer and the reader run together
    let (sent, got) = tokio::join!(port.send(&data), read_n(&mut peer, 3000));
    sent.unwrap();
    assert_eq!(got, data, "raw mode keeps every byte");
    let odd = [0x0D, 0x0A, 0x03, 0x1A, 0x00];
    peer.send(&odd).await.unwrap();
    assert_eq!(read_n(&mut port, 5).await, odd);
    let f = port.facts();
    assert!(!f.boundaries && !f.integrity && f.ordered && !f.reliable);
}

#[tokio::test]
async fn a_bad_setting_a_missing_fact_and_a_blocking_descriptor_are_refused_by_name() {
    let (m, path) = pty();
    let bad = |mtu, baud| Options {
        mtu,
        baud,
        ..Options::default()
    };
    assert!(matches!(
        Serial::connect(&path, &bad(19, 9600)).await,
        Err(SerialError::PacketSize(19))
    ));
    assert!(matches!(
        Serial::connect(&path, &bad(65536, 9600)).await,
        Err(SerialError::PacketSize(_))
    ));
    assert!(matches!(
        Serial::connect(&path, &bad(128, 0)).await,
        Err(SerialError::Baud(0))
    ));
    let o = Options {
        require: Bits::RELIABLE,
        ..Options::default()
    };
    let e = Serial::connect(&path, &o).await.err().unwrap();
    assert_eq!(e.to_string(), "link: transport lacks reliable");
    assert!(
        Serial::connect(
            &path,
            &Options {
                require: Bits::ORDERED,
                ..Options::default()
            }
        )
        .await
        .is_ok()
    );
    let blocking = rustix::io::dup(&m).unwrap();
    fcntl_setfl(
        &blocking,
        fcntl_getfl(&blocking).unwrap() - OFlags::NONBLOCK,
    )
    .unwrap();
    // the flags belong to the open file, which the duplicate shares with the master
    assert!(matches!(
        Serial::using(&m, &Options::default()),
        Err(SerialError::Blocking)
    ));
    assert!(
        Serial::connect("/no/such/tty", &Options::default())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn close_ends_the_owned_port_and_leaves_a_borrowed_tty_open() {
    let (m, path) = pty();
    let mut port = Serial::connect(&path, &Options::default()).await.unwrap();
    let mut peer = Serial::using(&m, &Options::default()).unwrap();
    next(&mut port).await;
    peer.close().await.unwrap();
    assert_eq!(peer.recv().await, None);
    assert_eq!(peer.send(&[1]).await, Err(TransportError::Closed));
    assert_eq!(
        rustix::io::write(&m, &[0x41]).unwrap(),
        1,
        "the borrowed tty is still open"
    );
    assert_eq!(read_n(&mut port, 1).await, [0x41]);
    port.close().await.unwrap();
    port.close().await.unwrap();
    assert_eq!(port.recv().await, None);
}

#[tokio::test]
async fn a_hang_up_ends_the_stream_with_a_down() {
    let (m, path) = pty();
    let mut port = Serial::connect(&path, &Options::default()).await.unwrap();
    next(&mut port).await;
    drop(m);
    assert!(matches!(next(&mut port).await, Some(Event::Down(Some(_)))));
    assert_eq!(next(&mut port).await, None);
}

#[tokio::test]
async fn two_cores_open_a_session_over_a_serial_line_and_exchange_a_call() {
    let cfg = Config {
        max_message: 1000,
        names_count: 8,
        ..Config::default()
    };
    let (m, path) = pty();
    let opts = Options {
        baud: 921_600,
        ..Options::default()
    };
    let mut a = Node::new(Serial::connect(&path, &opts).await.unwrap(), 100, &cfg);
    let mut b = Node::new(Serial::using(&m, &opts).unwrap(), 200, &cfg);
    b.core.listener().reply = Some((0, b"pong".to_vec()));
    let deadline = Instant::now() + T;
    while (a.core.state() != State::Open || b.core.state() != State::Open)
        && Instant::now() < deadline
    {
        a.pump().await;
        b.pump().await;
    }
    assert_eq!((a.core.state(), b.core.state()), (State::Open, State::Open));
    let id = a
        .core
        .call(
            1,
            33,
            3000,
            &[0, 1, 2, 0, 0, 255, 0, 7].repeat(100),
            a.now(),
        )
        .unwrap();
    while a.core.listener_ref().results.is_empty() && Instant::now() < deadline {
        a.pump().await;
        b.pump().await;
    }
    assert_eq!(a.core.listener_ref().results, [(id, 0, b"pong".to_vec())]);
    assert_eq!(b.core.listener_ref().requests[0].2.len(), 800);
}

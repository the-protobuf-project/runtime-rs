//! Two cores over the UDP transport on the loopback address, on the real clock.
#![cfg(feature = "udp")]

mod common;

use std::time::{Duration, Instant};

use common::rig::Rec;
use link::core::{Config, Core, State};
use link::transport::{Event, Transport};
use link::udp::{Listener, Options, Udp};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);

/// One core with its transport, driven on the real clock.
struct Node<X: Transport> {
    core: Core<Rec>,
    t: X,
    start: Instant,
    buf: Vec<u8>,
}

impl<X: Transport> Node<X> {
    fn new(t: X, nonce: u32, cfg: &Config) -> Self {
        let core = Core::new(
            cfg.clone(),
            t.facts(),
            Rec {
                nonce,
                ..Rec::default()
            },
        )
        .unwrap();
        let buf = vec![0; core.wire_unit_size()];
        Self {
            core,
            t,
            start: Instant::now(),
            buf,
        }
    }

    async fn pump(&mut self) {
        let now = self.start.elapsed().as_millis() as u64;
        while let Ok(Some(ev)) = timeout(Duration::from_millis(2), self.t.recv()).await {
            match ev {
                Event::Up { .. } => self
                    .core
                    .transport_up(self.core.latest_nonce() + 7, now)
                    .unwrap(),
                Event::Down(_) => self.core.transport_down(now).unwrap(),
                Event::UnitSize(n) => self.core.set_mtu(n, now).unwrap(),
                Event::Received(d) => self.core.receive(&d, now).unwrap(),
            }
        }
        self.core.tick(now).unwrap();
        while let Some(n) = self.core.poll_send(&mut self.buf, now).unwrap() {
            self.t.send(&self.buf[..n]).await.unwrap();
        }
    }
}

#[tokio::test]
async fn two_cores_open_a_session_over_udp_and_exchange_a_call() {
    let cfg = Config {
        max_message: 2000,
        names_count: 8,
        ..Config::default()
    };
    let mut l = Listener::listen("127.0.0.1:0", &Options::default())
        .await
        .unwrap();
    let addr = l.local_addr().unwrap().to_string();
    let client = Udp::connect(&addr, &Options::default()).await.unwrap();
    let mut a = Node::new(client, 100, &cfg);
    a.pump().await;
    let peer = timeout(T, l.accept()).await.unwrap().unwrap();
    let mut b = Node::new(peer, 200, &cfg);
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
            &[7; 1800],
            a.start.elapsed().as_millis() as u64,
        )
        .unwrap();
    while a.core.listener_ref().results.is_empty() && Instant::now() < deadline {
        a.pump().await;
        b.pump().await;
    }
    assert_eq!(a.core.listener_ref().results, [(id, 0, b"pong".to_vec())]);
    assert_eq!(b.core.listener_ref().requests[0].2.len(), 1800);
}

//! A core with a real transport, driven on the real clock.

use std::time::{Duration, Instant};

use super::rig::Rec;
use link::core::{Config, Core};
use link::transport::{Event, Transport};
use tokio::time::timeout;

/// One core with its transport, driven on the real clock.
pub struct Node<X: Transport> {
    pub core: Core<Rec>,
    pub t: X,
    pub start: Instant,
    buf: Vec<u8>,
}

impl<X: Transport> Node<X> {
    /// Milliseconds on the real clock since the node was made.
    pub fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }

    /// A core of this config on the transport, with a listener that hands out the nonce.
    pub fn new(t: X, nonce: u32, cfg: &Config) -> Self {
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

    /// Takes the transport events that are ready, ticks, and sends what the core has.
    pub async fn pump(&mut self) {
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

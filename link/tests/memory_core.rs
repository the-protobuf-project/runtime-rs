//! Two cores over a memory wire on a manual clock: a bad link costs time, never a message.
#![cfg(feature = "memory")]

mod common;

use common::rig::Rec;
use link::core::{Config, Core, Counter, State};
use link::memory::{End, Impairment, Wire, WireOptions};
use link::transport::{Event, Transport};

/// One core with its end of the wire.
struct Node {
    core: Core<Rec>,
    end: End,
    buf: Vec<u8>,
}

impl Node {
    fn new(end: End, nonce: u32, cfg: &Config) -> Self {
        let core = Core::new(
            cfg.clone(),
            end.facts(),
            Rec {
                nonce,
                ..Rec::default()
            },
        )
        .unwrap();
        let buf = vec![0; core.wire_unit_size()];
        Self { core, end, buf }
    }

    /// Hands the core what the end reports and the end what the core has to send.
    async fn step(&mut self, now: u64) {
        while let Some(ev) = self.end.try_recv() {
            let first = self.core.latest_nonce() + 1000;
            match ev {
                Event::Up { .. } => self.core.transport_up(first, now).unwrap(),
                Event::Down(_) => self.core.transport_down(now).unwrap(),
                Event::UnitSize(n) => self.core.set_mtu(n, now).unwrap(),
                Event::Received(d) => self.core.receive(&d, now).unwrap(),
            }
        }
        self.core.tick(now).unwrap();
        while let Some(n) = self.core.poll_send(&mut self.buf, now).unwrap() {
            self.end.send(&self.buf[..n]).await.unwrap();
        }
    }
}

fn cfg() -> Config {
    Config {
        max_message: 600,
        names_count: 8,
        tx_slots: 4,
        ..Config::default()
    }
}

/// Runs both nodes for `ms` milliseconds of the manual clock.
async fn run(w: &Wire, a: &mut Node, b: &mut Node, now: &mut u64, ms: u64) {
    for _ in 0..ms {
        *now += 1;
        w.advance(1);
        a.step(*now).await;
        b.step(*now).await;
    }
}

async fn sent_in_order(imp: Impairment, count: usize) -> (Node, Node, u64) {
    let w = Wire::new(WireOptions {
        impairment: imp,
        manual_time: true,
        ..WireOptions::default()
    });
    let (mut a, mut b) = (Node::new(w.a(), 100, &cfg()), Node::new(w.b(), 200, &cfg()));
    let mut now = 0;
    run(&w, &mut a, &mut b, &mut now, 20).await;
    let mut sent = 0;
    while (sent < count || a.core.listener_ref().results.len() < count) && now < 600_000 {
        if sent < count
            && a.core.state() == State::Open
            && a.core
                .publish(1, 32, true, &(sent as u32).to_le_bytes().repeat(40), now)
                .is_ok()
        {
            sent += 1;
        }
        run(&w, &mut a, &mut b, &mut now, 3).await;
    }
    (a, b, now)
}

#[tokio::test]
async fn a_mild_link_delivers_every_acknowledged_publish_once_and_in_order() {
    for seed in [1, 2, 3] {
        let (a, b, now) = sent_in_order(Impairment::mild(seed), 40).await;
        let got: Vec<u32> = b
            .core
            .listener_ref()
            .messages
            .iter()
            .map(|m| u32::from_le_bytes(m.3[..4].try_into().unwrap()))
            .collect();
        assert_eq!(got, (0..40).collect::<Vec<_>>(), "seed {seed} at {now} ms");
        assert!(a.core.listener_ref().results.iter().all(|r| r.1 == 0));
    }
}

#[tokio::test]
async fn a_mild_link_costs_retransmissions_that_a_clean_one_does_not() {
    let (clean, _, _) = sent_in_order(Impairment::default(), 40).await;
    let (mild, _, _) = sent_in_order(Impairment::mild(5), 40).await;
    assert_eq!(clean.core.counter(Counter::Retransmits), 0);
    let bad = mild.core.counter(Counter::Retransmits) + mild.core.counter(Counter::Crc);
    assert!(bad > 0, "no retransmission and no CRC drop on a mild link");
}

#[tokio::test]
async fn a_harsh_link_never_breaks_a_rule() {
    let (a, b, _) = sent_in_order(Impairment::harsh(9), 10).await;
    let got = &b.core.listener_ref().messages;
    let mut seen = std::collections::HashSet::new();
    for m in got {
        let n = u32::from_le_bytes(m.3[..4].try_into().unwrap());
        assert!(n < 10 && m.3.len() == 160, "a message that was never sent");
        assert!(
            seen.insert(n) || a.core.counter(Counter::SessionsLost) > 0,
            "message {n} twice in one session"
        );
    }
}

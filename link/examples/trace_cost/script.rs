//! The cost of one event in the core: a script over two cores with the mask on and off.

use std::time::{Duration, Instant};

use link::core::{Completion, Config, Core, Event, Facts, Item, Later, Listener, Message, Request};
use link::error::Error;

/// A listener that answers with the same payload and, with the feature, counts the events.
#[cfg_attr(not(feature = "trace"), allow(dead_code))]
struct Node {
    nonce: u32,
    mask: u8,
    events: usize,
}

impl Listener for Node {
    fn on_message(&mut self, _: &Message<'_>, _: &mut Later) -> Result<(), Error> {
        Ok(())
    }
    fn on_request(&mut self, r: &Request<'_>, later: &mut Later) -> Result<(), Error> {
        later.reply(r.call_id, 0, b"pong");
        Ok(())
    }
    fn on_item(&mut self, _: &Item<'_>, _: &mut Later) -> Result<(), Error> {
        Ok(())
    }
    fn on_result(&mut self, _: &Completion<'_>) {}
    fn on_event(&mut self, _: Event) {}
    fn nonce(&mut self) -> u32 {
        self.nonce += 1;
        self.nonce
    }
    #[cfg(feature = "trace")]
    fn on_trace(&mut self, _: &link::core::TraceEvent) {
        self.events += 1;
    }
    #[cfg(feature = "trace")]
    fn trace_mask(&self) -> u8 {
        self.mask
    }
}

/// Runs `rounds` of a call and a publish over two cores; returns the time and the events given.
fn core_script(mask: u8, rounds: u64) -> (Duration, usize) {
    let facts = Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: true,
    };
    let cfg = Config {
        max_packet: 100,
        max_message: 2000,
        names_count: 16,
        ..Config::default()
    };
    let node = |nonce| Node {
        nonce,
        mask,
        events: 0,
    };
    let mut a = Core::new(cfg.clone(), facts, node(100)).unwrap();
    let mut b = Core::new(cfg, facts, node(200)).unwrap();
    let mut buf = [0u8; 256];
    let mut pump = |a: &mut Core<Node>, b: &mut Core<Node>, now| loop {
        let mut moved = false;
        if let Some(n) = a.poll_send(&mut buf, now).unwrap() {
            b.receive(&buf[..n], now).unwrap();
            moved = true;
        }
        if let Some(n) = b.poll_send(&mut buf, now).unwrap() {
            a.receive(&buf[..n], now).unwrap();
            moved = true;
        }
        if !moved {
            return;
        }
    };
    a.transport_up(1, 0).unwrap();
    b.transport_up(2, 0).unwrap();
    pump(&mut a, &mut b, 0);
    let t = Instant::now();
    for r in 0..rounds {
        a.publish(1, 40, true, &[1; 12], r).unwrap();
        a.call(2, 33, 5000, &[2; 12], r).unwrap();
        pump(&mut a, &mut b, r);
    }
    (t.elapsed(), a.listener().events + b.listener().events)
}

/// Prints the cost of one event in the core: the script with the mask on against the mask 0.
pub fn core_events() {
    let rounds = 50_000;
    let _ = core_script(0, 2000);
    let best = |mask| {
        (0..5)
            .map(|_| core_script(mask, rounds))
            .min_by_key(|r| r.0)
            .unwrap()
    };
    let off = best(0);
    #[cfg(feature = "trace")]
    {
        let on = best(link::core::TraceMask::ALL);
        let per = on.0.saturating_sub(off.0).as_nanos() as f64 / on.1.max(1) as f64;
        println!(
            "cost core variant=trace_all_empty rounds={rounds} events={} ns_script_off={} ns_script_on={} ns_per_event={per:.1}",
            on.1,
            off.0.as_nanos() / u128::from(rounds),
            on.0.as_nanos() / u128::from(rounds),
        );
    }
    println!(
        "cost core variant=mask0_or_off rounds={rounds} ns_per_round={}",
        off.0.as_nanos() / u128::from(rounds)
    );
}

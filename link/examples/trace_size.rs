//! A small program that drives two cores through a handshake, a publish and a call, for
//! `tools/check_trace_off.sh`: the code of the core compiled into it is compared, with the feature
//! `trace` off, between the commit before the tracing sites and a later one. Not an example of use.

use link::core::{
    Command, Completion, Config, Core, Event, Facts, Item, Later, Listener, Message, Request,
};
use link::error::Error;

/// A listener that answers every request with the same payload.
#[derive(Default)]
struct Node {
    nonce: u32,
    seen: usize,
}

impl Listener for Node {
    fn on_message(&mut self, m: &Message<'_>, _: &mut Later) -> Result<(), Error> {
        self.seen += m.payload.len();
        Ok(())
    }
    fn on_request(&mut self, r: &Request<'_>, later: &mut Later) -> Result<(), Error> {
        later.reply(r.call_id, 0, b"pong");
        Ok(())
    }
    fn on_item(&mut self, i: &Item<'_>, _: &mut Later) -> Result<(), Error> {
        self.seen += i.payload.len();
        Ok(())
    }
    fn on_result(&mut self, c: &Completion<'_>) {
        self.seen += c.payload.len();
    }
    fn on_event(&mut self, _: Event) {}
    fn on_later(&mut self, _: &Command, _: Result<(), Error>) {}
    fn nonce(&mut self) -> u32 {
        self.nonce += 1;
        self.nonce
    }
}

/// Moves units between the cores until both are quiet.
fn pump(a: &mut Core<Node>, b: &mut Core<Node>, now: u64) -> usize {
    let (mut buf, mut units) = ([0u8; 256], 0);
    loop {
        let mut moved = false;
        if let Some(n) = a.poll_send(&mut buf, now).unwrap() {
            b.receive(&buf[..n], now).unwrap();
            moved = true;
            units += 1;
        }
        if let Some(n) = b.poll_send(&mut buf, now).unwrap() {
            a.receive(&buf[..n], now).unwrap();
            moved = true;
            units += 1;
        }
        if !moved {
            return units;
        }
    }
}

fn main() {
    let facts = Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: true,
    };
    let cfg = Config {
        max_packet: 100,
        names_count: 16,
        ..Config::default()
    };
    let mut a = Core::new(
        cfg.clone(),
        facts,
        Node {
            nonce: 100,
            seen: 0,
        },
    )
    .unwrap();
    let mut b = Core::new(
        cfg,
        facts,
        Node {
            nonce: 200,
            seen: 0,
        },
    )
    .unwrap();
    a.transport_up(1, 0).unwrap();
    b.transport_up(2, 0).unwrap();
    let mut units = pump(&mut a, &mut b, 0);
    a.publish(1, 40, true, b"abc", 0).unwrap();
    a.call(2, 33, 5000, b"ping", 0).unwrap();
    units += pump(&mut a, &mut b, 0);
    for t in 1..=4 {
        a.tick(t * 50).unwrap();
        b.tick(t * 50).unwrap();
        units += pump(&mut a, &mut b, t * 50);
    }
    println!(
        "units {units} seen {} {}",
        a.listener().seen,
        b.listener().seen
    );
}

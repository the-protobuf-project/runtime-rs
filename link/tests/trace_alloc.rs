//! No allocation per event (tracing-tests.md T2, rule 4 of tracing-hooks.md): the same script over
//! two cores allocates exactly as often with every group on as with the mask 0, and the hook
//! is given events. The listener here does not allocate in its hook, so what is counted is the core's.
#![cfg(feature = "trace")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use link::core::{
    Command, Completion, Config, Core, Event, Facts, Item, Later, Listener, Message, Request,
    TraceEvent, TraceMask,
};
use link::error::Error;

/// The system allocator that counts its calls.
struct Counting;

static CALLS: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every method forwards to the system allocator unchanged and only counts.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        CALLS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// A listener whose hook only counts.
struct Node {
    nonce: u32,
    mask: u8,
    events: usize,
    last: u32,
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
    fn on_later(&mut self, _: &Command, _: Result<(), Error>) {}
    fn nonce(&mut self) -> u32 {
        self.nonce += 1;
        self.nonce
    }
    fn on_trace(&mut self, e: &TraceEvent) {
        self.events += 1;
        self.last = e.n;
    }
    fn trace_mask(&self) -> u8 {
        self.mask
    }
}

fn pump(a: &mut Core<Node>, b: &mut Core<Node>, now: u64) {
    let mut buf = [0u8; 256];
    loop {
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
    }
}

/// Runs the script with `mask` on both ends: how many allocations it made, and how many events came.
fn script(mask: u8) -> (usize, usize) {
    let facts = Facts {
        mtu: 100,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: false,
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
        last: 0,
    };
    let before = CALLS.load(Ordering::Relaxed);
    let mut a = Core::new(cfg.clone(), facts, node(100)).unwrap();
    let mut b = Core::new(cfg, facts, node(200)).unwrap();
    a.transport_up(1, 0).unwrap();
    b.transport_up(2, 0).unwrap();
    pump(&mut a, &mut b, 0);
    for round in 0..20u64 {
        let now = round * 10;
        a.publish(1, 40, round % 2 == 0, &[1; 150], now).unwrap();
        a.call(2, 33, 5000, &[2; 60], now).unwrap();
        pump(&mut a, &mut b, now);
    }
    for t in 1..=4u64 {
        a.tick(300 + t * 50).unwrap();
        b.tick(300 + t * 50).unwrap();
        pump(&mut a, &mut b, 300 + t * 50);
    }
    let events = a.listener().events + b.listener().events;
    (CALLS.load(Ordering::Relaxed) - before, events)
}

#[test]
fn the_hook_costs_the_core_no_allocation() {
    let _warm = script(0);
    let (off, none) = script(0);
    let (on, some) = script(TraceMask::ALL);
    assert_eq!(none, 0, "mask 0 must not call the hook");
    assert!(some > 200, "every group on gave only {some} events");
    assert_eq!(
        on,
        off,
        "{some} events cost {} allocations",
        on as i64 - off as i64
    );
}

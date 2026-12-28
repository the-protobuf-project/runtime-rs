//! Feeds the call trace events of a Link to the runtime's `telemetry` crate.
//!
//! [`LinkTelemetry`] is a `TraceSink` for `Options::trace` of the link crate. It copies each event
//! into a bounded ring and returns; a worker thread takes what waits every fraction of a
//! millisecond and folds the events of each call and publish into one span (kind client or server for a
//! call, producer or consumer for a publish), which ends with the outcome of the Link status. A full
//! ring drops the event and counts it ([`dropped`]), because the sink runs inside the link's task
//! and must never wait; it also never wakes a thread, which would cost a system call for each event.
//!
//! Level 1 ties the two spans of one call by the attribute `link.call.key` (the caller's nonce in
//! hex, a slash, the call id), the same string at both ends; it does not make one the parent of the
//! other. The moment of each event is also written as `link.t.NAME_us`, microseconds after the start
//! of the span, because a span event is stamped when the worker adds it.
//!
//! [`dropped`]: LinkTelemetry::dropped

mod names;
mod open;
mod worker;

pub use names::{outcome, status_name};

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Instant;

use link::core::TraceEvent;
use link::program::TraceSink;
use link::trace::Ring;
use telemetry::Observer;

/// A sink that turns trace events into spans of one [`Observer`].
pub struct LinkTelemetry {
    ring: Arc<Ring>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl LinkTelemetry {
    /// Starts the worker. `transport` is the value of `link.transport` ("udp", "serial", ...),
    /// `capacity` the number of events that can wait for the worker (at least 1).
    pub fn new(observer: Observer, transport: &'static str, capacity: usize) -> Self {
        Self::with_names(observer, transport, capacity, HashMap::new())
    }

    /// As [`LinkTelemetry::new`], with the full names of the methods by id, like
    /// `"pkg.Thermometer/Read"`: they become `rpc.service` and `rpc.method`. A method with no name
    /// has only `link.method.id`.
    pub fn with_names(
        observer: Observer,
        transport: &'static str,
        capacity: usize,
        names: HashMap<u16, String>,
    ) -> Self {
        let ring = Arc::new(Ring::new(capacity));
        let r = ring.clone();
        let handle = std::thread::spawn(move || worker::run(&observer, transport, &names, &r));
        Self {
            ring,
            worker: Mutex::new(Some(handle)),
        }
    }

    /// How many events were dropped because the ring was full (or the sink was stopped).
    pub fn dropped(&self) -> u64 {
        self.ring.dropped()
    }

    /// Stops the sink: the worker folds what waits, finishes every operation still open as
    /// closed, and ends. Events given afterwards are dropped and counted. Dropping the sink does the same.
    pub fn stop(&self) {
        self.ring.close();
        if let Some(h) = self.worker.lock().expect("worker lock").take() {
            let _ = h.join();
        }
    }
}

impl TraceSink for LinkTelemetry {
    fn on_trace(&self, e: &TraceEvent, at: Instant) {
        self.ring.push(e, at);
    }
}

impl Drop for LinkTelemetry {
    fn drop(&mut self) {
        self.stop();
    }
}

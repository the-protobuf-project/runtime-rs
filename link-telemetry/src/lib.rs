//! Feeds the call trace events of a Link to the runtime's `telemetry` crate.
//!
//! [`LinkTelemetry`] is a `TraceSink` for `Options::trace` of the link crate. It copies each event
//! into a bounded queue and returns; a worker thread folds the events of each call and publish into
//! one span (kind client or server for a call, producer or consumer for a publish) and ends it with
//! the outcome of the Link status. A full queue drops the event and counts it ([`dropped`]),
//! because the sink runs inside the link's task and must never wait.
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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Instant;

use link::core::TraceEvent;
use link::program::TraceSink;
use telemetry::Observer;

/// A sink that turns trace events into spans of one [`Observer`].
pub struct LinkTelemetry {
    tx: Mutex<Option<SyncSender<(TraceEvent, Instant)>>>,
    dropped: Arc<AtomicU64>,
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
        let (tx, rx) = sync_channel(capacity.max(1));
        let handle = std::thread::spawn(move || worker::run(&observer, transport, &names, &rx));
        Self {
            tx: Mutex::new(Some(tx)),
            dropped: Arc::new(AtomicU64::new(0)),
            worker: Mutex::new(Some(handle)),
        }
    }

    /// How many events were dropped because the queue was full (or the sink was stopped).
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Stops the sink: the worker folds what is queued, finishes every operation still open as
    /// closed, and ends. Events given afterwards are dropped and counted. Dropping the sink does the same.
    pub fn stop(&self) {
        drop(self.tx.lock().expect("sender lock").take());
        if let Some(h) = self.worker.lock().expect("worker lock").take() {
            let _ = h.join();
        }
    }
}

impl TraceSink for LinkTelemetry {
    fn on_trace(&self, e: &TraceEvent, at: Instant) {
        let sent = match self.tx.lock().expect("sender lock").as_ref() {
            Some(tx) => tx.try_send((*e, at)).is_ok(),
            None => false,
        };
        if !sent {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Drop for LinkTelemetry {
    fn drop(&mut self) {
        self.stop();
    }
}

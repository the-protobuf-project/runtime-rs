//! The worker: folds the events of one link into operations of the observer.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant, SystemTime};

use link::core::{TraceCode, TraceEvent};
use link::trace::Ring;
use link::wire::kind;
use telemetry::{KeyValue, Observer, Outcome, SpanKind};

use crate::names;
use crate::open::{Fold, Key};

/// How long the worker sleeps when nothing waits, to begin with and at the most.
const POLL: Duration = Duration::from_micros(200);
const IDLE_MAX: Duration = Duration::from_millis(10);

/// Runs until the sink is stopped, then finishes every open operation as closed.
pub fn run(
    observer: &Observer,
    transport: &'static str,
    names: &HashMap<u16, String>,
    ring: &Ring,
) {
    let mut f = Fold {
        observer,
        transport,
        names,
        clock: (Instant::now(), SystemTime::now()),
        open: HashMap::new(),
        sent: HashMap::new(),
    };
    let mut batch = Vec::with_capacity(ring.capacity());
    let mut idle = POLL;
    loop {
        // Read before taking: what was pushed before the close is in the take that follows it.
        let closed = ring.is_closed();
        ring.take(&mut batch);
        if batch.is_empty() {
            if closed {
                break;
            }
            std::thread::sleep(idle);
            idle = (idle * 2).min(IDLE_MAX);
            continue;
        }
        idle = POLL;
        for (e, at) in batch.drain(..) {
            f.event(&e, at);
        }
    }
    f.close_where(|_| true);
}

impl Fold<'_> {
    fn event(&mut self, e: &TraceEvent, at: Instant) {
        if e.code == TraceCode::SessionLost {
            let session = (e.my_nonce, e.peer_nonce);
            return self.close_where(|s| s == session);
        }
        let message =
            (TraceCode::Start.number()..=TraceCode::Done.number()).contains(&e.code.number());
        if !message || e.channel == 0 || e.kind == kind::CANCEL {
            return;
        }
        if e.kind == kind::PUBLISH {
            self.publish(e, at);
        } else {
            self.call(e, at);
        }
    }

    fn call(&mut self, e: &TraceEvent, at: Instant) {
        let caller = if e.side == 0 {
            e.my_nonce
        } else {
            e.peer_nonce
        };
        let key = Key::Call(e.side, caller, e.call_id);
        if e.kind == kind::REQUEST && matches!(e.code, TraceCode::Start | TraceCode::In) {
            let (name, span) = if e.side == 0 {
                ("call", SpanKind::Client)
            } else {
                ("serve", SpanKind::Server)
            };
            let open = self.begin(e, at, name, span);
            open.op.set_attribute(KeyValue::new(
                "link.call.key",
                format!("{caller:08x}/{}", e.call_id),
            ));
            open.op
                .set_attribute(KeyValue::new("link.call_id", i64::from(e.call_id)));
            open.op
                .set_attribute(KeyValue::new("link.request.bytes", i64::from(e.size)));
            self.open.insert(key, open);
        }
        self.moment(key, e, e.kind == kind::REPLY);
    }

    fn publish(&mut self, e: &TraceEvent, at: Instant) {
        let slot = (e.channel, e.ack_req);
        let key = Key::Publish(e.side, e.channel, e.ack_req, e.seq);
        match (e.code, e.side) {
            (TraceCode::Start, 0) => {
                let open = self.begin(e, at, "publish", SpanKind::Producer);
                open.op
                    .set_attribute(KeyValue::new("link.request.bytes", i64::from(e.size)));
                self.sent.entry(slot).or_default().push_back(open);
            }
            (TraceCode::FirstOut, 0) => {
                if let Some(open) = self.sent.get_mut(&slot).and_then(VecDeque::pop_front) {
                    self.open.insert(key, open);
                }
            }
            (TraceCode::In, 1) => {
                let open = self.begin(e, at, "receive", SpanKind::Consumer);
                open.op
                    .set_attribute(KeyValue::new("link.request.bytes", i64::from(e.size)));
                self.open.insert(key, open);
            }
            _ => {}
        }
        self.moment(key, e, false);
    }

    /// Adds the event as a moment of the operation, and finishes it on DONE (or, for a message
    /// that is received, on the end of its handler).
    fn moment(&mut self, key: Key, e: &TraceEvent, reply: bool) {
        let received = matches!(key, Key::Publish(1, ..));
        let Some(open) = self.open.get(&key) else {
            return;
        };
        if let Some(name) = names::moment(e.code, reply) {
            let us = (e.at_ns - open.start_ns).max(0) / 1000;
            open.op.add_event(name);
            open.op
                .set_attribute(KeyValue::new(format!("link.t.{name}_us"), us));
            if matches!(e.code, TraceCode::In | TraceCode::ReplyQueued) && reply {
                open.op
                    .set_attribute(KeyValue::new("link.reply.bytes", i64::from(e.size)));
            }
        }
        if e.code == TraceCode::Done {
            let open = self.open.remove(&key).expect("found above");
            open.op
                .set_attribute(KeyValue::new("link.status", names::status_name(e.status)));
            open.op
                .set_attribute(KeyValue::new("link.retransmits", i64::from(e.aux)));
            open.op.finish(names::outcome(e.status));
        } else if received && e.code == TraceCode::HandlerEnd {
            self.open
                .remove(&key)
                .expect("found above")
                .op
                .finish(Outcome::Ok);
        }
    }
}

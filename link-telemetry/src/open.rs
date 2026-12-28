//! The state of the fold: the open operations, and how one is begun and ended.

use std::collections::{HashMap, VecDeque};
use std::time::{Instant, SystemTime};

use link::core::TraceEvent;
use link::wire::kind;
use telemetry::{KeyValue, Observer, Operation, Outcome, SpanKind, Start};

/// What names a call or a publish at this end.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    /// Side, the caller's nonce, the call id.
    Call(u8, u32, u16),
    /// Side, channel, acknowledged, seq.
    Publish(u8, u8, bool, u8),
}

/// An operation and what the fold needs to place its moments.
pub(crate) struct Open {
    pub(crate) op: Operation,
    pub(crate) start_ns: i64,
    pub(crate) session: (u32, u32),
}

pub(crate) struct Fold<'a> {
    pub(crate) observer: &'a Observer,
    pub(crate) transport: &'static str,
    pub(crate) names: &'a HashMap<u16, String>,
    pub(crate) clock: (Instant, SystemTime),
    pub(crate) open: HashMap<Key, Open>,
    pub(crate) sent: HashMap<(u8, bool), VecDeque<Open>>,
}

impl Fold<'_> {
    /// The wall clock time of an instant, from the pair taken when the worker started.
    fn wall(&self, at: Instant) -> SystemTime {
        match at.checked_duration_since(self.clock.0) {
            Some(d) => self.clock.1 + d,
            None => self.clock.1 - self.clock.0.duration_since(at),
        }
    }

    /// Opens an operation with the attributes every one has.
    pub(crate) fn begin(
        &self,
        e: &TraceEvent,
        at: Instant,
        name: &'static str,
        span: SpanKind,
    ) -> Open {
        let publish = e.kind == kind::PUBLISH;
        let mut attributes = vec![
            KeyValue::new("rpc.system", "tpp.link"),
            KeyValue::new(
                "link.session",
                format!("{:08x}/{:08x}", e.my_nonce, e.peer_nonce),
            ),
            KeyValue::new("link.channel", i64::from(e.channel)),
            KeyValue::new("link.transport", self.transport),
            KeyValue::new(
                if publish {
                    "link.topic.id"
                } else {
                    "link.method.id"
                },
                i64::from(e.id),
            ),
        ];
        if let Some(full) = self.names.get(&e.id) {
            let (service, method) = full.split_once('/').unwrap_or(("", full));
            attributes.push(KeyValue::new("rpc.service", service.to_owned()));
            attributes.push(KeyValue::new("rpc.method", method.to_owned()));
        }
        let start = Start {
            time: Some(self.wall(at)),
            attributes,
            ..Start::default()
        };
        Open {
            op: self.observer.start_with("tpp.link", name, span, start),
            start_ns: e.at_ns,
            session: (e.my_nonce, e.peer_nonce),
        }
    }

    /// Finishes the operations of the sessions `gone` says, as closed.
    pub(crate) fn close_where(&mut self, gone: impl Fn((u32, u32)) -> bool) {
        let keys: Vec<Key> = self
            .open
            .iter()
            .filter(|(_, o)| gone(o.session))
            .map(|(k, _)| *k)
            .collect();
        for k in keys {
            self.open
                .remove(&k)
                .expect("listed above")
                .op
                .finish(Outcome::Closed);
        }
        for q in self.sent.values_mut() {
            for o in std::mem::take(q) {
                if gone(o.session) {
                    o.op.finish(Outcome::Closed);
                } else {
                    q.push_back(o);
                }
            }
        }
    }
}

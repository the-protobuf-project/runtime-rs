//! The fold of the events of one end into records.

use std::collections::{HashMap, VecDeque};

use super::record::{CallRecord, Moment, RecordKind};
use crate::core::{TraceCode, TraceEvent};
use crate::wire::kind;

type CallSlot = (u8, u32, u16);
type PubSlot = (u8, u8, bool, u8);

/// Folds the events of one link into one [`CallRecord`] for each call and each publish. Feed it
/// every event of the link in order; a record is finished by its DONE (a publish received, which
/// has none, by the end of its handler) and moves to [`Recorder::take_finished`].
///
/// Events of the groups ITEMS, PACKETS and SESSION are not folded, and nor are the events of a
/// CANCEL that follow the DONE of its call: the call's record is complete by then.
#[derive(Default)]
pub struct Recorder {
    calls: HashMap<CallSlot, CallRecord>,
    starting: HashMap<(u8, bool), VecDeque<CallRecord>>,
    pubs: HashMap<PubSlot, CallRecord>,
    finished: Vec<CallRecord>,
}

impl Recorder {
    /// An empty recorder.
    pub fn new() -> Self {
        Self::default()
    }

    /// How many records are still open.
    pub fn in_flight(&self) -> usize {
        self.calls.len()
            + self.pubs.len()
            + self.starting.values().map(VecDeque::len).sum::<usize>()
    }

    /// Hands over the records that finished since the last call, in the order they finished.
    pub fn take_finished(&mut self) -> Vec<CallRecord> {
        std::mem::take(&mut self.finished)
    }

    /// Folds one event.
    pub fn on_event(&mut self, e: &TraceEvent) {
        let call_kinds = [kind::REQUEST, kind::REPLY, kind::CANCEL];
        let message =
            (TraceCode::Start.number()..=TraceCode::Done.number()).contains(&e.code.number());
        if !message || e.channel == 0 {
            return;
        }
        if e.kind == kind::PUBLISH {
            self.publish(e);
        } else if call_kinds.contains(&e.kind) {
            self.call(e);
        }
    }

    fn fresh(e: &TraceEvent, k: RecordKind) -> CallRecord {
        CallRecord {
            kind: k,
            side: e.side,
            session: (e.my_nonce, e.peer_nonce),
            call_id: e.call_id,
            channel: e.channel,
            id: e.id,
            seq: None,
            moments: Vec::new(),
            status: 0,
            retransmits: 0,
        }
    }

    fn call(&mut self, e: &TraceEvent) {
        let caller = if e.side == 0 {
            e.my_nonce
        } else {
            e.peer_nonce
        };
        let slot = (e.side, caller, e.call_id);
        let opens = matches!(e.code, TraceCode::Start | TraceCode::In) && e.kind == kind::REQUEST;
        if opens && !self.calls.contains_key(&slot) {
            self.calls.insert(slot, Self::fresh(e, RecordKind::Call));
        }
        let Some(r) = self.calls.get_mut(&slot) else {
            return;
        };
        if r.id == 0 {
            r.id = e.id;
        }
        r.moments.push(Moment::from(e));
        if e.code == TraceCode::Done {
            (r.status, r.retransmits) = (e.status, e.aux);
            let r = self.calls.remove(&slot).expect("the record was just found");
            self.finished.push(r);
        }
    }

    fn publish(&mut self, e: &TraceEvent) {
        let slot = (e.side, e.channel, e.ack_req, e.seq);
        let mut r = match e.code {
            TraceCode::Start => {
                let q = self.starting.entry((e.channel, e.ack_req)).or_default();
                q.push_back(Self::fresh(e, RecordKind::Publish));
                q.back_mut()
                    .expect("just pushed")
                    .moments
                    .push(Moment::from(e));
                return;
            }
            TraceCode::FirstOut if e.side == 0 => {
                let Some(mut r) = self
                    .starting
                    .get_mut(&(e.channel, e.ack_req))
                    .and_then(VecDeque::pop_front)
                else {
                    return;
                };
                r.seq = Some((e.seq, e.ack_req));
                r
            }
            TraceCode::In => {
                let mut r = Self::fresh(e, RecordKind::Publish);
                r.seq = Some((e.seq, e.ack_req));
                r
            }
            _ => match self.pubs.remove(&slot) {
                Some(r) => r,
                None => return,
            },
        };
        r.moments.push(Moment::from(e));
        let ended = e.code == TraceCode::Done || (e.code == TraceCode::HandlerEnd && e.side == 1);
        if ended {
            (r.status, r.retransmits) = (e.status, e.aux);
            self.finished.push(r);
        } else {
            self.pubs.insert(slot, r);
        }
    }
}

//! Running the queued sends in the core.

use tokio::time::Instant;

use super::actor::{Actor, Waiter};
use super::lanes::{Queued, Try, Why};
use super::op::{Body, Fin, Op};
use super::{LinkError, MAX_DEADLINE};
use crate::core::Side;
use crate::error::{Error, Status};
use crate::transport::Transport;

/// What running a send in the core came to.
enum Outcome {
    /// The core took it; the call id of a call, else 0.
    Done(u32),
    Refused(Error),
    /// The deadline of a call passed before the core took it.
    Expired,
    /// A reply whose call ended while it waited: nothing to send.
    Silent,
}

/// The time left until `until`, rounded up to a millisecond and held to the wire's range.
fn remaining_ms(until: Instant) -> u32 {
    let left = until.saturating_duration_since(Instant::now());
    let ms = left.as_micros().div_ceil(1000);
    ms.min(MAX_DEADLINE.as_millis()) as u32
}

fn wrap(r: Result<(), Error>) -> Outcome {
    r.map_or_else(Outcome::Refused, |()| Outcome::Done(0))
}

impl<T: Transport> Actor<T> {
    /// Offers the queued sends to the core, in order, by the rule of spec 7.7.
    pub(super) fn retry(&mut self, now: u64) {
        if self.lanes.len() == 0 {
            return;
        }
        let mut lanes = std::mem::take(&mut self.lanes);
        lanes.retry(|o| self.exec(o, now));
        self.lanes = lanes;
    }

    fn exec(&mut self, o: Op, now: u64) -> Try<Op> {
        let out = self.run_core(&o, now);
        match out {
            Outcome::Refused(Error::WouldBlock) => {
                let why = if self.lacks_credit(&o) {
                    Why::NoCredit
                } else {
                    Why::Blocked
                };
                return Try::Back(o, why);
            }
            Outcome::Refused(Error::NotOpen) if o.is_reply() => {
                return Try::Back(o, Why::Parked);
            }
            _ => {}
        }
        if o.is_reply() && !matches!(out, Outcome::Done(_)) {
            self.served.remove(&o.id);
        }
        match out {
            Outcome::Done(call_id) => self.accepted(o, call_id, now),
            Outcome::Refused(e) => o.fail(e.into()),
            Outcome::Expired => o.fail(LinkError::Status(Status::DEADLINE_EXCEEDED)),
            Outcome::Silent => {}
        }
        Try::Taken
    }

    /// True when an ITEM or RITEM was refused for want of credit: only a grant of the
    /// peer frees it, so it must hold the later sends of its call and no other.
    fn lacks_credit(&self, o: &Op) -> bool {
        match (&o.body, o.stream()) {
            (Body::Item { .. } | Body::RItem { .. }, Some((callee, id))) => {
                let side = if callee { Side::Callee } else { Side::Caller };
                !self.core.has_credit(side, id)
            }
            _ => false,
        }
    }

    fn run_core(&mut self, o: &Op, now: u64) -> Outcome {
        match &o.body {
            Body::Publish { ack, .. } => {
                wrap(self.core.publish(o.channel, o.id, *ack, &o.payload, now))
            }
            Body::Call { until, fin, .. } => {
                let ms = remaining_ms(*until);
                if ms == 0 {
                    Outcome::Expired
                } else if matches!(fin, Fin::Stream { .. }) && !self.core.peer().streaming_used {
                    Outcome::Refused(Error::Unsupported)
                } else {
                    match self.core.call(o.channel, o.id, ms, &o.payload, now) {
                        Ok(id) => Outcome::Done(id),
                        Err(e) => Outcome::Refused(e),
                    }
                }
            }
            Body::Reply { status } => self.run_reply(o, *status, now),
            Body::Item { .. } => wrap(self.core.item(o.id, &o.payload, now)),
            Body::End { .. } => wrap(self.core.end(o.id, now)),
            Body::RItem { .. } => wrap(self.core.ritem(o.id, &o.payload, now)),
        }
    }

    /// A reply carries the status of a failed stream message instead of its own, and
    /// becomes INTERNAL when the response is too large to send.
    fn run_reply(&mut self, o: &Op, status: u32, now: u64) -> Outcome {
        let Some(sc) = self.served.get(&o.id) else {
            return Outcome::Silent;
        };
        let (status, payload) = match sc.failure {
            Some(s) => (u32::from(s.0), &[][..]),
            None => (status, &o.payload[..]),
        };
        #[cfg(feature = "trace")]
        if let Some(t) = o.handler.take() {
            self.trace_edges(o.channel, o.id, status, t);
        }
        let mut r = self.core.reply(o.id, status, payload, now);
        if r == Err(Error::TooLarge) && !payload.is_empty() {
            r = self
                .core
                .reply(o.id, u32::from(Status::INTERNAL.0), &[], now);
        }
        match r {
            Ok(()) => Outcome::Done(0),
            Err(Error::NotFound) => Outcome::Silent,
            Err(e) => Outcome::Refused(e),
        }
    }

    /// Records a send that the core took, and tells whoever waits for it.
    fn accepted(&mut self, o: Op, call_id: u32, now: u64) {
        let Op {
            channel, id, body, ..
        } = o;
        match body {
            Body::Publish { ack: true, done } => self.acks.push((channel, done)),
            Body::Publish { done, .. }
            | Body::Item { done }
            | Body::End { done }
            | Body::RItem { done } => drop(done.send(Ok(()))),
            Body::Call { started, fin, .. } => {
                match fin {
                    Fin::Unary(done) => drop(self.waiters.insert(call_id, Waiter::Unary(done))),
                    Fin::Stream { items, fin } => {
                        self.waiters.insert(call_id, Waiter::Stream(fin));
                        self.core.listener().items.insert(call_id, items);
                    }
                }
                if started.send(Ok(call_id)).is_err() {
                    self.cancel(call_id, now); // its caller gave up while it waited
                }
            }
            Body::Reply { .. } => drop(self.served.remove(&id)),
        }
    }

    /// Cancels an issued call: what waits on it ends with CANCELLED, once (spec 7.4).
    pub(super) fn cancel(&mut self, id: u32, now: u64) {
        if let Some(Waiter::Stream(fin)) = self.waiters.remove(&id) {
            fin.send_replace(Some(Err(Status::CANCELLED)));
        }
        self.core.listener().items.remove(&id);
        let _ = self.core.cancel(id, now);
        let own = |o: &Op| matches!(o.body, Body::Item { .. } | Body::End { .. }) && o.id == id;
        for o in self.lanes.take_where(own) {
            o.fail(LinkError::Status(Status::CANCELLED));
        }
    }
}

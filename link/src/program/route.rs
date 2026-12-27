//! What the task does with what the core reported: results, requests and flow events.

use std::sync::Arc;

use tokio::sync::{mpsc, watch};

use super::LinkError;
use super::actor::{Actor, ServedCall, Waiter};
use super::cmd::Cmd;
use super::hub::{Pending, Ready};
use super::op::{Body, Op};
use super::registry::Route;
use super::served::{Over, Phase, Served};
use crate::core::{Event, EventCode};
use crate::error::Status;
use crate::transport::Transport;

impl<T: Transport> Actor<T> {
    /// Hands out what the core reported: requests to their handlers, flow events to the
    /// calls they end, results to their callers, and the state to whoever watches it.
    pub(super) fn route(&mut self) {
        let hub = self.core.listener();
        let ready = std::mem::take(&mut hub.ready);
        let pending = std::mem::take(&mut hub.pending);
        let seen = std::mem::take(&mut hub.seen);
        for p in pending {
            self.start_served(p);
        }
        for e in seen {
            self.on_flow(e);
        }
        for r in ready {
            self.finish_call(r);
        }
        let state = self.core.state();
        self.state.send_if_modified(|s| {
            let changed = s.state != state;
            s.state = state;
            changed
        });
    }

    fn on_flow(&mut self, e: Event) {
        let id = e.arg as u32;
        match e.code {
            EventCode::Open => self.lanes.unpark(),
            EventCode::Lost => {
                for o in self.lanes.take_where(|_| true) {
                    o.fail(LinkError::Status(Status::UNAVAILABLE));
                }
                let ids: Vec<u32> = self.served.keys().copied().collect();
                ids.into_iter()
                    .for_each(|id| self.end_served(id, Over::Status(Status::UNAVAILABLE)));
            }
            EventCode::CallCancelled => self.end_served(id, Over::Status(Status::CANCELLED)),
            EventCode::CallExpired => self.end_served(id, Over::Status(Status::DEADLINE_EXCEEDED)),
            EventCode::RequestEnd => self.request_end(id),
            EventCode::StreamFailed => self.stream_failed(id, Status(e.arg2 as u8)),
            _ => {}
        }
    }

    /// Ends a served call for a reason its handler sees; no reply goes.
    fn end_served(&mut self, id: u32, over: Over) {
        if let Some(sc) = self.served.remove(&id) {
            sc.phase.send_replace(Phase::Over(over)); // before the queue closes: readers look here
        }
        self.core.listener().served_items.remove(&id);
        drop(
            self.lanes
                .take_where(|o| matches!(o.body, Body::Reply { .. }) && o.id == id),
        );
    }

    /// The request stream of a served call ended with its END.
    fn request_end(&mut self, id: u32) {
        if let Some(sc) = self.served.get(&id) {
            sc.phase.send_if_modified(|p| {
                let first = *p == Phase::Running;
                if first {
                    *p = Phase::RequestEnded;
                }
                first
            });
        }
        self.core.listener().served_items.remove(&id);
    }

    /// An RITEM or GRANT the peer refused after every resend (spec 7.7): the handler is
    /// told, the RITEMs that wait are refused so that none goes out behind the one that
    /// failed and leaves a gap, and the REPLY will carry the status.
    fn stream_failed(&mut self, id: u32, s: Status) {
        let Some(sc) = self.served.get_mut(&id) else {
            return;
        };
        sc.failure.get_or_insert(s);
        sc.phase.send_replace(Phase::Over(Over::Status(s)));
        self.core.listener().served_items.remove(&id);
        let own = |o: &Op| matches!(o.body, Body::RItem { .. }) && o.id == id;
        for o in self.lanes.take_where(own) {
            o.fail(LinkError::Status(s));
        }
    }

    /// Starts the handler of a request on a task of its own.
    fn start_served(&mut self, p: Pending) {
        let (phase, phase_rx) = watch::channel(Phase::Running);
        self.served.insert(
            p.call_id,
            ServedCall {
                phase,
                failure: None,
            },
        );
        let Some(tx) = self.weak.upgrade() else {
            return;
        };
        let (call_id, channel) = (p.call_id, p.channel);
        let request = p.payload;
        match (p.route, p.items) {
            (Route::Stream(h), Some(items)) => {
                let served = Arc::new(Served {
                    request,
                    deadline: std::time::Duration::from_millis(u64::from(p.deadline_ms)),
                    call_id,
                    channel,
                    tx: tx.clone(),
                    items: tokio::sync::Mutex::new(items),
                    phase: phase_rx,
                });
                reply_when_done(tx, channel, call_id, async move { h.handle(served).await });
            }
            (Route::Unary(h), _) => {
                reply_when_done(tx, channel, call_id, async move { h.handle(request).await });
            }
            (Route::Stream(_), None) => {}
        }
    }

    /// Ends the call or acknowledged publish that the core reported.
    fn finish_call(&mut self, r: super::hub::Ready) {
        let Ready {
            call_id,
            channel,
            status,
            payload,
        } = r;
        let ok = status.0 == 0;
        if call_id == 0 {
            if let Some(i) = self.acks.iter().position(|(c, _)| *c == channel) {
                let (_, tx) = self.acks.remove(i);
                let _ = tx.send(if ok {
                    Ok(())
                } else {
                    Err(LinkError::Status(status))
                });
            }
            return;
        }
        let done = if ok { Ok(payload) } else { Err(status) };
        match self.waiters.remove(&call_id) {
            Some(Waiter::Unary(tx)) => drop(tx.send(done)),
            Some(Waiter::Stream(fin)) => {
                fin.send_replace(Some(done)); // before the queue closes: readers look here
                self.core.listener().items.remove(&call_id);
            }
            None => {}
        }
    }
}

/// Runs a handler on its own task and sends its result as the REPLY. A panic is INTERNAL,
/// as is an error that is OK or above 16.
fn reply_when_done(
    tx: mpsc::UnboundedSender<Cmd>,
    channel: usize,
    call_id: u32,
    fut: impl std::future::Future<Output = Result<Vec<u8>, Status>> + Send + 'static,
) {
    tokio::spawn(async move {
        let (status, payload) = match tokio::spawn(fut).await {
            Ok(Ok(p)) => (0, p),
            Ok(Err(Status(s))) if (1..=16).contains(&s) => (u32::from(s), Vec::new()),
            _ => (u32::from(Status::INTERNAL.0), Vec::new()),
        };
        let op = Op::new(channel, call_id, payload, Body::Reply { status });
        let _ = tx.send(Cmd::Op(op));
    });
}

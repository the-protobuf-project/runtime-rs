//! The handle: sends commands to the task and reads what the task shares.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::{Instant, timeout_at};

use super::cmd::Cmd;
use super::op::{Body, Fin, Op};
use super::registry::Registry;
use super::registry::{Route, lock};
use super::{
    DEFAULT_DEADLINE, Handler, Link, LinkError, MAX_DEADLINE, Method, Snapshot, Stop, Stream,
    StreamHandler, Subscription, Topic,
};
use crate::core::{Counters, Event, PeerInfo, State};
use crate::error::{Error, Status};

/// The handle of a link that runs on its own task.
pub struct Session {
    pub(super) tx: mpsc::UnboundedSender<Cmd>,
    pub(super) reg: Arc<Mutex<Registry>>,
    pub(super) state: watch::Receiver<Snapshot>,
    pub(super) events: broadcast::Sender<Event>,
    /// The stream window of this side: the size of the queue of a stream's items.
    pub(super) window: usize,
}

/// Cancels a call whose future was dropped before it ended.
struct CancelOnDrop<'a> {
    tx: &'a mpsc::UnboundedSender<Cmd>,
    id: u32,
    armed: bool,
}

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.tx.send(Cmd::Cancel(self.id));
        }
    }
}

/// The end of the deadline of a call that starts now.
fn deadline_at(d: Duration) -> Instant {
    let d = if d.is_zero() {
        DEFAULT_DEADLINE
    } else {
        d.min(MAX_DEADLINE)
    };
    Instant::now() + d
}

impl Session {
    fn send(&self, c: Cmd) -> Result<(), LinkError> {
        self.tx.send(c).map_err(|_| LinkError::Closed)
    }

    async fn ask<R>(&self, make: impl FnOnce(oneshot::Sender<R>) -> Cmd) -> Result<R, LinkError> {
        let (tx, rx) = oneshot::channel();
        self.send(make(tx))?;
        rx.await.map_err(|_| LinkError::Closed)
    }

    /// Posts a call and waits until the core took its REQUEST, or the deadline passed
    /// while it waited (dropping the receiver takes it out of the queue).
    async fn start_call(&self, m: Method, request: &[u8], fin: Fin) -> Result<u32, LinkError> {
        let until = deadline_at(m.deadline);
        let (started, rx) = oneshot::channel();
        let body = Body::Call {
            until,
            started,
            fin,
        };
        self.send(Cmd::Op(Op::new(m.channel, m.id, request.to_vec(), body)))?;
        match timeout_at(until, rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(LinkError::Closed),
            Err(_) => Err(LinkError::Status(Status::DEADLINE_EXCEEDED)),
        }
    }
}

#[async_trait]
impl Link for Session {
    async fn publish(&self, t: Topic, payload: &[u8]) -> Result<(), LinkError> {
        let body = |done| Body::Publish {
            ack: t.acknowledged,
            done,
        };
        let (done, rx) = oneshot::channel();
        let op = Op::new(t.channel, t.id, payload.to_vec(), body(done));
        self.send(Cmd::Op(op))?;
        rx.await.map_err(|_| LinkError::Closed)?
    }

    fn subscribe(&self, t: Topic) -> Result<Subscription, LinkError> {
        lock(&self.reg).subscribe((t.channel, t.id))
    }

    async fn call(&self, m: Method, request: &[u8]) -> Result<Vec<u8>, LinkError> {
        let (done, done_rx) = oneshot::channel();
        let id = self.start_call(m, request, Fin::Unary(done)).await?;
        let mut guard = CancelOnDrop {
            tx: &self.tx,
            id,
            armed: true,
        };
        let r = done_rx.await;
        guard.armed = false;
        match r {
            Ok(Ok(payload)) => Ok(payload),
            Ok(Err(s)) => Err(LinkError::Status(s)),
            Err(_) => Err(LinkError::Closed),
        }
    }

    fn serve(&self, m: Method, h: Arc<dyn Handler>) -> Result<Stop, LinkError> {
        let key = (m.channel, m.id);
        lock(&self.reg).serve(key, Route::Unary(h))?;
        Ok(Stop::new(self.reg.clone(), key))
    }

    async fn open_stream(&self, m: Method, request: &[u8]) -> Result<Stream, LinkError> {
        if self.window == 0 {
            return Err(LinkError::Core(Error::Unsupported));
        }
        let (items, items_rx) = mpsc::channel(self.window);
        let (fin, fin_rx) = watch::channel(None);
        let id = self
            .start_call(m, request, Fin::Stream { items, fin })
            .await?;
        Ok(Stream::new(
            self.tx.clone(),
            id,
            m.channel,
            items_rx,
            fin_rx,
        ))
    }

    fn serve_stream(&self, m: Method, h: Arc<dyn StreamHandler>) -> Result<Stop, LinkError> {
        let key = (m.channel, m.id);
        lock(&self.reg).serve(key, Route::Stream(h))?;
        Ok(Stop::new(self.reg.clone(), key))
    }

    fn state(&self) -> State {
        self.state.borrow().state
    }

    async fn wait_open(&self) -> Result<(), LinkError> {
        let mut rx = self.state.clone();
        let s = rx
            .wait_for(|s| s.state == State::Open || s.ended)
            .await
            .map_err(|_| LinkError::Closed)?;
        if s.state == State::Open && !s.ended {
            Ok(())
        } else {
            Err(LinkError::Closed)
        }
    }

    fn events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    async fn info(&self) -> Result<PeerInfo, LinkError> {
        self.ask(Cmd::Info).await
    }

    async fn counters(&self) -> Result<Counters, LinkError> {
        self.ask(Cmd::Counters).await
    }

    async fn dump(&self) -> String {
        self.ask(Cmd::Dump)
            .await
            .unwrap_or_else(|_| String::from("closed"))
    }

    async fn close(&self) -> Result<(), LinkError> {
        let _ = self.ask(Cmd::Close).await;
        Ok(())
    }
}

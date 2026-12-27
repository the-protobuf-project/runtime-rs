//! The handle: sends commands to the task and reads what the task shares.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{broadcast, mpsc, oneshot, watch};

use super::cmd::Cmd;
use super::registry::{Registry, lock};
use super::{
    DEFAULT_DEADLINE, Handler, Link, LinkError, MAX_DEADLINE, Method, Snapshot, Stop, Subscription,
    Topic,
};
use crate::core::{Counters, Event, PeerInfo, State};
use crate::error::Status;

/// The handle of a link that runs on its own task.
pub struct Session {
    pub(super) tx: mpsc::UnboundedSender<Cmd>,
    pub(super) reg: Arc<Mutex<Registry>>,
    pub(super) state: watch::Receiver<Snapshot>,
    pub(super) events: broadcast::Sender<Event>,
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

impl Session {
    fn send(&self, c: Cmd) -> Result<(), LinkError> {
        self.tx.send(c).map_err(|_| LinkError::Closed)
    }

    async fn ask<R>(&self, make: impl FnOnce(oneshot::Sender<R>) -> Cmd) -> Result<R, LinkError> {
        let (tx, rx) = oneshot::channel();
        self.send(make(tx))?;
        rx.await.map_err(|_| LinkError::Closed)
    }
}

fn deadline_ms(d: Duration) -> u32 {
    let d = if d.is_zero() {
        DEFAULT_DEADLINE
    } else {
        d.min(MAX_DEADLINE)
    };
    d.as_millis().max(1) as u32
}

#[async_trait]
impl Link for Session {
    async fn publish(&self, t: Topic, payload: &[u8]) -> Result<(), LinkError> {
        self.ask(|done| Cmd::Publish {
            channel: t.channel,
            id: t.id,
            acknowledged: t.acknowledged,
            payload: payload.to_vec(),
            done,
        })
        .await?
    }

    fn subscribe(&self, t: Topic) -> Result<Subscription, LinkError> {
        lock(&self.reg).subscribe((t.channel, t.id))
    }

    async fn call(&self, m: Method, request: &[u8]) -> Result<Vec<u8>, LinkError> {
        let (started, started_rx) = oneshot::channel();
        let (done, done_rx) = oneshot::channel();
        self.send(Cmd::Call {
            channel: m.channel,
            id: m.id,
            deadline_ms: deadline_ms(m.deadline),
            payload: request.to_vec(),
            started,
            done,
        })?;
        let id = started_rx.await.map_err(|_| LinkError::Closed)??;
        let mut guard = CancelOnDrop {
            tx: &self.tx,
            id,
            armed: true,
        };
        let r = done_rx.await;
        guard.armed = false;
        match r {
            Ok(Ok(payload)) => Ok(payload),
            Ok(Err(Status(s))) => Err(LinkError::Status(Status(s))),
            Err(_) => Err(LinkError::Closed),
        }
    }

    fn serve(&self, m: Method, h: Arc<dyn Handler>) -> Result<Stop, LinkError> {
        let key = (m.channel, m.id);
        lock(&self.reg).serve(key, h)?;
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

    async fn close(&self) -> Result<(), LinkError> {
        let _ = self.ask(Cmd::Close).await;
        Ok(())
    }
}

//! The task that drives one core and its transport.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep};

use super::cmd::{Cmd, Done};
use super::hub::Hub;
use super::lanes::Lanes;
use super::op::Op;
use super::registry::{Registry, lock};
use super::served::Phase;
use super::{LinkError, Snapshot};
use crate::core::{Core, State};
use crate::error::Status;
use crate::transport::{Event, Transport};

/// What woke the task.
enum Input {
    Transport(Option<Event>),
    Command(Option<Cmd>),
    Timer,
}

/// Who waits for the end of a call this side issued.
pub(super) enum Waiter {
    Unary(oneshot::Sender<Done>),
    Stream(watch::Sender<Option<Done>>),
}

/// A call this side serves, while its handler runs.
pub(super) struct ServedCall {
    pub(super) phase: watch::Sender<Phase>,
    /// Why a message of the call failed for the peer (STREAM_FAILED): the REPLY carries it.
    pub(super) failure: Option<Status>,
}

/// The task: owns the core, the transport and everything a call waits on.
pub(super) struct Actor<T> {
    pub(super) core: Core<Hub>,
    pub(super) t: T,
    pub(super) rx: mpsc::UnboundedReceiver<Cmd>,
    pub(super) weak: mpsc::WeakUnboundedSender<Cmd>,
    pub(super) own: bool,
    pub(super) start: Instant,
    pub(super) state: watch::Sender<Snapshot>,
    pub(super) waiters: HashMap<u32, Waiter>,
    pub(super) served: HashMap<u32, ServedCall>,
    pub(super) acks: Vec<(usize, oneshot::Sender<Result<(), LinkError>>)>,
    /// The sends the core refused for now, in order (spec 7.7, queued sends and credit).
    pub(super) lanes: Lanes<Op>,
    pub(super) buf: Vec<u8>,
    pub(super) reg: Arc<Mutex<Registry>>,
}

impl<T: Transport> Actor<T> {
    pub(super) fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }

    /// Runs until the transport ends, the last handle is dropped, or `close`.
    pub(super) async fn run(mut self) {
        let mut closer = None;
        loop {
            let now = self.now();
            let wait = self
                .core
                .next_deadline()
                .map_or(60_000, |d| d.saturating_sub(now).min(60_000));
            let input = tokio::select! {
                ev = self.t.recv() => Input::Transport(ev),
                c = self.rx.recv() => Input::Command(c),
                () = sleep(Duration::from_millis(wait)) => Input::Timer,
            };
            let now = self.now();
            match input {
                Input::Transport(None) | Input::Command(None) => break,
                Input::Transport(Some(ev)) => self.on_event(ev, now),
                Input::Timer => {
                    let _ = self.core.tick(now);
                }
                Input::Command(Some(Cmd::Close(done))) => {
                    let _ = self.core.close(0, now);
                    closer = Some(done);
                    let _ = self.pump(now).await;
                    break;
                }
                Input::Command(Some(c)) => self.on_command(c, now),
            }
            if self.settle(now).await.is_err() {
                break;
            }
        }
        if self.own {
            let _ = self.t.close().await;
        }
        self.finish();
        if let Some(done) = closer {
            let _ = done.send(());
        }
    }

    fn on_event(&mut self, ev: Event, now: u64) {
        let _ = match ev {
            Event::Up { .. } => {
                let nonce = self.core.listener().nonce_value();
                self.core.transport_up(nonce, now)
            }
            Event::Down(_) => self.core.transport_down(now),
            Event::UnitSize(n) => self.core.set_mtu(n, now),
            Event::Received(d) => self.core.receive(&d, now),
        };
    }

    /// Routes what the core reported, tries the sends that wait, and sends what the core
    /// has, until a step leaves nothing to route.
    async fn settle(&mut self, now: u64) -> Result<(), ()> {
        loop {
            self.route();
            self.retry(now);
            self.pump(now).await?;
            if !self.core.listener().dirty() {
                return Ok(());
            }
        }
    }

    /// Sends what the core has to send.
    async fn pump(&mut self, now: u64) -> Result<(), ()> {
        while let Ok(Some(n)) = self.core.poll_send(&mut self.buf, now) {
            self.t.send(&self.buf[..n]).await.map_err(|_| ())?;
        }
        Ok(())
    }

    /// Fails everything that waits and tells the handles the link has ended.
    fn finish(&mut self) {
        lock(&self.reg).close();
        for o in self.lanes.take_where(|_| true) {
            o.fail(LinkError::Closed);
        }
        self.waiters.clear();
        for (_, sc) in self.served.drain() {
            sc.phase
                .send_replace(Phase::Over(super::served::Over::Closed));
        }
        let hub = self.core.listener();
        hub.items.clear();
        hub.served_items.clear();
        self.acks.clear();
        self.state.send_replace(Snapshot {
            state: State::Closed,
            ended: true,
        });
    }
}

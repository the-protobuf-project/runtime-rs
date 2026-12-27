//! The task that drives one core and its transport.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep};

use super::cmd::{Cmd, Done};
use super::hub::{Hub, Ready};
use super::registry::{Registry, lock};
use super::{LinkError, Snapshot};
use crate::core::{Core, State};
use crate::transport::{Event, Transport};

/// What woke the task.
enum Input {
    Transport(Option<Event>),
    Command(Option<Cmd>),
    Timer,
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
    pub(super) waiters: HashMap<u32, oneshot::Sender<Done>>,
    pub(super) acks: Vec<(usize, oneshot::Sender<Result<(), LinkError>>)>,
    /// Publishes and calls the core refused with WOULD_BLOCK, in order, until the core can take them.
    pub(super) parked: VecDeque<Cmd>,
    pub(super) buf: Vec<u8>,
    pub(super) reg: Arc<Mutex<Registry>>,
}

impl<T: Transport> Actor<T> {
    fn now(&self) -> u64 {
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
            self.retry_parked(now);
            if self.pump(now).await.is_err() {
                break;
            }
            self.route();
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

    /// Sends what the core has to send.
    async fn pump(&mut self, now: u64) -> Result<(), ()> {
        while let Ok(Some(n)) = self.core.poll_send(&mut self.buf, now) {
            self.t.send(&self.buf[..n]).await.map_err(|_| ())?;
        }
        Ok(())
    }

    /// Hands out what the core reported: results to their callers, requests to
    /// their handlers, and the state to whoever watches it.
    fn route(&mut self) {
        for r in std::mem::take(&mut self.core.listener().ready) {
            self.finish_call(r);
        }
        for p in std::mem::take(&mut self.core.listener().pending) {
            let Some(tx) = self.weak.upgrade() else {
                continue;
            };
            tokio::spawn(async move {
                let (status, payload) = match p.handler.handle(p.payload).await {
                    Ok(payload) => (0, payload),
                    Err(s) => (u32::from(s.0), Vec::new()),
                };
                let _ = tx.send(Cmd::Reply {
                    call_id: p.call_id,
                    status,
                    payload,
                });
            });
        }
        let state = self.core.state();
        self.state.send_if_modified(|s| {
            let changed = s.state != state;
            s.state = state;
            changed
        });
    }

    fn finish_call(&mut self, r: Ready) {
        let ok = r.status.0 == 0;
        if r.call_id == 0 {
            if let Some(i) = self.acks.iter().position(|(c, _)| *c == r.channel) {
                let (_, tx) = self.acks.remove(i);
                let _ = tx.send(if ok {
                    Ok(())
                } else {
                    Err(LinkError::Status(r.status))
                });
            }
        } else if let Some(tx) = self.waiters.remove(&r.call_id) {
            let _ = tx.send(if ok { Ok(r.payload) } else { Err(r.status) });
        }
    }

    /// Fails everything that waits and tells the handles the link has ended.
    fn finish(&mut self) {
        lock(&self.reg).close();
        self.waiters.clear();
        self.parked.clear();
        self.acks.clear();
        self.state.send_replace(Snapshot {
            state: State::Closed,
            ended: true,
        });
    }
}

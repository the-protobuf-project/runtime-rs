//! The client of a program: it dials, keeps the connection with the wait of spec 4.7 between attempts and gives
//! the ports (one for each device) what happens to it. A device has one port, a host one for each device it hears.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use super::codes::TAKEN_OVER;
use super::connect::dial;
use super::port::{Mqtt, Msg};
use super::pump::{self, Ended};
use super::topic::{Direction, topic_name};
use super::{Event, Options};

/// What the hub shares with its ports, under one lock that is never held across an await.
pub(super) struct State {
    pub(super) cur: Option<Arc<super::conn::Conn>>,
    pub(super) ports: HashMap<String, (u64, mpsc::UnboundedSender<Msg>)>,
    pub(super) closed: bool,
}

/// One MQTT client of this program.
pub(crate) struct Hub {
    pub(super) o: Options,
    /// The device_id of a device; none for a host.
    pub(super) device: Option<String>,
    pub(super) client_id: String,
    /// A device: the to-device topic it subscribes to.
    pub(super) in_topic: String,
    pub(super) st: Mutex<State>,
    pub(super) stop: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
    conns: AtomicU64,
    pub(super) ports: AtomicU64,
    /// Ports started from received topics that are not closed.
    pub(super) started: AtomicUsize,
    /// A host: where a link that was started by a received unit goes.
    pub(super) accept: Option<mpsc::Sender<(String, Mqtt)>>,
}

impl Hub {
    pub(super) fn new(
        o: Options,
        device: Option<String>,
        accept: Option<mpsc::Sender<(String, Mqtt)>>,
    ) -> Result<Arc<Self>, super::MqttError> {
        let client_id = match (&o.client_id, &device) {
            (Some(c), _) => c.clone(),
            (None, Some(d)) => d.clone(),
            (None, None) => format!(
                "tpp-link-host-{:012x}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(1, |d| d.as_nanos() as u64 & 0xFFFF_FFFF_FFFF)
            ),
        };
        let in_topic = match &device {
            Some(d) => topic_name(&o.prefix, d, Direction::ToDevice)?,
            None => String::new(),
        };
        let state = State {
            cur: None,
            ports: HashMap::new(),
            closed: false,
        };
        Ok(Arc::new(Self {
            o,
            device,
            client_id,
            in_topic,
            st: Mutex::new(state),
            stop: watch::channel(false).0,
            task: Mutex::new(None),
            conns: AtomicU64::new(0),
            ports: AtomicU64::new(0),
            started: AtomicUsize::new(0),
            accept,
        }))
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Runs the connection loop on a task.
    pub(super) fn start(self: &Arc<Self>) {
        *self.task.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(tokio::spawn(self.clone().run()));
    }

    /// Ends the connection with a DISCONNECT and the loop, and waits for the task. Safe to call twice.
    pub(crate) async fn close(&self) {
        self.stop.send_replace(true);
        let task = self.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(t) = task {
            let _ = t.await;
        }
    }

    /// Tells the application.
    pub(super) fn emit(&self, e: Event) {
        if let Some(f) = &self.o.on_event {
            f(&e);
        }
    }

    /// The loop: connect, serve until the connection ends, connect again after the wait.
    async fn run(self: Arc<Self>) {
        let mut stop = self.stop.subscribe();
        let (mut wait, mut first) = (self.o.reconnect_min, true);
        loop {
            if !first && !sleep_or_stop(wait, &mut stop).await {
                break;
            }
            first = false;
            let id = self.conns.fetch_add(1, Relaxed);
            let dialed = tokio::select! {
                d = dial(&self, id) => d,
                () = stopped(&mut stop) => break,
            };
            let d = match dialed {
                Ok(d) => d,
                Err(r) => {
                    self.o.stats.refused.fetch_add(1, Relaxed);
                    let taken = r.code == Some(TAKEN_OVER);
                    self.emit(Event::Refused {
                        code: r.code,
                        cause: r.cause,
                    });
                    if taken {
                        // Two holders of one client identifier would take the connection from each other for ever.
                        self.emit(Event::TakenOver);
                        break;
                    }
                    wait = (wait * 2).min(self.o.reconnect_max);
                    continue;
                }
            };
            wait = self.o.reconnect_min;
            self.up(&d.conn);
            let mut serving = Box::pin(pump::run(&self, &d.conn, d.el, d.early));
            let ended = tokio::select! {
                e = &mut serving => e,
                () = stopped(&mut stop) => {
                    let _ = tokio::time::timeout(Duration::from_millis(500), d.conn.client().disconnect()).await;
                    tokio::time::timeout(Duration::from_secs(1), &mut serving).await.unwrap_or_else(|_| Ended::local())
                }
            };
            drop(serving);
            self.down(&d.conn, &ended);
            if ended.code == Some(TAKEN_OVER) {
                self.emit(Event::TakenOver);
                break;
            }
        }
        let mut st = self.lock();
        (st.closed, st.cur) = (true, None);
        st.ports.clear();
    }
}

/// Waits `d`; false when the hub is told to stop first.
async fn sleep_or_stop(d: Duration, stop: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        () = tokio::time::sleep(d) => true,
        () = stopped(stop) => false,
    }
}

/// Returns when the hub is told to stop.
async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|s| *s).await;
}

//! A device in memory: it keeps attempts, checks offers and images, and restarts.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use link::codec::Prost;
use link::memory::Wire;
use link::program::typed::publish_typed;
use link::program::using;
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout};
use updates::tpp::updates::v1 as pb;
use updates::{AttemptStatus, Reason, State, Table, Version, digest};

/// One attempt as the device holds it.
#[derive(Clone, Default)]
pub struct Held {
    pub status: AttemptStatus,
    pub body: Vec<u8>,
    pub slot: Vec<u8>,
}

/// What the device keeps; a test changes the first fields before it starts.
#[derive(Default)]
pub struct Memory {
    /// The one key, of any id.
    pub key: [u8; 32],
    pub running: Version,
    /// How many offers and uploads are answered BUSY first.
    pub busy_offers: u32,
    pub busy_uploads: u32,
    /// Uploads end without a byte kept.
    pub deaf: bool,
    /// The first restart falls back to the old image.
    pub drops_trial: bool,
    /// The newest last.
    pub log: Vec<Held>,
    pub starts: u32,
}

pub struct Device {
    memory: Mutex<Memory>,
    pub restart: Notify,
    events: mpsc::UnboundedSender<pb::PublishUpdateEventRequest>,
}

type Events = mpsc::UnboundedReceiver<pb::PublishUpdateEventRequest>;

impl Device {
    pub fn new(memory: Memory) -> (Arc<Self>, Events) {
        let (events, rx) = mpsc::unbounded_channel();
        let d = Self {
            memory: Mutex::new(memory),
            restart: Notify::new(),
            events,
        };
        (Arc::new(d), rx)
    }

    pub fn memory(&self) -> MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The latest attempt, or an idle one.
    pub fn latest(&self) -> Held {
        self.memory().log.last().cloned().unwrap_or_else(|| Held {
            status: AttemptStatus {
                state: State::IDLE,
                ..AttemptStatus::default()
            },
            ..Held::default()
        })
    }

    /// Serves the device on the second end of the wire, one link for each start, until it is dropped.
    pub async fn run(self: Arc<Self>, wire: Arc<Wire>, mut events: Events) {
        loop {
            if self.memory().starts > 0 {
                wire.cut(); // a start drops the connection
                wire.restore();
            }
            let l = using(wire.b(), super::rig::config()).unwrap();
            self.start();
            let stops = super::serve::serve(&self, &*l).unwrap();
            loop {
                tokio::select! {
                    Some(e) = events.recv() => {
                        let topic = Table::default().event;
                        let _ = timeout(Duration::from_secs(1), publish_typed(&*l, topic, &Prost, &e)).await;
                    }
                    () = self.restart.notified() => break,
                }
            }
            sleep(Duration::from_millis(20)).await; // the reply goes out first
            drop(stops);
            l.close().await.unwrap();
        }
    }

    /// What a device does when it starts: a slot marked for a trial runs, once.
    fn start(&self) {
        let mut m = self.memory();
        m.starts += 1;
        let Some(a) = m.log.last().map(|a| a.status.clone()) else {
            return;
        };
        match a.state {
            State::SWITCHING if !std::mem::take(&mut m.drops_trial) => {
                m.running = a.to;
                self.set(&mut m, a.id, State::TRIAL, Reason::NONE);
            }
            State::SWITCHING | State::TRIAL => {
                m.running = a.from;
                self.set(&mut m, a.id, State::ROLLED_BACK, Reason::TRIAL_RESET);
            }
            _ => {}
        }
    }

    /// Changes the state of an attempt and tells it.
    pub fn set(&self, m: &mut Memory, id: u32, state: State, reason: Reason) {
        let a = m.log.iter_mut().find(|a| a.status.id == id).unwrap();
        (a.status.state, a.status.reason) = (state, reason);
        let _ = self.events.send(pb::PublishUpdateEventRequest {
            attempt_id: id as i32,
            state: state.0.into(),
            reason: reason.0.into(),
            running_version: None,
        });
    }

    /// Ends a download: ready when the digest fits.
    pub fn verify(&self, m: &mut Memory) {
        let a = m.log.last().unwrap();
        let (id, want) = (a.status.id, a.status.image_digest);
        let (state, reason) = match digest(&a.slot[..]).unwrap().1 == want {
            true => (State::READY, Reason::NONE),
            false => (State::FAILED, Reason::DIGEST_MISMATCH),
        };
        self.set(m, id, state, reason);
    }
}

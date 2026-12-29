//! A host and a device at the two ends of a wire in memory.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::core::Config;
use link::memory::{Impairment, Wire, WireOptions};
use link::program::using;
use tokio::task::JoinHandle;
use updates::{
    Attempt, Ed25519Key, Host, Manifest, Outcome, Release, RunOptions, Signed, State, Version,
    digest,
};

use super::device::{Device, Memory};

pub const NEXT: Version = Version::new(1, 0, 0, 2);

pub fn config() -> Config {
    updates::config(Config {
        max_packet: 244,
        ..Config::default()
    })
}

/// Options with short pauses.
pub fn fast() -> RunOptions {
    RunOptions {
        poll: Duration::from_millis(20),
        ..RunOptions::default()
    }
}

pub fn key() -> Ed25519Key {
    Ed25519Key::from_seed(&[7; 32]).unwrap()
}

/// A signed release of `n` bytes.
pub fn release(n: usize, version: Version) -> (Release, Vec<u8>) {
    let image: Vec<u8> = (0..n).map(|i| (i * 7 + (i >> 8)) as u8).collect();
    let (image_size, image_digest) = digest(&image[..]).unwrap();
    let m = Manifest {
        image_size,
        image_digest,
        version,
        hardware: 1,
        ..Manifest::default()
    };
    let s = Signed::sign(&m, 1, &key()).unwrap();
    (Release::new(s, image.clone(), n as u64).unwrap(), image)
}

pub struct Rig {
    pub wire: Arc<Wire>,
    pub dev: Arc<Device>,
    pub host: Host,
    pub seen: Arc<Mutex<Vec<State>>>,
    task: JoinHandle<()>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Rig {
    pub fn new(adjust: impl FnOnce(&mut Memory)) -> Self {
        Self::over(Impairment::default(), adjust)
    }

    pub fn over(impairment: Impairment, adjust: impl FnOnce(&mut Memory)) -> Self {
        let wire = Arc::new(Wire::new(WireOptions {
            impairment,
            ..WireOptions::default()
        }));
        let mut m = Memory {
            key: key().public(),
            running: Version::new(1, 0, 0, 0),
            ..Memory::default()
        };
        adjust(&mut m);
        let (dev, events) = Device::new(m);
        let task = tokio::spawn(dev.clone().run(wire.clone(), events));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let states = seen.clone();
        let l = using(wire.a(), config()).unwrap();
        let host = updates::using(l).with_recorder(move |a: &Attempt| {
            let mut s = states.lock().unwrap();
            if a.state != State::UNKNOWN && s.last() != Some(&a.state) {
                s.push(a.state);
            }
        });
        Self {
            wire,
            dev,
            host,
            seen,
            task,
        }
    }

    /// Runs attempt `id` and checks the outcome.
    pub async fn run(&self, r: &Release, id: u32, o: &RunOptions, want: Outcome) -> Attempt {
        let run = tokio::time::timeout(Duration::from_secs(60), self.host.run(r, id, o));
        let a = run.await.expect("the run ends").unwrap();
        assert_eq!(a.outcome, Some(want), "{a:?}");
        a
    }

    /// Waits until the device holds more than `n` bytes.
    pub async fn holds(&self, n: usize) {
        while self.dev.latest().slot.len() <= n {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

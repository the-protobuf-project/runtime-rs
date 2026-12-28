//! The device of the starter, written on the generated code of the role device: a ring of the
//! last 60 readings, a reading published every interval, `ConfigureReporting` that sets the
//! interval and `ReplayReadings` that sends the ring, oldest first.
//!
//! It is the device of the C starter in Rust: the same bounds, the same answers and the same
//! lines (without the `device: ` that a program puts in front). A value outside the contract is
//! refused with INVALID_ARGUMENT and changes nothing; the limits themselves are accepted
//! ([`interval_of`] and [`count_of`] say which values those are).

mod limits;
mod serve;

#[allow(unused_imports)] // used by the tests of the starter, not by the example
pub use limits::{count_of, interval_of};

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::codec::Prost;
use link::core::Config;
use link::error::Error;
use link::program::{Link, LinkError, Stop};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

use super::dur::duration;
use super::generated::device::acme::thermo::v1::thermometer_link::Thermometer;
use super::generated::device::link_table as table;
use crate::acme::thermo::v1::{PublishReadingRequest, Reading};

/// The size of the ring: how many readings the device keeps.
const RING: usize = 60;
const DEFAULT_INTERVAL: Duration = Duration::from_millis(500);
/// The shortest interval of the contract.
const MIN_INTERVAL: Duration = Duration::from_millis(100);
/// The longest interval of the contract.
const MAX_INTERVAL: Duration = Duration::from_secs(60);
const RAMP_LOW: i32 = 1000;
const RAMP_HIGH: i32 = 14999;
/// The name of the service, in the lines of the device.
const SERVICE: &str = "acme.thermo.v1.Thermometer";

/// The settings of a device link: the table of the starter on the defaults of the runtime.
pub fn config() -> Config {
    table::config(Config::default())
}

struct State {
    ring: VecDeque<Reading>,
    next: i32,
    interval: Duration,
}

/// What the handlers and the publisher share.
struct Dev {
    state: Mutex<State>,
    changed: Notify,
    start: Instant,
    say: Box<dyn Fn(String) + Send + Sync>,
}

impl Dev {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Reads the sensor: the next point of the ramp and the uptime, kept in the ring.
    fn take(&self) -> Reading {
        let uptime = Some(duration(self.start.elapsed().as_millis() as i64));
        let mut s = self.lock();
        let r = Reading {
            centi_celsius: s.next,
            uptime,
        };
        s.next = if s.next >= RAMP_HIGH {
            RAMP_LOW
        } else {
            s.next + 1
        };
        if s.ring.len() == RING {
            s.ring.pop_front();
        }
        s.ring.push_back(r.clone());
        r
    }

    /// Copies of the last `n` readings, oldest first.
    fn last(&self, n: usize) -> Vec<Reading> {
        let s = self.lock();
        s.ring
            .iter()
            .skip(s.ring.len().saturating_sub(n))
            .cloned()
            .collect()
    }

    fn interval(&self) -> Duration {
        self.lock().interval
    }
}

/// One device on one link.
pub struct Device {
    svc: Thermometer<Prost>,
    dev: Arc<Dev>,
}

/// A device that serves and publishes; dropping it stops both.
#[must_use = "the device serves and publishes only while this is kept"]
pub struct Running {
    _stops: [Stop; 2],
    publisher: JoinHandle<()>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.publisher.abort();
    }
}

impl Device {
    /// A device on `link`, which must have been made with [`config`]. `say` gets the lines
    /// of the device.
    pub fn new(link: &Arc<dyn Link>, say: impl Fn(String) + Send + Sync + 'static) -> Self {
        let state = State {
            ring: VecDeque::new(),
            next: RAMP_LOW,
            interval: DEFAULT_INTERVAL,
        };
        let dev = Dev {
            state: Mutex::new(state),
            changed: Notify::new(),
            start: Instant::now(),
            say: Box::new(say),
        };
        Self {
            svc: Thermometer::using(link, Prost),
            dev: Arc::new(dev),
        }
    }

    /// Installs the two handlers and publishes a reading every interval.
    pub fn start(&self) -> Result<Running, LinkError> {
        let stops = self.serve()?;
        let dev = self.dev.clone();
        let publish = self.svc.publish_reading.clone();
        let publisher = tokio::spawn(async move {
            loop {
                tokio::select! {
                    // The new interval counts from the answer.
                    () = dev.changed.notified() => {}
                    () = sleep(dev.interval()) => {
                        let m = PublishReadingRequest { reading: Some(dev.take()) };
                        match publish.publish(&m).await {
                            Err(LinkError::Core(Error::NotOpen)) | Ok(()) => {}
                            Err(e) => (dev.say)(format!("{SERVICE}.PublishReading: {e}")),
                        }
                    }
                }
            }
        });
        Ok(Running {
            _stops: stops,
            publisher,
        })
    }
}

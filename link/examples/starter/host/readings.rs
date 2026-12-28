//! What the host got from the topic PublishReading.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::{Instant, sleep, timeout};

use super::TIMEOUT;
use crate::acme::thermo::v1::PublishReadingRequest;

/// The ramp of the device, in hundredths of a degree: from 10.00 up to 149.99, then 10.00 again.
pub(super) const RAMP_LOW: i32 = 1000;
/// The top of the ramp.
pub(super) const RAMP_HIGH: i32 = 14999;

/// The reading that follows `v` on the ramp.
pub(super) fn next(v: i32) -> i32 {
    if v >= RAMP_HIGH { RAMP_LOW } else { v + 1 }
}

#[derive(Default)]
struct Inner {
    seen: Vec<(i32, Instant)>,
    out_of_order: bool,
}

/// The value of each reading and when it arrived, safe for the task that collects them.
pub(super) struct Readings(Mutex<Inner>);

impl Readings {
    pub(super) fn new() -> Self {
        Self(Mutex::new(Inner::default()))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Takes one message of the topic.
    pub(super) fn add(&self, m: PublishReadingRequest) {
        let v = m.reading.map_or(0, |r| r.centi_celsius);
        let mut g = self.lock();
        if g.seen.last().is_some_and(|(last, _)| v != next(*last)) {
            g.out_of_order = true;
        }
        g.seen.push((v, Instant::now()));
    }

    /// The number of readings so far.
    pub(super) fn count(&self) -> usize {
        self.lock().seen.len()
    }

    /// The reading number `i` (from 0) and the moment it arrived.
    pub(super) fn value(&self, i: usize) -> (i32, Instant) {
        self.lock().seen[i]
    }

    /// Whether every reading was the next one of the ramp.
    pub(super) fn in_order(&self) -> bool {
        !self.lock().out_of_order
    }

    /// Waits until `n` readings have arrived, at most one phase.
    pub(super) async fn wait_count(&self, n: usize) -> Result<(), ()> {
        self.wait_within(n, TIMEOUT).await
    }

    /// Waits until `n` readings have arrived, at most `limit`.
    pub(super) async fn wait_within(&self, n: usize, limit: Duration) -> Result<(), ()> {
        let wait = async {
            while self.count() < n {
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(limit, wait).await.map_err(|_| ())
    }
}

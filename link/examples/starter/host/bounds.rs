//! The case `bounds` of the starter README: twelve steps at and around the limits of the contract
//! of the Thermometer (an interval from 100 ms to 60 s, a count from 1 to 60), the same for every
//! runtime's host and device.

use std::time::Duration;

use prost_types::Duration as Pb;
use tokio::time::{Instant, timeout};

use super::super::dur::duration;
use super::{Host, Outcome, TIMEOUT, code, problem};
use crate::acme::thermo::v1::ConfigureReportingRequest;

/// The number of steps of the case.
pub const BOUNDS_STEPS: usize = 12;

impl Host<'_> {
    /// Runs the twelve steps in order after the session is open; a step that does not give its
    /// answer ends the case.
    pub(super) async fn bounds(&mut self) -> Outcome {
        if let Err(e) = self.open().await {
            self.say(format!("FAILED before bounds step 1: {e}"));
            return Err(format!("bounds: {e}"));
        }
        let mut at_step_3 = 0;
        for step in 1..=BOUNDS_STEPS {
            if let Err(e) = self.bounds_step(step, &mut at_step_3).await {
                self.say(format!("FAILED in bounds step {step}: {e}"));
                return Err(format!("bounds step {step}: {e}"));
            }
            self.say(format!("bounds {step}: ok"));
        }
        self.say("bounds passed");
        Ok(())
    }

    /// One step. `at_step_3` is the number of readings when step 3 ended, for step 8.
    async fn bounds_step(&mut self, step: usize, at_step_3: &mut usize) -> Outcome {
        match step {
            1 => self.want(1000, true).await,
            2 => self.want(60_000, true).await,
            3 => {
                self.want(100, true).await?;
                *at_step_3 = self.rd.count();
                Ok(())
            }
            4 => self.want(99, false).await,
            5 => self.want(60_001, false).await,
            6 => self.refused_empty().await,
            7 => self.still_fast().await,
            8 => self.ring_full(*at_step_3).await,
            9 => self.replay_count(1, 0, 1).await,
            10 => self.replay_count(60, 0, 60).await,
            11 => {
                for count in [0, -1, 61] {
                    self.replay_count(count, 3, 0).await?;
                }
                Ok(())
            }
            _ => self.replay_count(10, 0, 10).await,
        }
    }

    /// One ConfigureReporting of `ms`: OK and answered as asked, or INVALID_ARGUMENT and no answer.
    async fn want(&self, ms: i64, accepted: bool) -> Outcome {
        let (answered, status) = self.configure_once(ms).await?;
        let held = match accepted {
            true => status == 0 && answered == ms,
            false => status == 3 && answered == 0,
        };
        match held {
            true => Ok(()),
            false => Err(format!("{ms} ms: status {status}, answered {answered} ms")),
        }
    }

    /// The status of a ConfigureReporting with this interval (none, or a negative one).
    async fn status_of(&self, interval: Option<Pb>) -> Result<u8, String> {
        let q = ConfigureReportingRequest { interval };
        match timeout(TIMEOUT, self.svc.configure_reporting.call(&q)).await {
            Err(_) => Err("ConfigureReporting: no answer in time".into()),
            Ok(Ok(_)) => Ok(0),
            Ok(Err(e)) => code(&e),
        }
    }

    /// Step 6: no interval at all, then a negative one, are INVALID_ARGUMENT.
    async fn refused_empty(&self) -> Outcome {
        for (what, interval) in [("no interval", None), ("-1 s", Some(duration(-1000)))] {
            let status = self.status_of(interval).await?;
            if status != 3 {
                return Err(format!("{what}: status {status}"));
            }
        }
        Ok(())
    }

    /// Step 7: the refusals changed nothing, so at least three readings come within a second.
    async fn still_fast(&self) -> Outcome {
        let c0 = self.rd.count();
        match self.rd.wait_within(c0 + 3, Duration::from_secs(1)).await {
            Ok(()) => Ok(()),
            Err(()) => Err(format!(
                "{} readings in 1 s, the interval in use is not 100 ms",
                self.rd.count() - c0
            )),
        }
    }

    /// Step 8: sixty readings since step 3, so the ring of the device holds sixty.
    async fn ring_full(&self, at_step_3: usize) -> Outcome {
        match self.rd.wait_within(at_step_3 + 60, TIMEOUT).await {
            Ok(()) => Ok(()),
            Err(()) => Err(format!(
                "{} readings since step 3 in {} s",
                self.rd.count() - at_step_3,
                TIMEOUT.as_secs()
            )),
        }
    }

    /// A replay of `count`: the final status, the number of items and their order.
    async fn replay_count(&self, count: i32, status: u8, items: usize) -> Outcome {
        let expiry = Instant::now() + TIMEOUT;
        let r = self
            .replay_with(count, None, Duration::ZERO, expiry)
            .await?;
        if r.status != status || r.items != items || (items > 0 && !r.in_order) {
            let seen = format!(
                "replay of {count}: status {}, {} items, in order {}",
                r.status, r.items, r.in_order
            );
            return Err(problem(seen, None));
        }
        Ok(())
    }
}

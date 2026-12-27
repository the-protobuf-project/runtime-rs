//! The last four phases: the replay of the ring, the refusals, a cancel and a deadline.

use std::time::Duration;

use link::codec::Prost;
use link::program::typed::{ServerStream, call_server_stream};
use link::program::{LinkError, Method};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::super::generated::host::acme::thermo::v1::thermometer_link::REPLAY_READINGS_METHOD;
use super::readings::next;
use super::{Host, Outcome, TIMEOUT, code, problem};
use crate::acme::thermo::v1::{ReplayReadingsRequest, ReplayReadingsResponse};

/// The consumer of the first replay: slower than the device sends.
const SLOW: Duration = Duration::from_millis(150);
/// Readings that the device must have kept before the first replay.
const READINGS_BEFORE: usize = 15;

pub(super) type Replay = ServerStream<ReplayReadingsResponse, Prost>;

/// What a ReplayReadings call gave: the items taken, the first and the last value, whether
/// each was the next one of the ramp with a later uptime, and the final status of the call.
#[derive(Default)]
pub(super) struct Replayed {
    pub(super) items: usize,
    pub(super) first: i32,
    pub(super) last: i32,
    pub(super) in_order: bool,
    pub(super) status: u8,
    pub(super) uptime: (i64, i32),
}

impl Replayed {
    pub(super) fn take(&mut self, m: ReplayReadingsResponse) {
        let r = m.reading.unwrap_or_default();
        let up = r.uptime.map_or((0, 0), |d| (d.seconds, d.nanos));
        if self.items == 0 {
            (self.first, self.in_order) = (r.centi_celsius, true);
        } else if r.centi_celsius != next(self.last) || up <= self.uptime {
            self.in_order = false;
        }
        (self.last, self.uptime) = (r.centi_celsius, up);
        self.items += 1;
    }
}

impl Host<'_> {
    /// Starts a replay of `count` readings; with `deadline` the call has that deadline, not
    /// the one of the method (the generated member has no option for it, so this is the typed
    /// function that it calls, with the method's constants).
    pub(super) async fn open_replay(
        &self,
        count: i32,
        deadline: Option<Duration>,
    ) -> Result<Replay, LinkError> {
        let q = ReplayReadingsRequest { count };
        match deadline {
            None => self.svc.replay_readings.call(&q).await,
            Some(deadline) => {
                let method = Method {
                    deadline,
                    ..REPLAY_READINGS_METHOD
                };
                call_server_stream(&*self.link, method, Prost, &q).await
            }
        }
    }

    /// Takes the items of a replay, one every `pace`, until the call ends; after `expiry`
    /// only the end of the call is read: the items that were already queued are not taken.
    pub(super) async fn replay_with(
        &self,
        count: i32,
        deadline: Option<Duration>,
        pace: Duration,
        expiry: Instant,
    ) -> Result<Replayed, String> {
        let mut res = Replayed::default();
        let st = match self.open_replay(count, deadline).await {
            Ok(st) => st,
            Err(e) => {
                res.status = code(&e)?;
                return Ok(res);
            }
        };
        loop {
            match timeout(TIMEOUT, st.recv()).await {
                Err(_) => return Err("no item and no end of the replay in time".into()),
                Ok(Ok(None)) => return Ok(res),
                Ok(Ok(Some(m))) if Instant::now() < expiry => res.take(m),
                Ok(Ok(Some(_))) => {}
                Ok(Err(e)) => {
                    res.status = code(&e)?;
                    return Ok(res);
                }
            }
            tokio::select! { _ = sleep(pace) => {}, _ = sleep_until(expiry) => {} }
        }
    }

    /// Takes the last ten readings with a consumer slower than the device, so that the device
    /// waits for credit.
    pub(super) async fn replay(&mut self) -> Outcome {
        if self.rd.wait_count(READINGS_BEFORE).await.is_err() {
            return Err(format!("the device has no {READINGS_BEFORE} readings"));
        }
        let newest = self.rd.value(self.rd.count() - 1).0;
        let expiry = Instant::now() + TIMEOUT;
        let r = self.replay_with(10, None, SLOW, expiry).await?;
        if r.status != 0 || r.items != 10 || !r.in_order {
            let seen = format!(
                "replay of 10: status {}, {} items, in order {}",
                r.status, r.items, r.in_order
            );
            return Err(problem(seen, None));
        }
        if r.last < newest || r.last > newest + 3 || r.last - r.first != 9 {
            return Err(format!(
                "replay of 10: {} to {}, the last reading was {newest}",
                r.first, r.last
            ));
        }
        self.say(format!(
            "ReplayReadings: 10 items in order, {} to {}, consumer slower than the device ({} ms an item), status 0",
            r.first,
            r.last,
            SLOW.as_millis()
        ));
        Ok(())
    }

    /// Asks for counts outside 1..60: INVALID_ARGUMENT and no item.
    pub(super) async fn refused(&mut self) -> Outcome {
        for count in [61, 0] {
            let r = self
                .replay_with(count, None, Duration::ZERO, Instant::now() + TIMEOUT)
                .await?;
            if r.status != 3 || r.items != 0 {
                return Err(format!(
                    "replay of {count}: status {}, {} items",
                    r.status, r.items
                ));
            }
            self.say(format!(
                "ReplayReadings: count {count} refused, status {} (INVALID_ARGUMENT), 0 items",
                r.status
            ));
        }
        Ok(())
    }

    /// Checks that a replay of `n` readings works: the device freed its state.
    pub(super) async fn after(&mut self, n: i32, what: &str) -> Outcome {
        let r = self
            .replay_with(n, None, Duration::ZERO, Instant::now() + TIMEOUT)
            .await?;
        if r.status != 0 || r.items != n as usize || !r.in_order {
            return Err(format!(
                "replay after the {what}: status {}, {} items",
                r.status, r.items
            ));
        }
        self.say(format!(
            "ReplayReadings: after the {what}, {n} items in order, {} to {}, status 0",
            r.first, r.last
        ));
        Ok(())
    }
}

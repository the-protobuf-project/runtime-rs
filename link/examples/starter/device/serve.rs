//! The two served members of the device.

use std::sync::Arc;
use std::time::Duration;

use link::codec::Prost;
use link::error::Status;
use link::program::typed::Sender;
use link::program::{LinkError, Stop};

use super::super::dur::{duration, ms};
use super::{Dev, Device, MAX_INTERVAL, MIN_INTERVAL, RING, SERVICE};
use crate::acme::thermo::v1::{
    ConfigureReportingRequest, ConfigureReportingResponse, ReplayReadingsRequest,
    ReplayReadingsResponse,
};

impl Device {
    /// Serves ConfigureReporting and ReplayReadings.
    pub(super) fn serve(&self) -> Result<[Stop; 2], LinkError> {
        let (d1, d2) = (self.dev.clone(), self.dev.clone());
        let cfg = self
            .svc
            .configure_reporting
            .serve(move |q| configure(d1.clone(), q))?;
        let replay = self
            .svc
            .replay_readings
            .serve(move |q, out| replay(d2.clone(), q, out))?;
        Ok([cfg, replay])
    }
}

/// ConfigureReporting: an interval below 100 ms is made 100 ms (the answer says so); none, or
/// above 60 s, is INVALID_ARGUMENT.
async fn configure(
    d: Arc<Dev>,
    q: ConfigureReportingRequest,
) -> Result<ConfigureReportingResponse, Status> {
    let asked = ms(&q.interval);
    let too_long = asked > MAX_INTERVAL.as_millis() as i64;
    if q.interval.is_none() || too_long {
        (d.say)(format!(
            "{SERVICE}.ConfigureReporting served: {asked} ms asked (refused)"
        ));
        return Err(Status::INVALID_ARGUMENT);
    }
    let now = Duration::from_millis(asked as u64).max(MIN_INTERVAL);
    d.lock().interval = now;
    d.changed.notify_one();
    (d.say)(format!(
        "{SERVICE}.ConfigureReporting served: {asked} ms asked, now {} ms",
        now.as_millis()
    ));
    Ok(ConfigureReportingResponse {
        interval: Some(duration(now.as_millis() as i64)),
    })
}

/// How a replay that did not finish ended, as the device says it.
fn ended(e: &LinkError) -> &'static str {
    match e {
        LinkError::Status(Status::DEADLINE_EXCEEDED) => "status 4 (deadline exceeded)",
        _ => "status 1 (cancelled)",
    }
}

/// ReplayReadings: the last `count` readings, oldest first, one message each, taken when the
/// call starts, so the ring may go on while a slow host takes its time. The call ends OK after
/// the last item; a cancel or a deadline ends it early (the handler is dropped, or its send
/// returns the status).
async fn replay(
    d: Arc<Dev>,
    q: ReplayReadingsRequest,
    out: Sender<ReplayReadingsResponse, Prost>,
) -> Result<(), Status> {
    if !(1..=RING as i32).contains(&q.count) {
        (d.say)(format!(
            "{SERVICE}.ReplayReadings served: {} (refused)",
            q.count
        ));
        return Err(Status::INVALID_ARGUMENT);
    }
    let items = d.last(q.count as usize);
    (d.say)(format!(
        "{SERVICE}.ReplayReadings served: {} asked, {} in the ring",
        q.count,
        items.len()
    ));
    let n = items.len();
    for r in items {
        if let Err(e) = out.send(&ReplayReadingsResponse { reading: Some(r) }).await {
            (d.say)(format!("{SERVICE}.ReplayReadings ended: {}", ended(&e)));
            return Err(e.into());
        }
    }
    (d.say)(format!(
        "{SERVICE}.ReplayReadings finished: {n} readings sent"
    ));
    Ok(())
}

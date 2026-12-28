//! The two served members of the device.

use std::sync::Arc;

use link::codec::Prost;
use link::error::Status;
use link::program::typed::Sender;
use link::program::{LinkError, Stop};

use super::limits::{count_of, interval_of};
use super::{Dev, Device, SERVICE};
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

/// ConfigureReporting: an interval from 100 ms to 60 s is the one in use from now on, and the
/// answer holds it as asked, to the nanosecond. A missing interval, one below 100 ms (a negative
/// one too) or above 60 s is INVALID_ARGUMENT with no answer and no change: the interval in use
/// stays (decided 2026-12-28).
async fn configure(
    d: Arc<Dev>,
    q: ConfigureReportingRequest,
) -> Result<ConfigureReportingResponse, Status> {
    let Some(now) = interval_of(&q.interval) else {
        (d.say)("refused ConfigureReporting".to_owned());
        return Err(Status::INVALID_ARGUMENT);
    };
    d.lock().interval = now;
    d.changed.notify_one();
    (d.say)(format!("interval {} ms", now.as_millis()));
    Ok(ConfigureReportingResponse {
        interval: q.interval,
    })
}

/// How a replay that did not finish ended, as the device says it.
fn ended(e: &LinkError) -> &'static str {
    match e {
        LinkError::Status(Status::DEADLINE_EXCEEDED) => "status 4 (deadline exceeded)",
        _ => "status 1 (cancelled)",
    }
}

/// ReplayReadings: the last `count` readings (all of them when fewer are stored), oldest first, one
/// message each, taken when the call starts, so the ring may go on while a slow host takes its
/// time. The call ends OK after the last item; a cancel or a deadline ends it early (the handler
/// is dropped, or its send returns the status). A count below 1 or above 60 is INVALID_ARGUMENT
/// and no item is sent.
async fn replay(
    d: Arc<Dev>,
    q: ReplayReadingsRequest,
    out: Sender<ReplayReadingsResponse, Prost>,
) -> Result<(), Status> {
    let Some(count) = count_of(q.count) else {
        (d.say)("refused ReplayReadings".to_owned());
        return Err(Status::INVALID_ARGUMENT);
    };
    let items = d.last(count);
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

//! The first four phases: the session, the readings, the interval and its edges.

use std::time::Duration as Wait;

use tokio::time::timeout;

use super::super::dur::{duration, ms};
use super::{Host, Outcome, TIMEOUT, code, problem, table};
use crate::acme::thermo::v1::ConfigureReportingRequest;

/// The shortest interval that the device makes, the lower bound of the proto.
const MIN_INTERVAL: i64 = 100;

impl Host<'_> {
    /// Waits for the session and checks what the two sides agreed on.
    pub(super) async fn open(&mut self) -> Outcome {
        match timeout(TIMEOUT, self.link.wait_open()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(format!("no session: {e}")),
            Err(_) => return Err(format!("no session within {} s", TIMEOUT.as_secs())),
        }
        let info = self.link.info().await.map_err(|e| e.to_string())?;
        self.say(format!(
            "session open: names agreed {}, schemas equal {}",
            info.agreed_names, info.schemas_equal
        ));
        match info.agreed_names == table::NAMES_COUNT && info.schemas_equal {
            true => Ok(()),
            false => Err(format!(
                "names agreed {} of {}, schemas equal {}",
                info.agreed_names,
                table::NAMES_COUNT,
                info.schemas_equal
            )),
        }
    }

    /// Takes three readings of the topic, in the order of the ramp.
    pub(super) async fn readings(&mut self) -> Outcome {
        if self.rd.wait_count(3).await.is_err() {
            return Err(format!(
                "{} readings in {} s",
                self.rd.count(),
                TIMEOUT.as_secs()
            ));
        }
        if !self.rd.in_order() {
            return Err("the readings are not in the order of the ramp".into());
        }
        let (first, last) = (self.rd.value(0).0, self.rd.value(2).0);
        self.say(format!(
            "PublishReading: 3 readings, {first} to {last} in order"
        ));
        Ok(())
    }

    /// Asks ConfigureReporting for `n` milliseconds: the interval of the answer in ms and the
    /// status of the call.
    pub(super) async fn configure_once(&self, n: i64) -> Result<(i64, u8), String> {
        let q = ConfigureReportingRequest {
            interval: Some(duration(n)),
        };
        match timeout(TIMEOUT, self.svc.configure_reporting.call(&q)).await {
            Err(_) => Err(format!("ConfigureReporting {n} ms: no answer in time")),
            Ok(Ok(r)) => Ok((ms(&r.interval), 0)),
            Ok(Err(e)) => Ok((0, code(&e)?)),
        }
    }

    /// Asks for 100 ms and checks that the readings arrive that often.
    pub(super) async fn configure(&mut self) -> Outcome {
        let (answered, status) = self.configure_once(MIN_INTERVAL).await?;
        if status != 0 || answered != MIN_INTERVAL {
            let seen =
                format!("ConfigureReporting 100 ms: status {status}, interval {answered} ms");
            return Err(problem(seen, None));
        }
        self.say(format!(
            "ConfigureReporting: asked 100 ms, answered {answered} ms, status 0"
        ));
        let c0 = self.rd.count();
        if self.rd.wait_count(c0 + 6).await.is_err() {
            return Err("the readings did not speed up".into());
        }
        // The second reading after the answer and the one four later.
        let (from, to) = (self.rd.value(c0 + 1).1, self.rd.value(c0 + 5).1);
        let gap = to.duration_since(from) / 4;
        if gap < Wait::from_millis(50) || gap > Wait::from_millis(250) {
            return Err(format!("readings every {gap:?} after asking 100 ms"));
        }
        self.say(format!(
            "ConfigureReporting: readings now arrive every {} ms (was 500 ms)",
            gap.as_millis()
        ));
        Ok(())
    }

    /// Asks for an interval that is too short, which the device makes 100 ms, and for one that
    /// is too long, which it refuses.
    pub(super) async fn edges(&mut self) -> Outcome {
        for ask in [50, 61000] {
            let (answered, status) = self.configure_once(ask).await?;
            let held = match ask {
                50 => status == 0 && answered == MIN_INTERVAL,
                _ => status == 3,
            };
            if !held {
                return Err(format!("{ask} ms: status {status}, interval {answered} ms"));
            }
            self.say(format!(
                "ConfigureReporting: asked {ask} ms, status {status}, answered {answered} ms"
            ));
        }
        Ok(())
    }
}

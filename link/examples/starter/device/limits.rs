//! The contract of the Thermometer: what the device accepts and what it refuses, as predicates
//! that take the request's own values. The device never changes a value; one outside the
//! contract ends the call with INVALID_ARGUMENT (starter README, "What the Thermometer does with
//! a value outside the contract", decided 2026-12-28).

use std::time::Duration;

use prost_types::Duration as Pb;

use super::{MAX_INTERVAL, MIN_INTERVAL, RING};

/// The largest number of seconds that a `google.protobuf.Duration` may hold.
const MAX_SECONDS: i64 = 315_576_000_000;

/// Whether `d` is a valid Duration: seconds within 10,000 years, nanos below a second, and the
/// two with the same sign.
fn valid(d: &Pb) -> bool {
    d.seconds.abs() <= MAX_SECONDS
        && d.nanos.abs() < 1_000_000_000
        && !(d.seconds < 0 && d.nanos > 0)
        && !(d.seconds > 0 && d.nanos < 0)
}

/// The interval of a ConfigureReporting request when it is one of the contract: from 100 ms to
/// 60 s, the limits included, to the nanosecond. A missing interval, an invalid or a negative one
/// and any outside the range give `None`.
pub fn interval_of(d: &Option<Pb>) -> Option<Duration> {
    let d = d.as_ref().filter(|d| valid(d))?;
    let nanos = u64::try_from(i128::from(d.seconds) * 1_000_000_000 + i128::from(d.nanos)).ok()?;
    let t = Duration::from_nanos(nanos);
    (MIN_INTERVAL..=MAX_INTERVAL).contains(&t).then_some(t)
}

/// The count of a ReplayReadings request when it is one of the contract: from 1 to 60, the
/// limits included.
pub fn count_of(n: i32) -> Option<usize> {
    (1..=RING as i32).contains(&n).then_some(n as usize)
}

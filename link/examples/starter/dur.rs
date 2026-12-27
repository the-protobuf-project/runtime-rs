//! `google.protobuf.Duration` in milliseconds, the unit of the starter.

use prost_types::Duration;

/// The milliseconds of a duration (an absent one is 0).
pub fn ms(d: &Option<Duration>) -> i64 {
    d.as_ref()
        .map_or(0, |d| d.seconds * 1000 + i64::from(d.nanos) / 1_000_000)
}

/// A duration of `n` milliseconds.
pub fn duration(n: i64) -> Duration {
    Duration {
        seconds: n / 1000,
        nanos: (n % 1000) as i32 * 1_000_000,
    }
}

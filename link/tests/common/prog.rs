//! Two links of the program layer over a memory wire, open.
#![cfg(all(feature = "program", feature = "memory"))]

use std::sync::Arc;
use std::time::Duration;

use link::core::Config;
use link::memory::{Wire, WireOptions};
use link::program::{Link, connect};
use tokio::time::timeout;

/// Long enough for a test on a clean wire, short enough to end a hang.
pub const T: Duration = Duration::from_secs(5);

/// The settings the tests use: 16 names, 2000 byte messages, the default stream window.
pub fn cfg() -> Config {
    Config {
        max_message: 2000,
        names_count: 16,
        ..Config::default()
    }
}

/// Two open links on a wire without impairment.
pub async fn open_pair(c: Config) -> (Arc<dyn Link>, Arc<dyn Link>) {
    let wire = Wire::new(WireOptions::default());
    let a = connect(wire.a(), c.clone()).unwrap();
    let b = connect(wire.b(), c).unwrap();
    timeout(T, a.wait_open()).await.unwrap().unwrap();
    timeout(T, b.wait_open()).await.unwrap().unwrap();
    // The wire is owned by the links' tasks through their ends; keep it alive for the test.
    std::mem::forget(wire);
    (a, b)
}

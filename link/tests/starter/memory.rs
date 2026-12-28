//! The host against the device written on the generated code of the role device, over the
//! memory transport. It takes the time the phases take (a slow consumer, a deadline): about
//! eight seconds.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::memory::{Wire, WireOptions};
use link::program::connect;
use tokio::time::timeout;

use crate::starter::device::{self, Device};
use crate::starter::host;

/// How many lines of `lines` contain `s`.
fn has(lines: &[String], s: &str) -> usize {
    lines.iter().filter(|l| l.contains(s)).count()
}

#[tokio::test]
async fn the_host_passes_all_eight_phases_against_the_rust_device() {
    let wire = Wire::new(WireOptions::default());
    let hl = connect(wire.a(), host::config()).unwrap();
    let dl = connect(wire.b(), device::config()).unwrap();
    let said = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = said.clone();
    let dev = Device::new(&dl, move |l| sink.lock().unwrap().push(l));
    let _running = dev.start().unwrap();
    let mut out = Vec::new();
    let result = timeout(Duration::from_secs(60), host::run(&hl, &mut out)).await;
    let text = String::from_utf8(out).unwrap();
    assert_eq!(result.unwrap(), Ok(()), "{text}");
    let got: Vec<String> = text.trim_end().lines().map(String::from).collect();
    for want in [
        "host: table: 3 names, names digest 0xf96d1da9, schema digest 0x2dd3c53d",
        "host: session open: names agreed 3, schemas equal true",
        "host: PublishReading: 3 readings, ",
        "host: ConfigureReporting: asked 100 ms, answered 100 ms, status 0",
        "host: ConfigureReporting: readings now arrive every ",
        "host: ConfigureReporting: asked 50 ms, status 3, answered 0 ms",
        "host: ConfigureReporting: asked 61000 ms, status 3, answered 0 ms",
        "host: ReplayReadings: 10 items in order, ",
        "host: ReplayReadings: count 61 refused, status 3 (INVALID_ARGUMENT), 0 items",
        "host: ReplayReadings: count 0 refused, status 3 (INVALID_ARGUMENT), 0 items",
        "host: ReplayReadings: cancelled after the device offered an item, status 1 (CANCELLED)",
        "host: ReplayReadings: after the cancel, 5 items in order, ",
        "host: ReplayReadings: deadline passed after ",
        "host: ReplayReadings: after the deadline, 3 items in order, ",
        "host: all 8 phases passed",
    ] {
        assert_eq!(
            has(&got, want),
            1,
            "the transcript has other than one line with {want:?}:\n{text}"
        );
    }
    let dev = said.lock().unwrap().clone();
    for want in [
        "interval 100 ms",
        "ReplayReadings served: 10 asked, 10 in the ring",
    ] {
        assert_eq!(
            has(&dev, want),
            1,
            "the device said other than one line with {want:?}: {dev:?}"
        );
    }
    // Both edges of the interval and both counts outside 1 to 60 are refused, two of each.
    assert_eq!(has(&dev, "refused ConfigureReporting"), 2, "{dev:?}");
    assert_eq!(has(&dev, "refused ReplayReadings"), 2, "{dev:?}");
    assert_eq!(has(&dev, "interval "), 1, "{dev:?}");
    // The cancel phase ends once as cancelled; the deadline phase as cancelled or as deadline exceeded.
    assert_eq!(has(&dev, "ReplayReadings ended: "), 2, "{dev:?}");
    drop(wire);
}

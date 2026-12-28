//! The limits of the contract of the Thermometer (starter README, decided 2026-12-28): just
//! below, at and just above each of them, on the predicates of the device and over a link.

use std::time::Duration;

use prost_types::Duration as Pb;
use tokio::time::timeout;

use crate::acme::thermo::v1::{ConfigureReportingRequest, ReplayReadingsRequest};
use crate::rig::{has, rig};
use crate::starter::device::{count_of, interval_of};
use crate::starter::generated::host::acme::thermo::v1::thermometer_link::Thermometer;
use crate::starter::host;
use link::codec::Prost;

fn pb(seconds: i64, nanos: i32) -> Option<Pb> {
    Some(Pb { seconds, nanos })
}

#[test]
fn an_interval_is_accepted_from_100_ms_to_60_s_and_only_there() {
    let ns = |s, n| interval_of(&pb(s, n)).map(|d| d.as_nanos());
    // Just below, at and just above the lower limit.
    assert_eq!(ns(0, 99_999_999), None);
    assert_eq!(ns(0, 100_000_000), Some(100_000_000));
    assert_eq!(ns(0, 100_000_001), Some(100_000_001));
    assert_eq!(ns(0, 99_000_000), None, "99 ms");
    // Just below, at and just above the upper limit.
    assert_eq!(ns(59, 999_999_999), Some(59_999_999_999));
    assert_eq!(ns(60, 0), Some(60_000_000_000));
    assert_eq!(ns(60, 1), None);
    assert_eq!(ns(60, 1_000_000), None, "60 s and 1 ms");
    // No interval, zero, a negative one, an invalid one.
    assert_eq!(interval_of(&None), None);
    assert_eq!(ns(0, 0), None);
    assert_eq!(ns(-1, 0), None);
    assert_eq!(ns(0, -100_000_000), None);
    assert_eq!(
        ns(0, 1_000_000_000),
        None,
        "a second of nanos is not a valid Duration"
    );
    assert_eq!(ns(1, -1), None, "seconds and nanos of different signs");
    assert_eq!(ns(i64::MAX, 0), None);
}

#[test]
fn a_count_is_accepted_from_1_to_60_and_only_there() {
    for n in [i32::MIN, -1, 0, 61, 62, i32::MAX] {
        assert_eq!(count_of(n), None, "{n}");
    }
    for n in [1, 2, 59, 60] {
        assert_eq!(count_of(n), Some(n as usize), "{n}");
    }
}

#[tokio::test]
async fn over_a_link_a_value_outside_the_limits_is_refused_and_changes_nothing() {
    let r = rig();
    r.host.wait_open().await.unwrap();
    let svc = Thermometer::using(&r.host, Prost);
    let cfg = |s, n| {
        let svc = &svc;
        async move {
            let q = ConfigureReportingRequest { interval: pb(s, n) };
            timeout(Duration::from_secs(5), svc.configure_reporting.call(&q))
                .await
                .unwrap()
        }
    };
    // Accepted: the answer is the interval asked, to the nanosecond.
    for (s, n) in [
        (0, 100_000_000),
        (0, 100_000_001),
        (59, 999_999_999),
        (60, 0),
    ] {
        let a = cfg(s, n).await.unwrap();
        assert_eq!(a.interval, pb(s, n));
    }
    // Refused: INVALID_ARGUMENT (3), no answer.
    for (s, n) in [(0, 99_999_999), (60, 1), (0, 50_000_000), (-1, 0), (0, 0)] {
        let e = cfg(s, n).await.unwrap_err();
        assert_eq!(host::status_code(&e), Some(3), "{s} s {n} ns: {e}");
    }
    let q = ConfigureReportingRequest { interval: None };
    let e = svc.configure_reporting.call(&q).await.unwrap_err();
    assert_eq!(host::status_code(&e), Some(3), "no interval");
    let said = r.device_lines();
    assert_eq!(has(&said, "interval "), 4, "{said:?}");
    assert_eq!(has(&said, "interval 100 ms"), 2, "{said:?}");
    assert_eq!(has(&said, "interval 60000 ms"), 1, "{said:?}");
    assert_eq!(has(&said, "refused ConfigureReporting"), 6, "{said:?}");
    assert_eq!(said.len(), 10, "no other line: {said:?}");
}

#[tokio::test]
async fn over_a_link_a_replay_count_outside_1_to_60_gives_no_item() {
    let r = rig();
    r.host.wait_open().await.unwrap();
    let svc = Thermometer::using(&r.host, Prost);
    let q = ConfigureReportingRequest {
        interval: pb(0, 100_000_000),
    };
    svc.configure_reporting.call(&q).await.unwrap();
    let mut sub = svc.publish_reading.subscribe().unwrap();
    for _ in 0..5 {
        sub.next().await.unwrap();
    }
    for (count, status, items_at_least) in [
        (0, 3, 0),
        (-1, 3, 0),
        (61, 3, 0),
        (1, 0, 1),
        (59, 0, 5),
        (60, 0, 5),
    ] {
        let st = svc
            .replay_readings
            .call(&ReplayReadingsRequest { count })
            .await
            .unwrap();
        let (mut items, mut end) = (0, 0);
        loop {
            match st.recv().await {
                Ok(Some(_)) => items += 1,
                Ok(None) => break,
                Err(e) => {
                    end = host::status_code(&e).unwrap();
                    break;
                }
            }
        }
        assert_eq!(end, status, "count {count}");
        assert!(
            items >= items_at_least && (status == 0 || items == 0),
            "count {count}: {items} items"
        );
        if count == 1 {
            assert_eq!(items, 1);
        }
    }
    let said = r.device_lines();
    assert_eq!(has(&said, "refused ReplayReadings"), 3, "{said:?}");
}

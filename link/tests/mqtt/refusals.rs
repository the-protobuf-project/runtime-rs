//! The rules of transport up (spec 4.7): a connection that does not meet them is closed, the application is told the reason
//! code, no unit moves, and the binding tries again. The broker here is the stub of a few lines.

use std::sync::{Arc, Mutex};

use link::mqtt::{Event, Host, Mqtt, Options};

use crate::broker::until;
use crate::rig::options;
use crate::stub::{Script, Stub};

/// Options on the stub that collect the events.
pub fn spy(port: u16) -> (Options, Arc<Mutex<Vec<Event>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook = seen.clone();
    let on_event: link::mqtt::EventHook =
        Arc::new(move |e: &Event| hook.lock().unwrap().push(e.clone()));
    (
        Options {
            on_event: Some(on_event),
            ..options(port)
        },
        seen,
    )
}

/// Whether a refusal with this code was told.
pub fn refused(seen: &Mutex<Vec<Event>>, code: Option<u8>) -> bool {
    seen.lock()
        .unwrap()
        .iter()
        .any(|e| matches!(e, Event::Refused { code: c, .. } if *c == code))
}

/// `P` bytes of Maximum Packet Size as a CONNACK property.
pub fn packet_size(p: u32) -> Vec<u8> {
    [&[0x27][..], &p.to_be_bytes()].concat()
}

#[tokio::test]
async fn a_receive_maximum_of_0_is_refused_with_0x82_and_no_subscribe_is_sent() {
    let stub = Stub::start(Script {
        props: vec![0x21, 0, 0],
        suback: 1,
        ..Script::default()
    })
    .await;
    let (opts, seen) = spy(stub.port);
    let _t = Mqtt::connect("dev-001", &opts).await.unwrap();
    assert!(
        until(5, || refused(&seen, Some(0x82))).await,
        "{:?}",
        seen.lock().unwrap()
    );
    assert!(
        until(5, || stub.connections() >= 2).await,
        "and it tries again"
    );
    let packets = stub.seen.lock().unwrap().clone();
    assert!(
        packets.contains(&0x10) && !packets.contains(&0x82),
        "{packets:02X?}"
    );
    assert!(!seen.lock().unwrap().contains(&Event::Up));
}

#[tokio::test]
async fn a_broker_with_no_wildcard_stops_a_host_that_has_no_list_and_not_a_device() {
    let no_wildcard = || Script {
        props: vec![0x28, 0],
        suback: 1,
        ..Script::default()
    };
    let stub = Stub::start(no_wildcard()).await;
    let (opts, seen) = spy(stub.port);
    let _host = Host::listen(&opts).await.unwrap();
    assert!(
        until(5, || refused(&seen, Some(0xA2))).await,
        "{:?}",
        seen.lock().unwrap()
    );
    assert!(!stub.seen.lock().unwrap().contains(&0x82), "no SUBSCRIBE");
    let listed = Options {
        devices: vec!["dev-001".into()],
        ..opts.clone()
    };
    let (device, up) = (
        Mqtt::connect("dev-001", &listed).await.unwrap(),
        listed.stats.clone(),
    );
    assert!(
        until(5, || up.ups.load(std::sync::atomic::Ordering::Relaxed) >= 1).await,
        "a device needs no wildcard"
    );
    drop(device);
}

#[tokio::test]
async fn a_subscription_that_is_not_granted_qos_1_is_refused_with_its_reason_code() {
    for code in [0x87, 0xA2, 0x00] {
        let stub = Stub::start(Script {
            suback: code,
            ..Script::default()
        })
        .await;
        let (opts, seen) = spy(stub.port);
        let _t = Mqtt::connect("dev-001", &opts).await.unwrap();
        assert!(
            until(5, || refused(&seen, Some(code))).await,
            "{code:#04x}: {:?}",
            seen.lock().unwrap()
        );
        assert!(!seen.lock().unwrap().contains(&Event::Up));
    }
}

#[tokio::test]
async fn a_broker_without_qos_1_is_refused() {
    let stub = Stub::start(Script {
        props: vec![0x24, 0],
        suback: 1,
        ..Script::default()
    })
    .await;
    let (opts, seen) = spy(stub.port);
    let _t = Mqtt::connect("dev-001", &opts).await.unwrap();
    assert!(until(5, || refused(&seen, None)).await);
}

//! What the CONNACK and the DISCONNECT of a broker set: the Maximum Packet Size (the unit size) and a session taken over
//! (spec 4.7, "Unit size" and "Transport up and down"). The broker here is the stub of a few lines.

use std::time::Duration;

use link::mqtt::{Event, Mqtt};
use link::transport::{Event as Wire, Transport};
use tokio::time::timeout;

use crate::broker::until;
use crate::refusals::{packet_size, refused, spy};
use crate::rig::T;
use crate::stub::{Script, Stub};

/// The topic of the device is `tpp/link/dev-001/from-device`, 28 bytes: H is 1 + 1 + 2 + 28 + 2 + 1 = 35.
#[tokio::test]
async fn a_maximum_packet_size_sets_the_unit_size_or_leaves_no_room() {
    let stub = Stub::start(Script {
        props: packet_size(60),
        suback: 1,
        ..Script::default()
    })
    .await;
    let (opts, _) = spy(stub.port);
    let mut t = Mqtt::connect("dev-001", &opts).await.unwrap();
    assert_eq!(
        timeout(T, t.recv()).await.unwrap(),
        Some(Wire::UnitSize(25))
    );
    assert_eq!(
        timeout(T, t.recv()).await.unwrap(),
        Some(Wire::Up { size: 25 })
    );
    assert_eq!(
        t.send(&[0; 26]).await,
        Err(link::transport::TransportError::UnitTooLarge)
    );
    t.send(&[0; 25]).await.unwrap();

    let stub = Stub::start(Script {
        props: packet_size(50),
        suback: 1,
        ..Script::default()
    })
    .await;
    let (opts, seen) = spy(stub.port);
    let _t = Mqtt::connect("dev-001", &opts).await.unwrap();
    assert!(
        until(5, || refused(&seen, Some(0x95))).await,
        "a unit of 15 bytes: {:?}",
        seen.lock().unwrap()
    );
}

#[tokio::test]
async fn after_0x8e_the_binding_does_not_connect_again_and_tells_the_application() {
    // 300 ms after the SUBACK: the connection was up. 0 ms: the DISCONNECT is read with the SUBACK, before transport up.
    for ms in [300, 0] {
        let stub = Stub::start(Script {
            suback: 1,
            then_disconnect: Some((0x8E, ms)),
            ..Script::default()
        })
        .await;
        let (opts, seen) = spy(stub.port);
        let mut t = Mqtt::connect("dev-001", &opts).await.unwrap();
        assert!(
            until(5, || seen.lock().unwrap().contains(&Event::TakenOver)).await,
            "{ms}: {:?}",
            seen.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            stub.connections(),
            1,
            "{ms}: two holders of one client identifier would take it from each other for ever"
        );
        if ms > 0 {
            let down = seen.lock().unwrap().iter().any(|e| {
                matches!(
                    e,
                    Event::Down {
                        code: Some(0x8E),
                        ..
                    }
                )
            });
            assert!(
                down,
                "the connection was up, so it went down with the code of the broker"
            );
        }
        // The transport tells what the link needs to know and then ends: every Up has its Down.
        let (mut ups, mut downs) = (0, 0);
        while let Some(e) = timeout(T, t.recv()).await.unwrap() {
            match e {
                Wire::Up { .. } => ups += 1,
                Wire::Down(_) => downs += 1,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(ups, downs, "{ms}");
    }
}
